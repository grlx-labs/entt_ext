#include "entt_ext/ecs_persistence.hpp"

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/system_timer.hpp>

#include <functional>

#ifndef __EMSCRIPTEN__
#include <csignal>
#endif

#ifdef __EMSCRIPTEN__
#include <emscripten/emscripten.h>
#else
#include <spdlog/spdlog.h>
#endif
namespace entt_ext {

#ifdef __EMSCRIPTEN__
using main_loop_callback = std::function<void()>;
auto invoke_main_loop_callback(void* callback) -> void {
  auto* cb = reinterpret_cast<main_loop_callback*>(callback);
  (*cb)();
}
#endif

ecs::ecs(std::string const& persistance_filename, std::size_t command_channel_size)
  : ecs{allocator_type{}, persistance_filename, command_channel_size} {
}

ecs::ecs(const allocator_type& allocator, std::string const& persistance_filename, std::size_t command_channel_size)
  : registry_{allocator}
  , continuous_loader_{registry_}
  , command_channel_size_{command_channel_size}
  , command_channel_{main_io_context(), command_channel_size_} {
  load_state(persistance_filename);
}

ecs::ecs(ecs&& other) noexcept
  : registry_{std::move(other.registry_)}
  , anchor_entity_{std::move(other.anchor_entity_)}
  , continuous_loader_{std::move(other.continuous_loader_)}
  , running_{other.running_.load()}
  , detached_each_in_flight_{other.detached_each_in_flight_}
  , command_channel_size_{other.command_channel_size_}
  , command_channel_{main_io_context(), other.command_channel_size_}
  , registered_cleanup_handlers_{std::move(other.registered_cleanup_handlers_)} {
  // Note: io_contexts cannot be moved, so they are default-constructed
  // command_channel_ is created fresh with the new main_io_context
}

ecs& ecs::operator=(ecs&& other) noexcept {
  if (this != &other) {
    registry_          = std::move(other.registry_);
    anchor_entity_     = std::move(other.anchor_entity_);
    continuous_loader_ = std::move(other.continuous_loader_);
    running_.store(other.running_.load());
    detached_each_in_flight_ = other.detached_each_in_flight_;
    command_channel_size_    = other.command_channel_size_;
    // Note: io_contexts and command_channel cannot be moved/assigned
    // The moved-to object keeps its own io_contexts and command_channel
    registered_cleanup_handlers_ = std::move(other.registered_cleanup_handlers_);
  }
  return *this;
}

ecs::entity_type ecs::create() {
  return registry_.create();
}

ecs::entity_type ecs::create(const entity_type hint) {
  return registry_.create(hint);
}

ecs::version_type ecs::destroy(const entity_type entt) {
  return registry_.destroy(entt);
}

ecs::version_type ecs::destroy(const entity_type entt, const version_type version) {
  return registry_.destroy(entt, version);
}

auto ecs::main_io_context() -> asio::io_context& {
  return main_io_context_;
}

auto ecs::main_io_context() const -> const asio::io_context& {
  return main_io_context_;
}

auto ecs::concurrent_io_context() -> asio::io_context& {
  return concurrent_io_context_;
}

void ecs::run(int timeout_ms, size_t concurrency) {
  auto& main_io_ctx = main_io_context();

#ifndef __EMSCRIPTEN__
  auto& concurrent_io_ctx = concurrent_io_context();

  // Keep the worker threads' concurrent_io_ctx.run() alive even when it has no
  // outstanding work yet. This used to be a never-expiring deadline_timer; a
  // work guard says the same thing without depending on a timer's default
  // expiry (system_timer's default is the epoch, i.e. already elapsed).
  auto concurrent_work = boost::asio::make_work_guard(concurrent_io_ctx);

  // Ignore SIGPIPE to prevent socket write operations from terminating the process.
  // This is essential for network applications — writing to a closed socket generates
  // SIGPIPE whose default action is process termination.
  //
  // Windows has no SIGPIPE: a write to a closed socket returns WSAECONNRESET
  // through the normal error path instead of raising a signal, so there is
  // nothing to suppress. Note that on Windows Asio's signal_set is plain CRT
  // ::signal(): Ctrl+C raises SIGINT, but closing the console, logoff,
  // shutdown and taskkill never raise SIGTERM — those terminate the process
  // without reaching the handler below.
#ifndef _WIN32
  std::signal(SIGPIPE, SIG_IGN);
#endif

  // SIGINT/SIGTERM request the same graceful shutdown as stop(): the update
  // loop drains running systems, saves state and stops both contexts. A drain
  // that outlives k_signal_grace (e.g. a detached system parked on I/O), or a
  // second signal, forces the hard stop so neither Ctrl+C nor a service
  // manager's SIGTERM can hang on it. Handlers bail on error so the cancel at
  // teardown never touches the locals they reference.
  static constexpr auto k_signal_grace = std::chrono::seconds(5);
  asio::signal_set      signals(main_io_ctx, SIGINT, SIGTERM);
  asio::steady_timer    signal_grace(main_io_ctx);
  auto                  hard_stop = [this]() {
    concurrent_io_context().stop();
    main_io_context().stop();
  };
  signals.async_wait([this, &signals, &signal_grace, hard_stop](auto error_code, auto) {
    if (error_code) {
      return;
    }
    stop();
    signal_grace.expires_after(k_signal_grace);
    signal_grace.async_wait([hard_stop](auto error_code) {
      if (!error_code) {
        hard_stop();
      }
    });
    signals.async_wait([hard_stop](auto error_code, auto) {
      if (!error_code) {
        hard_stop();
      }
    });
  });

  sort<entt_ext::system>([](const auto& lhs, const auto& rhs) {
    return lhs.stage < rhs.stage;
  });

  // Spawn global channel processor
  command_processor_started_ = true;
  asio::co_spawn(main_io_ctx, process_command_channel(), asio::detached);

  asio::co_spawn(main_io_ctx, run_update_loop(timeout_ms, concurrency), asio::detached);

  if (concurrency > 1) {
    auto& thread_pool = ctx().template emplace<asio::thread_pool>(concurrency);
    for (auto i = 0u; i < concurrency; i++) {
      boost::asio::post(thread_pool, [&concurrent_io_ctx]() {
        concurrent_io_ctx.run();
      });
    }
  }

  save_state();

  main_io_ctx.run();
  signals.cancel();
  signal_grace.cancel();
  concurrent_work.reset();
  ctx().template erase<asio::thread_pool>();

  // The final wipe destroys every entity of every pool at once. Each destroy
  // would queue async observer bodies (server-removal RPCs etc.) into a
  // command channel that is already closed and an io context that is already
  // stopped — the queueing only ever produced the "command_channel full ...
  // falling back to async_send" warning flood at exit, with no way for any
  // of it to run. Mute the async observers for the teardown wipe; sync
  // observers still fire.
  set_async_observers_muted(true);
  clear();
  set_async_observers_muted(false);

#else // __EMSCRIPTEN__

  std::cout << "Starting" << std::endl;

  try {
    auto except_hander = [&](std::exception_ptr error) {
      if (error) {
        std::cout << "main error" << std::endl;
      }
    };

    std::unique_ptr<main_loop_callback> main_loop_cb(new main_loop_callback([&]() {
      asio::co_spawn(main_io_ctx, run_update_loop(20, 4), except_hander);
      auto pending_tasks = main_io_ctx.poll();
      if (pending_tasks == 0) {
        std::cout << "Restarting" << std::endl;
        main_io_ctx.restart();
      }
    }));

    emscripten_set_main_loop_arg(invoke_main_loop_callback, reinterpret_cast<void*>(main_loop_cb.get()), 0, true);
  } catch (std::exception const& e) {
    std::cout << "Exception: " << e.what() << std::endl;
  } catch (...) {
    std::cout << "Unknown Exception" << std::endl;
  }

#endif // !__EMSCRIPTEN__
}

auto ecs::run_update_loop(int timeout_ms, size_t concurrency) -> asio::awaitable<void> {

  auto executor = co_await asio::this_coro::executor;
  auto timer    = boost::asio::system_timer{executor};

  auto outstanding_systems = view<entt_ext::system>(entt::exclude<running<system_tag>, run_once_tag>);

  auto wait_for_systems_to_finish = [&]() -> asio::awaitable<void> {
    auto systems_running = view<running<system_tag>>();

    while (systems_running.begin() != systems_running.end()) {
      timer.expires_after(std::chrono::milliseconds(timeout_ms));
      co_await timer.async_wait(use_nothrow_awaitable);
      // spdlog::debug("waiting for systems to finish");
    }

    // Detached .each() coroutines are tracked by running<FuncT, each_tag>,
    // which is templated on an unnameable lambda and cannot be viewed here.
    // detached_each_in_flight_ is the non-templated equivalent: ++ at spawn
    // (main executor, in sys.run) and -- via a deferred command (main
    // executor, in process_command_channel) after the handler returns. The
    // co_await below yields the main thread so process_command_channel can
    // apply those decrements — do NOT gate command processing on this barrier.
    while (detached_each_in_flight_ > 0) {
      timer.expires_after(std::chrono::milliseconds(timeout_ms));
      co_await timer.async_wait(use_nothrow_awaitable);
      // spdlog::debug("waiting for detached each coroutines to finish");
    }
    co_return;
  };

  while (running_) {
    timer.expires_after(std::chrono::milliseconds(timeout_ms));

    for (auto [entt, sys] : outstanding_systems.each()) {

      auto const diff_time = std::chrono::high_resolution_clock::now() - sys.last_invoke;
      auto const elapsed   = (std::chrono::duration_cast<std::chrono::milliseconds>(diff_time).count() / 1000.0);
      try {
        if (elapsed >= sys.interval && co_await sys.run(sys, *this, elapsed)) {
          sys.last_invoke = std::chrono::high_resolution_clock::now();
        }

      } catch (std::exception const& e) {
        // spdlog::error("run_update_loop: {}", e.what());
        sys.last_invoke = std::chrono::high_resolution_clock::now();
      }
    }

    // Need to sync all systems before we can delete any entities
    auto entities_pending_delete = view<entt_ext::delete_later>();
    if (entities_pending_delete.begin() != entities_pending_delete.end()) {

      co_await wait_for_systems_to_finish();

      // spdlog::info("Deleting {} entities", entities_pending_delete.size());
      for (auto [delete_entity] : entities_pending_delete.each()) {
        destroy(delete_entity);
        // spdlog::info("Deleted {}", static_cast<int>(delete_entity));
      }
    }

    auto [ec] = co_await timer.async_wait(use_nothrow_awaitable);

    if (ec) {
      spdlog::warn("run_update_loop: {}", ec.message());
      co_return;
    }
  }

  // Stopping. This cleanup MUST sit after the loop, on every normal exit path —
  // not inside a mid-loop `if (!running_)` branch. A stop() that lands while the
  // loop is parked in async_wait above used to fall off the while-condition and
  // return without running this code: the io contexts were never stopped,
  // ecs::run() never returned, and the process hung on exit (reproduced
  // reliably by calling stop() from any thread that is not inside a system).
  co_await wait_for_systems_to_finish();

  save_state();

  asio::post(main_io_context(), [this]() {
    concurrent_io_context().stop();
  });
  asio::post(main_io_context(), [this]() {
    command_channel_.close();
  });
  asio::post(main_io_context(), [this]() {
    main_io_context().stop();
  });

  co_return;
}

void ecs::stop() {
  running_.store(false);
}

std::size_t ecs::poll() {
  if (!command_processor_started_) {
    command_processor_started_ = true;
    asio::co_spawn(main_io_context_, process_command_channel(), asio::detached);
  }

  // poll() leaves an io_context in the stopped state once it runs out of
  // ready work; without the restart a command deferred after the previous
  // poll would sit in the channel and never be dispatched.
  if (main_io_context_.stopped()) {
    main_io_context_.restart();
  }

  return main_io_context_.poll();
}

// ============= Deferred Operations Implementation =============

// Channel processor coroutine - runs on main executor
//
// Loops until the channel is CLOSED (channel_closed / operation_aborted below),
// NOT until running_ is false. The shutdown handshake depends on this: when
// stop() flips running_ to false, run_update_loop still has to drain the
// command channel inside wait_for_systems_to_finish() — that is how a detached
// .each() coroutine in flight at stop time delivers its
// detached_each_release_deferred() decrement (and its remove_deferred<running<>>
// cleanup). A `while (running_)` guard here would process at most one more
// command after running_ went false and then exit, stranding those decrements
// in the channel buffer forever: detached_each_in_flight_ never reaches 0,
// wait_for_systems_to_finish() spins, main_io_context never stops, and the
// process hangs on exit (reproduces reliably when a video is decoding at close,
// because only then is a detached decode coroutine in flight). run_update_loop
// closes the channel explicitly once the systems have quiesced, which is what
// terminates this loop.
asio::awaitable<void> ecs::process_command_channel() {
  for (;;) {
    // Use a separate scope to control cmd lifetime
    boost::system::error_code                            ec;
    std::move_only_function<asio::awaitable<void>(ecs&)> executor;

    {
      deferred_command cmd;
      std::tie(ec, cmd) = co_await command_channel_.async_receive(asio::as_tuple(asio::use_awaitable));

      if (!ec && cmd.executor) {
        // Move executor out before cmd goes out of scope
        executor = std::move(cmd.executor);
      }
    } // cmd is destroyed here with empty executor

    if (ec) {
      if (ec == asio::error::operation_aborted || ec == asio::experimental::error::channel_closed) {
        break; // Channel closed, exit gracefully
      }
      // Handle other errors
      continue;
    }

    // Execute command on main executor (cmd is already destroyed)
    if (executor) {
      try {
        co_await executor(*this);
      } catch (std::exception const& e) {
        // Log error if needed, but continue processing
        // spdlog::error("Error executing deferred command: {}", e.what());
      }
    }
  }
}

// Decrement the detached-each in-flight counter on the main executor. Routed
// through the command channel (drained by process_command_channel on the main
// thread) so it is serialized with detached_each_acquire(), which runs on the
// main thread inside sys.run(). Sent from the detached completion coroutine
// after the handler has returned.
auto ecs::detached_each_release_deferred() -> asio::awaitable<void> {
  deferred_command cmd{.operation      = deferred_command::op_type::custom,
                       .entity         = entt_ext::null,
                       .component_type = 0,
                       .executor       = [](ecs& ecs_ref) -> asio::awaitable<void> {
                         if (ecs_ref.detached_each_in_flight_ > 0)
                           --ecs_ref.detached_each_in_flight_;
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
  co_return;
}

// Legacy deferred operations (simplified - channels handle everything now)
ecs::entity_type ecs::create_deferred() {
  // Just create immediately - no context tracking needed
  return create();
}

void ecs::save_state() {
  if (auto const* settings_filename_ptr = ctx().template find<settings_filename>(); settings_filename_ptr) {
    std::ofstream                       ofs(settings_filename_ptr->filename, std::ios::binary);
    cereal::PortableBinaryOutputArchive ar(ofs);
    entt::snapshot{registry_}.get<entt_ext::entity>(ar).template get<state_persistance_header>(ar).template get<main_context_tag>(ar);
  }
}

void ecs::load_state(std::string const& filename) {
  using InputArchiveType = cereal::PortableBinaryInputArchive;

  if (!filename.empty()) {
    std::ifstream    ifs(filename, std::ios::binary);
    InputArchiveType ar(ifs);
    // entt::snapshot_loader{registry_}
    continuous_loader_.get<entt_ext::entity>(ar).template get<state_persistance_header>(ar).template get<main_context_tag>(ar);

    for (auto [entt] : view<main_context_tag>().each()) {
      anchor_entity_ = entt;
      break;
    }
  }

  if (anchor_entity_ == entt_ext::null) {
    anchor_entity_ = create();
    emplace<state_persistance_header>(anchor_entity_);
    emplace<main_context_tag>(anchor_entity_);
  }

  if (!filename.empty()) {
    ctx().template emplace<settings_filename>(settings_filename{filename});
  }
}

} // namespace entt_ext
