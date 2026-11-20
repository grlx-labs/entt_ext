// Regression tests for the .last_good settings backup: after every successful
// load/merge and save the live settings file is copied to `filename +
// ".last_good"`, and when a later boot finds the live file undecodable the
// backup is restored over it and the read retried before falling back to an
// empty registry. This is what keeps a corrupt aiterm_server_settings.cfg from
// forcing the user to re-enter every API endpoint by hand.
//
// Driven through ecs::poll() like test_component_observer.cpp — the
// save/merge coroutines post their work onto the main io_context, so pumping
// the executor to quiescence completes them.
#include <gtest/gtest.h>

#include <entt_ext/ecs.hpp>
#include <entt_ext/settings.hpp>

#include "test_components.hpp"

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

#include <unistd.h>

using namespace entt_ext;
namespace asio = boost::asio;

namespace {

// The settings collection under test: one component, base version 1, so the
// stored header version (1) dispatches to the single model.
using test_settings = settings_collection<1, persistent_data_model<Name>>;

// Co_spawn the awaited operation on the main io_context and pump the executor
// to quiescence, which is what completes the coroutine. The operation must be
// an awaitable (a coroutine) so its body's co_await is legal.
template <typename Awaitable>
void run_to_completion(ecs& e, Awaitable&& op) {
  asio::co_spawn(e.main_io_context(), std::forward<Awaitable>(op), asio::detached);
  for (int round = 0; round < 64; ++round) {
    if (e.poll() == 0) {
      return;
    }
  }
  ADD_FAILURE() << "run_to_completion: the main executor never went quiet after 64 rounds";
}

// Seed a registry with a single Name and save it to `path`, completing the
// save coroutine. Used to lay down a known-good file (+ backup) on disk.
asio::awaitable<void> seed_and_save(ecs& e, std::string const& path, std::string const& value) {
  e.emplace<Name>(e.create(), Name{value});
  co_await entt_ext::save<test_settings>(path, e);
}

void write_garbage(std::string const& path) {
  std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
  ofs.write("not-a-settings-file", 19);
}

int count_names(ecs& ecs, std::string& value) {
  int found = 0;
  for (auto ent : ecs.view<Name>()) {
    ++found;
    value = ecs.get<Name>(ent).value;
  }
  return found;
}

} // namespace

class settings_last_good_test : public ::testing::Test {
protected:
  void SetUp() override {
    dir_     = std::filesystem::temp_directory_path() / ("entt_ext_last_good_" + std::to_string(::getpid()));
    file_    = (dir_ / "settings.cfg").string();
    good_    = file_ + ".last_good";
    corrupt_ = file_ + ".corrupt";
    std::error_code ec;
    std::filesystem::create_directories(dir_, ec);
    std::filesystem::remove(file_, ec);
    std::filesystem::remove(good_, ec);
    std::filesystem::remove(corrupt_, ec);
  }

  void TearDown() override { std::filesystem::remove_all(dir_); }

  std::filesystem::path dir_;
  std::string file_, good_, corrupt_;
};

TEST_F(settings_last_good_test, save_writes_the_last_good_backup) {
  ecs ecs;
  run_to_completion(ecs, [&]() -> asio::awaitable<void> { co_await seed_and_save(ecs, file_, "hello"); });

  ASSERT_TRUE(std::filesystem::exists(file_));
  ASSERT_TRUE(std::filesystem::exists(good_));
  // The backup is a copy, not a hard link, so compare bytes rather than
  // inodes.
  std::ifstream a(file_, std::ios::binary);
  std::ifstream b(good_, std::ios::binary);
  EXPECT_TRUE(std::equal(
      std::istreambuf_iterator<char>(a), std::istreambuf_iterator<char>(),
      std::istreambuf_iterator<char>(b), std::istreambuf_iterator<char>()));
}

TEST_F(settings_last_good_test, merge_reloads_data_and_keeps_the_backup_current) {
  {
    ecs ecs;
    run_to_completion(ecs, [&]() -> asio::awaitable<void> { co_await seed_and_save(ecs, file_, "hello"); });
  }

  ecs ecs;
  bool merged = false;
  run_to_completion(ecs, [&]() -> asio::awaitable<void> { merged = co_await entt_ext::merge<test_settings>(file_, ecs); });

  ASSERT_TRUE(merged);
  std::string value;
  EXPECT_EQ(count_names(ecs, value), 1);
  EXPECT_EQ(value, "hello");
  // A successful merge promotes the file again, so the backup tracks it.
  EXPECT_TRUE(std::filesystem::exists(good_));
}

TEST_F(settings_last_good_test, corrupt_live_file_is_recovered_from_the_backup) {
  {
    ecs ecs;
    run_to_completion(ecs, [&]() -> asio::awaitable<void> { co_await seed_and_save(ecs, file_, "hello"); });
  }
  ASSERT_TRUE(std::filesystem::exists(good_));

  // Simulate a crash: the live file is truncated garbage, the backup is intact.
  write_garbage(file_);

  ecs ecs;
  bool merged = false;
  run_to_completion(ecs, [&]() -> asio::awaitable<void> { merged = co_await entt_ext::merge<test_settings>(file_, ecs); });

  // Recovery: the corrupt file is preserved as .corrupt, the backup is
  // restored over it and the merge succeeds with the original data.
  ASSERT_TRUE(merged);
  EXPECT_TRUE(std::filesystem::exists(corrupt_));
  std::string value;
  EXPECT_EQ(count_names(ecs, value), 1);
  EXPECT_EQ(value, "hello");
}

TEST_F(settings_last_good_test, corrupt_live_file_and_backup_start_fresh) {
  {
    ecs ecs;
    run_to_completion(ecs, [&]() -> asio::awaitable<void> { co_await seed_and_save(ecs, file_, "hello"); });
  }

  write_garbage(file_);
  write_garbage(good_);

  ecs ecs;
  bool merged = true;
  run_to_completion(ecs, [&]() -> asio::awaitable<void> { merged = co_await entt_ext::merge<test_settings>(file_, ecs); });

  EXPECT_FALSE(merged); // nothing recoverable — the caller starts from defaults
  EXPECT_TRUE(std::filesystem::exists(corrupt_)); // original preserved for forensics
}
