#pragma once

#include "core.hpp"
#include "ecs_fwd.hpp"
#include "hierarchy_wrapper.hpp"

#include "component_observer.hpp"
#include "continuous_loader_with_mapping.hpp"
#include "deferred_operations.hpp"
#include "index_map.hpp"
#include "index_set.hpp"
#include "return_type.hpp"
#include "type_name.hpp"

#include <entt/entity/registry.hpp>
#include <entt/entity/storage.hpp>
#include <entt/graph/adjacency_matrix.hpp>

#include <boost/asio/experimental/concurrent_channel.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <source_location>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_set>

#include <spdlog/spdlog.h>

namespace entt_ext {

// Command channel for async deferred operations
// Define as actual class not type alias to allow forward declaration
class command_channel
  : public asio::experimental::concurrent_channel<asio::io_context::executor_type, void(boost::system::error_code, deferred_command)> {
public:
  using base_type = asio::experimental::concurrent_channel<asio::io_context::executor_type, void(boost::system::error_code, deferred_command)>;

  using base_type::base_type; // Inherit constructors
};

struct state_persistance_header {
  std::uint32_t version = 0;

  template <typename ArchiveT>
  void serialize(ArchiveT& ar, std::uint32_t const class_version) {
    ar(version);
  }
};

template <typename Type>
struct parent final {
  entt_ext::entity entity;

  template <typename Archive>
  void serialize(Archive& archive, std::uint32_t const class_version) {
    archive(entity);
  }
};

// Type trait to detect if a type is a parent<T>.
template <typename>
struct is_parent : std::false_type {};

template <typename Type>
struct is_parent<parent<Type>> : std::true_type {
  using parent_type = Type;
};

template <typename T>
inline constexpr bool is_parent_v = is_parent<T>::value;

template <typename Type>
using children = index_set<entt_ext::entity, Type>;

// Type trait to detect if a type is a children<T> (index_set<entity, T>)
template <typename>
struct is_children : std::false_type {};

template <typename Type>
struct is_children<index_set<entt_ext::entity, Type>> : std::true_type {
  using child_type = Type;
};

template <typename T>
inline constexpr bool is_children_v = is_children<T>::value;

// Type trait to control cascade deletion behavior for hierarchy types.
// By default, destroying a parent entity cascades to its children.
// Hierarchy types can opt out by defining: static constexpr bool cascade_delete = false;
template <typename T, typename = void>
struct cascade_delete_trait : std::true_type {};

template <typename T>
struct cascade_delete_trait<T, std::void_t<decltype(T::cascade_delete)>> : std::bool_constant<T::cascade_delete> {};

template <typename T>
inline constexpr bool cascade_delete_v = cascade_delete_trait<T>::value;

// Marker type for system component declarations to inject children views
template <typename Type, typename... Others>
struct children_view {};

// Marker type for system component declarations: keeps T out of the view's
// required set but passes T* (via try_get, may be null) into the handler.
template <typename T>
struct optional_tag {};

// Marker type for system component declarations: T stays in the view's
// required set, but the handler receives a private copy of T taken on the
// scheduler thread at dispatch time instead of a reference into the pool.
// Required for any component a detached body reads: a pool reference dangles
// as soon as the main thread replaces or removes the component while the body
// runs on the concurrent executor.
template <typename T>
struct by_value {};

// Entity mapping helper functions for children (index_set<entity, Type>)
// These are free functions that work with the children type alias

// Map entity references from remote to local IDs (for receiving from server)
template <typename Type, typename LoaderT>
void map_entities(children<Type>& child_set, LoaderT const& loader) {
  // Create a new set with mapped entities
  children<Type> mapped_set;

  for (auto const& element : child_set) {
    auto mapped = loader.map(element);
    if (mapped != entt_ext::null) {
      mapped_set.insert(mapped);
    } else {
      spdlog::warn("[remap] children<{}> failed to map entity {} (returned null)", entt::type_id<Type>().name(), static_cast<int>(element));
    }
  }

  if (child_set.size() != mapped_set.size()) {
    spdlog::warn("[remap] children<{}> size changed: {} -> {} (some children lost)",
                 entt::type_id<Type>().name(),
                 child_set.size(),
                 mapped_set.size());
  }

  // Swap with the original
  child_set.swap(mapped_set);
}

// Map entity references from local to remote IDs (for sending to server)
template <typename Type, typename LoaderT>
void map_entities_to_remote(children<Type>& child_set, LoaderT const& loader) {
  // Create a new set with mapped entities
  children<Type> mapped_set;

  for (auto const& element : child_set) {
    auto mapped = loader.to_remote(element);
    if (mapped != entt_ext::null) {
      mapped_set.insert(mapped);
    }
  }

  // Swap with the original
  child_set.swap(mapped_set);
}

// Map entity references from remote to local IDs
template <typename Type, typename LoaderT>
void map_entities(parent<Type>& parent, LoaderT const& loader) {
  auto original = parent.entity;
  parent.entity = loader.map(parent.entity);
  if (parent.entity == entt_ext::null) {
    spdlog::warn("[remap] parent<{}> failed to map entity {} (returned null)", entt::type_id<Type>().name(), static_cast<int>(original));
  }
}

// Map entity references from local to remote IDs (for sending to server)
template <typename Type, typename LoaderT>
void map_entities_to_remote(parent<Type>& parent, LoaderT const& loader) {
  parent.entity = loader.to_remote(parent.entity);
}

template <typename EcsT, typename Type, typename... Types>
class children_range {
  EcsT&           ecs;
  children<Type>& ir;

public:
  children_range(EcsT& ecs, children<Type>& ir)
    : ecs(ecs)
    , ir(ir) {
  }

  struct iterator {
    EcsT&                             ecs;
    typename children<Type>::iterator it;
    typename children<Type>::iterator end;

    iterator(EcsT& ecs, typename children<Type>::iterator it, typename children<Type>::iterator end)
      : ecs(ecs)
      , it(it)
      , end(end) {
      // Skip entities that don't have all the required components
      skip_invalid();
    }

    void skip_invalid() {
      if constexpr (entt::component_traits<Type>::page_size > 0u) {
        while (it != end && (!ecs.valid(*it) || !ecs.template all_of<Type, Types...>(*it))) {
          ++it;
        }
      } else {
        while (it != end && (!ecs.valid(*it) || !ecs.template all_of<Types...>(*it))) {
          ++it;
        }
      }
    }

    iterator& operator++() {
      ++it;
      skip_invalid(); // Skip entities that don't have all the required components
      return *this;
    }

    bool operator!=(const iterator& other) const {
      return it != other.it;
    }

    template <typename... Components>
    auto make_component_refs() {
      return std::tuple_cat([this]() {
        if constexpr (entt::component_traits<Components>::page_size > 0u) {
          return std::forward_as_tuple(ecs.template get<Components>(*it));
        } else {
          return std::tuple<>{};
        }
      }()...);
    }

    auto operator*() {
      return std::tuple_cat(std::make_tuple(*it), make_component_refs<Type, Types...>());
    }
  };

  struct iterable_proxy {
    EcsT&           ecs;
    children<Type>& ir;

    iterator begin() {
      return iterator{ecs, ir.begin(), ir.end()};
    }

    iterator end() {
      return iterator{ecs, ir.end(), ir.end()};
    }
  };

  iterable_proxy each() {
    return iterable_proxy{ecs, ir};
  }
};

template <typename Type, typename EcsT>
struct module_wrapper : public Type {
  module_wrapper(EcsT& ecs)
    : Type(ecs)
    , entity(ecs.create()) {
  }
  entt_ext::entity entity;
};

enum class run_policy {
  automatic,
  sequential,
  detached,
  parallel,
  once
};

template <typename... TagT>
struct running {};

struct each_tag {};
struct system_tag {};
struct run_once_tag {};
struct loading_tag {};

template <auto Policy>
struct run_policy_t {
  static constexpr run_policy value = Policy;
  constexpr run_policy_t() {
  }
};

template <auto Policy>
inline constexpr run_policy_t<Policy> make_run_policy{};

using clock      = std::chrono::high_resolution_clock;
using time_point = std::chrono::time_point<clock>;

inline auto now() -> time_point {
  return clock::now();
}

struct stage {
  enum val : uint32_t {
    input       = 1000,
    update      = 2000,
    post_update = 3000,
    draw        = 4000,
    pre_render  = 5000,
    render      = 6000,
    post_render = 7000,
    cleanup     = 0xffffffff
  };
};

template <typename, typename>
struct system_builder;

class ecs {
public:
  using registry_type  = entt::basic_registry<entt_ext::entity, std::allocator<entt_ext::entity>>;
  using allocator_type = typename registry_type::allocator_type;
  using entity_type    = typename registry_type::entity_type;
  using size_type      = typename registry_type::size_type;
  using version_type   = typename registry_type::version_type;
  // using traits_type           = typename registry_type::traits_type;
  /// Type-erased general purpose container attached to the registry (entt registry context).
  using context_type          = typename registry_type::context;
  using self_type             = ecs;
  using alloc_traits          = std::allocator_traits<std::allocator<entt_ext::entity>>;
  using adjacency_matrix_type = entt::adjacency_matrix<entt::directed_tag>;

  /// Default command channel buffer size
  static constexpr std::size_t default_command_channel_size = 1000;

  ecs(std::string const& persistance_filename = "", std::size_t command_channel_size = default_command_channel_size);
  explicit ecs(const allocator_type& allocator,
               std::string const&    persistance_filename = "",
               std::size_t           command_channel_size = default_command_channel_size);
  ecs(ecs&& other) noexcept;
  ecs& operator=(ecs&& other) noexcept;

  [[nodiscard]] entity_type create();
  [[nodiscard]] entity_type create(const entity_type hint);

  template <typename It>
  void create(It first, It last) {
    return registry_.create(first, last);
  }

  version_type destroy(const entity_type entt);
  version_type destroy(const entity_type entt, const version_type version);

  template <typename Type>
  decltype(auto) component_observer();

  template <typename Type, typename... Args>
  decltype(auto) emplace(const entity_type entt, Args&&... args);

  template <typename Type, typename... Args>
  auto emplace_if_not_exists(const entity_type entt, Args&&... args)
      -> decltype(entt::component_traits<Type>::page_size > 0u, std::pair<Type&, bool>{}) {
    if (auto* component = try_get<Type>(entt); component) {
      return std::make_pair(std::ref(*component), false);
    }
    return std::make_pair(emplace<Type>(entt, std::forward<Args>(args)...), true);
  }

  template <typename Type, typename... Args>
  auto emplace_if_not_exists(const entity_type entt, Args&&... args) -> decltype(entt::component_traits<Type>::page_size == 0u, bool{}) {
    if (registry_.template storage<Type>().contains(entt)) {
      return false;
    }
    emplace<Type>(entt, std::forward<Args>(args)...);
    return true;
  }

  template <typename Type, typename It>
  void insert(It first, It last, const Type& value = {});

  template <typename Type,
            typename EIt,
            typename CIt,
            typename = std::enable_if_t<std::is_same_v<typename std::iterator_traits<CIt>::value_type, Type>>>
  void insert(EIt first, EIt last, CIt from);

  template <typename Type, typename... Args>
  decltype(auto) emplace_or_replace(const entity_type entt, Args&&... args);

  template <typename Type, typename... Func>
  decltype(auto) patch(const entity_type entt, Func&&... func) {
    return registry_.template patch<Type>(entt, std::forward<Func>(func)...);
  }

  template <typename Type, typename... Args>
  decltype(auto) replace(const entity_type entt, Args&&... args) {
    return registry_.template replace<Type>(entt, std::forward<Args>(args)...);
  }

  template <typename Type, typename... Other>
  size_type remove(const entity_type entt) {
    return registry_.template remove<Type, Other...>(entt);
  }

  template <typename Type, typename... Other, typename It>
  size_type remove(It first, It last) {
    return registry_.template remove<Type, Other...>(first, last);
  }

  template <typename Type, typename... Other>
  void erase(const entity_type entt) {
    registry_.template erase<Type, Other...>(entt);
  }

  template <typename Type, typename... Other, typename It>
  void erase(It first, It last) {
    registry_.template erase<Type, Other...>(first, last);
  }

  template <typename Func>
  void erase_if(const entity_type entt, Func func) {
    registry_.erase_if(entt, func);
  }

  template <typename... Type>
  void compact() {
    return registry_.template compact<Type...>();
  }

  template <typename... Type>
  [[nodiscard]] bool all_of(const entity_type entt) const {
    return registry_.template all_of<Type...>(entt);
  }

  template <typename... Type>
  [[nodiscard]] bool any_of(const entity_type entt) const {
    return registry_.template any_of<Type...>(entt);
  }

  template <typename... Type>
  [[nodiscard]] decltype(auto) get([[maybe_unused]] const entity_type entt) const {
    return registry_.template get<Type...>(entt);
  }

  /*! @copydoc get */
  template <typename... Type>
  [[nodiscard]] decltype(auto) get([[maybe_unused]] const entity_type entt) {
    return registry_.template get<Type...>(entt);
  }

  template <typename Type, typename... Args>
  [[nodiscard]] decltype(auto) get_or_emplace(const entity_type entt, Args&&... args);

  template <typename... Type>
  [[nodiscard]] auto try_get([[maybe_unused]] const entity_type entt) const {
    return registry_.template try_get<Type...>(entt);
  }

  template <typename... Type>
  [[nodiscard]] auto try_get([[maybe_unused]] const entity_type entt) {
    return registry_.template try_get<Type...>(entt);
  }

  template <typename... Type>
  void clear() {
    return registry_.template clear<Type...>();
  }

  [[nodiscard]] bool orphan(const entity_type entt) const {
    return registry_.orphan(entt);
  }

  template <typename Type, typename... Other, typename... Exclude>
  [[nodiscard]] auto view(entt::exclude_t<Exclude...> = entt::exclude_t{}) {
    return registry_.template view<Type, Other...>(entt::exclude_t<Exclude...>{});
  }

  template <typename Type, typename... Other, typename... Exclude>
  [[nodiscard]] auto view(entt::exclude_t<Exclude...> = entt::exclude_t{}) const {
    return registry_.template view<Type, Other...>(entt::exclude_t<Exclude...>{});
  }

  template <typename... Owned, typename... Get, typename... Exclude>
  auto group(entt::get_t<Get...> = entt::get_t{}, entt::exclude_t<Exclude...> = entt::exclude_t{}) {
    return registry_.template group<Owned...>(entt::get_t<Get...>{}, entt::exclude_t<Exclude...>{});
  }

  template <typename Type, typename... ArgsT>
  decltype(auto) get_or_emplace(ArgsT&&... args) {
    return ctx().template emplace<Type>(std::forward<ArgsT>(args)...);
  }

  template <typename Type>
  bool contains() const {
    return ctx().template contains<Type>();
  }

  template <typename Type>
  decltype(auto) get() const {
    return ctx().template get<Type>();
  }

  template <typename Type>
  decltype(auto) get() {
    return ctx().template get<Type>();
  }

  void delete_later(const entity_type entt);

  size_t index(const entity_type entt) const {
    return registry_.template storage<entity_type>()->index(entt);
  }

  entity_type at(size_t pos) const {
    return registry_.template storage<entity_type>()->data()[pos];
  }

  entt::registry& registry() {
    return registry_;
  }

  const entt::registry& registry() const {
    return registry_;
  }

  /// Direct access to the registry context: a type-erased, type-id-keyed container
  /// for local, non-component, non-networked singletons (config, handles, service
  /// refs, per-type observer memos). It is invisible to persistence and sync —
  /// entt::snapshot walks pools/views only — and like registry access it is not
  /// thread-safe: touch it only from the main thread.
  [[nodiscard]] context_type& ctx() noexcept {
    return registry_.ctx();
  }

  [[nodiscard]] const context_type& ctx() const noexcept {
    return registry_.ctx();
  }

  /// The persistence anchor entity. It exists only so the persistence layer has
  /// something to walk: main_context_tag and state_persistance_header live on it
  /// and form the on-disk state file layout. Local, non-component, non-networked
  /// singletons belong in ctx(), not here.
  [[nodiscard]] entt_ext::entity anchor_entity() const {
    return anchor_entity_;
  }

  bool is_loading() const {
    return ctx().template contains<loading_tag>();
  }

  template <typename Type, typename Compare, typename Sort = entt::std_sort, typename... Args>
  void sort(Compare compare, Sort algo = Sort{}, Args&&... args) {
    registry_.template sort<Type>(compare, algo, std::forward<Args>(args)...);
  }

  template <typename To, typename From>
  void sort() {
    registry_.template sort<To, From>();
  }

  template <typename Type, typename It>
  void sort_as(It first, It last) {
    auto& storage = registry_.template storage<Type>();
    storage.sort_as(first, last);
  }

  [[nodiscard]] bool valid(const entity_type entt) const {
    return registry_.valid(entt);
  }

  template <typename Type>
  void dispatch_on_construct([[maybe_unused]] registry_type& registry, entt_ext::entity entt) {
    using slot_type = std::unique_ptr<entt_ext::component_observer<Type, self_type>>;
    if (auto* slot = ctx().template find<slot_type>(); slot != nullptr && *slot != nullptr) {
      (*slot)->dispatch_on_construct(*this, entt);
    }
  }

  template <typename Type>
  void dispatch_on_destroy([[maybe_unused]] registry_type& registry, entt_ext::entity entt) {
    using slot_type = std::unique_ptr<entt_ext::component_observer<Type, self_type>>;
    if (auto* slot = ctx().template find<slot_type>(); slot != nullptr && *slot != nullptr) {
      (*slot)->dispatch_on_destroy(*this, entt);
    }
  }

  template <typename Type>
  void dispatch_on_update([[maybe_unused]] registry_type& registry, entt_ext::entity entt) {
    using slot_type = std::unique_ptr<entt_ext::component_observer<Type, self_type>>;
    if (auto* slot = ctx().template find<slot_type>(); slot != nullptr && *slot != nullptr) {
      (*slot)->dispatch_on_update(*this, entt);
    }
  }

  // Invariant: the child must have its identity components before the parent's
  // children<> set is patched. The children<> patch fires an on_update signal that
  // immediately notifies sync clients; if the child has no components yet, clients
  // create placeholder entities that pollute continuous_loader_'s remloc_ map and
  // corrupt subsequent snapshot reloads (nuclear wipe in get<T>() strips components
  // from ALL mapped entities).
  template <typename ParentType, typename ChildType, typename... ArgsT>
  decltype(auto) emplace_child(entt_ext::entity prnt, entt_ext::entity chld, ArgsT&&... args) {
    emplace<parent<ParentType>>(chld, prnt);
    decltype(auto) result = emplace<ChildType>(chld, std::forward<ArgsT>(args)...);
    register_child_relationship<ParentType, ChildType>(prnt, chld);
    return result;
  }

  template <typename ParentType, typename ChildType, typename... ArgsT>
  decltype(auto) emplace_or_replace_child(entt_ext::entity prnt, entt_ext::entity chld, ArgsT&&... args) {
    emplace_or_replace<parent<ParentType>>(chld, prnt);
    decltype(auto) result = emplace_or_replace<ChildType>(chld, std::forward<ArgsT>(args)...);
    register_child_relationship<ParentType, ChildType>(prnt, chld);
    return result;
  }

  template <typename ParentType, typename ChildType, typename... ArgsT>
  decltype(auto) emplace_child(entt_ext::entity prnt, ArgsT&&... args) {
    return emplace_child<ParentType, ChildType>(prnt, create(), std::forward<ArgsT>(args)...);
  }

  template <typename ParentType, typename ChildType>
  void assign_child(entt_ext::entity prnt, entt_ext::entity chld) {
    register_child_relationship<ParentType, ChildType>(prnt, chld);

    if (auto parent_ptr = try_get<parent<ParentType>>(chld); parent_ptr) {
      if (parent_ptr->entity == prnt) {
        return;
      }
      if (auto prev_relationship = try_get<children<ChildType>>(parent_ptr->entity); prev_relationship && prev_relationship->contains(chld)) {
        prev_relationship->erase(chld);
      }
      parent_ptr->entity = prnt;
    } else {
      emplace<parent<ParentType>>(chld, prnt);
    }
  }

  template <typename ParentType, typename ChildType>
  void destroy_child(entt_ext::entity prnt, entt_ext::entity chld) {
    // Destroy the child entity
    // The parent<ParentType> component observer will automatically remove it from parent's children set
    destroy(chld);
  }

  template <typename Type, typename... Others, typename FuncT>
  void each_child(entt_ext::entity prnt, children<Type>& chldrn, FuncT&& func) {
    auto v = view<Type, Others...>();

    for (auto entity : chldrn) {
      if (v.contains(entity)) {
        std::apply(func, std::tuple_cat(std::tie(*this, prnt, entity), v.get(entity)));
      }
    }
  }

  template <typename Type, typename... Others, typename FuncT>
  void each_child(entt_ext::entity prnt, FuncT&& func) {
    if (auto children_ptr = try_get<children<Type>>(prnt); children_ptr) {
      each_child<Type, Others...>(prnt, *children_ptr, std::move(func));
    }
  }

  template <typename Type, typename... Others>
  children_range<self_type, Type, Others...> children_view(entt_ext::entity prnt) {
    return children_range<self_type, Type, Others...>(*this, get_or_emplace<children<Type>>(prnt));
  }

  // template <typename... Type, typename ViewT, typename FuncT>
  // inline void each_child(ViewT& view, entt_ext::entity parent, FuncT&& func) {
  //   each_child(view.template get<children<Type...>>(parent), std::move(func));
  // }

  template <typename FuncT>
  auto post(FuncT&& func) -> void {
    if constexpr (std::is_invocable_v<FuncT, self_type&>) {
      asio::post(main_io_context(), [f = std::move(func), this]() {
        f(*this);
      });
    } else {
      asio::post(main_io_context(), std::forward<FuncT>(func));
    }
  }

  template <typename FuncT>
  auto post_and_await(FuncT&& func) -> asio::awaitable<void> {
    // Wrap function in shared_ptr to survive any copies during async operations
    auto func_ptr = std::make_shared<std::decay_t<FuncT>>(std::forward<FuncT>(func));

    co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
        [this, func_ptr](auto handler) mutable {
          asio::post(main_io_context(), [this, func_ptr, handler = std::move(handler)]() mutable {
            (*func_ptr)(*this);
            std::move(handler)();
          });
        },
        asio::use_awaitable);
    co_return;
  }

  // Defers a synchronous function to be executed on the ECS command queue.
  //
  // Ordering contract: two sequential defer/defer_awaitable calls land in the
  // command_channel_ in call order. Several places depend on this:
  //   - sync_client_impl.hpp's apply_component_update double-defer (marker
  //     removal must run after the writeable on_update observer's queued body
  //     so the echo-prevention try_get<component_update_request<T>> sees the
  //     marker).
  //   - apply_sync_response's "loading_snapshot_ = false" clear must land
  //     behind every observer body queued while loading_snapshot_ was true.
  //
  // We achieve this by calling concurrent_channel::try_send synchronously on
  // the caller's thread (channel is thread-safe). The older co_spawn+async_send
  // approach raced multiple detached senders across concurrent_io_context's
  // worker threads — the order they reached async_send was scheduler-defined
  // and broke both invariants above. If the channel is full (default 1000
  // slots), we fall back to co_spawn+async_send; that path no longer preserves
  // strict order, so a warning is logged. Bump command_channel_size if seen.
  inline void defer(std::move_only_function<void(ecs&)> func, std::source_location loc = std::source_location::current()) {
    deferred_command cmd{.operation      = deferred_command::op_type::custom,
                         .entity         = entt_ext::null,
                         .component_type = 0,
                         .executor       = [func = std::move(func)](ecs& ecs_ref) mutable -> asio::awaitable<void> {
                           func(ecs_ref);
                           co_return;
                         }};

    // try_send returns false WITHOUT consuming the payload when the channel
    // is full or closed (see boost/asio/experimental/detail/impl/channel_service.hpp,
    // try_send: the `block` and `closed` cases `return false` before the
    // payload-forwarding constructor runs). So `cmd` is still intact below.
    if (command_channel_.try_send(boost::system::error_code{}, std::move(cmd))) {
      return;
    }

    // Tag the overflow warning with the caller's file:line so a saturation
    // burst points at the producer call site. Without this we can only see
    // "the channel is full" with no hint of which defer site is filling it.
    spdlog::warn("ecs::defer: command_channel full from {}:{} ({}), falling back to async_send (ordering not preserved on this path)",
                 loc.file_name(),
                 loc.line(),
                 loc.function_name());
    asio::co_spawn(
        concurrent_io_context(),
        [this, cmd = std::move(cmd)]() mutable -> asio::awaitable<void> {
          co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
          co_return;
        },
        asio::detached);
  }

  // Defers an async function to be executed on the ECS command queue.
  // See defer() above for the ordering contract and try_send rationale.
  inline void defer_awaitable(std::move_only_function<asio::awaitable<void>(ecs&)> func, std::source_location loc = std::source_location::current()) {
    deferred_command cmd{.operation = deferred_command::op_type::custom, .entity = entt_ext::null, .component_type = 0, .executor = std::move(func)};

    if (command_channel_.try_send(boost::system::error_code{}, std::move(cmd))) {
      return;
    }

    spdlog::warn("ecs::defer_awaitable: command_channel full from {}:{} ({}), falling back to async_send (ordering not preserved on this path)",
                 loc.file_name(),
                 loc.line(),
                 loc.function_name());
    asio::co_spawn(
        concurrent_io_context(),
        [this, cmd = std::move(cmd)]() mutable -> asio::awaitable<void> {
          co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
          co_return;
        },
        asio::detached);
  }

  // Detached .each() coroutine in-flight tracking.
  //
  // running<FuncT, each_tag> brackets the true lifetime of a detached each
  // coroutine, but FuncT is an unnameable lambda so wait_for_systems_to_finish()
  // cannot view it generically. This counter is the non-templated equivalent:
  // acquire() runs on the main executor inside sys.run() at spawn; release is
  // routed through the command channel so the decrement also lands on the main
  // executor (via process_command_channel) after the handler returns. Both ends
  // are therefore serialized on the single main thread — no atomic needed.
  void detached_each_acquire() noexcept {
    ++detached_each_in_flight_;
  }
  [[nodiscard]] std::size_t detached_each_in_flight() const noexcept {
    return detached_each_in_flight_;
  }
  auto detached_each_release_deferred() -> asio::awaitable<void>;

  void run(int timeout_ms = 16, size_t concurrency = std::thread::hardware_concurrency());

  // Non-blocking counterpart to run(), for hosts that own their own main loop
  // (unit tests, embedders). Spawns process_command_channel() on first call —
  // the same single processor run() relies on — then executes whatever is
  // already ready on the main executor and returns the handler count, so
  // `while (ecs.poll() != 0) {}` drains the command channel to quiescence.
  //
  // It deliberately does NOT drive run_update_loop(): systems do not tick, no
  // signal handlers are installed and clear() is not called on exit. This
  // exercises the deferred command path (defer / defer_awaitable / async
  // observer bodies) in isolation. Do not mix with run() on the same instance.
  std::size_t poll();

  void stop();
  auto main_io_context() -> asio::io_context&;
  auto main_io_context() const -> const asio::io_context&;
  auto concurrent_io_context() -> asio::io_context&;

  // ============= Deferred Operations API ============

  // Deferred structural operations
  [[nodiscard]] entity_type create_deferred();
  auto                      destroy_deferred(const entity_type entt) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_or_replace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_if_not_exists_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto replace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Other>
  auto remove_deferred(const entity_type entt) -> asio::awaitable<void>;

  template <typename Type, typename... Func>
  auto patch_deferred(const entity_type entt, Func&&... func) -> asio::awaitable<void>;

  // ============= Async Operations API (awaits completion on main thread) ============

  auto destroy_on_main(const entity_type entt) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_or_replace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto emplace_if_not_exists_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Args>
  auto replace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void>;

  template <typename Type, typename... Other>
  auto remove_on_main(const entity_type entt) -> asio::awaitable<void>;

  template <typename Type, typename... Func>
  auto patch_on_main(const entity_type entt, Func&&... func) -> asio::awaitable<void>;

  // Create an entity on the main thread and resume the caller with it. Use
  // from a concurrent coroutine instead of create_deferred when you need the
  // new entity id back.
  auto create_on_main() -> asio::awaitable<entity_type>;

  // Run an arbitrary callable on the main thread — the only place registry
  // access (view iteration, get, create, emplace, …) is safe — and resume the
  // caller with its return value. The callable receives `ecs&` and runs to
  // completion while the awaiting coroutine is suspended, so it may safely
  // capture the caller's locals by reference. Return by VALUE (never a
  // reference/pointer into the registry — that would dangle once the caller
  // resumes off-thread). This is the primitive that lets concurrent coroutines
  // (RPC handlers, transfer workers) touch the registry without racing it.
  template <typename Func>
  auto invoke_on_main(Func&& func) -> asio::awaitable<std::invoke_result_t<Func, ecs&>>;

  template <typename... ComponentsT, typename... ExcludeT>
  auto system(entt::exclude_t<ExcludeT...>) -> system_builder<entt::get_t<ComponentsT...>, entt::exclude_t<ExcludeT...>>;

  template <typename... ComponentsT>
  auto system() -> system_builder<entt::get_t<ComponentsT...>, entt::exclude_t<>>;

  template <typename ArchiveT, typename... ComponentsT>
  asio::awaitable<void> load_snapshot(ArchiveT& ar);

  template <typename ArchiveT, typename... ComponentsT>
  asio::awaitable<void> save_snapshot(ArchiveT& ar) const;

  template <typename ArchiveT, typename... ComponentsT>
  asio::awaitable<bool> merge_snapshot(ArchiveT& ar);

public:
  // Channel processor coroutine (public so systems can spawn their own processors)
  asio::awaitable<void> process_command_channel();

  // Async observer mute switch. When true, component_observer::dispatch_on_*
  // skips queueing async (defer_awaitable-based) observer bodies. Sync observers
  // still fire normally. Intended for bulk-load paths (e.g. sync_client's
  // snapshot ingest) where every emplace would otherwise queue an observer
  // body that immediately bails on a loading_snapshot_ check — pure channel
  // pressure with no useful effect. Caller is responsible for clearing the
  // flag when the bulk path completes. Not thread-safe: set/clear only from
  // the same executor (typically the command channel processor thread).
  void set_async_observers_muted(bool muted) noexcept {
    async_observers_muted_ = muted;
  }
  bool async_observers_muted() const noexcept {
    return async_observers_muted_;
  }

private:
  // Helper to register cleanup and add child to parent's children set
  template <typename ParentType, typename ChildType>
  void register_child_relationship(entt_ext::entity prnt, entt_ext::entity chld) {
    // Register automatic cleanup when parent is destroyed (marks children for deletion)
    register_children_cleanup_handler<children<ChildType>>();

    if (!any_of<children<ChildType>>(prnt)) {
      emplace<children<ChildType>>(prnt, children<ChildType>{chld});
    } else {
      patch<children<ChildType>>(prnt, [chld](auto& children_set) {
        children_set.insert(chld);
      });
    }

    // Register automatic removal from parent's children set when child is destroyed
    // Use a combined type hash for parent<ParentType> + children<ChildType> relationship
    auto parent_cleanup_hash = entt::type_hash<parent<ParentType>>::value() ^ entt::type_hash<children<ChildType>>::value();
    if (!is_cleanup_registered(parent_cleanup_hash)) {
      mark_cleanup_registered(parent_cleanup_hash);

      component_observer<parent<ParentType>>().on_destroy([](ecs& ecs_ref, entity_type child_entity, parent<ParentType>& parent_comp) {
        // Remove child from parent's children set when child is destroyed
        if (ecs_ref.valid(parent_comp.entity)) {
          if (auto children_ptr = ecs_ref.template try_get<children<ChildType>>(parent_comp.entity);
              children_ptr && children_ptr->contains(child_entity)) {
            children_ptr->erase(child_entity);
          }
        }
      });
    }
  }

  // Helper to remap entity references in components after loading from snapshot
  template <typename ComponentT>
  void remap_component_entities() {
    auto view = registry_.view<ComponentT>();
    for (auto entity : view) {
      auto& component = view.template get<ComponentT>(entity);

      // Try member function first
      if constexpr (requires { component.map_entities(continuous_loader_); }) {
        component.map_entities(continuous_loader_);
      }
      // Try free function (for children types)
      else if constexpr (requires { map_entities(component, continuous_loader_); }) {
        map_entities(component, continuous_loader_);
      }
    }
  }

  struct main_context_tag {};
  struct concurrent_context_tag {};
  struct settings_filename {
    std::string filename;
  };

  void load_state(std::string const& filename);

  void save_state();

  static constexpr auto use_nothrow_awaitable = asio::as_tuple(asio::use_awaitable);

  auto run_update_loop(int timeout_ms, size_t concurrency) -> asio::awaitable<void>;

  // Helper to check if cleanup handler is already registered for a component type
  bool is_cleanup_registered(entt::id_type type_hash) const {
    return registered_cleanup_handlers_.contains(type_hash);
  }

  // Helper to mark a cleanup handler as registered for a component type
  void mark_cleanup_registered(entt::id_type type_hash) {
    registered_cleanup_handlers_.insert(type_hash);
  }

  // Helper to register children cleanup handler (extracted from duplicated code)
  template <typename ChildrenType>
  void register_children_cleanup_handler();

private:
  // Declaration order is load-bearing: members are destroyed in REVERSE
  // declaration order. Modules live in the registry context, and they hold
  // asio objects (strands, timers, sockets) whose internal state was
  // allocated from the io_contexts' execution_context allocators — so the
  // registry (and everything it owns) MUST be destroyed while both io
  // contexts are still alive. Declaring the contexts last used to destroy
  // them first, and every shutdown then freed a strand through a dead
  // allocator (SIGSEGV in strand::~strand -> allocator::deallocate).
  asio::io_context main_io_context_       = asio::io_context{};
  asio::io_context concurrent_io_context_ = asio::io_context{};
  // Atomic so stop() is safe from any thread; run_update_loop polls it once per tick.
  std::atomic<bool> running_                 = true;
  std::size_t       detached_each_in_flight_ = 0;
  std::size_t       command_channel_size_;
  // Constructed from main_io_context(), so it must follow it (and
  // command_channel_size_, which its constructor reads).
  command_channel command_channel_;
  // process_command_channel() must be spawned exactly once per instance.
  // run() and poll() are both entry points, so the guard lives here rather
  // than at either call site.
  bool                              command_processor_started_ = false;
  std::unordered_set<entt::id_type> registered_cleanup_handlers_;
  // Set to true during bulk-load paths to suppress async observer queueing.
  // See set_async_observers_muted() for rationale. Single-thread access only.
  bool async_observers_muted_ = false;
  // Registry LAST so it is destroyed FIRST — before the io contexts it (via
  // its modules' asio objects) depends on.
  registry_type                                 registry_;
  entt_ext::entity                              anchor_entity_ = entt_ext::null;
  continuous_loader_with_mapping<registry_type> continuous_loader_;
};

template <typename T, typename... ArgsT>
auto get_or_emplace(entt_ext::ecs& ecs, ArgsT&&... args) -> T& {
  return ecs.get_or_emplace<T>(std::forward<ArgsT>(args)...);
}

template <typename T>
auto get(entt_ext::ecs& ecs) -> T& {
  return ecs.get<T>();
}

template <typename T>
decltype(auto) import(entt_ext::ecs& ecs) {
  using wrapper_type = module_wrapper<T, decltype(ecs)>;
  using slot_type    = std::unique_ptr<wrapper_type>;

  // Two-phase construction: build the wrapper — and therefore run T's
  // constructor — OUTSIDE the context first, then move the unique_ptr into
  // the slot. A module constructor that touches ctx() (sync_state memos,
  // observer registrations, service refs) reallocates the context container;
  // doing that inside ctx().emplace() while the outer node is still under
  // construction corrupts the map. The unique_ptr slot also keeps the wrapper's
  // address stable across later context insertions.
  if (auto* slot = ecs.ctx().template find<slot_type>(); slot != nullptr && *slot != nullptr) {
    return **slot;
  }
  auto  value = std::make_unique<wrapper_type>(ecs);
  auto& slot  = ecs.ctx().template emplace<slot_type>(std::move(value));
  return *slot;
}

template <typename T>
decltype(auto) module(entt_ext::ecs& ecs) {
  using slot_type = std::unique_ptr<module_wrapper<T, decltype(ecs)>>;
  return *ecs.ctx().template get<slot_type>();
}

// Include system.hpp to get system_builder definition
#include "system.hpp"

// Now implement the ecs::system methods inline after system_builder is defined
template <typename... ComponentsT, typename... ExcludeT>
inline auto ecs::system(entt::exclude_t<ExcludeT...>) -> system_builder<entt::get_t<ComponentsT...>, entt::exclude_t<ExcludeT...>> {
  return system_builder<entt::get_t<ComponentsT...>, entt::exclude_t<ExcludeT...>>(*this, main_io_context(), concurrent_io_context());
}

template <typename... ComponentsT>
inline auto ecs::system() -> system_builder<entt::get_t<ComponentsT...>, entt::exclude_t<>> {
  return system<ComponentsT...>(entt::exclude_t<>{});
}

// Helper to register children cleanup handler - extracted from duplicated code
// This registers a destroy handler that marks all children for deletion when the parent is destroyed.
// Hierarchy types can opt out of cascade deletion by defining: static constexpr bool cascade_delete = false;
template <typename ChildrenType>
inline void ecs::register_children_cleanup_handler() {
  // Skip cascade delete registration if the hierarchy type opts out
  if constexpr (is_children_v<ChildrenType>) {
    using hierarchy_type = typename is_children<ChildrenType>::child_type;
    if constexpr (!cascade_delete_v<hierarchy_type>) {
      return;
    }
  }

  auto type_hash = entt::type_hash<ChildrenType>::value();
  if (is_cleanup_registered(type_hash)) {
    return; // Already registered for this instance
  }
  mark_cleanup_registered(type_hash);

  component_observer<ChildrenType>().on_destroy([](ecs& ecs_ref, entity_type parent_entity, ChildrenType& children_set) {
    // Mark all children for deletion when parent is destroyed
    for (auto child_entity : children_set) {
      if (ecs_ref.valid(child_entity)) {
        ecs_ref.emplace_if_not_exists<entt_ext::delete_later>(child_entity);
      }
    }
  });
}

// Now implement the ecs::component method after the class definition
template <typename Type>
inline decltype(auto) ecs::component_observer() {

  using component_observer_type = entt_ext::component_observer<Type, self_type>;
  using observer_slot_type      = std::unique_ptr<component_observer_type>;

  // The memo lives in the registry context, one slot per Type. The observer is
  // held behind a unique_ptr so its address stays stable when the context
  // container reallocates (e.g. a dispatch body lazily registers another type),
  // and observers hold no pool reference they would dangle from.
  if (auto* slot = ctx().template find<observer_slot_type>(); slot != nullptr && *slot != nullptr) {
    return **slot;
  }

  registry_.template on_construct<Type>().template connect<&ecs::dispatch_on_construct<Type>>(*this);
  registry_.template on_destroy<Type>().template connect<&ecs::dispatch_on_destroy<Type>>(*this);
  registry_.template on_update<Type>().template connect<&ecs::dispatch_on_update<Type>>(*this);

  auto& slot = ctx().template emplace<observer_slot_type>(std::make_unique<component_observer_type>(*this, anchor_entity_));
  return *slot;
}

template <typename Type, typename... Args>
inline decltype(auto) ecs::emplace(const entity_type entt, Args&&... args) {
  component_observer<Type>();

  // If this is a children<> component, register automatic cleanup on destroy
  if constexpr (is_children_v<Type>) {
    register_children_cleanup_handler<Type>();
  }

  return registry_.template emplace<Type>(entt, std::forward<Args>(args)...);
}

template <typename Type, typename It>
inline void ecs::insert(It first, It last, const Type& value) {
  component_observer<Type>();

  // If this is a children<> component, register automatic cleanup on destroy
  if constexpr (is_children_v<Type>) {
    register_children_cleanup_handler<Type>();
  }

  return registry_.template insert<Type>(std::move(first), std::move(last), value);
}

template <typename Type, typename EIt, typename CIt, typename>
inline void ecs::insert(EIt first, EIt last, CIt from) {
  component_observer<Type>();

  // If this is a children<> component, register automatic cleanup on destroy
  if constexpr (is_children_v<Type>) {
    register_children_cleanup_handler<Type>();
  }

  registry_.template insert<Type>(first, last, from);
}

template <typename Type, typename... Args>
inline decltype(auto) ecs::emplace_or_replace(const entity_type entt, Args&&... args) {
  component_observer<Type>();

  // If this is a children<> component, register automatic cleanup on destroy
  if constexpr (is_children_v<Type>) {
    register_children_cleanup_handler<Type>();
  }

  return registry_.template emplace_or_replace<Type>(entt, std::forward<Args>(args)...);
}

template <typename Type, typename... Args>
inline decltype(auto) ecs::get_or_emplace(const entity_type entt, Args&&... args) {
  component_observer<Type>();
  return registry_.template get_or_emplace<Type>(entt, std::forward<Args>(args)...);
}
inline void ecs::delete_later(const entity_type entt) {
  return emplace<entt_ext::delete_later>(entt);
}

// ============= Deferred Operations Template Implementations =============

template <typename Type, typename... Args>
inline auto ecs::emplace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  deferred_command cmd{.operation      = deferred_command::op_type::emplace,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt, args_tuple = std::move(args_tuple)](ecs& ecs_ref) mutable -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt)) {
                           std::apply(
                               [&](auto&&... args) {
                                 ecs_ref.template emplace<Type>(entt, std::forward<decltype(args)>(args)...);
                               },
                               std::move(args_tuple));
                         }
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);

  co_return;
}

template <typename Type, typename... Args>
inline auto ecs::emplace_or_replace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  // Always defer - this is the explicit _deferred API
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  deferred_command cmd{.operation      = deferred_command::op_type::emplace,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt, args_tuple = std::move(args_tuple)](ecs& ecs_ref) mutable -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt)) {
                           std::apply(
                               [&](auto&&... args) {
                                 ecs_ref.template emplace_or_replace<Type>(entt, std::forward<decltype(args)>(args)...);
                               },
                               std::move(args_tuple));
                         }
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
  co_return;
}

template <typename Type, typename... Args>
inline auto ecs::emplace_if_not_exists_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  deferred_command cmd{.operation      = deferred_command::op_type::emplace_if_not_exists,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt, args_tuple = std::move(args_tuple)](ecs& ecs_ref) mutable -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt)) {
                           std::apply(
                               [&](auto&&... args) {
                                 ecs_ref.template emplace_if_not_exists<Type>(entt, std::forward<decltype(args)>(args)...);
                               },
                               std::move(args_tuple));
                         }
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
  co_return;
}

template <typename Type, typename... Args>
inline auto ecs::replace_deferred(const entity_type entt, Args&&... args) -> asio::awaitable<void> {

  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  deferred_command cmd{.operation      = deferred_command::op_type::emplace_or_replace,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt, args_tuple = std::move(args_tuple)](ecs& ecs_ref) mutable -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt) && ecs_ref.template all_of<Type>(entt)) {
                           std::apply(
                               [&](auto&&... args) {
                                 ecs_ref.template replace<Type>(entt, std::forward<decltype(args)>(args)...);
                               },
                               std::move(args_tuple));
                         }
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);

  co_return;
}

template <typename Type, typename... Other>
inline auto ecs::remove_deferred(const entity_type entt) -> asio::awaitable<void> {
  deferred_command cmd{.operation      = deferred_command::op_type::remove,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt](ecs& ecs_ref) -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt) && ecs_ref.template all_of<Type>(entt))
                           ecs_ref.template remove<Type, Other...>(entt);
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);

  co_return;
}

template <typename Type, typename... Func>
inline auto ecs::patch_deferred(const entity_type entt, Func&&... func) -> asio::awaitable<void> {

  auto funcs_tuple = std::make_tuple(std::forward<Func>(func)...);

  deferred_command cmd{.operation      = deferred_command::op_type::patch,
                       .entity         = entt,
                       .component_type = entt::type_hash<Type>::value(),
                       .executor       = [entt, funcs_tuple = std::move(funcs_tuple)](ecs& ecs_ref) -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt) && ecs_ref.template all_of<Type>(entt)) {
                           std::apply(
                               [&](auto&&... funcs) {
                                 ecs_ref.template patch<Type>(entt, std::forward<decltype(funcs)>(funcs)...);
                               },
                               std::move(funcs_tuple));
                         }
                         co_return;
                       }};

  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);

  co_return;
}

inline auto ecs::destroy_deferred(const entity_type entt) -> asio::awaitable<void> {
  deferred_command cmd{.operation = deferred_command::op_type::destroy, .entity = entt, .executor = [entt](ecs& ecs_ref) -> asio::awaitable<void> {
                         if (ecs_ref.valid(entt))
                           ecs_ref.destroy(entt);
                         co_return;
                       }};
  co_await command_channel_.async_send(boost::system::error_code{}, std::move(cmd), asio::use_awaitable);
  co_return;
}

// ============= Async Operations Template Implementations =============
// Unlike _deferred (fire-and-forget via command channel), _async posts directly
// to main_io_context and resumes the caller only after execution completes.

inline auto ecs::destroy_on_main(const entity_type entt) -> asio::awaitable<void> {
  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, handler = std::move(handler)]() mutable {
          if (valid(entt))
            destroy(entt);
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Args>
inline auto ecs::emplace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt, args_tuple = std::move(args_tuple)](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, args_tuple = std::move(args_tuple), handler = std::move(handler)]() mutable {
          if (valid(entt)) {
            std::apply(
                [&](auto&&... args) {
                  emplace<Type>(entt, std::forward<decltype(args)>(args)...);
                },
                std::move(args_tuple));
          }
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Args>
inline auto ecs::emplace_or_replace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt, args_tuple = std::move(args_tuple)](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, args_tuple = std::move(args_tuple), handler = std::move(handler)]() mutable {
          if (valid(entt)) {
            std::apply(
                [&](auto&&... args) {
                  emplace_or_replace<Type>(entt, std::forward<decltype(args)>(args)...);
                },
                std::move(args_tuple));
          }
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Args>
inline auto ecs::emplace_if_not_exists_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt, args_tuple = std::move(args_tuple)](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, args_tuple = std::move(args_tuple), handler = std::move(handler)]() mutable {
          if (valid(entt)) {
            std::apply(
                [&](auto&&... args) {
                  emplace_if_not_exists<Type>(entt, std::forward<decltype(args)>(args)...);
                },
                std::move(args_tuple));
          }
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Args>
inline auto ecs::replace_on_main(const entity_type entt, Args&&... args) -> asio::awaitable<void> {
  auto args_tuple = std::make_tuple(std::forward<Args>(args)...);

  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt, args_tuple = std::move(args_tuple)](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, args_tuple = std::move(args_tuple), handler = std::move(handler)]() mutable {
          if (valid(entt) && all_of<Type>(entt)) {
            std::apply(
                [&](auto&&... args) {
                  replace<Type>(entt, std::forward<decltype(args)>(args)...);
                },
                std::move(args_tuple));
          }
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Other>
inline auto ecs::remove_on_main(const entity_type entt) -> asio::awaitable<void> {
  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, handler = std::move(handler)]() mutable {
          if (valid(entt) && all_of<Type>(entt))
            remove<Type, Other...>(entt);
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

template <typename Type, typename... Func>
inline auto ecs::patch_on_main(const entity_type entt, Func&&... func) -> asio::awaitable<void> {
  auto funcs_tuple = std::make_tuple(std::forward<Func>(func)...);

  co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
      [this, entt, funcs_tuple = std::move(funcs_tuple)](auto handler) mutable {
        asio::post(main_io_context(), [this, entt, funcs_tuple = std::move(funcs_tuple), handler = std::move(handler)]() mutable {
          if (valid(entt) && all_of<Type>(entt)) {
            std::apply(
                [&](auto&&... funcs) {
                  patch<Type>(entt, std::forward<decltype(funcs)>(funcs)...);
                },
                std::move(funcs_tuple));
          }
          std::move(handler)();
        });
      },
      asio::use_awaitable);
}

inline auto ecs::create_on_main() -> asio::awaitable<entity_type> {
  co_return co_await asio::async_initiate<decltype(asio::use_awaitable), void(entity_type)>(
      [this](auto handler) mutable {
        asio::post(main_io_context(), [this, handler = std::move(handler)]() mutable {
          std::move(handler)(create());
        });
      },
      asio::use_awaitable);
}

template <typename Func>
inline auto ecs::invoke_on_main(Func&& func) -> asio::awaitable<std::invoke_result_t<Func, ecs&>> {
  using result_t = std::invoke_result_t<Func, ecs&>;
  if constexpr (std::is_void_v<result_t>) {
    co_await asio::async_initiate<decltype(asio::use_awaitable), void()>(
        [this, func = std::forward<Func>(func)](auto handler) mutable {
          asio::post(main_io_context(), [this, func = std::move(func), handler = std::move(handler)]() mutable {
            func(*this);
            std::move(handler)();
          });
        },
        asio::use_awaitable);
    co_return;
  } else {
    co_return co_await asio::async_initiate<decltype(asio::use_awaitable), void(result_t)>(
        [this, func = std::forward<Func>(func)](auto handler) mutable {
          asio::post(main_io_context(), [this, func = std::move(func), handler = std::move(handler)]() mutable {
            std::move(handler)(func(*this));
          });
        },
        asio::use_awaitable);
  }
}

} // namespace entt_ext