# entt_ext

Coroutine-based extension layer over `entt` — the ECS architecture for grlx-labs
apps. All ECS work in the org goes through this library; apps vendor it under
`subprojects/entt_ext`. The org-wide rules (code style, versioning, build) live
in `grlx-workflows/AGENTS.md`; this file covers only what is specific to
`entt_ext`.

## Software Architecture

The rules below are the entt_ext-specific subset of the org architecture
guidance. They are restated here so an agent working inside this repo sees them
in context; the authoritative copy is `grlx-workflows/AGENTS.md`.

- **Follow the existing entt_ext ECS architecture.** Express recurring logic as
  entt_ext coroutine systems, not free coroutines or ad-hoc classes.
  (`ecs.system<Components...>()` with `.each()` or `.run()`.) Use tag components
  and `entt::exclude<>` for lifecycle control (e.g. `decode_request` triggers a
  system, `decode_active` prevents re-entry). Use `run_policy::detached` for
  async systems. Do not wrap coroutines in classes or launch them with
  `co_spawn` outside of a system — the ECS scheduler must own the execution.
  - **Exception — bounded async work queues / caches.** The rule above models
    recurring logic as state attached to entities, mutated in stage order. A
    bounded worker pool with a priority queue and a byte-budgeted cache (e.g.
    filmcraft's `frame_workers` FrameServer: prioritize jobs, evict by budget,
    `pump(budget)`) is a *scheduling* shape, not a per-entity lifecycle — there
    is no entity-per-job that makes sense, and forcing one means emplacing tag
    entities per job and hopping the registry via `emplace_deferred` just to run
    the same co_spawn'd work underneath. Build these as a **worker service**:
    `co_spawn` work on the ECS's `concurrent_io_context`, registered as a
    module, talking to the render tick / systems through components, and handing
    results back via the normal seams (`request_repaint`, component patches).
    This keeps the spirit of the rule — no `std::thread`, no `std::future` /
    `std::promise`, all async via asio coroutines, owned by the module system —
    without contorting a work queue into a per-entity system. Record any such
    service as a scoped exception in the app's HANDOFF.
- **Avoid mutexes; use coroutines and lock-free mechanisms.** Avoid
  `std::thread`, `std::future` and `std::promise`. Use `co_spawn`, boost asio
  `make_parallel_group` and the related experimental features instead.
- **Avoid lazy initialization of ECS components inside systems.** Use a
  dedicated setup system with `emplace_deferred` to create components before the
  systems that use them run. Lazy `emplace` from parallel coroutines causes pool
  reallocation that invalidates pointers held by other entities' coroutines.
- **Never cast `entt_ext::entity` to `std::uint64_t` for RPC calls.** Cereal
  knows how to serialize enums natively. Use `entt_ext::entity` directly in RPC
  handler signatures, function parameters, and `invoke` calls. The only place
  raw integer entity IDs belong is external wire protocols that explicitly
  require them.
- **Do not use the global entity as a dumping ground for per-feature state.**
  Components that belong to a specific entity (e.g., playback control, volume,
  frame channel) must live on that entity. The global entity is only for truly
  singleton, application-wide resources (e.g., `rpc_server_ref`,
  `rpc_client_ref`).
- **Use the registry context (`entt_ext::ecs::ctx()`) for local-only,
  non-component singletons.** EnTT's registry carries a type-erased,
  type-id-keyed container (`registry.ctx()`, exposed as `entt_ext::ecs::ctx()`
  with alias `ecs::context_type`): one value per type,
  `emplace<T>()` / `get<T>()` / `find<T>()` / `contains<T>()` / `erase<T>()` /
  `clear()`. Store application-wide singletons that are **not** entity state and
  should not be a component there — service refs, io_context handles, config.
  **It is neither persisted to disk nor synced across the network:** `entt_ext`
  saves/loads and syncs through `entt::snapshot`, which walks pools/views and
  ignores the context entirely. That is deliberate — the context is for local,
  non-networked resources (the same "not the global entity's job" resources as
  the rule above, but non-component). If a singleton must survive a reload or
  reach peers, it is a component on the global entity (which *is* snapshotted
  and synced), not context state.

## Building and testing

- `make linux` configures and builds with meson (see `build-linux/`).
- `make test` runs the unit tests (`test/`, gtest). Each `test_*.cpp` is its own
  binary and its own `test()` target, so one failure doesn't mask another.
- In-house dependencies are submodules in `subprojects/` (entt, cereal,
  grlx-rpc), moved forward by the bump bot. Change a library in its own repo,
  not inside this repo's submodule checkout.