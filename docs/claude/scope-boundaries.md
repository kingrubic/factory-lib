# Scope Boundaries

`factory-lib` is the **core factory simulation**. It is not a game engine, not a
renderer, and not a spatial layout authority. A higher consumer layer
(GDExtension binding + Godot scene tree, or a Bevy ECS integration) wraps this
library and owns everything outside the sim.

## In scope

- Factories, recipes, power networks, fluid networks, belts, routers, storage.
- Drone logistics: station placement, drone dispatch, inter-segment transport,
  cross-world transport cost (computed from world-level coordinates).
  **Architecture note:** drone logistics is in scope *for the library* but is
  **not** in `factory-core` — it was extracted (Steps 0–6) to the
  `factory-spatial` crate, which layers **on top** of the closed,
  drone-free `factory-core` deterministic sim via the public seams + the
  generic `composition::{Addon, CompositionDriver}` orchestrator. Why this
  is a hard crate cut (not a module) and how a future spatial-style
  subsystem layers the same way (as an `Addon`, never inside
  `factory-core`) is [`spatial-boundary.md`](spatial-boundary.md). The
  architectural rule that decides what belongs in core (the
  substrate-vs-consumer litmus) and the target seam vocabulary the next
  phase folds the residual per-station logistics state behind are in
  [`closed-core-boundary.md`](closed-core-boundary.md).
- Deterministic tick execution and multi-world orchestration via `Universe`
  (the closed core); the per-tick driver loop is the embedder running the
  `factory-spatial` `CompositionDriver` / `SpatialSim::tick`.
- Serialization of simulation state.
- Client-side lazy cache + interpolation (`factory-client`) driven by explicit
  observation sets so the render layer can read smooth values via `RenderTick`.
- Wire-format protocol messages (`factory-protocol`, rkyv-serialized) for
  server-authoritative play.

## Out of scope

- **Rendering, animation, asset management.** The library has no concept of
  meshes, sprites, cameras, or view frustums.
- **Spatial / AABB culling.** The library does not know where a factory is on
  the map. Positions **only** exist for: worlds (`WorldCoords`, used to
  compute cross-world drone cost) and stations (`StationSpec.coordinates`, a
  `GlobalPosition` used for drone distance matching). Factories, belts,
  storages, routers, and connection buffers have no position in this library.
- **Player state.** Players, inventories, character movement, combat,
  chat — all owned by the upper layer.
- **Intent-level semantics of user actions.** The core mutation API
  exposes mechanism — `SegmentMutation::commit` returns `Result<
  CommitResult, CommitFailures>`, applying every op that can and
  reporting per-op failures in `Err`. The upper layer maps its own
  notions of "user deliberate action" vs "script cleanup" onto this
  primitive (e.g., treating any non-empty `failures` as a user-
  visible rejection) at call time.
- **Blueprints / copy-paste.** Segment-level batching is supported through
  the mutation API's op vectors; framing those ops as a player-facing
  "blueprint" is an upper-layer concern.
- **Wire transport / socket I/O.** The library defines the protocol
  *messages* (rkyv-serialized types in `factory-protocol`) and produces /
  consumes them through `NetworkedClient` / `DedicatedServer`, but it does
  not open sockets, run an event loop, manage TLS, or handle reconnection.
  Picking and operating the transport (QUIC, TCP, WebSocket, …) is the
  embedder's job.
- **Payload shape on the wire.** The wire carries mechanism only: ops +
  IDs + origin + scheduling ticks + handle. Game-specific metadata
  (placement prefab id, player id for attribution, build-intent
  blob, visuals) is the upper layer's concern and travels in *its*
  envelope, not ours. Correlation across the two streams is via
  `ScheduledMutationHandle` — the server-allocated id is broadcast in
  every `SegmentMutationScheduled` / `AppliedSegmentMutation` / `Cancelled`
  and in their power-topology siblings, so an external envelope can
  key off it without needing to embed our wire inside theirs. This is
  the same scope-tightening rationale that removed `apply_delay_fn`
  in Phase 8 (§M): anything that invites upper-layer state into
  factory-lib's pipeline should live outside it.

## Cross-boundary interactions that *are* in scope

- **Cross-segment**: power networks (same-world only) and drone transport.
  These are the only two ways data flows across segment boundaries inside the
  sim. There is no such thing as a belt crossing a segment boundary.
- **Cross-world**: drone shipments only, via `TransportMode::Global` using
  `GlobalPosition { world: WorldCoords, local: LocalCoords }`. There are no
  other cross-world interactions — not power, not fluids, not belts.

## Consequences for API design

When proposing public API, check:
1. Does it assume a rendering layer? (culling, LODs, frame timing beyond
   `RenderTick` interpolation input — out of scope)
2. Does it assume factory-level positions? (out of scope)
3. Does it encode caller intent rather than sim mechanism? (belongs in the
   upper layer, not here)
4. Does it require a cross-world sync interaction that isn't drone logistics?
   (not a legitimate use case in this library)

If any answer is yes, the proposal is in the wrong layer.
