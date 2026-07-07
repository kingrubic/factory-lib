# Multiplayer Design Decisions

Architectural decisions captured during the listen-server refactor planning and the determinism audit. Mostly forward-looking — concrete protocol-level architecture lives in [networking.md](networking.md); this doc captures the *why* behind the decisions that shape that protocol, plus the open questions that aren't fully decided yet.

## Replication model: server-authoritative deterministic state replication

This is **not** classical lockstep (the kind where the server pauses each tick until every client's input has arrived). The actual model:

- The **server** owns the authoritative `Universe` and ticks it forward at a fixed rate, independent of client state. Per [networking.md](networking.md) principle #1: "Server never waits on clients."
- Every **client** holds a local copy of its assigned `World`(s) and ticks them forward independently using the same deterministic simulation.
- All gameplay changes flow through **mutations**: clients submit `SegmentMutationRequest`, the server validates and assigns an `apply_at_tick` strictly in the future, and broadcasts `SegmentMutationScheduled` so every peer applies the same mutation at the same agreed tick.
- Per-tick traffic the server streams is the payload a client cannot derive locally: cross-segment drone arrivals, mutation broadcasts, and periodic `world_checksums: Vec<(WorldId, u64)>` for desync detection (every `CHECKSUM_INTERVAL_TICKS`).
- A client whose state diverges from the broadcast checksum emits `RequestResync` and the server ships the resync stream (`SendUniverseContext` head for full resync + per-world `SendWorldSnapshot` + `ResyncComplete` terminator). A client that goes silent gets dropped by the liveness timeout.

This is closer to "deterministic state replication with input ordering by an authoritative server" than to true lockstep. The factory simulation's determinism is a hard prerequisite (every peer must produce bit-identical state from the same input stream), but the server is *not* gated on client acks — it ticks at its own clock and clients are responsible for keeping up.

The bandwidth payoff over per-tick state replication is huge for factories of any real size; the determinism is enforced by the per-world checksums (`World::state_hash()` plus the spatial companion `SpatialSim::world_state_hash()`) and the `world_state_hash_determinism_*` tests in `crates/factory-drone/tests/execution/determinism.rs`.

## The apply-at-tick latency budget

Every accepted `SegmentMutationRequest` is assigned an `apply_at_tick` strictly greater than the tick at which the server validated it. The gap between *server-validated tick* and *apply-at tick* is the **latency budget**: the window during which the broadcast `SegmentMutationScheduled` has to reach every client before they all simultaneously apply the mutation.

### Target window: ~200 ms

Pick `apply_at_tick - validated_at_tick` so the wall-clock gap is around 200 ms — enough to absorb residential-RTT latency between the server and the most distant client in a typical session, without making placement feel laggy. At 32 TPS that's ~6 ticks; at 16 TPS that's ~3 ticks. The exact value will depend on the chosen factory tickrate (still TBD — see below).

The latency budget is **independent of tick rate**. Lower tickrate doesn't shrink the input-delay budget the way it would in classical lockstep, because the server isn't waiting on per-tick acks before advancing — `apply_at_tick` is computed as a wall-clock-equivalent offset, not as a tick-count constant.

### Why future-scheduled, not apply-immediately

The future scheduling is what enables the **"constructing" animation pattern** that hides perceived latency:

1. Player clicks "build factory" at local-tick T.
2. Client immediately renders a *ghost* of the factory at the placement site (pure render-side; no simulation impact).
3. Client submits `SegmentMutationRequest` to the server.
4. Server validates at tick T+1 (or whenever it processes the request), assigns `apply_at_tick = T+1+delay`, broadcasts `SegmentMutationScheduled`.
5. During the latency window, every peer (including the originator) renders a "constructing" animation on the ghost.
6. At `apply_at_tick`, every peer deterministically applies the mutation; the ghost is replaced by the real entity.
7. If `SegmentMutationRejected` arrives instead, the originator's ghost is rolled back with a placement-failure indicator. Other peers never knew about it.

The "constructing" animation is the player-visible artifact of the latency window. By the time it finishes, the mutation has been broadcast and is about to apply.

### Where does `apply_at_tick` get computed?

The server owns `apply_at_tick` computation. Two surfaces:

- **Client-origin mutations** (player submits `SegmentMutationRequest` / `WorldMutationRequest`): server schedules at `current_tick + effective_floor()`. The floor is a single tick value baked at construction via `DedicatedServer::with_min_apply_latency` / `ListenHost::with_min_apply_latency` / `ServerSubsystem::new_bare_with_min_apply_latency` (no runtime setters; default is `DEFAULT_MIN_APPLY_LATENCY` = `drone_pipeline_delay + 2` = 3, the mutation lead-time floor). Floor is `Ticks`, asserted `>= drone_pipeline_delay + 2` at every server/spatial pairing — both the construction ctor and every `ServerView::new`, the choke point for every tick/apply (so a snapshot/restore that drifts the delay is caught before the next apply); applies uniformly to all four scheduled-mutation families (segment / world / universe / spatial-segment). Future RTT-observed derivation will replace the default once that machinery lands; the construction parameter stays compatible (override still wins, provided it satisfies the floor).
- **Server-origin mutations** (upper-layer game rules inject via `ServerSubsystem::schedule_server_mutation` / `schedule_server_power_topology`): caller passes a relative `delay: Ticks`; server schedules at `current_tick + max(delay, effective_floor())`. Below-floor delays are silently clamped up (network-propagation invariant applies even to server-origin, since `SegmentMutationScheduled` still broadcasts to all clients).

Game-specific delay logic — construction-drone travel time, build progress, timed reservations — lives in the upper layer. The upper layer owns the state it needs (drone positions, player inventory, recipe state), computes the target tick, and invokes `schedule_server_mutation` with the resulting delay. Factory-lib never inspects mutation content to decide scheduling.

RTT-observed floor computation is deferred — greenfield work with no existing signal in the client tick-ack path. When it lands it will derive from `max_rtt_in_ticks` across healthy clients and replace the static default; since the floor is construction-only, the derivation would need a per-session-startup `effective_floor` parameter rather than a runtime setter. Rationale for the immutable shape: a runtime-mutable floor would invalidate the single-slot `pending_research_bitmap_target` guard (schedule order = apply order).

### Design rule: every mutating wire event declares `apply_at_tick`

The latency-window mechanism is not specific to player-driven `SegmentMutationRequest`. It is the **uniform discipline** for every wire event that mutates authoritative state on the receiving side, across every wire tier.

**Why uniform discipline matters.** Without `apply_at_tick`, a client can only run tick T after receiving the per-tick envelope for tick T — i.e., it lags the server by ~RTT/2 in wall-clock. That's a determinism-correct but UX-degrading shape: the player's local sim feels permanently behind the server. With `apply_at_tick`, both server and client know about every tick-T event ahead of tick T, so both can run tick T at the same wall-clock instant. The latency budget absorbs RTT once, at scheduling time, not on every tick.

**Compliance, by wire channel.**

| Channel | Wire shape | Status |
|---|---|---|
| Segment-tier mutations (`SegmentMutationRequest` / `Scheduled` / `Applied`) | `apply_at_tick` field | ✅ |
| World-tier mutations (`WorldMutationRequest` / `Scheduled` / `Applied`) | `apply_at_tick` field | ✅ |
| Cancellation (`BroadcastCancelled`) | `cancel_at_tick` field — synchronizes cancel apply across clients | ✅ |
| Universe-tier mutations (`UniverseMutationScheduled` / `Applied`) | `apply_at_tick` field — same scheduling discipline; **server-origin only** (no client request type). Op variants: `SetResearchCap`, `UpdateResearchBlocked`, `RemoveWorld`, `SetSlotLimitConfig`, `AddSlotLimitConfig`, `SetStackSizeConfig` (#143), `AddWorld`, `AddWorldSegment` (#144). | ✅ |
| Drone events (`DroneSegmentOutputs.flights`) — `FlightInfo` carries `dispatch_tick`, `dst_arrival_tick`, `return_tick` | Per-flight broadcast | ✅ |
| Drone cancellation (`DroneSegmentOutputs.demand_expirations`) — `CancelOp` carries `flight_id`, `demander_segment`, `disposition` (with `Converted { new_return_tick }` payload variant), `apply_at_tick`, and a self-contained `flight: Option<CancelFlightRef>` | Per-flight broadcast (fans to both endpoint worlds via the op's embedded `flight` ref — never the render-only `active_flights` registry; `flight: None`, e.g. AgedOut, falls back to the demander's world) | ✅ |
| Read-only / verification (`ServerTick.world_checksums`, `ServerTick.tick`) | Not mutating; verification only | N/A |
| Boot/replace payloads (`UniverseContext`, `WorldSnapshotBundle`) | Out-of-band tick-barrier replacement state — `current_tick`/`at_tick` IS the apply tick; doesn't need `apply_at_tick` because the cursor is in the payload, not the envelope | N/A (special case) |

**Drone-tier `apply_delay` knob.** Drone events are server-origin; they don't need RTT roundtrip absorption (no client→server→broadcast). The `SpatialSim::drone_pipeline_delay` knob covers one-way latency only (default 1, clamped `1..=MAX_DRONE_PIPELINE_DELAY` (= 100 = `NETWORK_DEMAND_EXPIRY_TICKS`) at every ingress via the shared `clamp_drone_pipeline_delay` — a 0-tick budget would strand events at the same tick the scheduler ran; a delay above the demand-expiry horizon would let cancels outlive the requests they release). Listen-host runs at the default 1; multi-client dedicated servers should set it to ≥ worst-case one-way latency in ticks.

**`TransportCostConfig` minimum flight time.** For mid-flight cancellation to be possible, `travel_ticks` must be **strictly greater than** `drone_pipeline_delay`. With `cancel_at_tick < arrival_at_tick` and `cancel_at_tick = current + drone_pipeline_delay`, the constraint is `current + drone_pipeline_delay < arrival_tick = current + travel_ticks`, i.e., `travel_ticks > drone_pipeline_delay`. `SpatialSim::add_transport_cost_config` / `set_transport_cost_config` soft-validate this and `tracing::warn!` when violated against the current `drone_pipeline_delay` (set at construction via `SpatialSim::with_pipeline_delay`; no runtime setter, though a snapshot / universe-context restore can replace both the delay and the registry without re-running the per-config check). Configs where travel time *equals* `drone_pipeline_delay` produce flights that fall entirely within the no-rescind window and cannot be cancelled mid-flight; not blocked but flagged.

**The negative rule.** Wire events that *don't* mutate authoritative state on the receiver — checksums, render-only metadata — don't need `apply_at_tick`. Boot/replace payloads (`UniverseContext`, `WorldSnapshotBundle`) carry their own embedded tick cursor and act as out-of-band tick barriers; they don't need an envelope-level `apply_at_tick`.

### Eventually-consistent advisory state

Mutating events use `apply_at_tick` for strict tick-aligned determinism. Some related state is intentionally **eventually-consistent** instead — used for UI gauges, progress reporting, and other non-determinism-critical surfaces:

- **Research accumulator** (the universe-level point counter): **server-internal only**. Not on the wire. Server has the full-universe value (sum across all worlds' research-contributing factories). Partial-subscription clients don't track the accumulator at all — only the *bitmap flip* (the determinism-affecting derived state) reaches them via `UpdateResearchBlocked` with `apply_at_tick`. The per-world `state_hash` is the determinism oracle, not the accumulator. Embedder UI that wants to display a research-progress bar reads the value via a separate non-determinism-critical channel (out of scope for the wire protocol). **Spending** research (a mutation) goes through the normal server-side game-logic path; the resulting bitmap update propagates via the universe-mutation lifecycle.
- **Render-overlay state** (per [`overlay.md`](overlay.md)): predicted values for ghost factories etc. — never authoritative.

The pattern: **strict consistency via `apply_at_tick` for anything that affects the simulation; eventual consistency for read-only player feedback**. The two are separable.

### Rejections during the latency window

The user-preferred policy: **schedule the mutation in the future, broadcast, all clients apply at the agreed tick. Rejections during the window are visible to the originator as a rollback of the constructing animation.**

The alternative considered and rejected was: apply the mutation immediately on the server (build it as deactivated / ghost-only), have all peers see it, render it as not-yet-functional until some "activation" tick. That hides rejection (because nothing was speculatively scheduled) but it requires the simulation to have a notion of "scheduled-but-not-functional" entities, which leaks the prediction concept into the authoritative state. Worse trade-off.

The chosen policy keeps the simulation clean: every entity in `Universe` is fully real and functional. Speculative state lives only in the renderer (the ghost / constructing animation). Rejections are a UX problem (animate the rollback gracefully), not a simulation problem.

## Tick rate

### Decided: factory simulation runs at a low TPS — exact value TBD

Current default is **32 TPS**, but lower is better for several reasons that are now decoupled from network latency (since `apply_at_tick` handles that orthogonally):

- **CPU cost**: factory simulation work scales linearly with tickrate. Halving TPS halves per-second sim cost, freeing cycles for combat / rendering / other game systems.
- **Render granularity is unaffected**: the `*Cache` infrastructure already does sub-tick interpolation via `RenderTick`, so 16 TPS factory state looks identical to 32 TPS at render time.
- **Drone-arrival granularity**: drone flights are scheduled in ticks; lower TPS means coarser arrival-time precision. Probably fine because flights are many seconds long, but worth testing at 8 TPS.
- **Determinism cost is per-tick**: state-hash checksums and the parallel-tick-pool synchronization are per-tick costs; lower TPS reduces both.

**Open**: pick the actual number. Probably 16 TPS, possibly 8 TPS. Needs a small experiment with a real Godot client to confirm visual smoothness at the lower rate. Not blocking for the multiplayer rollout, but should land before the first real multiplayer playtest so test data isn't recorded against a tickrate we'll change.

### Decided: combat is a separate subsystem at higher TPS, outside the factory `World`

Combat (turret firing, enemy AI, projectile motion) needs ~64 Hz responsiveness — way above what the factory tickrate can provide. So combat is **not** part of the factory simulation:

- **Factory `World`**: deterministic, server-authoritative state replication, 16 TPS (target). Owns belts, factories, fluid, drones, power, stations.
- **Combat subsystem** (separate, future): server-authoritative + client-prediction + reconciliation (standard FPS netcode). Runs at 64 Hz on a separate tick loop.
- Combat results that affect the factory (enemy drops loot into a chest, a turret depletes ammunition) flow back into the factory through **discrete settlement events** that submit ordinary `SegmentMutationRequest`s. From the factory's perspective they look like any other player-initiated mutation.

This split keeps the factory simulation's determinism contract intact while letting combat use the prediction-and-rollback architecture it actually needs. Cross-contamination is one-way: combat mutates the factory only via the same `SegmentMutationRequest` pipeline player actions use.

### Decided: lagging clients catch up; the server does not wait

The server ticks at its fixed rate regardless of client state. A client that falls behind has to catch up under its own steam (run extra simulation ticks until it reaches the server's current tick). The server tracks per-client tick acks and emits `DisconnectClient` when `current_tick - acked_tick > LIVENESS_TIMEOUT_TICKS`.

This is the deliberate inverse of classical lockstep, where the slowest client pulls everyone down. Here:

- The server is the heartbeat. It ticks on its own clock.
- A client that's slightly behind catches up by simulating faster (it has more compute headroom because the simulation is the same code, just running on the local machine).
- A client that's persistently behind enough to risk falling out of the broadcast window (`world_checksums` mismatch or liveness timeout) gets disconnected. Optionally a future enhancement: drop them to spectator first, give them a chance to recover.

**Open**: the single liveness timeout `LIVENESS_TIMEOUT_TICKS` (currently 480 ticks = 15s @ 32 TPS, defined in `factory-protocol`) should be calibrated against real-world residential RTT distributions before first multiplayer playtest. Also: spectator demotion as a softer fallback before outright disconnection. Not blocking initial multiplayer; can land as a hardening pass once the basic flow is shipping.

## Client-side prediction

### Decided: client-side prediction is a render-only overlay, not part of the factory simulation

Factory mutations are not predicted in the simulation. The server is the input arbiter and every mutation has a deterministic `apply_at_tick` that's the same on all peers; predicting locally and applying-then-reverting would require the simulation to support rollback, which is expensive in a factory where state mutations cascade across belts / power networks / fluid.

Instead (per the apply-at-tick latency-budget mechanism above):

- Player clicks "build factory" → client renders a *ghost* immediately at the placement site (pure render-side, no simulation impact).
- Same click submits a `SegmentMutationRequest` through the server pipeline.
- When the server's `SegmentMutationScheduled` arrives with the same `request_id`, the ghost transitions to a "constructing" visual ("scheduled at tick N").
- When `apply_at_tick` rolls around, every peer applies the mutation deterministically; the ghost is replaced by the real entity.
- If `SegmentMutationRejected` arrives instead, the ghost is removed with a placement-failure indicator.

This means **no predicted state ever lives inside `Universe`**. Predicted/ghost state is held separately by the client (probably in the engine layer, not in `factory-lib` itself) and discarded when reconciliation happens. Consistent with the "server is the authority" model.

For combat (outside the factory `World`), prediction-and-rollback is the standard FPS approach and lives in the combat subsystem, not here.

## Deployment modes

Three target deployment shapes, all built on the same `Universe` ownership model (`SimHost` owns `Universe`; `ServerSubsystem` is bare and borrows transiently via `ServerView`):

1. **Local-only single-player client** — `NetworkedClient::new_standalone()`. Test-only shim that drives the local sim through `tick_sim` + `sync_render_caches` directly without going through a server pipeline. Real single-player should use `ListenHost` so the same-process server pipeline is exercised.
2. **Standalone dedicated server** — `DedicatedServer` in `factory-server`. Owns `SimHost`, accepts `ServerInput::ClientMutation` from remote clients, broadcasts `ServerTick`. No client layer.
3. **Listen-server (single-process host + local client + remote-client connections)** — `ListenHost` in `factory-host`. Bundles `client: NetworkedClient` (which owns `SimHost`) + `server: ServerSubsystem` (bare). The server borrows `&mut Universe` from the client's host transiently via `ServerView`; the client's local in-process input is routed through `LocalClientRequest` under the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, exercising the exact same server pipeline a remote client would.

The single shared `Universe` is the entire architectural payoff of the listen-host design. Earlier shapes that had the client and server each own their own `World` made the listen-host case awkward (either two parallel Worlds in one process — wasteful — or `Arc<RwLock<World>>` — lock contention every tick). The current design has compile-time enforcement that exactly one of `client_view()` / `server_view()` holds `&mut Universe` at any moment.

## Determinism prerequisites

Desync detection lives in the per-world checksums: `World::state_hash()` (in [`crates/factory-core/src/world/orchestrator.rs`](../../crates/factory-core/src/world/orchestrator.rs)) plus the spatial companion `SpatialSim::world_state_hash()` — rkyv-serialize-then-xxhash 64-bit checksums. Clients and server compare per `CHECKSUM_INTERVAL_TICKS` and `RequestResync` on mismatch.

Tests in [`crates/factory-drone/tests/execution/determinism.rs`](../../crates/factory-drone/tests/execution/determinism.rs) cover sequential and parallel-thread-pool variants. Drone-subsystem World-level determinism — the cross-segment merge phases (drone collection, supplier cache lookups, multi-network coordination) — is covered end-to-end by [`crates/factory-drone/tests/world/determinism.rs`](../../crates/factory-drone/tests/world/determinism.rs) (`world_state_hash_drone_determinism_*`, `drone_parallel_trajectory_matches_sequential`).

An incremental cached hash with per-subsystem dirty tracking is not needed until the rkyv-then-xxhash approach becomes a profiled bottleneck under multiplayer load.

## Open questions

1. **Factory tickrate**: 16 TPS or 8 TPS? Pick before first multiplayer playtest.
2. **RTT-observed floor** (folds into the existing `min_apply_latency` knob): land when a consumer needs it. Today the floor is construction-only and defaults to the lead-time floor (`drone_pipeline_delay + 2` = 3); auto-derivation from `max_rtt_in_ticks` across healthy clients is deferred greenfield work — it will need a session-bootstrap measurement window since the floor is immutable after construction. Not blocking initial multiplayer.
3. **Liveness timeout tuning**: current `LIVENESS_TIMEOUT_TICKS = 480` (15s @ 32 TPS) is a placeholder. Calibrate against measured residential RTT distributions before first playtest. Single timeout covers both Healthy and AwaitingResync drift (snapshot delivery resets `acked_tick` so the resync grace window flows through the same check).
4. **Spectator demotion as a softer fallback before disconnect**: nice-to-have hardening pass.
5. **Combat subsystem architecture**: not yet designed. Probably a sibling crate (`factory-combat`?) that owns its own state, ticks at 64 Hz, and uses the same `SegmentMutationRequest` channel to deliver settlement events into the factory `World`.
6. **Pause / time controls in multiplayer**: server-authoritative, but UX needs thinking through (host-only? voted? paused-only-for-requestor?). Not blocking initial rollout.
