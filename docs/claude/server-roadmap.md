# Server Module Roadmap

High-level architecture and roadmap for the authoritative simulation server in `factory-server`. **Design doc** — the WHY and HIGH-LEVEL WHAT. Per-phase implementation plans (PR sequencing, file:line citations) are ephemeral working notes, not checked in; this doc is the durable spec.

**Date drafted:** 2026-05-01. **Last revision:** 2026-06-12.
**Owners (decision-of-record):** Richard Cho.

**Phases 0, 1, 1.5, 1.55, 1.6, 2, and 3 have all landed** (see [`networking.md`](networking.md), [`drone-subsystem.md`](drone-subsystem.md), [`universe-mutation-audit.md`](universe-mutation-audit.md) for the resulting design surface). This doc is now forward-looking for Phase 4 onward.

**Post-extraction naming.** The drone subsystem this roadmap discusses has since been extracted from `factory-core` into the `factory-drone` crate (see [`spatial-boundary.md`](spatial-boundary.md), the authoritative ownership diagram). The pre-extraction `Universe::*` drone surface the phase post-mortems were written against now lives on `factory_drone::SpatialSim`: the per-tick driver is `SpatialSim::tick` (under `composition::CompositionDriver`), mirror mode is `SpatialSim::is_client_mirror()`, and the render registry is `SpatialSim::active_flights`. In-place corrections below use the `SpatialSim` names for any claim about current code.

**Doc vs. issue tracking.** This doc explains how the server *works* (the WHY and high-level WHAT). **Outstanding-work planning lives in GitHub issues, not here** — the top-level tracker is the **#138** multiplayer / authoritative-server epic (wire-ABA residuals under **#137**). Keep the two loosely in sync: when planning/TODO detail accretes here (e.g. the "Outstanding" list below), prefer migrating it into issues and leaving the doc to explain the code. Rule of thumb — issues are the source of truth for *what's left to do*; this doc for *how it works*.

## 1. Purpose & scope

### In scope
- The dedicated authoritative server's responsibilities for first real multi-client deployment.
- The wire-protocol and `factory-server` API gaps required to support **per-client world subscription** ("server knows everything; clients clone individual worlds").
- The relationship between subscription, the existing wire-ABA validation, and the existing snapshot-based resync.

### Out of scope (covered elsewhere or deferred)
- Replication-model fundamentals — see [`multiplayer.md`](multiplayer.md) and [`networking.md`](networking.md).
- Client-side per-world local simulation scoping — explicitly deferred (§6.6); requires real drone-network-projection design that this roadmap does not attempt.
- Combat subsystem, persistent save/load, inter-process scaling, admin/moderation tooling.
- An explicit historical mutation log (deliberately rejected — see §7).

### Companion docs
- [`multiplayer.md`](multiplayer.md) — replication model, apply-at-tick latency budget, tick-rate decisions.
- [`networking.md`](networking.md) — protocol message inventory, mutation flow.
- [`wire-aba-validation.md`](wire-aba-validation.md) — apply-time wire validation pipeline.
- [`id-generation.md`](id-generation.md) — sidecar pattern that wire-ABA depends on.
- [`client-facades.md`](client-facades.md) — `WorldRef` / `ClientWorldMut` / `ObservationMut` hierarchy.
- [`drone-subsystem.md`](drone-subsystem.md) — server-authoritative drone-network architecture, wire envelope, snapshot policy. Design-of-record for Phase 1.5.

### Implementation working notes
Per-phase impl plans are ephemeral working notes (not checked in) and are deleted on close-out — the roadmap below is the canonical post-mortem and the linked permanent docs (`networking.md`, `drone-subsystem.md`, `universe-mutation-audit.md`) carry the design-of-record.

## 2. Replication-model recap

The factory simulation does **deterministic state replication with input ordering by an authoritative server** ([`multiplayer.md`](multiplayer.md)). The server ticks at its own clock and never waits on clients; lagging clients catch up by consuming buffered tick broadcasts; clients that fall further than `LIVENESS_TIMEOUT_TICKS` behind get disconnected. The transport's per-client send buffer is the *implicit* replay log under a transport contract the embedder is responsible for honoring (§7). Determinism is enforced by `Universe::state_hash()` (core), `SpatialSim::state_hash()` (combined core ⊕ spatial), and the `world_state_hash_determinism_*` tests. Cross-segment / cross-world drone traffic is server-authoritative — the server runs the drone scheduler, clients are pure mirrors, and per-tick segment-targeted drone outputs flow on the wire as `SpatialTick.drone_outputs` (filtered to each client's owned segments). See [`drone-subsystem.md`](drone-subsystem.md) for the full subsystem design.

The word "lockstep" appears in older comments and is colloquial; the doc-of-record contradicting that phrasing is `multiplayer.md`. New work should not reintroduce lockstep semantics.

## 3. Current state inventory

Post-mortem baseline: this inventory describes the system as of Phase 1.5 — the state the rest of the roadmap was planned against. Every "What does not exist" item below has since landed (Phases 2–3) except bootstrap-grace (Phase 4, conditional).

### What works (post-Phase-1.5)
- **`DedicatedServer` + `ServerSubsystem` + `ServerView`** — production-shape. Owns `Universe`, runs ticks, manages a client registry, schedules and applies mutations, broadcasts `ServerTick`, handles checksum-mismatch resync.
- **`Universe` owns multiple `World`s** via `DenseMap<WorldId, World>` with a `segment_to_world` reverse index. Worlds are power-closed; cross-world traffic is drones only and server-authoritative.
- **Wire-ABA validation** via the four-phase pipeline in `apply_single_mutation`. See [`wire-aba-validation.md`](wire-aba-validation.md).
- **Tiered scope on the wire**: `SegmentMutationRequest` / `WorldMutationRequest` carry their scope as a typed field; `AppliedMappings::{Segment, World, Universe}` records source scope structurally.
- **Same-segment / same-scope cross-batch refs enforced at apply time.** `SegmentMutationErrorKind::{CrossSegmentRef, CrossScopeRef}` surface violations.
- **Subscribe protocol**: `SubscribeWorld` / `UnsubscribeWorld` from clients; `WorldSubscribed` / `WorldUnsubscribed` / `SubscribeRejected` from server. `assigned_worlds` populated and used as a broadcast filter at every fan-out point (Schedule / Cancel / Applied for both segment- and world-tier).
- **`ClientConnected` is the boot ingress.** Welcome ships empty `assigned_worlds`; the client drives subscription explicitly. `AssignClient` removed.
- **Drone networks are server-authoritative.** Client universe runs in mirror mode (`SpatialSim::is_client_mirror` post-extraction), scheduler gated off; per-tick segment-targeted `DroneSegmentOutputs` flow on the wire and clients apply via `apply_drone_outputs`. `last_drone_apply_tick` enforces bundle-level replay rejection. See [`drone-subsystem.md`](drone-subsystem.md).
- **`UniverseSnapshot`** for full-state serialization and resync. Carries `pending_segment_mutations` / `pending_world_mutations` filtered to the client's worlds, plus `handle_id_mappings` for cross-batch refs whose target predates the snapshot.
- **Per-tick liveness check** — one drift formula covers Healthy and AwaitingResync states uniformly.
- **Determinism end-to-end**: per-world `state_hash()` on `CHECKSUM_INTERVAL_TICKS` cadence, filtered per-client by `assigned_worlds`.
- **`ListenHost`** shares a single `Universe` between an in-process client and the server pipeline; subscribe-on-add keeps its local client tracking every world it owns segments in.

### What does not exist
- **Per-world snapshot wire shape.** Resync still ships full `UniverseSnapshot` regardless of how many worlds the client is subscribed to.
- **`UniverseContext` welcome payload.** Universe-level state (configs, research, drone networks, world metadata) only reaches clients today via the resync snapshot — not at welcome, and not via dedicated lifecycle messages.
- **Client-local `Universe` scoped to subscribed worlds.** Today the client rehydrates the full universe from `UniverseSnapshot` and runs all worlds locally (subscription is purely a broadcast filter).
- **Wire ops for universe-level mutations** — slot/transport/stack-size configs, research, world lifecycle, drone-network add/remove. Audited at [`universe-mutation-audit.md`](universe-mutation-audit.md); per-slice ops land in subsequent PRs (research caps + bitmap land in Phase 2).
- **Bootstrap-grace state** for snapshot-loading clients (Phase 4, conditional).

## 4. Goals & invariants

### Goals (in priority order)
1. **Server owns everything.** All worlds in the universe live on the server.
2. **Clients clone subscribed worlds.** Phase 1 ships full `UniverseSnapshot` to every client and uses subscription purely as a *broadcast filter*; per-world snapshot and per-world local sim land in later phases.
3. **Determinism preserved end-to-end.** Adding subscription must not change *which* mutations the server applies or *the order* in which it applies them — only *which clients hear about each one*.
4. **DRY.** Reuse the existing wire-ABA validation pipeline, snapshot machinery, handle-index GC, and liveness check.
5. **No new replay log.** Transport buffer is the implicit log; snapshot resync handles long lag.

### Invariants this work must preserve
- **Apply-time validation is the single ABA gate.** New op variants must use the existing `External { id, generation }` ref pattern.
- **Per-world hashing is the determinism oracle** (`Universe::world_state_hash` + the `SpatialSim::world_state_hash` sibling). Subscription filtering must not affect what gets hashed.
- **Liveness is one formula.** New client states (e.g., a future "Bootstrapping" sub-state) flow through `check_client_drift_impl` without forking the drift check.
- **Cross-batch refs are same-segment.** Stated as a *design rule*, not just "what we observe". After Phase 0 the source scope is structurally encoded; Phase 1 adds the runtime check.
- **Scope is type-encoded.** After Phase 0, every wire request, lifecycle message, and `AppliedMappings` variant carries explicit scope (segment / world / [future] universe). The compiler tells you at every callsite which tier you're operating on.

## 5. Phased roadmap

Phases are ordered so each is independently mergeable and individually leaves the system in a coherent state. Per-phase impl plans are ephemeral working notes (not checked in), rewritten when a phase begins and deleted on close-out; this doc plus the linked permanent docs are the post-mortems.

### Phase 0 — Reify the implicit scope tiering ✅ landed
Lifted the two-tier (segment/world) structure out of comments and into the type system. `SegmentMutationRequest` / `WorldMutationRequest` / `AppliedMappings::{Segment, World, Universe}` ship; the universe tier is a wire-shape placeholder until Phase 2+ universe-mutation ops land. `WorldMutationClient` → `WorldMutator` rename freed the namespace. Bundled the cross-batch-ref source-segment enforcement (originally a Phase 1 step) into the same wire break (`PROTOCOL_VERSION` 1 → 2).

### Phase 1 — Subscription correctness for first multi-client deploy ✅ landed
Subscribe protocol, broadcast filtering, listen-host segment-on-add tracking, welcome-semantics flip (welcome ships empty `assigned_worlds`; client drives subscription), `AssignClient` removal. Close-out review-fix PRs (cancel-recipient cleanup, subscribe-then-resync race, originator-unsubscribe contract, listen-host bypass cleanup, recipient-determinism, `Arc`-shared applied-mutation Vecs, polish) all landed. The interim "partial-world rejected at subscribe" guard from Phase 1 close-out 0A was removed by Phase 1.5 sub-step H.

### Phase 1.5 — Drone server-authority ✅ landed
Server-authoritative drone networks. The client no longer advances the scheduler (post-extraction: the client's mirror `SpatialSim` runs with the scheduler gated off via `SpatialSim::is_client_mirror`); server emits per-tick segment-targeted `DroneSegmentOutputs` filtered by owned segments; client applies via `apply_drone_outputs`. Legacy `incoming_drone_flights` projection removed (`PROTOCOL_VERSION` 4 → 5). Bundle-level replay rejection via `ServerTick.tick` and `SimState::last_drone_apply_tick`. Mutation-driven cleanup flows through `DemandExpired` with narrow per-`FlightDisposition` routing. Design-of-record: [`drone-subsystem.md`](drone-subsystem.md). Four multi-world / multi-client regression tests deferred to later (no architectural blocker; needs a multi-world test harness); see drone-subsystem.md "Outstanding test coverage".

### Phase 1.55 — Drop `assigned_segments` ✅ landed (preceded Phase 1.6)
`ClientState.assigned_segments` was a denormalized cache of "every segment in any of my assigned_worlds". Worlds exist precisely because they're the unit of clone-closure (power networks are world-scoped); per-client subscription is naturally per-world. The redundant cache invited filter-site drift (see Phase 1.6's drone-wire routing decisions, which cleanly derive from `assigned_worlds`).

Wire change: removed `ServerWelcome.assigned_segments`. Per-client filter sites migrated from `seg ∈ assigned_segments` to `world_for_segment(seg) ∈ assigned_worlds` (lookup is `BTreeMap::get`, O(log n), negligible vs the linear `Vec::contains`). `ClientState.assigned_segments` field deleted. `recompute_assigned_segments` helper deleted.

Exit criteria met: no `assigned_segments` references in `factory-server` / `factory-client` / `factory-protocol`. All per-client routing goes through `assigned_worlds`. `PROTOCOL_VERSION` 5 → 6 (the welcome shape changed).

### Phase 1.6 — Drone subsystem refactor (Path B) ✅ landed
Path B consolidated the drone wire surface and brought drone events into the apply-at-tick discipline. Landed in five staged commits — 1.6A foundation, 1.6B server emit + local apply, 1.6C client ingest, 1.6D test gates, 1.6E wire break + cleanup.

**Wire shape**: 5 narrow segment-routed kinds (CargoPickup, DispatchNotification, CargoDelivery, DroneReturn, DemandExpired) collapsed to **2 kinds** (FlightInfo broadcast, DemandExpired demander-segment-routed). Per-flight broadcast routing replaced per-segment routing for the consolidated kinds; DemandExpired stayed segment-routed because the demander_segment is the only address an `AgedOut` cancellation can deduce without a flight-side lookup.

**FlightInfo schema** uses owner-relative `[src, dst, direction, transport_mode]` — owner is *always* `src` (drone lives there). PUSH = cargo flows src→dst; PULL = cargo flows dst→src. Drone path src→dst→src in both modes; cargo direction differs. `FlightDirection` (Push / Pull) is distinct from `TransportMode` (Local / Global), which still parameterises energy cost / range.

**Three tick fields**: `dispatch_tick` (drone leaves src), `dst_arrival_tick` (drone at dst), `return_tick` (drone home at src). All three carried explicitly per flight — segments stay mode-agnostic at apply time.

**Four event kinds** (Dispatch / Pickup / Delivery / Return) drove per-segment effects through a single per-segment event processor as landed. Direction and target segment together resolve "which slot to mutate"; the per-flight routing happens once, writing events into each touched segment's apply queue. At HEAD the routing entry point is `SpatialSim::enqueue_flight_events`, and the closed-core extraction split the per-segment apply into the substrate `CoreEffect` queue (`PortWithdraw` / `PortDeposit` / `PortEnergyWithdraw`) plus the drone-private `SchedulerEventKind` queue (`apply_scheduler_event` in `factory_drone::segment_spatial_state`).

**Render registry**: `SpatialSim::active_flights: BTreeMap<(DroneNetworkId, FlightId), ActiveFlight>` (composite key because `FlightId` is network-local). Omitted from the snapshot/save surface and per-world `state_hash` so the registry stays out of the determinism oracle. Public read API: `SpatialSim::active_flights()` / `SpatialSim::flight()`. Auto-cleanup past `return_tick + small_margin`.

**Cancellation**: extended `DemandExpired` with `flight_id`, `disposition: FlightDisposition` (`OwnerKilledOutbound` / `OwnerKilledReturning` / `Converted` / `AgedOut`), `apply_at_tick`, and `new_return_tick: Option<Ticks>` (only `Some` for Converted). Apply path drops disposition-specific kinds of queued events for the flight, re-queues a new Return event if `Some`, clears the demander reservation (except `OwnerKilledReturning`), and updates `active_flights` status. The queued/wire cancellation kind has since been superseded by the self-contained `CancelOp` (composed at emission so apply reads nothing from `active_flights`); `DemandExpired` survives as the synchronous-ingress input to `SpatialSim::apply_demand_expired`.

**Apply-delay knob**: `SpatialSim::drone_pipeline_delay` (default 1 tick, restart-only config set at construction via `SpatialSim::with_pipeline_delay`; no runtime setter; clamped `1..=MAX_DRONE_PIPELINE_DELAY` = 100 at every ingress — construction, snapshot restore, context restore). The scheduler stamps `dispatch_tick = T_decide + drone_pipeline_delay` on every FlightInfo, and `expire_old_demands` / `cleanup_for_removed_station` stamp `apply_at_tick = current_tick + drone_pipeline_delay` on every cancellation (the self-contained `CancelOp` at HEAD). Listen-host runs at the default 1; multi-client servers should set it to ≥ worst-case one-way latency.

**Minimum flight time**: `TransportCostConfig.{local,global}_static_ticks > drone_pipeline_delay` (strictly greater) soft-validated at registration via `SpatialSim`'s internal `warn_transport_cost_config_below_apply_delay`. Equality means the flight's entire duration is in the no-rescind window — cancellation impossible. Configs at or below the floor are accepted but flagged; their flights cannot be cancelled mid-flight.

Wire bumps: `PROTOCOL_VERSION` 6 → 7 (1.6A additive schema), 7 → 8 (1.6E deletion).

### Phase 2 — Per-world snapshot + universe context + research-bitmap propagation ✅ landed
15 PRs (2A–2O) plus a post-merge dead-code sweep shipped between `PROTOCOL_VERSION` 9 and 21. Reduces per-client bandwidth at resync time, decouples universe-level state propagation from the per-world resync path, and lands the universe-tier mutation lifecycle so research state propagates deterministically to partial-subscription clients.

- **§6.5 per-world snapshot ✅** — `WorldSnapshotBundle` ships via `ServerOutput::SendWorldSnapshot`. `Universe::apply_world_snapshot` is the REPLACE applier and returns `Result<Vec<SegmentId>, ApplyWorldSnapshotError>` (2N — no longer panics on a missing world bucket; the returned prior-segment set feeds the spatial sibling `SpatialSim::apply_spatial_world_bundle`). REPLACE clears `ClientServices` observations for both pre-REPLACE *and* bundle segments (2N — was a regression vs. the deleted full-resync path's `*services = ClientServices::new()`). The spatial sibling's `active_flights` evict-then-upsert drops stale entries touching the replaced world. Legacy `SendUniverseSnapshot` deleted in 2L (wire bump 18 → 19).
- **§6.7 `UniverseContext` ✅** — `factory_core::world::UniverseContext` carries the core universe-level boot state (stack-size + slot-limit registries, research caps + blocked bitmap, world metadata, `current_tick`, `next_segment`). The drone/spatial half (transport-cost registry, drone-network roster + generations, `drone_pipeline_delay`, pending cancel applies, `active_flights_projection`, `last_drone_apply_tick`, `assigned_worlds`) rides the sibling `factory_drone::SpatialUniverseContext`, shipped as `ServerOutput::SendSpatialUniverseContext` alongside `SendUniverseContext` (split out by the factory-drone extraction). `Universe::universe_context_snapshot` / `SpatialSim::spatial_universe_context` are the bare extractors; `factory_server::build_universe_context_snapshot` adds the per-recipient filter (sorted-`assigned_worlds` `binary_search` membership, no per-recipient HashSet). `Universe::apply_universe_context` / `SpatialSim::apply_spatial_universe_context` are the REPLACE appliers. **`ServerWelcome.assigned_worlds` ships empty in perpetuity** per the preferred 2B shape — `SendUniverseContext` is the sole subscription-delivery channel. Late-joiners and full-resync clients additionally receive every in-flight `BroadcastUniverseMutationScheduled` immediately after `SendUniverseContext` (2N — closes a window where universe ops scheduled before the connect were applied server-only).
- **§6.4 universe-tier mutation lifecycle ✅** — `UniverseOp` (server-origin only), `UniverseMutationScheduled` / `AppliedUniverseMutation`, `pending_universe_mutations` queue on `ServerSubsystem`, broadcast/apply paths. Apply path uses a `matches!` peek to derive `should_clear_target: bool` (avoids cloning the `PackedBitmap`-carrying op on the hot path; 2N). Op variants:
  - `UniverseOp::SetResearchCap { rt, cap }` (2D) — Approach A wake decoupling: `Universe::set_research_cap` / `remove_research_cap` / `drain_research` no longer auto-wake; the wake fires from 2E's apply path.
  - `UniverseOp::UpdateResearchBlocked { bitmap }` (2E) — server-side detection in `execute_tick_impl` *after* the sim advance (`spatial.tick(universe)`) schedules an op when `proposed_research_blocked_bitmap()` diverges from current. Apply runs revalidate-at-apply on the server (`!SpatialSim::is_client_mirror()`); client trusts the wire value. Both sides wake factories for 1→0 bitmap transitions, computing the wake list *before* the bitmap replace so the new bitmap doesn't need a separate clone (2N).
  - `UniverseOp::{SetSlotLimitConfig, AddSlotLimitConfig, SetStackSizeConfig}` (#143) — the config-registry trio (core slices). `SetSlotLimitConfig` is raise-only (`is_raise_of`; validated at schedule via `ScheduleError::InvalidSlotLimitConfig` and re-validated at apply as the deterministic authority), no-ops-with-warn on an apply-time violation (D5), and wakes every factory + belt in each citing segment on apply (D3). `AddSlotLimitConfig` mints `registry.len()` identically on every peer (read the id after apply — `AppliedUniverseMutation` stays payload-free). `SetStackSizeConfig` is unrestricted (zero-value defensive no-op only). `PROTOCOL_VERSION` +1; `SAVE`/`SPATIAL` untouched.
  - `UniverseOp::{AddWorld, AddWorldSegment}` (#144) — the world/segment lifecycle add-side (`RemoveWorld` landed 3D). Both server-origin, deterministic **read-after-apply** mints (D2, no `UniverseIdMappings`). `AddWorld { coords }` mints via `DenseMap::allocate_with` (id-space-guarded via `add_world_checked`/`can_add_world`; the direct `add_world` stays a panicking wrapper over 617 boot call sites), installs `World.geometry` from `coords` (no spatial hook — D7). `AddWorldSegment { world_id }` is **payload-free** (D1) — an empty `Segment::empty()` shell on the wire, content via the segment tier; every apply read is universe-universal (worlds map + `next_segment` cursor — the **uniformity rule**, D3), re-checks `world_exists` (no-op-warn otherwise), and seeds paired spatial state via the new **`ScheduledApplyHook::on_segment_added`** (D7). Two existing resync seams hardened for the full-resync straddle: **D9** `apply_universe_context` is world-set-authoritative (drops omitted worlds → no ghost), **D10** `ResyncComplete { Full }` clears+rebuilds the retained universe queue (closes refire + cancel-leak). `PROTOCOL_VERSION` 51→52; `SAVE`/`SPATIAL` untouched.
  - (`UniverseOp::Stub` placeholder used in 2C scaffolding was deleted in 2N once the two real variants provided lifecycle test surface.)
- **Phase 2F `cancel_at_tick`** — `Cancelled` carries `cancel_at_tick: Ticks`. Server stamps `min(current + effective_floor(), apply_at_tick - 1)` (2N — the 2F initial shape was `current + 1`, which left no wire-fanout budget for floors ≥ 2). Both sides drop the entry at the same simulation tick. Client drain is range-based (`..=apply_tick`) so a Cancelled queued at a past tick (post-resync replay or wire-latency race) still fires.
- **Phase 2G/2H AwaitingResync gating** — server rejects ingress (`MutationErrorKind::AwaitingResync` etc); client `WorldMutator` / `subscribe_world` short-circuit before the wire. `ClientWorldMut` direct-mutation methods debug_assert on `awaiting_resync` to catch embedder misuse symmetric with the player-input gate (2N).
- **Phase 2J resync stream** — `SendUniverseContext` + per-world `SendWorldSnapshot` + `ResyncComplete` terminator. `ResyncComplete.kind: ResyncKind { Full, SubscribeDriven }` (2O, PV 20 → 21) discriminates the two flavors — replaces the positional "did UniverseContext arrive ahead?" inference. Client buffers state-mutating inputs during AwaitingResync; FIFO drain on `ResyncComplete` filters by `kind`:
  - **Full resync**: discards *every* buffered input whose effective tick ≤ `at_tick` (2N — was previously narrower than `ReceiveTick`, which could re-insert a mutation the bundle had already excluded).
  - **Subscribe-driven**: applies no filter — buffered Scheduled/Cancelled for old worlds are new events that must apply; dedupe-by-handle catches new-world duplicates. The new world's bundle is queued into `SimState.deferred_world_bundles` if `bundle.at_tick > universe.current_tick()` and applied via `apply_deferred_world_bundles_inner` once the cursor catches up via the normal tick pipeline (2O — subscribe-driven `ResyncComplete` no longer `set_current_tick`-jumps the cursor; buffered `ServerTick`s drive old-world segments forward naturally).
  - Subscribe-driven bundles also ship `pending_demand_expired_applies_touching_world` (2N, PV 19 → 20; now a `Vec<CancelOp>` on the paired `SpatialWorldBundle`) so a newly-subscribed world applies queued drone cancellations on the same tick as the server.
- **Subscribe-vs-full-resync discrimination** — `ClientOutput::RequestResync.world_subset: Option<Vec<WorldId>>` (`None` = full, `Some(ws)` = subscribe-driven, skips `SendUniverseContext`).
- **`min_apply_latency` is construction-only** (2O) — `DedicatedServer::with_min_apply_latency` / `ListenHost::with_min_apply_latency` / `ServerSubsystem::new_bare_with_min_apply_latency` / `empty_with_min_apply_latency`. Field is `Ticks` (was `Option<Ticks>`); default is `DEFAULT_MIN_APPLY_LATENCY` = `drone_pipeline_delay + 2` = 3. The paired `DedicatedServer` / `ListenHost` constructors assert the lead-time floor `>= drone_pipeline_delay + 2` against their spatial; the spatial-less `new_bare_with_min_apply_latency` asserts only `>= 1`, with the lead-time floor enforced — and re-validated before every tick/apply (catching a snapshot/restore that drifts the delay) — at `ServerView::new`. Setters deleted. Rationale: variable floors within a session would invalidate the single-slot `pending_research_bitmap_target` guard (schedule order = apply order).
- **`sync_research_blocked_bitmap` is single-player-only** (2O) — 2O enforced this with a runtime panic on client-mirror universes; the factory-drone extraction later removed that assert along with `Universe`'s mirror flag (mirror mode lives on `SpatialSim`), so at HEAD the client-must-not-call contract is a doc-comment contract on the method. Networked clients receive bitmap updates exclusively via `UniverseOp::UpdateResearchBlocked`.
- **Post-Phase-2 dead-code sweep** (commit `7836c3b`) — `Universe::from_snapshot_client` removed (the wire feed `ReceiveUniverseSnapshot` was deleted in 2L); `from_snapshot_with_mode` helper folded back into `from_snapshot`. Closes the first bullet of Phase 3 (§6.6) ahead of schedule. Also drops four unused `BatchExecutionMetrics` getters, two unused `custom(name)` macro rules, and `ClientView::apply_commit_cache_effects` (no callers).

Exit criteria met: a partial-subscription client resyncs via `UniverseContext` + one `WorldSnapshot` per subscribed world; per-world `state_hash` matches under steady-state mutation traffic. The richer impl-notes variant — bitmap-flip events driven by unsubscribed worlds' research production — is a Phase-3 follow-up that requires production-capable segments + cap-tuning + segment broadcast wiring.

### Phase 3 — Per-world local simulation scope ✅ landed
Subscription is now both a broadcast filter (Phase 1) **and** a destructive lifecycle: client unsubscribe drops the world from the local universe entirely, and server-driven `UniverseOp::RemoveWorld` destroys a world authoritatively with full station-removal cascade. Seven sub-PRs (3A–3G) shipped between `PROTOCOL_VERSION` 21 and 22.

- **§6.6 client unsubscribe drops the world ✅** — `Universe::remove_world_cache(world_id) → Option<RemovedWorldCache>` is the non-destructive primitive (3A). Drops `worlds[W]` + `segment_to_world` entries; `drone_networks` and `active_flights` survive (render-only registry; readers no-op on missing segments). Post-extraction, `SpatialSim::remove_world_cache` wraps the core primitive and additionally drops the removed segments' `SegmentSpatialState` in lockstep. `ClientInput::ReceiveWorldUnsubscribed` handler now calls `remove_world_cache` + `on_world_removed_inner` (3C) to scrub `assigned_worlds`, `scheduled_mutations`, `scheduled_power_topology`, `handle_mappings` (+ parallel `handle_mapping_apply_ticks`), `OverlayService`, `PendingConstructions`, and per-segment `ClientServices` caches.
- **§6.6 destructive `UniverseOp::RemoveWorld` ✅** — server-origin universe-tier op (3D). Apply path: `SpatialSim::cascade_drone_state_for_removed_world(W)` (cleanup-for-removed-station per station in each segment, filtered for intra-W cancellations) → `remove_world_cache(W)` → per-affected-client `assigned_worlds` scrub + `SendWorldUnsubscribed { reason: WorldRemoved }`. Client-side `apply_universe_op(RemoveWorld)` is `SpatialSim::is_client_mirror`-gated: server runs the cascade, client just calls `remove_world_cache` (Phase 1.5 server-authoritative drone subsystem contract; cross-world cancellations flow via the normal wire path). Client's `WorldUnsubscribed { reason: WorldRemoved }` handler triggers the same `on_world_removed_inner` bookkeeping scrub as the user-initiated path. Known limitation: client's `drone_networks` retains stale `pending_demands` / `pending_dispatches` / `supplier_cache` entries for removed-world stations; harmless (no scheduler on client) and rebuilt on next full resync.
- **§6.5 Phase-2 follow-ups bundled ✅** — Phase-2's `overlay-reset-on-resync` and `pending-constructions-rehydration` closed by 3B. `PendingOp` gained a `segment_id: SegmentId` field; `OverlayService::drop_for_segments` + `PendingConstructions::drop_for_segments` clear entries per affected segment set. Hooks: `apply_world_snapshot_bundle_immediate_inner` (per-world REPLACE) and `handle_universe_context_inner` (full-resync wholesale clear — restores the legacy `ReceiveUniverseSnapshot` semantics deleted in Phase 2L).
- **§6.5 wire additions ✅** — `WorldUnsubscribed.reason: UnsubscribeReason { UserRequested, WorldRemoved }`. `ClientRequestId::NONE` sentinel for server-originated emissions (`reason = WorldRemoved`). `PROTOCOL_VERSION` 21 → 22 (3D).
- **§6.6 multi-world test harness ✅** — `dispatch` helper + `build_three_world_universe` scaffold in `multi_world_state_hash_tests` exercise the full client/server output surface (Welcome, UniverseContext, WorldSubscribed, SendTick, Broadcast{Segment,Universe}Mutation{Scheduled,Applied}, WorldSnapshot, ResyncComplete). Continuity test (`partial_subscription_keeps_per_world_state_hash_in_lockstep_under_traffic`) runs a 3-world / 1-client setup with cross-world mutation traffic over ~100 ticks; asserts hash lockstep at every `CHECKSUM_INTERVAL_TICKS` boundary. Reusable for the deferred drone-subsystem regression tests.

Exit criteria met: client unsubscribe + server-driven world destruction both work end-to-end; per-world `state_hash` matches under sustained mutation traffic for the subscribed world; unsubscribed worlds stay skeletal on the client (metadata via `UniverseContext`; subscribe-driven resync intentionally does not re-ship context, so welcome-time is the single authoritative topology source — `build_universe_context_snapshot` keeps `worlds` unfiltered by `assigned_worlds` for this reason).

### Phase 4 — UX hardening
Bootstrap-grace state (only if observed need), spectator demotion, subscribe-time auth/policy gates.

## 6. Per-gap design notes

### 6.0 (Phase 0) Tiered mutation wire types ✅ landed

The wire types are tiered: segment via `SegmentMutationRequest`, world via `WorldMutationRequest`. The handle index family-tags via `AppliedMappings::{Segment, World, Universe}`, recording source scope as a typed field on `HandleIndexEntry::Applied` (a fourth `SpatialSegment` arm was added later for the spatial-wire mutation family).

**Naming convention** (carried forward for future tiers): `<Scope>MutationRequest` / `<Scope>MutationScheduled` / `Applied<Scope>Mutation` / `<Scope>MutationRejected` for lifecycle types; `<Scope>Op` for the inner op enums. Scopes are `Segment` (`segment_id` field), `World` (`world_id` field), `Universe` (no scope field; broadcast to all). `WorldOp` today contains only the `PowerTopology(PowerTopologyOp)` variant but is named for the tier so future world-scoped ops fit symmetrically.

**Naming overlap resolved:** the per-world client facade was renamed `WorldMutationClient` → `WorldMutator` to free up the `WorldMutation*` namespace for the wire tier.

### 6.1 Subscribe protocol ✅ landed

`SubscribeWorld` / `UnsubscribeWorld` from client; `WorldSubscribed` / `SubscribeRejected` / `WorldUnsubscribed` from server. `assigned_worlds` per client; subscribe appends, unsubscribe removes. Welcome-semantics is flipped: `ServerWelcome` ships empty `assigned_worlds`; client drives subscription explicitly. `AssignClient` removed; `ClientConnected` is the boot ingress.

Open question still pending a real Bevy/Godot client: auto-subscribe at welcome to a default world for single-world clients? Current answer: no.

### 6.2 Broadcast filtering by subscription ✅ landed

Same predicate at every fan-out point — Schedule, Cancel, and Applied for both segment and world tiers. `world_for_segment(seg) ∈ assigned_worlds` for the segment family; `world_id ∈ assigned_worlds` for the world family. Filtering does not change which entries the server applies (computed once over all worlds), only each client's view.

| Broadcast | Client effect | Filter? |
|---|---|---|
| `BroadcastSegmentMutationScheduled` | client queues for local apply at `apply_at_tick` | yes |
| `BroadcastCancelled` | client drops the queued schedule | yes (must mirror Scheduled) |
| `SendTick.segment_mutations_applied` | client cross-checks `id_mappings` for early drift detection; emits `ClientOutput::SegmentMutationApplied` for embedder UI | yes (must mirror Scheduled) |
| `BroadcastWorldMutationScheduled` / `SendTick.world_mutations_applied` | analogs (cancel rides the unified `BroadcastCancelled` row above) | yes |

**Consistency invariant** (preserved going forward): if a client doesn't receive `BroadcastSegmentMutationScheduled` for handle H, it must not receive `Cancelled` or `segment_mutations_applied` for handle H either. New broadcast points must use the same predicate.

**Phase 2 addition: explicit `cancel_at_tick` on `BroadcastCancelled`.** Pre-Phase-2, cancel applied "on receipt" — different clients cancelled at different wall-clock instants depending on their RTT, even though tick-number lockstep was preserved. Phase 2 added `cancel_at_tick: Ticks` to the wire, computed server-side (as landed: `min(current + effective_floor(), apply_at_tick − 1)` — see Phase 2F in §5) and validated `cancel_at_tick < scheduled.apply_at_tick` (otherwise `CancelError::TooLate`). Both sides apply at `cancel_at_tick`, synchronizing visible cancellation across all clients (matches the apply-at-tick discipline; closes a race where late cancels could fire after the original applied on some clients).

### 6.3 Same-segment cross-batch ref containment ✅ landed

**Design rule (preserved):** Cross-batch refs (`PendingInScheduled { handle, op_index }`) are **same-segment**. There is no use case for cross-segment cross-batch refs: a `SegmentMutationRequest` is single-segment, the `SegmentIdMappings` produced by a batch are local to that one segment, and cross-segment coordination uses pre-allocated `ConnectionBuffer` ports. Same-world is automatic since segments are world-scoped.

**Implementation:** `AppliedMappings::Segment { segment_id, .. }` carries scope structurally. The resolver enforces same-segment at apply time; cross-segment refs surface as `SegmentMutationErrorKind::CrossSegmentRef`; cross-tier refs surface as `SegmentMutationErrorKind::CrossScopeRef`.

**World/universe family enforcement.** `WorldOp` today carries only `PendingInBatch`, not `PendingInScheduled` — so cross-batch refs across world-scope batches don't exist. Same-world enforcement on the world tier is conditional on `PendingInScheduled` ever landing for that family (likewise `UniverseOp`). The cross-scope reject defends preemptively: a segment batch whose `PendingInScheduled` resolves to a `World { .. }` mappings entry surfaces `CrossScopeRef`, regardless of whether intentional cross-tier refs ever land.

**Adjacent concern: `SegmentId` ABA.** If a `SegmentId` is reusable inside the handle-index GC window, the same-segment check passes structurally but actually points at a different segment. Tracked separately (`segment-id-aba-audit`, under the #137 wire-ABA umbrella) — audit first, guard only if reachable.

### 6.4 Universe-level mutation API audit ✅ landed (audit; Phase 2 landed the research ops; config registries #143 ✅ + world lifecycle #144 ✅ + drone-network lifecycle #145 ✅ — the family is complete)

Audit doc: [`universe-mutation-audit.md`](universe-mutation-audit.md). The audit catalogues every universe-level mutable state slice (worlds, segment lifecycle, slot/transport/stack-size config registries, research caps, drone-network lifecycle, drone-network → cost-config mapping) with current mutators, default origin policy, and gen-tracking decisions.

**Wire shape:** universe-level mutations are `UniverseOp` variants. **Server-origin only** — no `UniverseMutationRequest` / `Rejected` types; the lifecycle is `schedule_server_universe_mutation(op)` → `UniverseMutationScheduled` → `AppliedUniverseMutation`. `AppliedMappings::Universe` is the placeholder arm that already exists — landed as a bare unit arm (no `UniverseIdMappings` type); a mappings payload gets added only when a slice needs cross-batch refs.

**Phase 2 landed**:
- The universe-tier scheduling/broadcast/apply scaffolding (`UniverseMutationScheduled` / `AppliedUniverseMutation` lifecycle messages — no client-origin `Request`/`Rejected` types since the tier is server-origin; `pending_universe_mutations` queue on `ServerSubsystem`, server's apply-at-tick handler).
- `UniverseOp::SetResearchCap { rt, cap: Option<u64> }` — server-origin (game logic on server).
- `UniverseOp::UpdateResearchBlocked { bitmap }` — server-origin, fired when the `proposed_research_blocked_bitmap` detection sees a flip.

These are the simplest possible universe-mutation ops (single field, predictable side-effects) and validate the lifecycle. The per-family slices under the #138 epic have all landed — config registries (**#143** — the **core** slot-limit + stack-size slices **✅**), world lifecycle (**#144 ✅**), drone-network lifecycle (**#145 ✅**); the families and their ops:

- config registries (#143, **✅ landed**): `SetSlotLimitConfig` (raise-only in v1, D3 wake sweep on apply), `AddSlotLimitConfig` (deterministic `registry.len()` mint), `SetStackSizeConfig` (unrestricted). The transport-cost registry is spatial-resident post-#187, so `Set/AddTransportCostConfig` moved to the spatial wire family under **#145** (out of `UniverseOp` scope).
- world lifecycle (#144, **✅ landed**): `AddWorld { coords }` (deterministic `DenseMap::allocate_with` mint, read-after-apply, id-space-guarded), `AddWorldSegment { world_id }` (**payload-free** empty shell — content rides the segment tier — with the D3 uniformity rule + `on_segment_added` spatial seed) (`RemoveWorld` already landed Phase 3D). Add-side makes the op stream the steady-state topology channel; D9/D10 harden the full-resync straddle.
- drone-network lifecycle (#145, **✅ landed**): `SpatialUniverseOp::{AddTransportCostConfig, SetTransportCostConfig, AddDroneNetwork, SetDroneNetworkTransportCostConfig, RemoveDroneNetwork}` — **spatial-resident post-#187, so the family rides the spatial scheduled lane** (a new `SpatialAddonScheduled::Universe` arm; `SPATIAL_PROTOCOL_VERSION` 40→42, `PROTOCOL`/`SAVE` untouched), mirroring this lifecycle shape at the spatial tier with its own uniformity rule and the #142 wire-ABA generation gate on the network-addressed ops. Remove = server-only demand-expiry sweep + shared structural drop; in-flight flights complete untouched; demand-gen network-liveness gate; free-list-faithful resync/restore installs. Details + the #234 pre-existing restore gap: [`universe-mutation-audit.md`](universe-mutation-audit.md) §"Spatial-tier ops"
- spatial-**segment** station config (#236, **✅ landed**): `SpatialSegmentOp::{SetStationDroneCount, SetStationPowerSource}` gained the server-origin sibling `ServerSubsystem::schedule_server_spatial_segment_mutation` (+ `DedicatedServer` / `ListenHost` forwarders) alongside its existing client lane — pure plumbing onto the `SpatialAddonScheduled::Segment` lane (`request_id: 0`, `origin: Server`, in-process-cancellable only; zero wire change, zero version bump), completing the per-tier server-origin ingress matrix (segment / world-power-topology / universe / spatial-universe / spatial-segment).

**Origin: server-only, uniformly.** All universe-tier mutations originate in server-side game logic and are injected via `ServerSubsystem::schedule_server_universe_mutation`. There is no client-origin wire path for universe mutations — player intent (e.g., spend research points to unlock tech X) flows through embedder-specific channels first, where server-side game logic validates the intent and decides whether to fire the universe mutation.

### 6.5 (Phase 2) Per-world snapshot

**Goal:** subscribing to one world out of N transfers ~1/N of the per-world data, not the full universe. Per-world `state_hash` continuity is preserved end-to-end under sustained mutation traffic (including universe-tier mutations from §6.4).

**Wire shape.** New `WorldSnapshotBundle` ships in a new `ServerOutput::SendWorldSnapshot` output. After Phase 2, `SendUniverseSnapshot` is no longer emitted by the server. Phase 3 then decommissions the deeper `from_snapshot_client` rehydrate path on the client.

```rust
pub struct WorldSnapshotBundle {
    pub world_id: WorldId,
    /// The World subset: power networks, generation sidecar, power node graph,
    /// energy buffers, passive consumers, generators,
    /// power cycles. Same shape as factory_core::world::snapshot::WorldSnapshot.
    pub world: WorldSnapshot,
    /// Segments owned by this world. Universe-scoped SegmentId still globally
    /// unique; segment_to_world routing follows from world_id.
    pub segments: Vec<(SegmentId, Segment)>,
    /// Tick at which this snapshot was taken; client uses this as the
    /// resync cursor for filtering subsequent broadcasts.
    pub at_tick: Ticks,
    /// Pending mutations targeting this world, filtered via §6.2's predicate.
    pub pending_segment_mutations: Vec<SegmentMutationScheduled>,
    pub pending_world_mutations: Vec<WorldMutationScheduled>,
    /// Handle index entries reachable via PendingInScheduled refs from the
    /// included pending mutations. §6.3's same-segment design rule guarantees
    /// these are all in this world.
    pub handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>,
}
```

**Per-world snapshot extraction.** New free function `build_world_snapshot_bundle(universe, server, world_id) -> Option<WorldSnapshotBundle>` in `factory-server` (parallel to the then-existing `build_snapshot_and_pending_mutations`, since deleted along with the legacy full-universe snapshot path; the universe doesn't directly know about pending mutations). Reuses the existing per-world `World::snapshot()` for the power half; adds segment extraction via `World::segment_ids_cache`; filters pending mutations via §6.2's predicate; collects handle-index entries reachable from those pending mutations' cross-batch refs.

**`apply_world_snapshot` is REPLACE, not insert.** New `Universe::apply_world_snapshot(bundle)` API. The world being snapshotted may already exist on the client (welcome shipped a placeholder via `UniverseContext`, or a prior subscribe populated it). Replace semantics:
- Remove all existing `World.segments` for that world; remove their `segment_to_world` entries.
- Replace `World`'s power half (networks, sidecar, node graph, buffer arrays, etc.) entirely from `bundle.world`.
- Insert `bundle.segments` fresh; rebuild derived state per segment; rewire `segment_to_world`.
- Drop any prior client-side scheduled mutations / handle mappings that target this world (the bundle's `pending_*` and `handle_id_mappings` are the new source of truth).

Rationale: an additive insert would leave stale segments/routes/power/queues hashed in.

**Resync batch boundary.** A resync ships `UniverseContext` (full resync only) + 1..N `WorldSnapshotBundle`s + a final `ServerOutput::ResyncComplete { at_tick, worlds: Vec<WorldId>, assigned_worlds: Vec<WorldId> }` terminator. The empty-subscribe resync still ships the terminator with `worlds: []`. **The terminator carries `at_tick` AND authoritative `assigned_worlds` on every resync flavor** — both subscribe-driven and full — so the client always has the cursor and the authoritative subscription set regardless of which path emitted the bundle.

**Cursor advance on `ResyncComplete`.** As landed (revised by 2O — the original design set the cursor unconditionally): only a **full** resync sets `Universe.current_tick = at_tick` and `last_drone_apply_tick = at_tick` before draining the buffer; a **subscribe-driven** resync leaves both untouched — old-world segments sit at the pre-resync cursor and buffered `ServerTick`s advance them naturally, while the new world's bundle defers via `deferred_world_bundles` until the cursor reaches its `at_tick` (see Phase 2 in §5). Apply order: install bundles → set cursor from `at_tick` (full only) → reconcile `assigned_worlds` → drain buffer.

**Resync-while-server-keeps-ticking: client catches up.** **The server does not pause its tick loop during a resync** (it would stall every other client). The client tolerates the temporal gap by buffering incoming `ServerTick`s during `AwaitingResync` and draining them after the snapshot lands.

Algorithm:
1. Client emits `RequestResync`. Transitions to `AwaitingResync`. Allocates a buffer for state-mutating inputs.
2. While `awaiting_resync == true`, **every state-mutating ClientInput is buffered instead of applied** — `ReceiveTick`, `ReceiveSegmentMutationScheduled`, `ReceiveWorldMutationScheduled`, `ReceiveUniverseMutationScheduled`, `ReceiveCancelled`, `ReceiveWorldSubscribed`, `ReceiveWorldUnsubscribed`. Resync-bundle inputs (`ReceiveUniverseContext`, `ReceiveWorldSnapshot` and their `ReceiveSpatial*` siblings, `ReceiveResyncComplete`) are handled immediately. Pure-rejection inputs (`Receive*MutationRejected`, `ReceiveSubscribeRejected`) are pass-through (they don't mutate sim state).
3. Server takes snapshot at `T_snap = universe.current_tick()` (between ticks; represents start-of-`T_snap` / end-of-`T_snap-1` state). Emits `SendUniverseContext` (full resync only) + `SendWorldSnapshot`s + `ResyncComplete { at_tick: T_snap, worlds: [...] }`.
4. Server **continues ticking** during snapshot transit. Each subsequent tick produces a `ServerTick(T_snap+1)`, `ServerTick(T_snap+2)`, … emitted into the same ordered transport queue *behind* the snapshot.
5. Client applies snapshot bundle in order. On `ResyncComplete`, the client's universe is at start-of-`T_snap`.
6. **Drain the buffer to catch up.** For each buffered `ServerTick(N)`:
   - If `N ≤ T_snap`: discard (already represented in the snapshot).
   - If `N > T_snap`: apply normally — drone outputs, mutation broadcasts, run the sim one tick (`SpatialSim::tick`). This advances client by one tick per buffered envelope.
7. After draining, client's `current_tick` matches the most recent `ServerTick.tick` it has seen. Set `awaiting_resync = false`. Resume normal tick processing.
8. Subsequent `ServerTick`s (still arriving from the server's ongoing ticking) apply at the live cadence as usual.

**The client must run ticks faster than the server during the catch-up window.** Buffer size is bounded by the wall-clock gap between `RequestResync` send and `ResyncComplete` apply, times the server's tick rate. For a 200 ms snapshot transit at 32 TPS, that's ~6–7 ticks of buffer; for a 1 s pause it's ~32 ticks. Catch-up requires the client to run at >server-rate until the buffer drains. Memory cost: each buffered `ServerTick` is the same size as a live one (segments-and-mutations dependent; tens to hundreds of KB typical), so a few MB at most.

**Catch-up failure: fresh snapshot fallback.** If the client can't drain the buffer within `LIVENESS_TIMEOUT_TICKS` of receiving `ResyncComplete`, the server's drift check (which keeps using `acked_tick`) trips and triggers another resync. This is the natural failure recovery — no separate machinery. `acked_tick` resets to the server's `current_tick` at the moment `ResyncComplete` is emitted, giving the client a fresh full window to catch up.

**Why not Option 1 (pause the sim during resync)?** Pausing the tick loop while *any* client is in `AwaitingResync` is simpler — no buffering, no catch-up — but it stalls every other client for the duration of the slowest resync. In a populated multi-client session, one slow client would freeze the world. Option 2 (catch-up) keeps the server at native tick rate and only the resyncing client absorbs the cost. **Option 1 is deferred as a future opt-in**: a per-server flag `pause_on_resync: bool` could let a single-client / dev / debug deployment trade fairness for simplicity. Not in Phase 2.

**Subscribe vs. full resync are different paths.** §6.7 promises subscribe doesn't re-ship configs. Two distinct triggers:
- **Subscribe-driven**: client just added world W. Server ships only `SendWorldSnapshot { W }` + `ResyncComplete { at_tick, worlds: [W] }`. **No `SendUniverseContext`** — the client already has it from welcome / last full resync, and the universe-mutation lifecycle has kept it current.
- **Full resync** (checksum-mismatch, or client requests with `local_checksum=None` indicating "I have nothing"): server ships `SendUniverseContext` + per-subscribed-world `SendWorldSnapshot`s + `ResyncComplete`.

The client signals which it wants via `RequestResync { at_tick, local_checksum, world_subset: Option<Vec<WorldId>> }` — `None` for a full resync, `Some(ws)` for a subscribe-driven partial. Phase 2 wires this discrimination.

**Snapshot trigger flow (subscribe-driven path).**
1. Client sends `SubscribeWorld { world_id }`.
2. Server adds world to `assigned_worlds`, replies `WorldSubscribed`.
3. Client (auto-emit) sends `RequestResync { at_tick, local_checksum: None, world_subset: [world_id] }`.
4. Client transitions to `AwaitingResync` and starts buffering `ServerTick`s.
5. Server ships `SendWorldSnapshot { bundle }` for each world in `world_subset` + `ResyncComplete { at_tick, worlds: world_subset }`.
6. Client applies bundles in order, drains buffered ticks against the new state, transitions to `Healthy`, resumes tick acks.

**State-hash continuity.** Per-world `state_hash` (`Universe::world_state_hash`, paired post-extraction with `SpatialSim::world_state_hash`) is computed against per-world data only — drone networks aren't part of any world's hash. After applying a `WorldSnapshotBundle`, `client.world_state_hash(W) == server.world_state_hash(W)` must hold for any world `W ∈ assigned_worlds` *under continued mutation traffic across all worlds*. The cross-world propagation gap (research bitmap flips driven by accumulator hits in unsubscribed worlds) is closed by §6.4's universe-mutation lifecycle (§6.7): the bitmap flip rides as a server-origin universe mutation with `apply_at_tick`, so client and server flip in lockstep regardless of which worlds the client owns.

Universe-level `state_hash` (over `UniverseSnapshot`) is no longer meaningful for partial-subscription clients — it's a server-only debug oracle. Server checksums (`world_checksums` in `ServerTick`, plus the post-extraction `SpatialTick.spatial_world_checksums` sibling) are already per-world and filtered by `assigned_worlds`; nothing else changes.

**Drone networks ride with the context channel (`SpatialUniverseContext` post-extraction), not per-world.** They are universe-scoped and, after Phase 1.5, server-authoritative; client needs them for station→network grouping but does not run the scheduler. Per-world snapshots carry no drone-network state (the per-world spatial slice rides the paired `SpatialWorldBundle`).

**Wire break.** Phase 2 lands `SendUniverseContext` + `SendWorldSnapshot` + `ResyncComplete` + universe-mutation lifecycle ops, and removes `SendUniverseSnapshot` / `ReceiveUniverseSnapshot` in one `PROTOCOL_VERSION` bump (Phase 1.6 also bumps; ordering between the two phases dictates the final number).

### 6.6 (Phase 3) Per-world local simulation scope

The user-facing aspiration ("client runs only its subscribed worlds in parallel") implies the client's local `Universe` contains *only* subscribed worlds. After Phase 1.5 + Phase 2 the wire shapes and authoritative-state contracts exist; Phase 3 closes the residual rehydrate / lifecycle gaps.

**What's already solved (Phase 1.5 + Phase 2).**
- Drone networks are server-authoritative; client never runs the scheduler. Cross-segment cargo / returns / dispatches arrive on the wire. ([`drone-subsystem.md`](drone-subsystem.md))
- `WorldSnapshotBundle` wire shape exists; `Universe::apply_world_snapshot` materializes one world at a time on the client. (§6.5)
- `UniverseContext` ships universe-level state independently of any specific world. (§6.7)
- Broadcast filtering ensures the client only receives mutation traffic for `assigned_worlds`. (§6.2)

**What Phase 3 lands.**

1. ~~**Decommission the full-universe rehydrate path on the client.**~~ ✅ Closed by the post-Phase-2 dead-code sweep (commit `7836c3b`). `Universe::from_snapshot_client` was removed once the wire feed `ReceiveUniverseSnapshot` was deleted in 2L; `from_snapshot_with_mode` collapsed back into `from_snapshot`. Client universe is built incrementally: empty `Universe::new_client()` → `apply_universe_context` (welcome) → `apply_world_snapshot(W)` (each subscribe). `Universe::from_snapshot` is retained for save/load and listen-host.

2. **World removal API split across `Universe` and `NetworkedClient`.** Pending queues, handle mappings, render overlays, pending constructions, and cache services live in client-side bookkeeping, not `Universe`. The cleanup is therefore two separate APIs:
   - **`Universe::remove_world_data(world_id)`** — the universe slice. Removes `worlds[world_id]` (the `World` struct + its segments), `segment_to_world` entries for those segments. **Drone networks survive** (universe-scoped; some may have stations in remaining worlds).
   - **`NetworkedClient::on_world_removed(world_id)`** (or equivalent inner free fn) — the client-side bookkeeping. Drops `sim_state.requests.scheduled_mutations` / `scheduled_power_topology` entries targeting that world, drops `handle_mappings` entries whose `AppliedMappings::Segment { segment_id, .. }` belongs to the removed world, drops `OverlayService` entries for that world, drops `PendingConstructions` for that world, drops any `ClientServices` cache entries.

   Both fire from the `WorldUnsubscribed` ack handler. Auto-remove on `WorldUnsubscribed` mirrors auto-`apply_world_snapshot` on `WorldSubscribed`.

3. **Server universe still holds everything.** Phase 3 is a *client-side* scoping change. The server's `Universe::snapshot()` still produces the full universe for save/load and admin tooling.

4. **State-hash continuity test.** New integration test:
   - server has worlds A, B, C
   - client subscribes to A only → `apply_universe_context` + `apply_world_snapshot(A)`
   - run N ticks of mixed mutation traffic across all worlds
   - assert `client.world_state_hash(A) == server.world_state_hash(A)` at every checksum tick
   - assert client universe contains *only* world A (`worlds.iter().count() == 1`)
   - server still produces correct hashes for B, C; client never observes them

5. **Listen-host stays full-universe.** `ListenHost` shares a single `Universe` between in-process client and server; subscribe-on-add ensures every world it owns segments in is in `assigned_worlds`. Phase 3 doesn't touch this — the listen-host's local client always has every world by construction.

**Phase 3 exit criteria.**
- Integration test above passes.
- ~~`factory-client` no longer references `SendUniverseSnapshot` or `from_snapshot_client`.~~ ✅ Met by the post-Phase-2 dead-code sweep (commit `7836c3b`).
- `cargo nextest run --features sanity-check` passes with the partial-subscription client.
- Per-world `state_hash` matches across server and client for every subscribed world after sustained mutation traffic.

**Out of scope for Phase 3.**
- Worker-thread parallelism scoped to subscribed worlds. Today's `SimulationPool` partitions by `segment_id % worker_count`; client universe with one world has fewer segments and therefore fewer workers active. No code change needed; the existing partition handles a sparse universe transparently.
- Resubscribe optimization (avoiding a full re-snapshot if the client already had the world). Defer until measured need.
- Cross-world-while-unsubscribed mutation ordering. Phase 2's `UniverseContext` resync re-establishes config / research state on resubscribe; world-scoped state is shipped fresh.

### 6.7 (Phase 2) Universe-level state propagation

Universe-level state has two propagation channels in Phase 2:

1. **`UniverseContext`** — one-shot **boot state**, shipped at welcome (and on full resync). Carries the universe-level state every client needs to construct a client-mode universe. **Idempotent** — applying twice produces the same client universe.
2. **Universe-tier mutation lifecycle** (§6.4 scaffolding pulled forward) — **steady-state propagation**. After welcome, every change to universe-level state rides as a server-origin `UniverseMutationScheduled` with `apply_at_tick`. Both server and client apply at the agreed tick, in lockstep.

The two channels are mutually exclusive: anything that can change after welcome must ride the mutation lifecycle, *not* a re-shipped `UniverseContext`. `UniverseContext` is only re-shipped on a full resync (checksum-mismatch / first-time client) — never on a routine subscribe.

#### `UniverseContext` payload

```rust
pub struct UniverseContext {
    pub current_tick: Ticks,
    pub stack_size_config: StackSizeConfig,
    pub slot_limit_registry: SlotLimitConfigRegistry,
    pub transport_cost_registry: TransportCostConfigRegistry,
    pub research_caps: DenseMap<ResearchTypeId, u64>,
    pub research_blocked_bitmap: PackedBitmap,
    /// Server-authoritative drone networks. Client treats these as opaque
    /// state for station→network grouping (per drone-subsystem.md §7) and
    /// state-hash continuity; client never reads internals past the
    /// public API surface.
    pub drone_networks: Vec<(DroneNetworkId, DroneNetwork)>,
    pub drone_network_generations: Vec<u16>,
    pub network_config_ids: Vec<(DroneNetworkId, TransportCostConfigId)>,
    /// World metadata only — coords + id, no segments / power / pending.
    /// Per-world data ships via SendWorldSnapshot on subscribe.
    pub worlds: Vec<(WorldId, WorldCoords)>,
    /// Universe-level monotonic counter for SegmentId minting.
    pub next_segment: usize,
    /// Server's last_drone_apply_tick at snapshot. Reseeds client cursor.
    pub last_drone_apply_tick: Ticks,
    /// Authoritative subscription set per the recipient client.
    /// Client overwrites local mirror on apply.
    pub assigned_worlds: Vec<WorldId>,
    /// Pending universe-mutation lifecycle entries so a fresh
    /// resync client doesn't miss in-flight cap changes / bitmap updates.
    pub pending_universe_mutations: Vec<UniverseMutationScheduled>,
    pub universe_handle_id_mappings: Vec<(ScheduledMutationHandle, UniverseIdMappings)>,
    /// Render-only projection of in-flight drones at snapshot time,
    /// filtered to flights touching recipient's assigned_worlds.
    /// Client populates the active-flights registry from this on apply.
    pub active_flights_projection: Vec<ActiveFlight>,
}
```

**As-landed deltas vs. this sketch** (design-of-record above; current shape differs):
- The factory-drone extraction split the drone/spatial fields (`transport_cost_registry`, `drone_networks`, `drone_network_generations`, `drone_pipeline_delay`, pending cancel applies, `last_drone_apply_tick`, `active_flights_projection`, `assigned_worlds`) into the sibling `factory_drone::SpatialUniverseContext`, shipped as `ServerOutput::SendSpatialUniverseContext` alongside `SendUniverseContext`.
- `network_config_ids` is not carried — `SpatialSim::apply_spatial_universe_context` derives it from `DroneNetwork::transport_cost_config_id`, keeping cache and networks impossible to disagree.
- The pending universe-mutation entries are not context fields: in-flight ops replay as `BroadcastUniverseMutationScheduled` immediately after `SendUniverseContext` (see Phase 2 in §5), and no `UniverseIdMappings` type landed (no universe op allocates IDs yet).

**Notable absences vs. the original design:**
- **No `research_accumulator`.** It's an eventually-consistent advisory value (per [`multiplayer.md`](multiplayer.md) §"Eventually-consistent advisory state") — the server has authoritative state; the client doesn't need a starting value to drive determinism. Embedders that want to render a research-progress bar can read the value via a separate non-determinism-critical feed (out of scope for Phase 2).
- **No incremental config changes.** All universe-level changes ride the mutation lifecycle below.

**`apply_universe_context` semantics:** REPLACE, not preserve. `Universe::apply_universe_context(context)` overwrites every field including `World.coords` for existing worlds. Idempotent if the context value matches existing state; **destructive** otherwise (intended — boot state is authoritative). Documented as "this is a boot/full-resync API, not for incremental changes". The existing `Universe::ensure_world` (which preserves coords) stays as the *internal* primitive but is not the apply-context entry point.

#### Universe-tier mutation lifecycle (§6.4 scaffolding)

Mirrors segment and world tiers (server-origin only):
- `ServerSubsystem::schedule_server_universe_mutation(op, delay)` — the only entry point. No client-origin wire request for universe ops.
- `UniverseMutationScheduled { handle, apply_at_tick, op }` — broadcast to all clients (universe-tier filter is universal; universe state is universe-level).
- `AppliedUniverseMutation { handle, apply_at_tick }` — applied-path broadcast (landed without an `id_mappings` payload; no universe op allocates IDs yet).
- (No `UniverseMutationRequest` / `UniverseMutationRejected` types — the tier is server-origin only; nothing to request, nothing to reject.)

Apply-at-tick discipline matches segment/world tiers: server picks `apply_at_tick = current_tick + max(delay, effective_floor())`. The floor absorbs RTT.

#### Phase 2 universe-mutation ops

Two op variants land in Phase 2 as the proof-of-life:

**`UniverseOp::SetResearchCap { rt: ResearchTypeId, cap: Option<u64> }`** — **server-origin only**. Game policy on the server (research-tree logic) decides when to raise/lower a cap and invokes `ServerSubsystem::schedule_server_universe_mutation`. There is no client-origin path on the wire — player intent flows through embedder-specific channels first, then through server validation, then onto the universe-mutation lifecycle.
- Apply path: `Universe::set_research_cap(rt, cap)` (or `remove_research_cap` for `None`). **Cap-only update — no wake side effect.** This was a behavior change from the pre-Phase-2 `set_research_cap`, which woke immediately; see "Wake decoupling" below.

**`UniverseOp::UpdateResearchBlocked { bitmap: PackedBitmap }`** — server-origin, derived.
- Server-side detection: **after** the per-tick sim advance (`spatial.tick(universe)`) in `execute_tick_impl` (so `current_tick` has already advanced past the in-flight apply window), the server computes `Universe::proposed_research_blocked_bitmap()` (pure read of caps + accumulator). If proposed differs from currently-applied bitmap AND no pending UpdateResearchBlocked op already targets the proposed bitmap, server schedules one with `apply_at_tick = current + apply_delay`. The detection runs after the tick rather than before it so the op lands on a tick whose apply queue has not been drained earlier in the same call — scheduling before the tick would either strand the op or require a second apply pass within the tick. See `factory-server/src/lib.rs` `execute_tick_impl` for the canonical ordering.
- Apply path **revalidates at apply time**: recompute proposed bitmap; if bundled value matches, apply (replace bitmap, find 1→0 transitions, call `wake_research_factories(rt)` per type). If bundled is stale (state changed during the window — e.g., another cap change or drain), drop the op (no-op). Server's next-tick detection schedules a fresh op with the correct bitmap. Self-healing.
- Server itself queues the op locally — does **not** apply the bitmap immediately. Both server and client run ticks `[T, apply_at_tick)` with the *old* bitmap. **Soft-cap effect** during the window: server's full-universe accumulator advances past the cap (the overshoot value is server-only), but the per-world simulation runs deterministically on both sides because both use the same applied bitmap. The `research_accumulator` itself is server-internal advisory state; partial-subscription clients don't track it. The determinism oracle is the per-world `state_hash`, not the accumulator value. See [`multiplayer.md`](multiplayer.md) §"Eventually-consistent advisory state".

**Wake decoupling (Approach A) — public wake API.** Pre-Phase-2, `set_research_cap`, `remove_research_cap`, and `drain_research` woke factories immediately as a side effect. This coupled wake semantics to caller-driven mutations and raced with the apply-delay model on partial clients. Phase 2 decoupled:
- `Universe::set_research_cap(rt, cap)`: cap update only. No wake. No bitmap update.
- `Universe::remove_research_cap(rt)`: cap removal only. No wake.
- `Universe::drain_research()`: accumulator reset only. No wake.
- `Universe::wake_research_factories(rt)`: **made public** (was private). Standalone callers explicitly invoke this when they want immediate wake. Server pipeline invokes it from the `UpdateResearchBlocked` apply path for newly-unblocked types only. Single source of truth for wake semantics.

The behavior change for standalone callers: pre-Phase-2 `universe.set_research_cap(...)` woke; it no longer does. Standalone code that relied on the wake side effect must add an explicit `universe.wake_research_factories(rt)` call. The blast radius is small — research APIs aren't widely called externally.

#### Listen-host symmetry

Listen-host shares a `Universe` between in-process client and server. The wire path for `UniverseContext` and `WorldSnapshotBundle` is **short-circuited for the listen-host's local client**: the resync emit paths skip the reserved `LISTEN_HOST_LOCAL_CLIENT` handle, so the in-process client never destructively re-applies context to the shared universe.

For universe-mutation ops (`SetResearchCap`, `UpdateResearchBlocked`): no short-circuit. The mutation lifecycle runs end-to-end and both sides apply at `apply_at_tick` — even in shared-universe mode this is fine because the listen-host's "client" reads the universe through shared memory, doesn't re-apply.

**Single-player apply_delay tunability.** The listen-host can configure `effective_floor()` at construction (Phase 2O — `ListenHost::with_min_apply_latency`) so research bitmap flips feel snappy. Floor is `Ticks`; the default is `drone_pipeline_delay + 2` = 3 (the lead-time floor, also the minimum). Multi-player dedicated server constructs with an explicit floor (RTT-observed auto-derivation is deferred greenfield work — see [`multiplayer.md`](multiplayer.md) §"RTT-observed floor"), which must still satisfy the lead-time floor. See [`multiplayer.md`](multiplayer.md) §"Where does `apply_at_tick` get computed".

#### Wire-ABA on universe IDs

`DroneNetworkId` has a generation sidecar today. Other universe-level IDs are insert-only monotonic. `SpatialUniverseContext` carries `drone_network_generations` so resync after a remove-then-readd cycle doesn't ABA-confuse a stale wire ref.

`WorldId` itself becomes reusable after `RemoveWorld` (the `worlds` `DenseMap` slot rejoins the free list). Two wire ops now name a `WorldId` — `RemoveWorld` and `AddWorldSegment` (#144) — but **both are leaf apply-time consumers** (each reads the id against the live worlds map in its own apply arm; server-origin single-author; read-after-apply mint contracts), so the sidecar deferral holds (D6). No `world_generations` sidecar exists yet; mirroring the `drone_network_generations` pattern — a `world_generations: Vec<u16>` on `Universe` + a `WorldRef { id, generation }` for wire-ingress validation — is deferred until the **sharpened trigger**: the first **cross-batch** world ref (an op naming a world minted by a still-pending op — needs `UniverseIdMappings` anyway) **or** the first **client-origin** world-ref op (untrusted author ⇒ the single-author premise collapses) (`world-id-aba-sidecar`, under #137).

#### Universe-level checksum

`Universe::state_hash` (over the core `UniverseSnapshot`; the combined core ⊕ spatial oracle is `SpatialSim::state_hash`) is no longer meaningful for partial-subscription clients. **Decision:** drop universe-level checksum from the partial-subscription client lifecycle. Per-world `state_hash` (`world_checksums` in `ServerTick` plus the `SpatialTick.spatial_world_checksums` sibling, filtered by `assigned_worlds`) is the only end-to-end checksum. Universe-level checksum stays as a server-only diagnostic for save/load and listen-host parity.

### 6.8 (Phase 4, conditional) Bootstrap-grace state

**Today:** `acked_tick` resets to `current_tick` when a snapshot ships, giving a full `LIVENESS_TIMEOUT_TICKS` window for snapshot processing. Sufficient for fast-network/fast-CPU clients; possibly not for slow ones.

**If observed need exists, the fix is a distinct state, not just a drift-check tweak.** A dedicated `ClientSyncState::Bootstrapping` alongside `Healthy` and `AwaitingResync`, with its own (longer) timeout. `try_tick` excludes `Bootstrapping` clients from its readiness check; drift check stays one formula with per-state timeout values.

**Per-client, not server-wide.** A server-wide gate is classical lockstep and would let one slow client stall everyone.

## 7. Things deliberately NOT being built

1. **Server-side mutation-history ring.** Transport per-client send buffer is the implicit replay log under the contract below. A behind-but-not-too-behind client catches up by draining its socket queue. A behind-too-far client hits the liveness timeout and gets a snapshot resync. There is no third tier.

   **Transport contract this depends on (the embedder's responsibility)** — the embedder-facing statement is promoted to [`networking.md`](networking.md) §Transport contract (including the one-ordered-stream-for-lockstep-families / parallel-streams-for-out-of-band-advisory split); summary:
   - Ordered, reliable delivery (TCP, QUIC, or equivalent) on a **single logical stream** for the lockstep families.
   - Server-side per-client queuing of unsent `ServerTick` frames during transient slowness — i.e., the transport buffers, not blocks, when the client is behind.
   - Client tick-loop drains buffered frames faster than the server emits them while behind. There is no built-in rate limiter on `tick_sim`; the embedder's tick driver decides cadence and must be willing to run extra ticks to catch up.

   If any of these break, `LIVENESS_TIMEOUT_TICKS` catches it as a hard cutoff and the client is disconnected.

2. **Client-side prediction for factory mutations.** Already decided against; see [`multiplayer.md` §"Client-side prediction"](multiplayer.md). Ghosts are pure render layer.

3. **Per-tick state diffs (delta compression of `ServerTick`).** Mutations + drone arrivals are already the diff. Subscription filtering reduces per-client bandwidth; further compression is not justified.

4. **Per-world `Server` type or per-world tick loop.** The server advances all worlds at the global tick (`SpatialSim::tick` driving the closed core's phase seams). Per-world parallelism inside the tick is the existing `SimulationPool` story (segment-grain, sticky thread affinity).

5. **Cross-segment cross-batch refs.** §6.3 codifies same-segment as a *design rule*. Cross-segment coordination uses two batches reconciled at the application level, not a single batch with cross-segment refs.

## 8. Risks, invariants, open questions

### Risks
- **Determinism regression on filtering.** Filtering must preserve canonical apply order; never reorder. §6.2 reflects this.
- **Cross-batch ref migration.** Phase 0 wire break requires `PROTOCOL_VERSION` bump; coordinate with §6.3 in the same release.
- **`SegmentId` ABA inside the GC window.** Tracked separately (§9 `segment-id-aba-audit`).
- **Drone-projection design ambiguity.** Per-world local sim is blocked on real design work (§6.6).
- **Bootstrap-window observability.** §6.8 may not surface inadequacy until real deployments time out; add metrics on `acked_tick` lag distribution before relying on the existing window.
- **Subscription churn during a single tick.** Snapshot `assigned_worlds` at the start of the tick.
- **Universe-level mutation broadcast spam.** Re-evaluate if the universe-level mutation surface grows large.
- **Bootstrap-grace abuse.** Rate-limit `RequestResync` per-client.

### Invariants (restated for the reviewer)
- Wire-ABA validation runs on every applied mutation, including server-origin ones.
- Per-world `state_hash` (`Universe::world_state_hash`) is computed against the canonical `Universe`, never against a filtered projection.
- One drift formula handles Healthy / AwaitingResync / (future) Bootstrapping.
- Cross-batch refs are same-segment.
- Filtering preserves canonical apply order.

### Open questions
- Subscribe ack format (inline snapshot vs. follow-up message): defer to Phase 2.
- Resubscribe semantics: snapshot by default.
- Default-world auto-subscribe at welcome: §6.1 open question.
- Server-side admin ops: out of scope; tracker-only.
- Combat subsystem integration: settles into the factory via `SegmentMutationRequest` from a separate subsystem.

## 9. GitHub issues to file

### Landed (Phase 0 / 1 / 1.5 / 1.55 / 1.6 / 2)
- **tiered-mutation-types** (§6.0) — rename + scope-typed `AppliedMappings`, `PROTOCOL_VERSION` 1→2.
- **cross-batch-ref-source-segment** (§6.3) — runtime same-segment / same-scope check, `SegmentMutationErrorKind::{CrossSegmentRef, CrossScopeRef}`.
- **subscribe-protocol** (§6.1) — `SubscribeWorld` / `UnsubscribeWorld` + ack/reject family.
- **broadcast-filter-by-world** (§6.2) — same predicate at every fan-out point; subscribe-then-resync auto-emit.
- **universe-mutation-audit** (§6.4) — audit doc shipped; per-slice ops are subsequent issues.
- **drone-server-authority** (Phase 1.5) — `DroneSegmentOutputs` envelope, bundle-level replay rejection, `DemandExpired` cleanup channel. `PROTOCOL_VERSION` 4→5. Design-of-record: [`drone-subsystem.md`](drone-subsystem.md).
- **assigned-segments-cleanup** (Phase 1.55) — drop `assigned_segments`; per-world filter throughout. `PROTOCOL_VERSION` 5→6.
- **drone-subsystem-path-b** (Phase 1.6) — `FlightInfo` unification (owner=src), 3 tick fields, 4-event-kind processor, broadcast routing, `active_flights` render registry, extended `DemandExpired`. Five-commit migration (1.6A foundation → 1.6E wire break). `PROTOCOL_VERSION` 6→7→8.
- **per-world-snapshot** (§6.5, Phase 2) — `WorldSnapshotBundle` + `SendWorldSnapshot` + `ResyncComplete` terminator + tick-buffering during resync; deferred-world-bundle architecture (2O) for subscribe-driven cursor lag.
- **universe-context-channel** (§6.7, Phase 2) — `UniverseContext` welcome payload + `SendUniverseContext`. Boot-state only; not re-shipped on subscribe. Late-joiner in-flight `BroadcastUniverseMutationScheduled` replay (2N).
- **universe-mutation-lifecycle-scaffolding** (§6.4, Phase 2) — `UniverseMutationScheduled`/`AppliedUniverseMutation` family (server-origin only; no Request/Rejected types). Server-tier scheduling/broadcast/apply.
- **set-research-cap-op** (§6.4 / §6.7, Phase 2D) — first universe-mutation op variant; server-origin via game logic. Approach A wake decoupling.
- **update-research-blocked-op** (§6.4 / §6.7, Phase 2E) — second variant; server-origin; soft-cap overshoot semantics; detection runs after the per-tick sim advance.
- **resync-kind-discriminator** (§6.5, Phase 2O) — `ResyncKind { Full, SubscribeDriven }` on `ResyncComplete`; replaces positional inference. `PROTOCOL_VERSION` 20→21.
- **construction-only-min-apply-latency** (§6.7, Phase 2O) — setters removed; floor baked at construction. Rationale: schedule-order = apply-order invariant for `pending_research_bitmap_target`.
- **client-from-snapshot-client-decommission** (§6.6 first bullet, post-Phase-2 dead-code sweep) — Phase 3's first item closed early.

### Landed (Phase 3)
- **client-local-universe-scope** (§6.6, Phase 3A/3C) — `Universe::remove_world_cache(world_id)` primitive + `NetworkedClient::on_world_removed_inner` shared cleanup helper. World auto-removed from local universe + every bookkeeping slice scrubbed on `WorldUnsubscribed` (both user-initiated and server-driven).
- **overlay-reset-on-resync** (Phase 2 follow-up → Phase 3B) — restored as `OverlayService::drop_for_segments` + wholesale clear in `handle_universe_context_inner`. `PendingOp` gained `segment_id: SegmentId` for per-world scoping. `full_resync_clears_overlay` integration test reinstates the property formerly covered by `snapshot_resync_clears_overlay`.
- **pending-constructions-rehydration** (Phase 2 follow-up → Phase 3B) — closed via the same `drop_for_segments` pattern (registry has `segment_id` natively).
- **universe-op-remove-world** (§6.6 / §6.4, Phase 3D/3E) — `UniverseOp::RemoveWorld { world_id }` + `UnsubscribeReason { UserRequested, WorldRemoved }` + `ClientRequestId::NONE` sentinel + `DedicatedServer::schedule_server_universe_mutation` forwarder. Server runs the station-removal cascade; client-side apply is `is_client_mirror`-gated (cascade is server-only). `PROTOCOL_VERSION` 21 → 22.
- **multi-world-test-harness** (§6.6, Phase 3F) — `dispatch` helper + `build_three_world_universe` + `partial_subscription_keeps_per_world_state_hash_in_lockstep_under_traffic`. Phase 3 exit-criterion test.
- **universe-config-registry-ops** (§6.4, #143, Wave 1) — `UniverseOp::{SetSlotLimitConfig, AddSlotLimitConfig, SetStackSizeConfig}` (the **core** slices: slot-limit registry + stack-size config). `SetSlotLimitConfig` is raise-only (schedule-time `ScheduleError::InvalidSlotLimitConfig` + apply-time re-validate as the deterministic authority; blanket per-affected-segment D3 wake sweep on apply); `Add` mints `registry.len()` deterministically (read-after-apply, no wire mapping); `SetStackSizeConfig` is unrestricted (zero-value defensive no-op). Server-origin only, no `UniverseIdMappings`, silent no-op-warn on apply-time violation (no `Cancelled` escalation). `PROTOCOL_VERSION` +1; `SAVE`/`SPATIAL` untouched. Transport-cost ops rescoped to **#145** (spatial-resident post-#187). Landed the three integration tests (multi-world traffic lockstep + config read-back, late-joiner in-flight replay, non-vacuous slot-limit-raise wake regression) on top of the P1 mechanism.
- **universe-world-lifecycle-ops** (§6.4, #144, Wave 2) — `UniverseOp::{AddWorld { coords }, AddWorldSegment { world_id }}` (add-side of the world/segment lifecycle; `RemoveWorld` landed 3D). Makes the op stream the steady-state topology channel. `AddWorld` mints via `DenseMap::allocate_with` (deterministic, read-after-apply; id-space-guarded by `add_world_checked`/`can_add_world` — the direct `add_world` stays a panicking wrapper over 617 boot call sites, D2/D3); `AddWorldSegment` is **payload-free** (D1, round-1 revision — a populated payload citing power nodes isn't uniform on skeletal mirrors) — an empty shell whose apply reads only universe-universal state (the **uniformity rule**, D3) + seeds paired spatial via `ScheduledApplyHook::on_segment_added` (D7). Uniform unconditional apply on every peer (D4); `WorldId` reuse is a documented leaf-consumer latest-binding (D6, `world_generations` sidecar still deferred). Two existing resync seams hardened for the full-resync straddle: **D9** (`apply_universe_context` world-set-authoritative — drops ghost worlds) + **D10** (`ResyncComplete { Full }` clears+rebuilds the retained universe queue — closes refire + round-4b cancel-leak). `PROTOCOL_VERSION` 51→52; `SAVE`/`SPATIAL` untouched. Landed P1 (mechanism + unit tests) + P2 (9 integration tests: topology expansion, late-joiner replay, unsubscribed uniform apply + REPLACE, `WorldId`-reuse latest-binding ×2, uniformity-under-partial-subscription, and the three D9/D10 straddle regressions — each non-vacuous under its own neuter). Forward work #144 §9: populated payloads, `RemoveSegment`, `on_world_added`, the other tiers' range-drain refire wart.

### Outstanding — tracked as GitHub issues

The outstanding worklist now lives in GitHub under the **#138** multiplayer / authoritative-server epic (wire-ABA residuals under **#137**). Per the "Doc vs. issue tracking" clause (§ intro), the mechanism explanations stay in §6 above; the issues own the *what's-left*. Map:

| Concern | Roadmap § | Issue |
|---|---|---|
| Universe-mutation-op slices — config registries (**✅ landed**, core slot-limit + stack-size) / world lifecycle (**✅ landed**) / drone-network lifecycle (**✅ landed**, spatial tier) | §6.4 | #143 ✅ / #144 ✅ / #145 ✅ |
| Dead-code `validate_*_ref` wire-op coverage | [`wire-aba-validation.md`](wire-aba-validation.md) | #141 (under #137) |
| Client known limitations — drone-network scrub on `RemoveWorld`, world-mapping symmetry | §6.6 / §6.3 | #147 |
| Phase 4 UX — bootstrap-grace, spectator demotion, subscribe-time auth | §6.8 | #148 |

## 10. Migration order

1. **Phase 0** ✅ — wire-break for the type-rename, bundled with cross-batch-ref source-segment plumb. `PROTOCOL_VERSION` 1→2.
2. **Phase 1** ✅ — subscribe protocol → source-segment plumb → cross-segment enforcement → ListenHost world-tracking → broadcast filtering → audit doc → boot-path migration → welcome-semantics flip → `AssignClient` removal. Close-out review-fix PRs (cancel-recipient cleanup, subscribe-then-resync race, originator-unsubscribe contract, listen-host bypass cleanup, recipient-determinism, `Arc`-shared applied-mutation Vecs, polish). Interim partial-world-subscribe guard removed by Phase 1.5 sub-step H.
3. **Phase 1.5** ✅ — drone server-authority. `DroneSegmentOutputs` wire envelope, `DroneNetwork::cleanup_for_removed_station` → `DemandExpired` channel, bundle-level replay rejection. `PROTOCOL_VERSION` 4→5.
4. **Phase 1.55** ✅ — drop `assigned_segments`. Per-world filter throughout. `PROTOCOL_VERSION` 5→6.
5. **Phase 1.6** ✅ — drone subsystem refactor (Path B). FlightInfo unification (owner=src), `[src, dst, direction, transport_mode]` schema, 3 tick fields, 4-event-kind processor, broadcast wire routing, `active_flights` render registry, extended `DemandExpired` with disposition + new_return_tick, separate `drone_pipeline_delay` knob. Five-commit migration. `PROTOCOL_VERSION` 6→7→8.
6. **Phase 2** ✅ — per-world snapshot + `UniverseContext` boot payload + universe-tier mutation lifecycle (§6.4 scaffolding) + research lifecycle (Approach A: cap-only set + public wake API + bitmap-driven wake + revalidate-at-apply, server-only origin) + `cancel_at_tick` on `BroadcastCancelled` + `assigned_worlds` in `UniverseContext` + `ResyncKind` discriminator + deferred-world-bundle architecture + construction-only `min_apply_latency`. 15 PRs (2A–2O) plus post-Phase-2 dead-code sweep. `PROTOCOL_VERSION` 9 → 21.
7. **Phase 3** ✅ — per-world local sim scope + destructive world removal. Seven sub-PRs (3A `remove_world_cache` primitive → 3B overlay/pending-construction resync reset → 3C client-unsubscribe scrub → 3D `UniverseOp::RemoveWorld` + `UnsubscribeReason` + server cascade → 3E client apply path → 3F multi-world test harness + state-hash continuity → 3G doc sync). `PROTOCOL_VERSION` 21 → 22.
8. **Phase 4** — UX hardening (conditional on observed need).
