# Review Checklists

Single source of truth for code review standards. Used by the `/factory-lib-review` skill and referenced from CLAUDE.md.

> Reviewing a **design doc** (a `docs/plans/*` plan), not a code diff? Use the *constrained* mandate in [`design-review.md`](design-review.md) instead — a code-review reviewer aimed at a design ratchets in complexity (nits / "also handle X" / deferred work). This file is for *code*.

## Rust Quality Checklist

### Ownership & Borrowing
- No unnecessary `.clone()` — prefer borrowing or moving
- No unnecessary `Arc`/`Rc` — prefer owned data or references with clear lifetimes
- No `RefCell` — prefer compile-time borrow checking via struct field disjointness or `split_at_mut`
- No `unsafe` — use safe borrowing patterns (see `docs/claude/patterns.md`)
- Minimize lifetime annotations — restructure to avoid complex lifetime relationships

### Error Handling
- Use `Result` for fallible operations, not panics
- Avoid `.unwrap()` in library code (test code is fine)
- Error types should be descriptive enums, not stringly-typed
- Propagate errors with `?` — don't swallow them silently

### Type System & Invariants
- Prefer encoding invariants in the type system over runtime checks
- Use newtype wrappers to prevent type confusion (e.g., `FactoryId` vs `BeltId` vs `StorageId`)
- Generational IDs must check generation on access (ABA protection)
- Segment-local IDs (e.g., `FactoryId`) require `*Ref` types (e.g., `FactoryRef`) for cross-segment use

### Code Organization
- DRY: extract shared logic, but don't over-abstract for single-use cases
- SoA types belong in their domain module, not in `segment.rs`
- Keep `Segment` focused on execution; domain logic stays in domain modules
- Use section comments in large test files for organization

### Comments & Documentation
- Comments must reference real code structure or OPEN GH issues only — no closed-issue or process-phase archaeology. A comment describes the code as it exists NOW, or points forward to planned work ("tracked in #N", "deferred to #N") where #N is verifiably open.
- No backward narrative: no review-round attributions, design-doc section citations, "moved/renamed from X" notes, or phase/step labels from the project's history. Git history holds that. Phase/step vocabulary is fine only when it names actual code structure at the commented site (e.g. the phases of a multi-phase protocol implemented there).
- Regression-pin comments state present-tense teeth ("if X regresses, this assert trips — that's the pin"), not history ("this used to panic before the fix").
- Carve-outs: the per-bump changelog blocks on `SAVE_VERSION` / `PROTOCOL_VERSION` / `SPATIAL_PROTOCOL_VERSION` (issue numbers there are changelog entry keys), and bare commit hashes that anchor verifiable artifacts (e.g. parity golden provenance).
- Never reference `.tmp/` paths in checked-in code or docs — the directory is gitignored scratch; anything it holds is unverifiable by a future reader. Durable content belongs in `docs/claude/` or a GH issue.

Watch for: new comments citing issue numbers (verify state with `gh issue view` — never trust comment text or memory about whether an issue is open), contract content justified by an issue number instead of by the surrounding code, panic/assert message strings carrying issue refs (they surface to humans and are in scope for this rule).

## Domain Checklists

### Belt System (High Complexity)
- **Space invariant**: `empty_space_front + items_space + empty_space_back == belt_length` for non-empty belts
- **Empty belt invariant**: Both `empty_space_front` and `empty_space_back` equal `belt_length`
- **Hopper model**: Items drop onto the back when `empty_space_back >= ITEM_SIZE`. First item on empty belt is free; subsequent placements require belt advancement to create space
- **FIFO consumption**: Items must exit the front in the order they were added at the back
- **Stack merging**: Adjacent identical stacks merge on collision — verify merge logic preserves total item count
- **Output drain**: Item at front position 0 exits immediately (`.max(1)` prevents zero-drain). Multi-stack removal creates `empty_space_front` gap
- **Front blocked ≠ belt idle. The right concept is "fully compressed".** A front-stalled belt (`output_blocked && has_front_item`) is only genuinely idle when it is *fully compressed* — all items in one continuous group at the front, no internal gaps. Compressed means `!needs_compaction()` (head group's tail has `next_item_dist = None`), which directly says "no internal motion is still pending". Until a belt is compressed, items in trailing groups are still advancing forward to close gaps; back space grows from that motion, and a self-scheduled timed wake must stay live to keep pulling. Once compressed, items can't advance further (already at the front, output blocked), back space won't grow on its own, and the only meaningful next wake is event-driven (upstream emit, sink unblock). Implementation: the override at `BeltStateSnapshot::into_run_result` checks `output_blocked && has_front_item && !belt.needs_compaction()`.
- **Why "back room" and "did we pull?" are wrong proxies.** *"Back room available"* is too loose — if the source has nothing to give, waking on `ticks_until_back_space_available` busy-waits. *"Pulled this tick"* (`last_run_back_added > 0`) is closer but has a hole: the **pull-to-fill** case where `empty_space_back == ITEM_SIZE` exactly, the new item drops at the back boundary and merges adjacent into the head group with no gap. That is `pulled_this_tick=true && needs_compaction=false` — and the belt is now stable and full, so we want TICK_NEVER. Checking compaction directly is strictly tighter than checking pulls: pulled-and-not-merged always creates a gap (so `needs_compaction=true` keeps us live), and the rare "did pull but compressed" case is exactly the pull-to-fill case where TICK_NEVER is correct.
- **Why the override exists at all (deadlock prevention).** Without an override, `compute_next_wake` returns `current_tick + 1` whenever items are at the front (the `(0, _)` branches), which busy-waits every tick. With too-aggressive `TICK_NEVER`, the chain deadlocks against an upstream that is itself `output_blocked`: the upstream's only wake is its threshold-on-drain, which only fires when WE drain, but we don't drain unless we wake. (The user-visible symptom of the original bug was a belt that saturates a few stacks short, with items loosely packed.) The override threads the needle: stay live during compaction so back-pulls keep firing, sleep TICK_NEVER once compressed.
- **Tightly-packed delivery rate**: When a belt is fully saturated against a blocked sink, items merge into a single multistack with adjacent items (gap=0). At `speed < ITEM_SIZE`, drain rate after the sink reopens is **1 item/tick** (head always drains, gap=0 means next item is immediately ready), not "1 item every `ITEM_SIZE/speed` ticks" (the loose-packing rate). Tests that assert specific delivery cadences must reflect tight packing as the steady state, not a transient loose-packing artifact.

Watch for: incorrect space accounting after add/remove, merge bugs that lose items, off-by-one in distance calculations, `TICK_NEVER` overrides framed around "back room" or "pulled this tick" instead of "fully compressed" (each has a known failure mode — busy-wait or pull-to-fill respectively), missing `needs_compaction()` check on a sleep predicate, hardcoded delivery cadences that assume loose packing.

### Sleep/Wake Lazy Evaluation (High Complexity)
- **Deferred wakes only**: No same-tick cascading. Work set is fixed at tick start via `drain_due()`
- **`TICK_NEVER` vs `DRAIN_CLEARED`**: `TICK_NEVER` = genuine sleep (component idle). `DRAIN_CLEARED` = sentinel set during drain (component will execute this tick). These are NOT interchangeable
- **`last_computed_tick` reset**: When event-waking from `TICK_NEVER`, must reset `last_computed_tick` to `tick - 1`. Without this, fast-forward computes elapsed ticks including sleep duration, advancing items incorrectly
- **Fast-forward correctness**: `elapsed = current_tick - last_computed_tick`. This must never include accumulated sleep time
- **Wake direction**: Downstream components wake on item arrival; upstream components wake on space becoming available
- **`TICK_NEVER` overrides must dominate the timed-wake path**: If a code path forces `wake_at_tick = TICK_NEVER` based on a partial state predicate (e.g. "output is blocked"), verify there is genuinely no other useful wake to schedule. A component may be blocked on one side AND still have productive work to do on the other (back-pull while front-stalled, input-starved while output-draining, etc.); in those cases the timed wake from `compute_next_wake` is the only thing keeping that side alive between event-driven wakes from neighbors. The override should typically be of the form `if A && B && nothing_else_to_do() { TICK_NEVER } else { compute_next_wake(...) }` — never just `if A { TICK_NEVER }`. The failure mode is silent: the component eventually progresses (some neighbor's event-wake nudges it), but at a sharply reduced rate.
- **Event-wake from neighbor is not a substitute for self-scheduled wake**: If your design relies on "the upstream producer will wake me on every emission", verify that the producer actually emits unconditionally. Producers gated on output-buffer-not-full (`has_output_space`) stop emitting — and stop waking downstream — once their buffer fills. If your downstream component is also asleep at that point, the chain deadlocks until an unrelated event breaks it.

Watch for: missing `last_computed_tick` resets, using `TICK_NEVER` where `DRAIN_CLEARED` should be used, same-tick wake dispatch, stale `last_computed_tick` values, `TICK_NEVER` overrides that don't fully dominate `compute_next_wake`, wake chains that assume a neighbor will always re-engage.

### Buffer System
- **ItemBuffers** (factories): Batching accumulators, capacity-limited, type-filtered
- **StackBuffers** (routers): Single-stack passthrough, always capacity 1
- **Buffer filters**: `BufferFilter::Typed(ItemType)` = accepts exactly one item type, `BufferFilter::RejectAll` = accepts nothing
- **Buffer lifecycle**: Tied to factory recipe. `resize_buffers()` and `set_recipe()` are independent operations. Buffer count must match recipe slots before `set_recipe()`
- **Generational IDs**: `ConnectionBufferId` uses index + generation. Verify generation checks on access

Watch for: capacity overflow, filter bypass, stale generational IDs after buffer deallocation.

### SoA / Cache Efficiency (Performance Critical)
- **Hot/warm/cold separation**: Hot-path arrays (wake_at_tick, remaining_ticks) iterated every tick. Cold arrays (configs) accessed rarely. Don't mix them
- **Parallel array consistency**: All arrays in an SoA type must use the same index mapping. Adding/removing entries must update ALL parallel arrays
- **Tombstone tracking**: Dead entries marked via `PackedBitmap`; verify iteration skips tombstoned slots
- **Index consistency**: `FactoryId.idx()` maps to array index. Generation mismatch = stale reference

Watch for: new SoA fields missing from add/remove methods, tombstone leaks into execution, hot-path pollution with cold data access.

### Batch Execution
- **SCC linearization**: Cycles detected via Tarjan's, linearized by minimum vertex ID for determinism
- **Belt classification**: Each belt classified per-tick (EmptyNoInput, CanAdvanceInternal, NeedsEndpointRun, etc.). Classification must match actual belt state
- **Router contention**: Routers create implicit conflicts between belts sharing a router. Conflict graph must be rebuilt on topology changes
- **Determinism**: Same inputs must produce same outputs regardless of execution order within a batch

Watch for: non-deterministic batch ordering, stale classification after state changes, missing conflict edges for shared routers.

### Mutation System
- **Phased commits**: Additions, reconnections, removals, and recipe changes applied in phases (best-effort per-op — no all-or-nothing rollback)
- **Pending IDs**: Forward references within a mutation batch resolve after commit via `CommitResult`
- **Two removal modes**: `remove_X()` cascades to connected belts (removes them, items are lost). `remove_X_only()` leaves belts alive with dangling endpoints (items stall at front)
- **Item displacement**: Removing buffers or changing recipes may displace items. These must be reported, not silently lost
- **Topology invalidation**: Mutations invalidate batch schedules, topology caches, and belt I/O caches. Verify all caches are rebuilt

Watch for: using pending IDs before commit resolves them, missing cascade cleanup, silent item loss, stale caches after mutation.

### Power System
- **Three-phase execution**: Generate energy, distribute to segments, then execute segments
- **Station buffers are segment-local**: Preserves future parallel execution
- **Factory power**: Uses network satisfaction directly (no per-factory buffer). Production speed scales with satisfaction (0-1024 scale where 1024 = 100%)
- **Power accounting**: `last_observed_power` tracks cumulative delivery. Must be updated after every computation to prevent stale fast-forward

Watch for: satisfaction outside [0, 1024], stale `last_observed_power`, station buffers crossing segment boundaries.

### Fluid System
- **Fully segment-local**: Fluid networks, node graph, tanks, and sources are all segment-local. No Universe-level fluid state exists. All fluid APIs take `segment_id`. Node/network IDs are segment-scoped; cross-segment refs use `FluidNodeRef`/`FluidNetworkRef`
- **Network topology**: `FluidNodeGraph` is segment-local. Topology changes (merge/split) only affect the owning segment
- **Volume conservation**: Total fluid volume across a network must be conserved during flow steps (producer drain + surplus distribution in `run_fluid_post_execution`). Conservation is approximate during pool draining: 100% satisfaction is granted for the full tick even if pool depletes mid-tick. This is intentional — exact intra-tick rationing would cause backpressure cascades in closed-loop factory systems. Steady-state (pool full or empty) is exact
- **Tank buffers**: Tanks have capacity limits; overflow must be handled (reject or back-pressure). Tanks are segment-local (`FluidTankArrays` on Segment)
- **Producer VPC tracking**: Producer volume-per-cycle (VPC) contributes implicit pool capacity. Detaching a producer must remove its VPC from the network
- **Factory-to-factory connections**: `connect_factory_fluid_ports` creates implicit nodes with rollback on failure. Disconnecting one side removes that side's implicit node; the other survives

Watch for: volume loss/gain during flow, capacity overflow, leaked implicit nodes on rollback failure, borrow-splitting issues when reading graph while mutating networks within the same segment lock.

### Drone System (post Phase-7 closed-core boundary)

**Where the state lives.** Drone/logistics state is owned by the `factory-drone` consumer crate, not `factory-core`. The per-station spatial index (`SegmentStationSpatialIndex`, 10 SoA columns: 2 mirrored coords/network_id + 2 wake + 4 reservoir + 2 drone-count config) lives on `SegmentSpatialState` inside `SpatialSim.segment_spatial: BTreeMap<SegmentId, Mutex<SegmentSpatialState>>`. The scheduler, `FlightArrays`, `DroneQueues`, `SupplierCache`, `pending_requests`, `active_flights`, `drone_pipeline_delay`, and the cancel-lane all live on `factory_drone::SpatialSim`. The closed `factory-core` keeps only the substrate seam (port slots, port effect queue, structural log). See [`closed-core-boundary.md`](closed-core-boundary.md) for the litmus and [`spatial-boundary.md`](spatial-boundary.md) for the as-built crate-cut diagram.

- **Network membership, not pairing**: Drones don't fly between paired stations — they fly within a `DroneNetwork`. The spatial-side `SegmentStationSpatialIndex.network_ids[idx]` carries each station's network membership; routing happens via `supplier_cache` + `pending_demands` matching inside `DroneNetwork::schedule_trips`. Cross-segment joins read `SegmentStationSpatialIndex.coordinates` for distance match.
- **Server-authoritative scheduling**: The scheduler (`schedule_trips`, `expire_old_demands`, `advance_flights`, `handle_dispatch_failures`, `ingest_*`) runs only on the server. Client embedders construct `SpatialSim` with `is_client_mirror = true`; `SpatialSim::tick` skips the scheduler under that mode. Clients ingest the per-tick `FlightInfo` + `CancelOp` broadcast (carried in `DroneSegmentOutputs` / `SpatialTick`) instead. `Universe::is_client_mirror` is **deleted** — the mode lives solely on `SpatialSim`.
- **Direction encoding**: `FlightDirection::Push` (supplier dispatches; owner is the supplier) or `Pull` (demander dispatches; owner is the demander). Storage and wire share one owner-relative vocabulary (#203): `owner_stations`/`src` = owner, `far_stations`/`dst` = far endpoint, stored directly. `directions` recovers each endpoint's cargo role; the one derived role is the *demander* (`FlightArrays::demander_segment_at`: `Push` → far, `Pull` → owner), used to route a station-removal `DemandExpired`.
- **Flight lifecycle**: scheduler picks supplier → `start_flight` creates `FlightInfo` → at commit time `SpatialSim::reserve_flight_energy` takes the substrate-level `reserved_energy` reservation on the supplier → broadcast filtered to clients whose `assigned_worlds` covers either endpoint world → spatial-side `SegmentSpatialState.scheduler_apply_queue` fires `SchedulerApplyEvent::{Dispatch, Return}` at `dispatch_tick` / `return_tick`. The substrate-side `effect_apply_queue` carries items + the energy debit via `CoreEffect::{PortWithdraw, PortDeposit, PortEnergyWithdraw}` (the in-place `PortEnergyReserve` is never queued). At apply-time `consume_amount` is infallible bookkeeping that decrements both `energy_buffers` and `reserved_energy`. Per-station `available_local_drones` / `in_flight_local_drones` (and `Global` counterparts) on `SegmentStationSpatialIndex` are incremented on Return, decremented on Dispatch.
- **Apply-delay discipline**: `SpatialSim::drone_pipeline_delay` (default 1, clamped `1..=MAX_DRONE_PIPELINE_DELAY` = 100 at every ingress) stamps `dispatch_tick = T_decide + drone_pipeline_delay` on every `FlightInfo` and `apply_at_tick` on every `CancelOp`. Multi-client servers should set it to ≥ worst-case one-way latency in ticks.
- **Replay rejection**: per-bundle via `server_tick <= sim_state.last_drone_apply_tick`. The cursor advances even on empty bundles so a later stale `SpatialTick` is still dropped.
- **Cleanup on station removal**: `cleanup_for_removed_station` derives owner via direction. Removing the owner endpoint kills the flight (`OwnerKilledOutbound` / `OwnerKilledReturning`); removing the non-owner endpoint while `Outbound` converts to `Returning` (drone goes home empty, demander reservation released via `CancelOp`). Per-tick `StructuralEvent::PortRemoved` events are consumed at the tail of `SpatialSim::commit_segment_batch_paired`, where `station_index.network_id(sid)` reads the just-tombstoned slot's stale-but-correct value before any subsequent commit can `free_list.pop_first()` the slot.
- **Substrate seam vocabulary**: outside→core effects are `PortReserve / PortDeposit / PortWithdraw / PortEnergyReserve / PortEnergyWithdraw` (no agent vocab). The two reservations are in-place calls under the live segment lock (`apply_port_reserve` / `apply_port_energy_reserve`) — `CoreEffect` holds exactly the three queueable effects, `EffectKind = {EnergyWithdraw, Withdraw, Deposit}` is bijective with it, and `EnqueuedEffect::kind()` is derived from the payload (a kind/payload mismatch or a queued reservation is unrepresentable). The deleted `[Dispatch, Pickup, Delivery, Return]` agent vocab now lives on the parallel spatial-side `SchedulerEventKindTag`. Cancel-lane sweeps both queues — `SegmentPortState::sweep_effects` returns the swept entries so `SpatialSim::cancel` releases the substrate energy reservation for each unfired `PortEnergyWithdraw`. **Energy debit**: `PortEnergyWithdraw` is infallible bookkeeping (precondition: a prior `PortEnergyReserve`); apply-time decrements both `energy_buffers` and `reserved_energy`. **Station-slot ABA defense**: each queued substrate variant (`PortDeposit` / `PortWithdraw` / `PortEnergyWithdraw`) carries a `station_generation: u16` stamp captured at enqueue time from `SegmentStationArrays.generations[idx]`. Apply (`Segment::apply_due_port_effects` — core-owned at the wave head) and energy cancel-release (`SpatialSim::cancel`'s swept-Vec loop) validate `is_valid(target_station) && generation(target_station.idx()) == Some(stamp)` before any slot mutation; a mismatch (slot reused or tombstoned since enqueue) silently skips. The OLD occupant's reservation/buffer was zeroed at tombstone; the gate keeps NEW's accounting untouched. Both `is_valid` AND generation are required — a tombstoned-but-not-yet-reused slot keeps its pre-tombstone `generations[idx]`, so the gen check alone would falsely match. Stamps are LOCAL captures by each peer in `enqueue_flight_events` / `collect_flight_events` inside the per-segment lock; `FlightInfo` is not widened. `PendingRequest` is unstamped — `SpatialSim::consume_structural`'s retain on station removal closes the demander-side `pending_requests`-path ABA by construction.
- **Per-world spatial checksum**: spatial-side drone-count divergence is caught by `SpatialSim::world_state_hash(core, world_id)` emitted on `CHECKSUM_INTERVAL_TICKS` via `SpatialTick.spatial_world_checksums`. Universe-level state (drone_networks contents, pending_demand_expired_applies) is NOT covered by per-world hashes — coherence rides on the wire path.

Watch for: scheduling running on the client (`is_client_mirror` not honored on `SpatialSim`); confusing wire `src`/`dst` with storage `from`/`to` (they invert under PULL); forgetting to release the demander reservation when a flight is killed mid-Outbound; missing `last_drone_apply_tick` advance on empty bundles; assuming owner-removal converts to Returning (it kills) or supplier-removal in PUSH converts (it kills, because PUSH supplier == owner); silent-skip `Ok(())` on tombstoned station in spatial-side seams (should return a typed error); u16 overflow on wire-supplied drone-count `Add` operations; mid-tick `wake_trace::set_current_tick` calls from any addon hook (`CompositionDriver::run` owns the call — addons must not call it); player drone-count `Remove` between `T_decide` and `dispatch_tick` invalidating a scheduled dispatch (the Dispatch contract gate in `apply_scheduler_event` trips in debug, silent phantom flight in release); cross-segment `PortDeposit` / `PortWithdraw` not dirtying the demander/supplier station cache (Push delivery on a different segment from owner — the per-flight `mark_stations_dirty_batch` collects substrate effects as well, not just scheduler events).

### Addon / Composition

The closed `factory-core` exposes a stable substrate seam; consumer addons compose on top via `factory_composition::{Addon, CompositionDriver}` (`crates/factory-composition/src/lib.rs`, its own crate; re-exported as `factory_drone::composition`).

- **`Addon` trait surface**: **two** position-named per-tick hooks `pre_core` + `post_core`. **Both take `&Universe`** — per-segment mutation flows through `Arc<Mutex<Segment>>` interior mutability, and no hook can drain the tick-level `structural_log` in-hook (that needs `&mut Universe`; compile-time enforced). `pre_core` runs the cancel sweeps + the SPATIAL scheduler-event drain only — the substrate `effect_apply_queue` drain is core-owned at the wave head (`Segment::apply_due_port_effects`); `post_core` runs observation plus the head `rebuild_pickup_broadcasts(take_applied_port_withdraws(), N)`. `SpatialSim` is the sole production addon; its `tick` is `CompositionDriver::run([self]) + take_outputs()`.
- **Phase order**: `prepare_sync_bitmaps_all → pre_core → run_closed_tick_core_pre → run_closed_tick_core_wave → post_core → advance_tick` (single trailing advance for ALL addons; the two core seams are back-to-back). The substrate effects apply at the head of each segment's wave slot, after EVERY addon's `pre_core` — no addon `pre_core` observes same-tick applied substrate effects, same-tick `pre_core` enqueues are slice-order-independent, and `post_core` producers must future-stamp (see the factory-composition module doc, "The in-wave apply contract"). The cancel sweeps + spatial scheduler-event drain stay in `pre_core`'s tail, crossing only the **inert** `core_pre`. The `composition_*` tests in `tests/composition.rs` flip the addon slice and assert push order flips (drain order = push order, drained by core) — load-bearing.
- **Channel-ownership contract** (`factory-composition` crate doc, "Channel-ownership contract"): **five** tick-time channels (`drain_structural_log`, `take_port_observables`, `take_applied_port_withdraws`, `drain_effects_at`, `drain_scheduler_events_at`), each with **exactly one** permitted consuming caller per tick. All five are **runtime debug-asserted** — a second tick-time call fires `debug_assert!` instead of silently returning an empty `Vec`. `drain_structural_log` rides a Universe-level `AtomicU8`; **it is not addon-drainable** (hooks are `&Universe`) — production drains it per-commit (`drain_structural_log_per_commit`, bypasses the counter) and the assert guards a direct `&mut Universe` caller. `drain_effects_at` is **core-owned**: the sole tick-time drainer is the wave-head `Segment::apply_due_port_effects`; addons are pure producers on this channel, and an addon's tick-time drain is the second call that fires the assert. `take_port_observables` + `take_applied_port_withdraws` (both drained by the spatial addon in `post_core`) ride per-segment `u8` counters reset by `Universe::reset_per_tick_segment_drain_counters`; `drain_scheduler_events_at` (drained in `pre_core`) rides a per-segment `u8` reset inside `SpatialSim::pre_core` (addon-resident, since `factory-core` doesn't see `SegmentSpatialState`). The per-segment counters are `#[cfg(debug_assertions)]`-gated (zero release cost) and `#[rkyv(with = Skip)]`-excluded from save / `state_hash` (transient runtime invariant); parent `PartialEq` impls are manual so snapshot round-trip equality doesn't depend on counter state.
- **Correlation namespace**: `CoreCorrelationId = RequestId` is still a drone-specific namespace, but the substrate `PortDeposit` arm (`Segment::apply_due_port_effects`) does not touch `pending_requests`. The demander-side cleanup rides the drone-private `SchedulerEventKind::DeliveryCleanup` variant on `scheduler_apply_queue`, enqueued by the drone at flight commit (`SpatialSim::enqueue_flight_events` / `collect_flight_events` via the shared `compose_delivery_cleanup` helper); cancel-lane `cancel_sweep_kinds` sweeps it in lockstep with the substrate `Deposit` for `OwnerKilledOutbound` / `Converted`. The substrate seam is namespace-agnostic by construction (the enum lives in `factory-drone`; only the drone subsystem can enqueue this variant). Regression: `composition.rs::substrate_port_deposit_does_not_touch_drone_pending_requests`.
- **Wake-trace ambient ownership**: `wake_trace::set_current_tick` is owned by `CompositionDriver::run` (called once per orchestrator tick immediately after the per-tick span enter, BEFORE any addon hook). The `set_current_tick` doc-comment + `Addon` trait doc-comment both explicitly prohibit addon-hook callers; mid-tick `set_current_tick` from an addon corrupts the wake_traj byte-identity bucket the parity oracle asserts.
- **Output recovery**: `SpatialSim` is intentionally not `#[derive(Archive)]`; the save path is the hand-written `spatial_snapshot(core)` projection, so non-projected scratch fields like `last_outputs` are excluded from snapshot/state_hash/save by construction. Use `SpatialSim::take_outputs()` to drain.
- **Wake_traj parity oracle**: `crates/factory-drone/tests/parity/` asserts `wake_traj` BYTE-IDENTICAL (not re-recorded) across all of Steps 5–7. This is the strongest backstop for sleep/wake correctness — a reviewer's qualitative read on "could a wake site escape?" is the human-side check, the oracle is the machine-side. Both matter.
- **Closed-core proof**: `cargo tree -p factory-core` names neither `factory-drone` nor `factory-composition` on any edge type (NORMAL or DEV) — enforced by `crates/factory-drone/tests/closed_core_boundary.rs` (a `#[test]` that asserts the dependency tree). Any new `pub` items in `factory-core` that exist solely to expose internals to `factory-drone` need explicit justification in the doc-comment.
- **Type-system hardening of the three contracts above — DEFERRED (no open tracker)**: pushing channel-drain ownership, the correlation namespace, and wake-trace ownership into the type system was investigated and deferred until a second channel-consuming addon is concrete (each is only load-bearing with ≥2 consumers). When reviewing a change that adds a second addon, revisit `closed-core-boundary.md` §5 (deferred contract-hardening) for the validated shapes — notably: a `&mut Universe`-minted `TickStamp` token is NOT a real wake-trace fence (it is hoardable into an addon and reusable inside a hook); the correct fence is a `pub(crate)` setter + `Universe::stamp_wake_trace_current_tick(&mut self)`. The residual correlation hazard is the cancel-lane sweep (`sweep_effects`/`sweep_scheduler_events` match raw correlation), not the already-fixed apply path.

Watch for: a new pub seam in `factory-core` exists ONLY to support a `factory-drone` consumer (revisit the litmus before adding); a second addon mutating `wake_trace::current_tick` or draining a channel that has an existing owner (now caught by the per-tick channel-ownership `debug_assert!` — a second tick-time drain panics in debug rather than silently yielding an empty Vec); a `PortDeposit` enqueued by a non-drone addon (correlation collision); a new SoA column on `SegmentStationSpatialIndex` without a parallel update to `sanity_check_against_is_alive` (and ensure that method is actually wired into the per-tick sanity-check path — it runs from `SpatialSim::post_core`); a new substrate-effect kind that mutates station state without an `affected_stations` collection in `pre_core`'s drain (cross-segment cache staleness).

### Wire / Save Version Hygiene

Three version knobs cover the inter-crate wire envelopes (current values live on the constants themselves; each carries a per-bump changelog):

- `PROTOCOL_VERSION` (`factory-protocol/src/lib.rs`): bump for any `ServerTick` / `ServerInput` / `ServerOutput` / `ClientInput` / `ClientOutput` shape change, including new `HandleFamily` variants or `AppliedMappings` variants. **Also bumps for any `CoreEffect` / `EnqueuedEffect` shape change** — `Segment.port_state.effect_apply_queue` rides the factory-protocol resync wire via `UniverseSnapshot.segments` / `WorldSnapshotBundle.segments` (this is what #118 bumped). Likewise any rkyv-archived shape change to a `Segment` field that rides those snapshots (e.g. the `FluidNodeGraph` `node_free_list` / `node_generations` fields added in #149).
- `SPATIAL_PROTOCOL_VERSION` (`factory-drone-protocol/src/lib.rs`): bump for any `SpatialTick`, `SpatialWorldBundle`, `DroneSegmentOutputs`, `SpatialSegmentOp`, `SpatialSegmentMutationRequest`/`Scheduled`/`Rejected`/`Applied` shape change, plus any rkyv-archived `factory-drone` type that ships over the wire. The spatial wire does NOT carry `CoreEffect`, so substrate-effect changes do not bump this knob.
- `SAVE_VERSION` (`factory-core/src/world/snapshot.rs`): bump for any `WorldSnapshotBundle`, `UniverseSnapshot`, `UniverseContext`, `SpatialSnapshot`, `SpatialUniverseContext`, `SpatialWorldBundle`, or `SaveBlob` shape change. Also bumps for any rkyv-archived SoA column on a `Segment` field (e.g. `StationPowerBuffers.reserved_energy` added in #118), or a `Segment`-borne graph field (e.g. the `FluidNodeGraph` sidecar in #149).
- Cycle break: `factory-drone` does NOT depend on `factory-drone-protocol` (the `mutation` module lives in `factory-drone`, re-exported via `factory-drone-protocol`). Verify with `cargo tree -p factory-drone`.
- New protocol fields should be additive (rkyv tolerates field appends with default values) where possible — if a removal is necessary, bump.

Watch for: missing bump (the pre-commit gate doesn't catch it), bump-without-cycle-check, new factory-drone type accidentally taking a factory-drone-protocol dependency that closes the cycle.
