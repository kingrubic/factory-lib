//! Spatial-tier network protocol messages for factory-lib.
//!
//! Sibling of `factory-protocol`: both crates re-export
//! inherent-method-bearing types from lower crates and add their own
//! wire envelopes; **neither depends on the
//! other**. `factory-protocol` carries the topology/power/mutation
//! wire surface; `factory-drone-protocol` carries the drone/spatial
//! wire + resync surface.
//!
//! The embedder composes both envelopes side-by-side, paired by `tick`
//! / `world_id` (the server emits the spatial half **before** its core
//! counterpart so the client ingests drone outputs before the paired
//! core tick advances the sim — `docs/claude/drone-subsystem.md` §5a
//! apply-ordering contract; the spatial layer is never injected into
//! the core run loop).
//!
//! The `Spatial*` re-exports are inherent-method-bearing
//! `factory-drone` types (same rationale as `factory-protocol`'s
//! `UniverseContext` re-export: a
//! `factory-drone → factory-drone-protocol` dependency would
//! cycle, so the types live in `factory-drone` and are re-exported
//! here; the wire byte-shape is crate-path-independent).

// The wire-envelope `mutation` module lives in `factory-drone` so
// [`SpatialWorldBundle`]'s
// `pending_spatial_segment_mutations` field can reference
// `SpatialSegmentMutationScheduled` without cycling
// `factory-drone → factory-drone-protocol`. Re-exported here for
// API parity — consumers see `factory_drone_protocol::mutation::*`.
pub use factory_drone::mutation;

pub use factory_drone::WithdrawBounceSweep;
pub use factory_drone::{BouncedRedeposit, CancelFlightRef, CancelOp, CargoDropped};
pub use factory_drone::{CapacityUpdate, ConstructionEvent, DemandExpired, FlightInfo};
pub use factory_drone::{SpatialSnapshot, SpatialUniverseContext, SpatialWorldBundle};

use factory_drone::mutation::{AppliedGhostMutation, AppliedSpatialSegmentMutation};
use factory_types::{SlotBankRef, Ticks, WorldId};
use rkyv::{Archive, Deserialize, Serialize};
use std::sync::Arc;

/// Per-tick drone outputs, filtered server-side per client by
/// `assigned_worlds`. Two broadcast-per-flight kinds, both routed via
/// the same per-flight broadcast filter (`assigned_worlds` covers
/// `flight.src.world` or `flight.dst.world`).
///
/// Server-local segments source per-segment effects from `flights` via
/// `SpatialSim::enqueue_flight_events`; clients consume through the same
/// entry-point in `apply_drone_outputs`. Cancellations apply through
/// `SpatialSim::queue_cancel` at `cancel.apply_at_tick`, stamped by the
/// server at emit time with `T_decide + drone_pipeline_delay`.
///
/// Replay rejection runs at the bundle level via [`SpatialTick::tick`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq)]
pub struct DroneSegmentOutputs {
    /// One entry per scheduled flight; delivered to every client
    /// whose `assigned_worlds` covers either `flight.src.world` or
    /// `flight.dst.world`. Server-local segments source per-segment
    /// effects from this list via `SpatialSim::enqueue_flight_events`.
    pub flights: Vec<FlightInfo>,
    /// Self-contained cancellation / conversion / age-out ops. Sourced
    /// from the scheduler's `expire_old_demands` (AgedOut, `flight:
    /// None`) and from mutation-driven cleanup
    /// (`DroneNetwork::cleanup_for_removed_station` —
    /// OwnerKilledOutbound / OwnerKilledReturning / Converted, `flight:
    /// Some` composed at emission from `FlightArrays`). Broadcast
    /// per-flight: each entry reaches clients whose `assigned_worlds`
    /// covers either endpoint world (resolved GC-independently from the
    /// op's own `flight` ref), with AgedOut entries falling back to
    /// `demander_segment.world`. Clients dedupe by `(network_id,
    /// flight_id, disposition)` and apply via `SpatialSim::queue_cancel`
    /// — `SpatialSim::cancel` reads only the op, never `active_flights`,
    /// so server and client sweep identically at every
    /// `drone_pipeline_delay`.
    pub demand_expirations: Vec<CancelOp>,
    /// Server-authoritative cargo carry-home redirects, the
    /// reaction to a PUSH deposit bounce (mid-flight demander retype).
    /// Each entry is delivered to every client whose `assigned_worlds`
    /// covers `origin_seg`'s world; that peer enqueues the
    /// **byte-identical** redirect `PortDeposit` on `origin_seg` (if held)
    /// via `SpatialSim::apply_bounced_redeposit`. The op is fully
    /// self-contained (carries the ABA `station_generation` + `at_tick`),
    /// so the peer needs no flight row — the `CancelOp` precedent on the
    /// same lane. Empty on ticks with no bounce. See [`BouncedRedeposit`].
    pub bounced_redeposits: Vec<BouncedRedeposit>,
    /// Server-authoritative withdraw-bounce sweeps, the reaction
    /// to a supplier-side withdraw bounce (mid-flight supplier retype under
    /// distance-based pickup). Each entry is delivered to every client
    /// whose `assigned_worlds` covers `demander_seg`'s world; that peer
    /// **immediately** sweeps the paired (future-keyed) pending
    /// `PortDeposit` on `demander_seg` (if held) via
    /// `SpatialSim::apply_withdraw_bounce_sweep`, so it cannot fabricate
    /// phantom cargo. Empty on ticks with no withdraw bounce. See
    /// [`WithdrawBounceSweep`].
    pub withdraw_sweeps: Vec<WithdrawBounceSweep>,
}

/// Per-tick spatial envelope — the
/// drone/spatial half of the per-tick wire, shipped alongside
/// `factory_protocol::ServerTick`. The server emits it **before** the
/// paired `ServerTick`
/// so the client ingests `drone_outputs` (enqueue flight events /
/// queue demand-expired applies) before the paired core
/// `ReceiveTick` advances the sim — drone outputs apply before the
/// core tick runs.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialTick {
    /// Simulation tick this spatial payload pairs with. Equals the
    /// paired `ServerTick::tick`. Doubles as the replay-rejection
    /// cursor for [`Self::drone_outputs`] — the client drops the
    /// bundle if `tick <= last_drone_apply_tick` (with reliable
    /// in-order transport and one `SpatialTick` per simulation tick
    /// this is sufficient replay protection).
    pub tick: Ticks,
    /// Per-tick drone outputs filtered to the client's
    /// `assigned_worlds`. See [`DroneSegmentOutputs`].
    pub drone_outputs: DroneSegmentOutputs,
    // Test convenience: most tests only
    // care about `tick` + `drone_outputs`. See
    // [`SpatialTick::new_drone_only`] for the constructor
    // that defaults the remaining fields to empty `Arc<[_]>`s.
    /// Spatial-segment mutations applied this
    /// tick. The server's authoritative result; clients use it to
    /// verify their local apply (lockstep determinism) and to ack
    /// originating requests. Filtered server-side per client by
    /// `assigned_worlds` (same per-world bucket filter as
    /// `drone_outputs` and the
    /// `factory_protocol::ServerTick.segment_mutations_applied`
    /// companion). `Arc<[_]>` for the same broadcast fan-out reason
    /// `ServerTick.segment_mutations_applied` uses — the per-world
    /// bucket is shared across every subscriber of that world without
    /// re-cloning the inner `AppliedSpatialSegmentMutation` payloads.
    pub spatial_segment_mutations_applied: Arc<[AppliedSpatialSegmentMutation]>,
    /// Per-world spatial-side checksums, the
    /// spatial sibling of `factory_protocol::ServerTick.world_checksums`.
    /// Hashed via [`factory_drone::SpatialSim::world_state_hash`]
    /// (one rkyv serialize of the canonical per-world repr → xxh3).
    /// Non-empty only on `CHECKSUM_INTERVAL_TICKS`-cadenced ticks,
    /// **paired with `ServerTick.world_checksums` on the same
    /// simulation tick** (the server emits `SpatialTick` immediately
    /// before the matching `ServerTick` per the spatial-before-core
    /// emit-order contract). Filtered server-side per client by
    /// `assigned_worlds` (same per-world filter shape as
    /// `world_checksums`). Empty `Arc<[_]>` on off-cadence ticks.
    ///
    /// Without this field there is a per-world desync-detection
    /// coverage gap: `Universe::world_state_hash`
    /// (→ `World::state_hash`) hashes core-only state, so spatial-
    /// owned per-station drone counts would silently escape the
    /// checksum loop. The client compares this field against its
    /// local `SpatialSim::world_state_hash(host.universe(), world_id)`
    /// in `handle_tick_post_sync_phase_inner`'s desync-detection loop
    /// (alongside the core-side `world_checksums` comparison) and
    /// emits a single `RequestResync` if either mismatches.
    pub spatial_world_checksums: Arc<[(WorldId, u64)]>,
    /// Per-tick supplier-capacity updates the client cannot regenerate
    /// locally. The server ships the **complement**
    /// of what each client can reproduce: capacity whose supplier world is
    /// NOT materialized on the client AND whose `network_id` has a live
    /// member station on a held segment. The client merges these into its
    /// per-segment per-network supplier sub-caches during the paired
    /// `N → N+1` run (`local ⧺ wire` scatter), so a demander-world-only
    /// mirror's demand-gen reproduces the server's and its per-world spatial
    /// hash converges. Empty `Arc<[_]>` for a fully-subscribed client (it
    /// regenerates every supplier locally) and for clients with no
    /// cross-world drone coupling. Filtered server-side per client like
    /// `drone_outputs`; gated by the same replay cursor (`tick`).
    pub capacity_updates: Arc<[CapacityUpdate]>,
    /// Suppliers removed this tick whose eviction the client cannot derive
    /// locally: the dual of [`Self::capacity_updates`]. When a
    /// supplier station is removed, a client that does NOT hold the supplier's
    /// world never applies the structural removal, so its `consume_structural`
    /// eviction (`drop_supplier_entries`) never fires and the carrier-fed
    /// phantom supplier strands in its per-segment supplier sub-cache — its
    /// demand-gen keeps reserving against a gone supplier and its per-world
    /// hash diverges. Capacity `available = 0` cannot evict it (that clears the
    /// slot row but leaves the per-station meta scope), so removal rides this
    /// station-keyed channel instead: the client calls the SAME
    /// `drop_supplier_entries(station)` the server's removal path runs, so the
    /// eviction is byte-identical by construction. Shipped server-side to the
    /// same complement of clients as `capacity_updates` (supplier world unheld
    /// or still materializing); empty `Arc<[_]>` otherwise. Gated by the same
    /// replay cursor (`tick`).
    pub evicted_suppliers: Arc<[SlotBankRef]>,
    /// Per-tick construction-ghost lifecycle events: replicated
    /// [`ConstructionEvent`]s decided by the server this tick — ghost
    /// placements and build-start (`GhostCommitting`) notifications. The
    /// client applies `GhostPlaced` to its mirror `ConstructionSubsystem`
    /// and records `GhostCommitting`'s `add_handle → ghost` link for
    /// handle-match teardown when the born-config `Add` applies. Filtered
    /// server-side per client by the affected world (same per-world bucket
    /// as `drone_outputs`); gated by the same replay cursor (`tick`). Empty
    /// `Arc<[_]>` on ticks with no construction activity for the client.
    pub construction_events: Arc<[ConstructionEvent]>,
    /// Per-tick client-originated ghost mutations applied this tick: the
    /// ghost-family sibling of [`Self::spatial_segment_mutations_applied`].
    /// The server's authoritative result; clients use it to verify their local
    /// apply (lockstep determinism), to ack originating requests, to tear down
    /// the eager `PendingConstructions` placeholder by handle-match, and to
    /// cross-check the allocated `GhostId`s. Filtered server-side per client by
    /// the affected world (same per-world bucket as `drone_outputs`). Empty
    /// `Arc<[_]>` on ticks with no client-origin ghost apply for the client.
    pub ghost_mutations_applied: Arc<[AppliedGhostMutation]>,
    /// Per-tick **observational** cargo-drop notifications: cargo
    /// that left the sim deterministically because no redirect was
    /// possible (a PULL deposit bounce, or a PUSH redirect re-bounce).
    /// **No hashed effect** — the drop itself is deterministic by
    /// omission on every peer (neither re-issues); only this notification
    /// rides the wire, surfaced as `ClientOutput::CargoDropped` (the
    /// `ConstructionEvent::GhostBuildFailed` precedent). Filtered
    /// server-side per client by the affected world (same per-world bucket
    /// as `drone_outputs`); gated by the same replay cursor (`tick`).
    /// Empty `Arc<[_]>` on ticks with no drop for the client.
    pub cargo_dropped: Arc<[CargoDropped]>,
}

impl SpatialTick {
    /// Test convenience: build a
    /// `SpatialTick` with no spatial-segment mutations applied
    /// **and no per-world spatial checksums** (both empty `Arc<[_]>`).
    /// Use for tests that only exercise the drone-outputs path;
    /// production / wire-end-to-end paths construct the struct
    /// directly so the `spatial_segment_mutations_applied` /
    /// `spatial_world_checksums` fields are explicit at the call
    /// site.
    pub fn new_drone_only(tick: Ticks, drone_outputs: DroneSegmentOutputs) -> Self {
        Self {
            tick,
            drone_outputs,
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(Vec::new()),
            capacity_updates: Arc::from(Vec::new()),
            evicted_suppliers: Arc::from(Vec::new()),
            construction_events: Arc::from(Vec::new()),
            ghost_mutations_applied: Arc::from(Vec::new()),
            cargo_dropped: Arc::from(Vec::new()),
        }
    }
}

/// Current spatial-tier wire protocol version.
///
/// Versions the spatial client/server message format defined in this
/// crate, independent from `factory_protocol::PROTOCOL_VERSION` and
/// `factory_core::world::SAVE_VERSION`. Effectively a placeholder until
/// there are downstream consumers that need cross-build compatibility —
/// bump when such a consumer appears and begin a changelog here.
///
/// - `1`: factory-drone Step 5a-ii — crate created; the `Spatial*`
///   re-exports + `DroneSegmentOutputs` (moved verbatim from
///   `factory-protocol`) + `SpatialTick`. Pure regrouping — wire byte
///   shape of the moved types unchanged.
/// - `2`: factory-drone Step 5b (P-α) — the self-contained
///   `CancelOp`. `DroneSegmentOutputs.demand_expirations` and the
///   re-exported `SpatialUniverseContext` / `SpatialWorldBundle`
///   `pending_demand_expired_applies*` element type changed
///   `Vec<DemandExpired>` → `Vec<CancelOp>` (carries the
///   emission-composed flight ref). `factory_core::world::SAVE_VERSION`
///   5→6; `factory_protocol::PROTOCOL_VERSION` **unchanged** (no
///   `factory-protocol` serialized type carries drone state post-5a).
/// - `3`: factory-drone Phase 7a-i (closed-core boundary) — the
///   per-station `coordinates` / `network_ids` columns relocated out
///   of `factory-core`'s `SegmentStationArrays` into the spatial-owned
///   `SegmentStationSpatialIndex` inside `SegmentSpatialState`, which
///   rides the `SpatialSnapshot` / `SpatialWorldBundle` carriers.
///   `factory_core::world::SAVE_VERSION` 6→7;
///   `factory_protocol::PROTOCOL_VERSION` **unchanged** (`StationInfo`
///   keeps its wire shape, joined spatial-side).
/// - `4`: factory-drone Phase 7a-ii (closed-core boundary) — the
///   per-station `is_awake` / `wake_at_tick` SoA columns relocated out
///   of `SegmentStationArrays` into the same spatial-owned
///   `SegmentStationSpatialIndex` (now 4 columns: 2 mirrored + 2
///   spatial-owned-mutable). Two transitional core→spatial wake
///   channels (commit-time `CommitResult.stations_woken`; tick-time
///   `Segment.pending_station_wakes` `#[rkyv(with = Skip)]` scratch)
///   route the ex-core writes. `factory_core::world::SAVE_VERSION`
///   7→8; `factory_protocol::PROTOCOL_VERSION` **unchanged**
///   (`StationInfo` carries no wake state).
/// - `5`: factory-drone Phase 7a-iii (closed-core boundary) — the
///   per-station drone reservoir (4 `available_*` / `in_flight_*` SoA
///   columns) AND the `StationConfig` drone-count slice (`local_drones` /
///   `global_drones`, both `DroneModeConfig`) relocated out of
///   `SegmentStationArrays`/`StationConfig` into the same spatial-owned
///   `SegmentStationSpatialIndex` (now 10 columns: 2 mirrored + 8
///   spatial-owned-mutable). The conservation invariant
///   `available + in_flight == drone_count` moves with the data to the
///   spatial-side `sanity_check_against_is_alive`. A new transitional
///   channel `CommitResult.pending_drone_count_ops` threads
///   `SetStationDroneCount` ops from core's apply (which becomes a
///   pure push — no dirty/wake) into the spatial drain's on-success
///   wake + post-spatial-drop `mark_stations_dirty_batch` pass.
///   `DroneModeConfig` relocates to `factory-spatial` (leaf).
///   `StationSpec` widens with 2 top-level fields (`local_drones` /
///   `global_drones`); `StationConfig` shrinks to substrate-only;
///   `StationInfoCoreFields` drops 4 drone count fields (joined
///   spatial-side via `SpatialSim::station_info`).
///   `factory_core::world::SAVE_VERSION` 8→9;
///   `factory_protocol::PROTOCOL_VERSION` 26→27
///   (`SegmentOp::AddStation` carries the widened `StationSpec`).
/// - `6`: factory-drone Phase 7b (closed-core boundary, #105) — the
///   substrate seam agent-vocab cleanup. The deleted
///   `CoreEffect::StationDrone` (substrate) split into two halves: the
///   energy debit stays substrate as `CoreEffect::PortEnergyWithdraw`
///   (the `SAVE_VERSION 9 → 10` half of the bump); the agent-side
///   reservoir mutation + return-tick wake migrate to a new
///   per-segment spatial queue
///   `SegmentSpatialState.scheduler_apply_queue: BTreeMap<Ticks,
///   Vec<SchedulerApplyEvent>>` (the SPATIAL_PROTOCOL bump tracked
///   here). Events carry `SchedulerEventKind::{Dispatch{owner,mode} |
///   Return{owner,mode}}` and are drained at the same tick as the
///   substrate effects in `SpatialSim::pre_core`'s pre-phase
///   loop. Cancel-lane uses a parallel `SchedulerEventKindTag`-keyed
///   sweep alongside the substrate `EffectKind`-keyed
///   `sweep_effects`. `factory_core::world::SAVE_VERSION` 9→10;
///   `factory_protocol::PROTOCOL_VERSION` 27→28
///   (`WorldSnapshotBundle.segments` carries `Segment` with the
///   changed `EnqueuedEffect` shape).
/// - `7`: factory-drone Phase 7e Commit A (closed-core boundary, #108)
///   — additive spatial mutation wire envelope. New [`mutation`] module
///   carries `SpatialSegmentOp` (with `SetStationDroneCount` variant),
///   `StationWireRef` (External-only validated ref), the envelope
///   types (`SpatialSegmentMutationRequest` / `Scheduled` / `Rejected`
///   / `Applied`), `SpatialOperationFailureInfo`,
///   `SpatialMutationRejectionReason`, `SpatialWireApplyError`. Plus
///   `apply_wire_spatial_segment_batch` — the apply pipeline. **No
///   `SpatialTick` shape change in this version** (Commit A is
///   byte-additive for existing callers). `factory_core::world::SAVE_VERSION`
///   unchanged; `factory_protocol::PROTOCOL_VERSION` unchanged. Phase 7e
///   Commit B (#108) lands the retirement half (delete the legacy
///   `SegmentOp::SetStationDroneCount` variant + Channel-A drain;
///   `PROTOCOL_VERSION` 28→29) but does **NOT** bump
///   `SPATIAL_PROTOCOL_VERSION` — server/client wire-envelope
///   integration for the new spatial op family (including a future
///   `SpatialTick.spatial_segment_mutations_applied` field) is
///   deferred to a follow-up commit which will bump to 8.
/// - `8`: factory-drone Phase 7e-followup (closed-core boundary, #115)
///   — server/client wire-envelope integration. [`SpatialTick`] gains
///   `spatial_segment_mutations_applied:
///   Arc<[mutation::AppliedSpatialSegmentMutation]>` (server's
///   authoritative per-tick apply result, mirroring
///   `factory_protocol::ServerTick.segment_mutations_applied`).
///   [`SpatialWorldBundle`] gains `pending_spatial_segment_mutations:
///   Vec<mutation::SpatialSegmentMutationScheduled>` (per-world
///   resync rehydration, mirroring
///   `factory_protocol::WorldSnapshotBundle.pending_segment_mutations`).
///   The `mutation` module relocated from `factory-drone-protocol`
///   to `factory-drone` to avoid a
///   `factory-drone → factory-drone-protocol` cycle introduced by
///   the new `SpatialWorldBundle` field; re-exported here as
///   `factory_drone_protocol::mutation` so consumer imports are
///   unchanged. `factory_core::world::SAVE_VERSION` unchanged;
///   `factory_protocol::PROTOCOL_VERSION` 29→30 (`AppliedMappings`
///   gains a `SpatialSegment { segment_id }` variant for the spatial-
///   family terminal-entry handle-index transition).
///   [`mutation::SpatialMutationRejectionReason`] gains an
///   `AwaitingResync` variant (mirrors
///   `factory_protocol::mutation::SegmentMutationErrorKind::AwaitingResync`).
/// - `9`: factory-drone Phase 7e-followup cleanup — drop the
///   `CrossWorldSegment` variant from
///   [`mutation::SpatialMutationRejectionReason`]. The variant was
///   added by `SPATIAL_PROTOCOL_VERSION 8` for structural symmetry
///   with `factory_protocol::mutation::SegmentMutationErrorKind`, but
///   it is unreachable from `SpatialSegmentMutationRequest` (which
///   carries only `segment_id`, not an explicit `world_id` that could
///   mismatch the segment's actual owner). Never constructed, never
///   matched on — dead code at apply time. `factory_core::world::SAVE_VERSION`
///   unchanged; `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `10`: factory-drone Phase 7f (closed-core boundary, #109) — SF1
///   per-world spatial checksum. [`SpatialTick`] gains
///   `spatial_world_checksums: Arc<[(WorldId, u64)]>`, the spatial
///   sibling of `factory_protocol::ServerTick.world_checksums`. Emitted
///   on the same `CHECKSUM_INTERVAL_TICKS` cadence by the server's
///   `execute_tick_impl`, computed via
///   [`factory_drone::SpatialSim::world_state_hash`]
///   (one rkyv serialize of the canonical per-world repr → xxh3,
///   mirrors `World::state_hash`'s `WorldHashRepr` pattern). Closes
///   the per-world desync-detection coverage gap that the closed-core
///   boundary left open: pre-10 production used
///   `Universe::world_state_hash` (→ core-only `World::state_hash`),
///   so spatial-owned per-station drone counts would silently escape
///   the checksum loop. The client compares this field against its
///   local `SpatialSim::world_state_hash` in the existing
///   `handle_tick_post_sync_phase_inner` desync-detection loop and
///   emits a single `RequestResync` on either mismatch.
///   `factory_core::world::SAVE_VERSION` unchanged;
///   `factory_protocol::PROTOCOL_VERSION` unchanged (only `SpatialTick`
///   grows a field; no factory-protocol type changes shape).
/// - `11`: factory-drone GH #116 — `DroneQueues` seed fix paired
///   with the `factory_core::world::SAVE_VERSION 10 → 11` bump.
///   `DroneQueues.segment_index/segment_generation` are now seeded
///   with the registered `SegmentId` (not the pre-`set_id` placeholder
///   that was `(0, 0)` for any `SegmentBuilder` caller); old wire
///   payloads / snapshots containing the broken-seed `RequestId`
///   namespaces are wire-incompat with new clients. Shape unchanged
///   (`SpatialTick` / `SpatialWorldBundle` / `SpatialSnapshot` carry
///   `DroneQueues` via `SegmentSpatialState` whose archive layout is
///   stable); only the seed values differ for multi-segment
///   `SegmentBuilder` scenarios. `factory_protocol::PROTOCOL_VERSION`
///   unchanged.
/// - `12`: post-#118 review #121 footgun-1 — drone-private
///   `SchedulerEventKind::DeliveryCleanup { demander: PortId }`
///   variant on `SegmentSpatialState.scheduler_apply_queue` (the
///   queue rides `SpatialSnapshot.segment_spatial` /
///   `SpatialWorldBundle.segment_spatial` → `SaveBlob`).
///   `SchedulerEventKindTag` gains the matching `DeliveryCleanup`
///   discriminant for cancel-lane masking. The pre-#121 `pending_requests`
///   cleanup inline in the substrate `PortDeposit` arm is
///   relocated to `apply_scheduler_event`'s new `DeliveryCleanup`
///   arm; `SpatialSim::enqueue_flight_events` /
///   `collect_flight_events` enqueue the cleanup at delivery_tick
///   alongside the substrate `PortDeposit`. The substrate seam is
///   now genuinely namespace-agnostic (a hypothetical second composition
///   addon that emits `PortDeposit` with a colliding correlation
///   cannot reach `pending_requests`). `cancel_sweep_kinds` adds the
///   tag to `OwnerKilledOutbound` + `Converted` spatial masks in
///   lockstep with the substrate `Deposit` sweep. `factory_core::world::SAVE_VERSION
///   12 → 13` bumps in parallel (same enum); `factory_protocol::PROTOCOL_VERSION`
///   unchanged (spatial wire only).
/// - `13`: C1 follow-up to #119 — spatial-side `SchedulerApplyEvent`
///   ABA defense. `SchedulerEventKind::{Dispatch, Return}` each gain
///   a `station_generation: u16` field captured at flight commit
///   from the owner station's generation. `apply_scheduler_event`
///   validates the stamp before any reservoir mutation / wake;
///   mismatch silently skips. `DeliveryCleanup` stays unstamped
///   (`consume_structural` retain closes that path). The
///   `SchedulerApplyEvent` archive grows by `+2 bytes × 2 variants`.
///   `SchedulerEventKind` rides over the wire via `SpatialSnapshot.segment_spatial`
///   (resync) / `SpatialWorldBundle` / `SpatialTick`. `factory_core::world::SAVE_VERSION
///   14 → 15` bumps in parallel; `factory_protocol::PROTOCOL_VERSION`
///   unchanged.
/// - `14`: #156 (pre-pipeline hardening) — `PendingRequest` gains a
///   `deadline: Ticks` field (flight-aware message-loss sweep, extended at
///   flight commit to the demander-delivery tick + `DEMAND_REQUEST_SLACK`).
///   `PendingRequest` rides the spatial wire via
///   `SpatialSnapshot.segment_spatial` / `SpatialWorldBundle
///   .segment_spatial_touching_world`. `factory_core::world::SAVE_VERSION
///   16 → 17` bumps in parallel; `factory_protocol::PROTOCOL_VERSION`
///   unchanged.
/// - `15`: #156 (scheduler pipeline) — `CancelOp` gains
///   `target_never_enqueued: bool` (set when the cancel targets a
///   flight in the server's decided-but-not-yet-enqueued
///   `pending_outputs`, and on enqueue-time rejection cancels; gates
///   the bundle pre-pass suppression and the `Converted`
///   missing-Return assert). `CancelOp` rides the wire via
///   `DroneSegmentOutputs.demand_expirations` (`SpatialTick`) and the
///   resync carriers (`SpatialUniverseContext` / `SpatialWorldBundle`
///   `pending_demand_expired_applies*`). The wire now ships only the
///   ACCEPTED flight set (`outputs.flights` is filtered by the enqueue
///   pre-pass before fan-out) — content change, no envelope change.
///   `factory_core::world::SAVE_VERSION 17 → 18` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `16`: GH #158 158-i-b — the supplier cache (`SupplierCache`)
///   normalizes to `SlotCapacity` rows + a `StationMeta` sidecar with
///   per-scope stamps (the dead TTL `cached_at` field is dropped). It
///   rides the resync projection via the per-segment `DroneQueues` caches
///   (`segment_spatial_touching_world` / `SpatialUniverseContext`) and the
///   `DroneNetwork` snapshot, so the archive shape changes.
///   `factory_core::world::SAVE_VERSION 20 → 21` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `17`: GH #166 — construction-static station coordinates are
///   extracted into a per-network `DroneNetwork.station_coords` registry.
///   `StationMeta.coordinates`, `CapacityUpdate.coordinates`, and
///   `DemandRequest.demander_coords` are dropped; `DroneNetwork` gains the
///   registry map. All ride the resync projection (`DroneNetwork`
///   snapshot + per-segment `DroneQueues` caches/queues), so the archive
///   shape changes. `factory_core::world::SAVE_VERSION 21 → 22` bumps in
///   parallel; `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `18`: GH #164 164-ii-a — the per-segment demand-gen supplier cache
///   (`DroneQueues.supplier_cache`) partitions by drone network
///   (`SupplierCache` → `BTreeMap<DroneNetworkId, SupplierCache>`). The cache
///   rides the resync projection via the per-segment `DroneQueues`
///   (`SpatialWorldBundle.segment_spatial_touching_world` /
///   `SpatialUniverseContext`), so the archive shape changes.
///   `factory_core::world::SAVE_VERSION 22 → 23` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `19`: GH #164 164-ii-b — `SpatialTick` gains the `capacity_updates:
///   Arc<[CapacityUpdate]>` wire carrier (the M1 fix). New wire field only;
///   `factory_core::world::SAVE_VERSION` and
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `20`: #187 phase 1b — `FlightInfo.{src_pos, dst_pos}: GlobalPosition`
///   reshapes (`LocalCoords` drops `z`), and the `f32` → deterministic
///   fixed-point metric re-values the f32-derived trip costs the flight
///   carrier ships. `factory_core::world::SAVE_VERSION` and
///   `factory_protocol::PROTOCOL_VERSION` bump in parallel.
/// - `21`: GH #180 — `SpatialTick` gains the `evicted_suppliers:
///   Arc<[StationRef]>` wire channel: the removal dual of
///   `capacity_updates`, so a client that does not hold a removed supplier's
///   world evicts the carrier-fed phantom (`drop_supplier_entries`) and stays
///   converged. New wire field only; `factory_core::world::SAVE_VERSION` and
///   `factory_protocol::PROTOCOL_VERSION` unchanged.
/// - `22`: GH #189 G0 — construction-request (ghost) subsystem types + storage.
///   The (empty) construction state rides the resync carriers:
///   `SegmentSpatialState.ghosts` (`GhostArrays`) flows via the per-segment
///   `segment_spatial` on `SpatialUniverseContext` / `SpatialWorldBundle`, the
///   cross-segment `ConstructionSubsystem` rides `SpatialUniverseContext.construction`
///   (full) + the per-world `SpatialWorldBundle.{construction_build_queue,
///   construction_drone_pool}`, so the archive shape changes. The per-world
///   spatial checksum folds the bucketed queue/pool too.
///   `factory_core::world::SAVE_VERSION 25 → 26` bumps in parallel;
///   `factory_protocol::PROTOCOL_VERSION` unchanged (born-config `Add` reuses
///   the existing `SegmentOp::Add*` wire; capacity stays spatial-tier).
/// - `23`: GH #189 G1 — `SpatialTick` gains the `construction_events:
///   Arc<[ConstructionEvent]>` wire channel: per-tick replicated ghost
///   placements + build-start notifications the client mirrors into its
///   `ConstructionSubsystem` (and uses for handle-match teardown). New wire
///   field; the `GhostArrays` archive shape also grows the born-config
///   `spec` + `wake_at_tick` columns. `factory_core::world::SAVE_VERSION
///   26 → 27` bumps in parallel; `factory_protocol::PROTOCOL_VERSION`
///   unchanged (born-config `Add` rides the existing `SegmentOp::Add*` wire).
/// - `24`: GH #189 G2 — client-originated ghost placement. New ghost wire
///   family (`mutation::{GhostOp, GhostMutationRequest, GhostMutationScheduled,
///   AppliedGhostMutation, GhostMutationRejected, GhostIdMappings, …}`) + the 3
///   tag-0 addon-frame discriminated wrappers (`mutation::SpatialAddon{Request,
///   Scheduled,Rejected}`) that let the ghost family share `SPATIAL_ADDON_TAG`
///   with the spatial-segment family (so the existing
///   request/scheduled/rejected addon-frame bytes gain an enum-discriminant
///   prefix — a framing change, behavior identical). `SpatialTick` gains
///   `ghost_mutations_applied: Arc<[AppliedGhostMutation]>` and
///   `SpatialWorldBundle` gains `pending_ghost_mutations:
///   Vec<GhostMutationScheduled>` (resync reship). `factory_core::world::SAVE_VERSION`
///   unchanged (pending mutations ride the resync bundle, never the save; the
///   `GhostArrays`/`ConstructionSubsystem` layouts are unchanged from G1);
///   `factory_protocol::PROTOCOL_VERSION` unchanged (the ghost family lives
///   entirely on the spatial tier; the born-config `Add` reuses `SegmentOp::Add*`).
/// - `25`: GH #189 G3a — `ConfigureGhost` (config-class whole-spec replace;
///   copy-paste = a batch of these). `GhostOp` gains `ConfigureGhost { ghost:
///   GhostIdRef, spec }`; new `mutation::GhostIdRef::External { id, generation }`
///   (the self-locating ABA ref; the cross-batch `PendingInScheduled` variant is
///   G3b). The build-start `GhostState::Intent → Construction` transition is now
///   **replicated** (set on the existing `GhostCommitting` broadcast — server
///   bridge + client ingest), backing the apply-time config-lockout (`Intent`
///   only). `factory_core::world::SAVE_VERSION` **unchanged** (27) — the
///   `GhostState` rkyv layout is unchanged (both variants have existed since
///   G1), so writing `Construction` mid-build is a behavior change, not a
///   format change; `factory_protocol::PROTOCOL_VERSION` unchanged (spatial-tier
///   only).
/// - `26`: GH #189 G3b — ghost cross-batch refs. `GhostIdRef` gains
///   `PendingInScheduled { handle, op_index }` (a ref to a ghost placed by an
///   earlier still-pending batch); the spatial-tier resolver
///   (`mutation::resolve_ghost_cross_batch_refs`) rewrites it to `External`
///   before apply against a `GhostHandleMappingLookup` (server: the
///   `HandleIndexEntry::AppliedGhost { mappings }` terminal now carries the
///   `GhostIdMappings`; client: a `ghost_handle_mappings` mirror). `SpatialWorldBundle`
///   gains `ghost_handle_mappings: Vec<(ScheduledMutationHandle, GhostIdMappings)>`
///   (the resync reship so a late-joiner resolves its reshipped pending refs —
///   the spatial-tier sibling of `WorldSnapshotBundle.handle_id_mappings`).
///   `factory_core::world::SAVE_VERSION` unchanged (27) — the mappings ride the
///   resync bundle, never the save; `factory_protocol::PROTOCOL_VERSION`
///   unchanged (40) — the ghost cross-batch machinery is entirely spatial-tier
///   (the wire-visible `factory_protocol::AppliedMappings` gains no `Ghost` variant).
/// - `27`: GH #189 G3c — `CancelGhost`. `GhostOp` gains `CancelGhost { ghost:
///   GhostIdRef }` (External ref only — a `PendingInScheduled` cancel is a per-op
///   `CancelTargetsPending` resolver reject, mirroring the segment family's
///   `RemovalTargetsPending`; a build-started `Construction` ghost is a per-op
///   `CancelLocked` failure, the in-flight-`Add` disposition deferred to G5). The
///   `PlaceGhost` / `ConfigureGhost` `spec` fields are now **boxed**
///   (`Box<ConstructionSpec>`) so the tiny `CancelGhost` variant doesn't make
///   every batched `GhostOp` carry the ~240-byte spec footprint — a wire-layout
///   change. `factory_core::world::SAVE_VERSION` unchanged (27) — `GhostOp` is
///   wire-only (the `GhostArrays` save stores `ConstructionSpec` unboxed);
///   `factory_protocol::PROTOCOL_VERSION` unchanged (40).
/// - `28`: GH #189 G4a-i — capacity-limited construction-drone flight storage +
///   the capacity config op. `GhostOp` gains `SetConstructionCapacity { count }`
///   (config-class spatial-tier op setting the world's `ConstructionDronePool.total`);
///   `ConstructionDronePool` reshapes `{available → total, in_flight}`;
///   `ConstructionSubsystem` + `SpatialWorldBundle` gain a per-world
///   `construction_flights` (`ConstructionFlightArrays` SoA) so the resync
///   bundle + per-world checksum cover in-flight construction flights. The wire
///   archive shape changes. `factory_core::world::SAVE_VERSION 27 → 28` bumps in
///   parallel (the new saved pool/flight state); `factory_protocol::PROTOCOL_VERSION`
///   unchanged (40) — capacity is spatial-tier, never core `StationSpec`.
/// - `29`: GH #189 G4a-ii — real capacity-limited construction-drone dispatch.
///   `ConstructionEvent` gains `GhostDispatched { ghost_id, world, flight,
///   dispatch_tick, arrival_tick, return_tick }` (the replicated
///   `Intent → Construction { flight }` build-start transition) and drops the
///   vestigial `GhostPlaced.wake_at_tick` (the fixed G1 timer; the
///   build-completion tick now lives on the flight). `GhostArrays` drops its
///   `wake_at_ticks` column and the now-non-empty flight SoA / pool become
///   reachable hashed+saved state. `factory_core::world::SAVE_VERSION 28 → 29`
///   bumps in parallel; `factory_protocol::PROTOCOL_VERSION` unchanged (40).
/// - `30`: GH #189 G5a — construction build time + the `GhostState::Building`
///   state. New `GhostOp::SetConstructionBuildTime { ticks }` config op,
///   `ConstructionEvent::GhostCommitting` gains `add_apply_tick` (and now sets
///   the `Construction → Building { add_apply_tick, add_handle }` hashed
///   transition), and `SpatialWorldBundle` gains a per-world
///   `construction_build_time`. `factory_core::world::SAVE_VERSION 29 → 30` bumps
///   in parallel; `factory_protocol::PROTOCOL_VERSION` unchanged (40).
/// - `31`: GH #189 G5c — `ConstructionEvent::GhostBuildFailed { ghost_id, world,
///   reason }` + `GhostBuildFailureReason { AddFailed, ScheduleFailed }`: an
///   **observational** born-config-build-failure notification (no hashed effect —
///   the ghost-drop is the unconditional handle-match teardown). Wire-only:
///   `factory_core::world::SAVE_VERSION` stays 30; `factory_protocol::PROTOCOL_VERSION`
///   stays 40.
/// - `32`: GH #200 P1 — drone cargo resilience to a mid-flight demander retype.
///   `DroneSegmentOutputs` gains `bounced_redeposits: Vec<BouncedRedeposit>` (the
///   server-authoritative PUSH carry-home redirect, conserved-state on the
///   per-world drone-outputs lane — the `CancelOp` precedent) and `SpatialTick`
///   gains `cargo_dropped: Arc<[CargoDropped]>` (the **observational** PULL/re-bounce
///   drop notification, no hashed effect — the `GhostBuildFailed` precedent). Core
///   stays flight-ignorant: it only makes `PortDeposit` fallible (a transient
///   `deposit_bounces` log, unsaved). Wire-only: `factory_core::world::SAVE_VERSION`
///   stays 31; `factory_protocol::PROTOCOL_VERSION` stays 41.
/// - `33`: GH #200 P2 — distance-based logistics pickup + supplier-side
///   withdraw-bounce + #172 lock removal. `DroneSegmentOutputs` gains
///   `withdraw_sweeps: Vec<WithdrawBounceSweep>` (the server-authoritative
///   sweep of a paired pending `PortDeposit` when the supplier withdraw bounces;
///   applied immediately on both peers against the future-keyed deposit). Core
///   makes `PortWithdraw` report its existing cross-item skip via a transient
///   `withdraw_bounces` log (unsaved); the PULL pickup tick moves to
///   `dst_arrival_tick` and a minimum 1-tick flight leg is enforced; the #172
///   drone-scheduler lock is removed (runtime-only, byte-neutral). Wire-only:
///   `factory_core::world::SAVE_VERSION` stays 31; `factory_protocol::PROTOCOL_VERSION`
///   stays 41.
/// - `34`: GH #200 P2 follow-up (holistic review) — `WithdrawBounceSweep` gains
///   `{demander_station, deliver_tick}` so the sweep also **schedules the
///   demander's re-request wake** at the per-delivery cleanup tick (closing a
///   PUSH silent-stall: sweeping the deposit removed the demander's only wake).
///   Applied identically on both peers from the op (the wake state is hashed).
///   Wire-only: `factory_core::world::SAVE_VERSION` stays 31;
///   `factory_protocol::PROTOCOL_VERSION` stays 41.
/// - `35`: GH #202 P0 — station-removal carry-home. `CancelFlightRef` gains a
///   `direction: FlightDirection` field, completing its flight-identity tuple
///   so `SpatialSim::cancel` can apply a **direction-keyed `Converted` sweep**
///   (PUSH → `[Withdraw]`, preserving the same-`correlation` carry-home
///   redirect; PULL → `[Withdraw, Deposit]`, preventing a phantom home
///   delivery). `CancelOp` is broadcast, so this is a wire change; it is also a
///   saved-state shape change (`CancelOp` rides
///   `SpatialSnapshot.pending_demand_expired_applies`, gated by the single core
///   `SAVE_VERSION`), so `factory_core::world::SAVE_VERSION 31 → 32` bumps in
///   parallel. The carry-home redirect itself reuses the existing
///   `BouncedRedeposit` carrier (no new wire shape); the unrecoverable-case
///   `CargoDropped` notifications (P1/P2) reuse `SpatialTick.cargo_dropped`.
///   `factory_protocol::PROTOCOL_VERSION` stays 41 (no core wire change).
/// - `36`: GH #192 P1a — construction depots. New spatial-tier `GhostOp`
///   variants `PlaceConstructionDepot` / `RemoveConstructionDepot` /
///   `SetConstructionTransportCost`; `ConstructionEvent::GhostDispatched`
///   gains `origin: GlobalPosition` (the launching depot's coords, for the
///   render interpolation) and `reserved_energy` (the stamped trip cost a
///   partial mirror can't recompute); the per-world resync bundle's
///   `construction_drone_pool` becomes `construction_depot` and gains
///   `construction_transport_cost`. Distance-based travel replaces the fixed
///   `CONSTRUCTION_BUILD_TICKS`, and cancel-while-Outbound becomes the
///   Option C turn-around (a `Returning` flight; the pool frees at landing) —
///   both wire-event-free (pure functions of replicated state).
///   `factory_core::world::SAVE_VERSION 33 → 34` bumps in parallel (the
///   `ConstructionSubsystem` / flight-array archive reshape);
///   `factory_protocol::PROTOCOL_VERSION` stays 41.
///
/// **36 → 37 (GH #192 P1b — construction materials):** the ghost spec
///   becomes the drone-side `GhostSpec { target, materials }` (the bill
///   rides `GhostOp::{PlaceGhost, ConfigureGhost}`, `GhostPlaced`, and
///   the ghost rows in the resync bundle); `GhostDispatched` gains
///   `material_correlations` (server-allocated per-line pickup
///   correlations, mirror-consumed); the new replicated
///   `ConstructionEvent::DispatchAborted` carries the pickup-bounce
///   abort (absolute `return_tick` + the debited lines' deposit-backs);
///   `PlaceConstructionDepot` gains the `material_station` ref +
///   generation (carried on `ConstructionDepot` in the bundle).
///   `factory_core::world::SAVE_VERSION 34 → 35` bumps in parallel (the
///   `GhostArrays` spec column + the flight `material_lines` column +
///   the depot row reshape); `factory_protocol::PROTOCOL_VERSION` stays
///   41 (the only core touches are comment/doc updates).
///
/// **37 → 38 (GH #191 P1b — logistics trip energy on segment power
///   buffers):** `FlightInfo` gains the committed drain-target stamp
///   `(power_source: PowerBufferId, power_source_generation)` — stamped
///   once at the server's flight commit from the live station
///   `power_source` link, consumed carried (never re-derived) by both
///   enqueue paths; `SpatialSegmentOp` gains `SetStationPowerSource`
///   (+ the external-only `PowerSourceWireRef`), the co-segment
///   trip-energy link op; `CapacityUpdate.available_energy` /
///   `DemandRequest.available_energy` swap semantic to **physical
///   buffer charge** (reservations left core — the server-only commit
///   ledger gates overcommit; the supplier cache's commit debit stamps
///   the drain's APPLY tick); `CoreEffect::PortEnergyWithdraw` is
///   replaced by the double-generation-gated `PowerBufferDrain` in the
///   hashed effect queue, and the wire-riding `SegmentSpatialState` /
///   `DroneNetwork` archives reshape (`SegmentStationSpatialIndex`
///   `power_source_*` columns; `FlightArrays` commit-stamp columns;
///   `PendingRequest` loses `consumer_id`).
///   `factory_core::world::SAVE_VERSION 36 → 37` and
///   `factory_protocol::PROTOCOL_VERSION 42 → 43` bump in parallel.
///
/// **38 → 39 (GH #191 P2a — depot power foot on segment buffers):**
///   `GhostOp::PlaceConstructionDepot`'s
///   `power_buffer: ActivePowerBufferId` + `power_buffer_generation: u16`
///   pair becomes `power_source: PowerSourceWireRef` — the depot's power
///   foot is now a segment power buffer in the depot's anchor segment
///   (co-segment REJECTED at apply otherwise, same posture as
///   `SetStationPowerSource`), and the `ConstructionDepot` row carried in
///   the per-world resync bundle reshapes to match
///   (`(PowerBufferId, PowerBufferGeneration)`).
///   `factory_core::world::SAVE_VERSION 37 → 38` bumps in parallel (the
///   spatial save section carries the depot row);
///   `factory_protocol::PROTOCOL_VERSION` stays 43 (no core wire change —
///   GH #211 claims 44).
///
/// **39 → 40 (GH #212 P4 — slot-bank spec seed split):** the ghost bill
///   `GhostSpec.target = ConstructionSpec::SlotBank(SlotBankSpec)` —
///   carried on the spatial wire boxed on
///   `GhostOp::{PlaceGhost, ConfigureGhost}` and mirrored on `SpatialTick`
///   / the resync bundle's ghost rows — reshapes: `SlotBankSpec` folds its
///   four flat consumer fields (`coordinates`, `network_id`,
///   `local_drones`, `global_drones`) into a single opaque
///   `seed: factory_spatial::TransportSeed` the closed core never reads.
///   Naming/structure only (no behavior change).
///   `factory_core::world::SAVE_VERSION 39 → 40` and
///   `factory_protocol::PROTOCOL_VERSION 44 → 45` bump in parallel.
///
/// **40 → 41 (GH #145 P1 — spatial-tier universe ops: the lane + add/set
///   ops):** the tag-0 [`factory_drone::mutation::SpatialAddonScheduled`]
///   wrapper gains a third, **server-origin** arm `Universe(...)` carrying
///   `SpatialUniverseMutationScheduled { handle, apply_at_tick, op }` for the
///   new `SpatialUniverseOp` family — the drone-network / transport-cost
///   registry lifecycle (`AddTransportCostConfig`, `SetTransportCostConfig`,
///   `AddDroneNetwork`, `SetDroneNetworkTransportCostConfig`). A wire-shape
///   change under tag 0, caught cross-build by the `BuildCompat` handshake.
///   No `Request`/`Rejected` arms (server-origin, no client-intent path); no
///   `Applied` beacon (mints are read-after-apply). `factory_core::world::SAVE_VERSION`
///   stays 41 and `factory_protocol::PROTOCOL_VERSION` stays 52 — the
///   `SpatialUniverseContext` already ships every field this family maintains,
///   so no snapshot/save shape changes.
///
/// **41 → 42 (GH #145 P2 — the `RemoveDroneNetwork` op):** the
///   [`factory_drone::mutation::SpatialUniverseOp`] enum gains the
///   `RemoveDroneNetwork { network_id, generation }` variant (an
///   archived-shape change under tag 0, caught cross-build by the `BuildCompat`
///   handshake — a pre-remove peer would warn-drop the undecodable frame, a
///   silent one-op desync of exactly the class this family closes). Apply =
///   the server-only demand-expiry sweep + the shared structural drop of
///   `drone_networks`/`network_config_ids` (in-flight flights complete
///   untouched); the render-only `active_flights` registry is re-keyed by
///   `CoreCorrelationId` (an internal change, not on the wire —
///   `active_flights_projection` carries `ActiveFlight` values, not keys).
///   `factory_core::world::SAVE_VERSION` stays 41 and
///   `factory_protocol::PROTOCOL_VERSION` stays 52 (no snapshot/save shape
///   change — `SpatialUniverseContext` already ships every maintained field).
///
/// **42 → 43 (GH #234 — the in-flight registry survives a save):** the save-path
///   [`factory_drone::SpatialSnapshot`] gains a flat `active_flights:
///   Vec<ActiveFlight>` field — the same self-contained
///   [`factory_drone::ActiveFlight`] element the resync
///   [`factory_drone::SpatialUniverseContext`] already ships in its
///   `active_flights_projection`. A **server** restored mid-flight now rebuilds
///   `SpatialSim::active_flights` through the shared `install_active_flights`
///   seam (also used by the resync apply, so the two restore paths can't
///   drift), so the mid-flight bounce reactions keep their `(demander,
///   deliver_tick)` lookup instead of skipping the withdraw-bounce sweep and
///   fabricating a phantom deposit for a flight straddling the save. An
///   archived-shape change under tag 0, caught cross-build by the `BuildCompat`
///   handshake. `factory_core::world::SAVE_VERSION 41 → 42` bumps in parallel
///   (the composite `SaveBlob` gates the spatial section under the core save
///   version). The registry stays **runtime-only** — `SpatialSim::state_hash`
///   serializes the `SpatialSnapshotHashable` projection (`active_flights`
///   dropped), so it is folded into **no** `state_hash` and the parity
///   `state_traj` goldens are byte-identical. `factory_protocol::PROTOCOL_VERSION`
///   stays 52 (no core wire change).
pub const SPATIAL_PROTOCOL_VERSION: u32 = 43;

/// The spatial addon's **build-compat entry** — the `(tag, wire_version)`
/// pair the connect-time handshake folds into
/// [`factory_addon_types::BuildCompat`].
///
/// Pairs the addon's section tag ([`factory_drone::SPATIAL_ADDON_TAG`])
/// with its wire version ([`SPATIAL_PROTOCOL_VERSION`]) at their single
/// source of truth — this `-protocol` crate is the one place that can name
/// both (it depends on `factory-drone` for the tag and owns the version
/// constant). The embedder assembles
/// `factory_protocol::local_build_compat(vec![SPATIAL_BUILD_COMPAT_ENTRY])`
/// without re-deriving (and risking mis-pairing) either half. This makes
/// both constants load-bearing — each was a dead marker before P3.
pub const SPATIAL_BUILD_COMPAT_ENTRY: (factory_addon_types::AddonTag, u32) =
    (factory_drone::SPATIAL_ADDON_TAG, SPATIAL_PROTOCOL_VERSION);

#[cfg(test)]
mod tests {
    use super::*;

    /// Wire round-trip for the `DroneSegmentOutputs` bundle.
    /// Validates that the
    /// FlightInfo payload survives rkyv serialize/deserialize
    /// byte-for-byte. Catches schema regressions on the wire shape.
    #[test]
    fn drone_segment_outputs_rkyv_roundtrip() {
        use factory_drone::{FlightDirection, FlightInfo};
        use factory_spatial::GlobalPosition;
        use factory_types::{
            DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
            SlotBankId, SlotBankRef, SlotId, TransportMode,
        };

        let src = SlotBankRef::new(SegmentId::new(7, 3), SlotBankId(11));
        let dst = SlotBankRef::new(SegmentId::new(8, 3), SlotBankId(12));
        let flight = FlightInfo {
            flight_id: FlightId(99),
            request_id: RequestId::new(2, 5, 99),
            network_id: DroneNetworkId(0),
            src,
            dst,
            direction: FlightDirection::Push,
            transport_mode: TransportMode::Local,
            item_type: 42,
            quantity: 13,
            src_slot: SlotId(0),
            dst_slot: SlotId(1),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(50, 0),
            energy_cost: 100,
            dispatch_tick: 5,
            dst_arrival_tick: 10,
            return_tick: 20,
            power_source: PowerBufferId::new(3),
            power_source_generation: PowerBufferGeneration::from_raw(1),
        };
        let outputs = DroneSegmentOutputs {
            flights: vec![flight],
            demand_expirations: vec![],
            bounced_redeposits: vec![BouncedRedeposit {
                correlation: RequestId::new(2, 5, 99),
                origin_seg: SegmentId::new(7, 3),
                station: SlotBankId(11),
                slot: SlotId(0),
                item: 42,
                qty: 13,
                station_generation: factory_types::SlotBankGeneration::ZERO,
                at_tick: 20,
            }],
            withdraw_sweeps: vec![WithdrawBounceSweep {
                correlation: RequestId::new(2, 5, 77),
                demander_seg: SegmentId::new(8, 3),
                demander_station: factory_types::SlotBankId::new(4),
                deliver_tick: 25,
            }],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&outputs).unwrap();
        let rt = rkyv::from_bytes::<DroneSegmentOutputs, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.flights.len(), 1);
        assert_eq!(rt.demand_expirations.len(), 0);
        assert_eq!(rt.flights[0], flight);
        assert_eq!(rt.bounced_redeposits.len(), 1);
        assert_eq!(rt.bounced_redeposits[0], outputs.bounced_redeposits[0]);
        assert_eq!(rt.withdraw_sweeps.len(), 1);
        assert_eq!(rt.withdraw_sweeps[0], outputs.withdraw_sweeps[0]);
    }

    #[test]
    fn spatial_tick_rkyv_roundtrip() {
        let st = SpatialTick {
            tick: 100,
            drone_outputs: DroneSegmentOutputs::default(),
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(Vec::new()),
            capacity_updates: Arc::from(Vec::new()),
            evicted_suppliers: Arc::from(Vec::new()),
            construction_events: Arc::from(Vec::new()),
            ghost_mutations_applied: Arc::from(Vec::new()),
            cargo_dropped: Arc::from(Vec::new()),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&st).unwrap();
        let archived = rkyv::access::<ArchivedSpatialTick, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(archived.tick, 100);
        assert!(archived.drone_outputs.flights.is_empty());
        assert!(archived.spatial_segment_mutations_applied.is_empty());
        assert!(archived.spatial_world_checksums.is_empty());
        assert!(archived.capacity_updates.is_empty());
        assert!(archived.evicted_suppliers.is_empty());
        assert!(archived.construction_events.is_empty());
        assert!(archived.ghost_mutations_applied.is_empty());
        assert!(archived.cargo_dropped.is_empty());
    }

    /// Round-trip with a non-empty
    /// `spatial_world_checksums` payload. Catches schema regressions
    /// on the wire field shape (`(WorldId, u64)` tuples on the
    /// `Arc<[_]>` carrier). Native-side deserialize verifies the full
    /// tuple values survive byte-for-byte.
    #[test]
    fn spatial_tick_rkyv_roundtrip_with_world_checksums() {
        use factory_core::world::ConstructionSpec;
        use factory_drone::mutation::{
            AppliedGhostMutation, GhostIdMappings, GhostOp, GhostOperationFailureInfo,
        };
        use factory_drone::{ConstructionEvent, GhostId};
        use factory_spatial::GlobalPosition;
        use factory_types::WorldId;
        use factory_types::{
            DroneNetworkId, FlightId, ScheduledMutationHandle, SegmentId, SlotBankId, SlotBankRef,
            SlotId,
        };
        let st = SpatialTick {
            tick: 64,
            drone_outputs: DroneSegmentOutputs::default(),
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(vec![
                (WorldId(0), 0xDEAD_BEEF_FEED_FACEu64),
                (WorldId(2), 0x0123_4567_89AB_CDEFu64),
            ]),
            // Capacity-update carrier — a non-empty payload pins the new wire
            // field's round-trip.
            capacity_updates: Arc::from(vec![CapacityUpdate {
                supplier: SlotBankRef::new(SegmentId::new(3, 0), SlotBankId::new(1)),
                slot_id: SlotId(0),
                item_type: 7,
                available: 42,
                network_id: DroneNetworkId(1),
                tick: 63,
                push_enabled: true,
                available_local_drones: 2,
                available_global_drones: 0,
                available_energy: 1000,
            }]),
            // Eviction carrier — a non-empty payload pins the new
            // station-keyed wire field's round-trip.
            evicted_suppliers: Arc::from(vec![
                SlotBankRef::new(SegmentId::new(4, 1), SlotBankId::new(2)),
                SlotBankRef::new(SegmentId::new(5, 0), SlotBankId::new(9)),
            ]),
            // Construction carrier — a non-empty payload (all three
            // variants) pins the new wire field's round-trip.
            construction_events: Arc::from(vec![
                ConstructionEvent::GhostPlaced {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    coords: GlobalPosition::at_origin(12, 34),
                    target_segment: SegmentId::new(3, 0),
                },
                ConstructionEvent::GhostDispatched {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    flight: FlightId(4),
                    origin: GlobalPosition::at_origin(1, 2),
                    reserved_energy: 250,
                    dispatch_tick: 64,
                    arrival_tick: 74,
                    return_tick: 84,
                    // Non-empty: pins the P1b per-line correlation carrier.
                    material_correlations: vec![factory_types::RequestId::new(3, 0, 11)],
                },
                ConstructionEvent::DispatchAborted {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    flight: FlightId(4),
                    return_tick: 66,
                    material_segment: SegmentId::new(9, 1),
                    material_station: SlotBankId::new(6),
                    material_station_generation: factory_types::SlotBankGeneration::ZERO,
                    deposit_at_tick: 66,
                    deposit_backs: vec![factory_drone::MaterialDepositBack {
                        correlation: factory_types::RequestId::new(3, 0, 11),
                        slot: factory_types::SlotId(2),
                        item: 42,
                        qty: 5,
                    }],
                },
                ConstructionEvent::GhostCommitting {
                    ghost_id: GhostId::new(3, 0, 7),
                    add_handle: ScheduledMutationHandle(99),
                    add_apply_tick: 80,
                },
            ]),
            // Ghost-apply carrier — a non-empty payload pins the new
            // wire field's round-trip (echoed op + per-op failure + id_mapping).
            ghost_mutations_applied: Arc::from(vec![AppliedGhostMutation {
                request_id: 5,
                handle: ScheduledMutationHandle(7),
                world_id: WorldId(0),
                operations: vec![GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment: SegmentId::new(3, 0),
                    coords: GlobalPosition::at_origin(12, 34),
                }],
                operation_failures: vec![(
                    9,
                    GhostOperationFailureInfo {
                        reason: "UnknownSegment(SegmentId { index: 9, generation: 0 })".to_string(),
                        is_dependency_failure: false,
                    },
                )],
                id_mappings: GhostIdMappings {
                    placements: vec![(0, GhostId::new(3, 0, 0), 0)],
                },
            }]),
            // Cargo-drop carrier — a non-empty payload pins the new
            // observational wire field's round-trip.
            cargo_dropped: Arc::from(vec![CargoDropped {
                correlation: factory_types::RequestId::new(3, 0, 17),
                world: WorldId(0),
                station: SlotBankRef::new(SegmentId::new(3, 0), SlotBankId::new(1)),
                item: 7,
                qty: 5,
            }]),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&st).unwrap();
        let rt = rkyv::from_bytes::<SpatialTick, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.tick, 64);
        assert_eq!(rt.cargo_dropped.len(), 1);
        assert_eq!(rt.cargo_dropped[0].item, 7);
        assert_eq!(rt.cargo_dropped[0].qty, 5);
        assert_eq!(rt.cargo_dropped[0].world, WorldId(0));
        assert_eq!(rt.construction_events.len(), 4);
        assert_eq!(rt.ghost_mutations_applied.len(), 1);
        assert_eq!(rt.ghost_mutations_applied[0].request_id, 5);
        assert_eq!(
            rt.ghost_mutations_applied[0].id_mappings.placements,
            vec![(0, GhostId::new(3, 0, 0), 0)]
        );
        assert_eq!(rt.ghost_mutations_applied[0].operation_failures.len(), 1);
        assert_eq!(
            rt.construction_events[1],
            ConstructionEvent::GhostDispatched {
                ghost_id: GhostId::new(3, 0, 7),
                world: WorldId(0),
                flight: FlightId(4),
                origin: GlobalPosition::at_origin(1, 2),
                reserved_energy: 250,
                dispatch_tick: 64,
                arrival_tick: 74,
                return_tick: 84,
                material_correlations: vec![factory_types::RequestId::new(3, 0, 11)],
            }
        );
        assert_eq!(
            rt.construction_events[2],
            ConstructionEvent::DispatchAborted {
                ghost_id: GhostId::new(3, 0, 7),
                world: WorldId(0),
                flight: FlightId(4),
                return_tick: 66,
                material_segment: SegmentId::new(9, 1),
                material_station: SlotBankId::new(6),
                material_station_generation: factory_types::SlotBankGeneration::ZERO,
                deposit_at_tick: 66,
                deposit_backs: vec![factory_drone::MaterialDepositBack {
                    correlation: factory_types::RequestId::new(3, 0, 11),
                    slot: factory_types::SlotId(2),
                    item: 42,
                    qty: 5,
                }],
            }
        );
        assert_eq!(
            rt.construction_events[3],
            ConstructionEvent::GhostCommitting {
                ghost_id: GhostId::new(3, 0, 7),
                add_handle: ScheduledMutationHandle(99),
                add_apply_tick: 80,
            }
        );
        assert_eq!(rt.spatial_world_checksums.len(), 2);
        assert_eq!(
            rt.spatial_world_checksums[0],
            (WorldId(0), 0xDEAD_BEEF_FEED_FACEu64)
        );
        assert_eq!(
            rt.spatial_world_checksums[1],
            (WorldId(2), 0x0123_4567_89AB_CDEFu64)
        );
        assert_eq!(rt.capacity_updates.len(), 1);
        assert_eq!(rt.capacity_updates[0].item_type, 7);
        assert_eq!(rt.capacity_updates[0].available, 42);
        assert_eq!(rt.capacity_updates[0].network_id, DroneNetworkId(1));
        assert_eq!(rt.capacity_updates[0].tick, 63);
        assert_eq!(rt.evicted_suppliers.len(), 2);
        assert_eq!(
            rt.evicted_suppliers[0],
            SlotBankRef::new(SegmentId::new(4, 1), SlotBankId::new(2))
        );
        assert_eq!(
            rt.evicted_suppliers[1],
            SlotBankRef::new(SegmentId::new(5, 0), SlotBankId::new(9))
        );
    }
}
