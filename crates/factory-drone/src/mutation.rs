//! Spatial-tier mutation wire envelope.
//!
//! Mirrors `factory_protocol::mutation`'s shape for the spatial wire
//! family: player-issued mutations that touch spatial-owned state.
//! The first spatial wire op was
//! [`SpatialSegmentOp::SetStationDroneCount`] — drone-count config is
//! spatial-owned state per `docs/claude/closed-core-boundary.md` §3;
//! [`SpatialSegmentOp::SetStationPowerSource`] (trip-energy link) and
//! [`SpatialSegmentOp::SetStationNetwork`] (drone-network re-home) joined
//! the family later.
//!
//! ## Home
//!
//! Lives in `factory-drone` (the implementation crate) and is
//! re-exported from `factory_drone_protocol::mutation` for the wire-
//! surface consumers: [`crate::SpatialWorldBundle`]'s
//! `pending_spatial_segment_mutations` field references
//! [`SpatialSegmentMutationScheduled`], and keeping the wire-envelope
//! types here avoids a `factory-drone → factory-drone-protocol`
//! cycle (the existing direction is the reverse). Consumers see
//! `factory_drone_protocol::mutation::*` via re-export.
//!
//! ## Scope vs `factory_protocol::mutation`
//!
//! Narrower:
//! - **External-only refs** ([`StationWireRef`]). No `Pending` /
//!   cross-batch ref variant (a
//!   player who needs to set drone counts at station-add time sets
//!   `SlotBankSpec.seed.local_drones` / `global_drones` (the
//!   `factory_spatial::TransportSeed` carried on the add) directly; no
//!   cross-batch reference plumbing required).
//! - **No `id_mappings`** — [`SpatialSegmentOp`] has no `Add*` variants.
//! - **No `op_results`** — `SetStationDroneCount` returns no
//!   synchronous value (cf. factory-protocol's `StoragePull` /
//!   `StorageSetSlot` returning `OpResult::*`).
//! - **No `item_loss`** — no `Remove*` variants.
//!
//! Same:
//! - Schedule-time reject vs apply-time per-op failure split (matches
//!   `factory_protocol::mutation::apply_wire_segment_batch`'s
//!   `SegmentMissing` → whole-request abort, stale-ref → per-op
//!   failure).
//! - Single source of truth ([`apply_wire_spatial_segment_batch`])
//!   called by both server and client for lockstep determinism.
//! - Apply-time `SegmentMissing` → [`SpatialWireApplyError::SegmentMissing`]
//!   (whole-request abort; server emits `BroadcastCancelled(ApplyFailed)`,
//!   matching factory-protocol's pattern).
//! - Schedule-time validation (world/segment/ownership) →
//!   [`SpatialMutationRejectionReason`] (whole-request reject; routes
//!   to the originating client only).

use factory_core::world::Universe;
use factory_spatial::GlobalPosition;
use factory_types::{
    DroneNetworkId, PowerBufferGeneration, PowerBufferId, PowerBufferRef, ScheduledMutationHandle,
    ScheduledMutationOrigin, SegmentId, SlotBankId, SlotBankRef, Ticks, TransportCostConfigId,
    TransportMode, WorldId,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::construction::MAX_GHOST_MATERIAL_LINES;
use crate::transport_cost::TransportCostConfig;
use crate::{ConstructionDepot, ConstructionDronePool, GhostId, GhostSpec, GhostState, SpatialSim};

// =============================================================================
// SpatialSegmentOp — the wire IR
// =============================================================================

/// Spatial-tier player mutation wire op family. **External-only refs**
/// — no Pending / cross-batch ref variant.
///
/// Variants: [`Self::SetStationDroneCount`] (the original),
/// [`Self::SetStationPowerSource`] (the trip-energy link), and
/// [`Self::SetStationNetwork`] (re-home a station across drone networks).
/// Future spatial wire ops (e.g. if construction drones gain a player
/// command flow) would join this enum.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum SpatialSegmentOp {
    /// Change a station's drone count for one [`TransportMode`]. Apply
    /// failures (insufficient available drones / in-flight floor)
    /// surface in [`AppliedSpatialSegmentMutation::operation_failures`]
    /// as [`SpatialOperationFailureInfo`] with the wrapped
    /// [`DroneError`] formatted into the `reason`
    /// string. Stale [`StationWireRef`] (generation mismatch) similarly
    /// surfaces as per-op [`SpatialOperationFailureInfo`].
    SetStationDroneCount {
        station: StationWireRef,
        mode: TransportMode,
        change: DroneCountChange,
    },
    /// Link (or clear, via `source: None`) a station's trip-energy
    /// source: a segment-local core power buffer. The link is
    /// spatial-owned per-station config
    /// (`SegmentStationSpatialIndex.power_source_*`), consumed by the
    /// dispatch energy gate, the capacity/demand energy advertisement,
    /// and the flight-commit drain stamp. An unlinked station
    /// advertises 0 energy and powered dispatches gate-fail — parity
    /// with the old never-charging `None`-network station.
    ///
    /// **Co-segment constraint** (§4, review-forced): the buffer
    /// must live in the station's OWN segment — the request's
    /// `segment_id`. A `source.segment` naming any other segment is a
    /// per-op `PowerSourceNotCoSegment` failure. Buffer liveness + ABA
    /// generation are validated at apply via
    /// [`Universe::validate_power_buffer_ref`] (a stale ref is a
    /// per-op `StalePowerBufferRef` failure); the validated claim is
    /// then stored on the link and re-gated at every downstream read,
    /// so a buffer removed after linking decays the link to "no
    /// energy" rather than failing loudly.
    SetStationPowerSource {
        station: StationWireRef,
        /// `None` clears the link.
        source: Option<PowerSourceWireRef>,
    },
    /// Re-home a placed station to a different live drone network — a
    /// one-field membership change that preserves the bank's identity,
    /// handles, and slots (the alternative, `RemoveSlotBank` +
    /// re-`AddSlotBank`, destroys all three). Network membership is
    /// otherwise baked once at placement (`TransportSeed.network_id`).
    ///
    /// Apply is the station-removal template narrowed — the station
    /// **survives**: the old network's stale advertisements + parked /
    /// pending demands for the station are evicted (queued-demand scrub,
    /// replicated supplier-surface scrub, coord-registry transfer, and a
    /// server-only demand-expiry wire-cancel sweep), then membership is
    /// rewritten and the station wakes to re-advertise into the new
    /// network. In-flight flights complete untouched (they bake
    /// `network_id` at schedule time). See
    /// [`SpatialSim::apply_station_network_change`](crate::SpatialSim::apply_station_network_change).
    ///
    /// Per-op best-effort (family convention): a stale `station`
    /// generation is a per-op `StaleStationRef` failure; a stale / dead
    /// target `network_id` (validated via
    /// [`SpatialSim::validate_drone_network_ref`](crate::SpatialSim::validate_drone_network_ref),
    /// the wire-ABA + liveness gate) is a per-op `StaleDroneNetworkRef`
    /// failure; a no-op re-home to the station's current network succeeds
    /// with no side effect.
    SetStationNetwork {
        station: StationWireRef,
        /// The target network.
        network_id: DroneNetworkId,
        /// The target network's wire-ABA generation claim (validated at
        /// apply against the `drone_network_generations` sidecar; guards a
        /// remove→re-add slot reuse).
        network_generation: u16,
    },
}

/// How a [`SpatialSegmentOp::SetStationDroneCount`] wire op mutates the
/// station's drone count for one
/// [`TransportMode`].
///
/// Public + rkyv-derivable so the wire
/// [`SpatialSegmentOp::SetStationDroneCount`] variant can carry the same
/// enum across the network (re-exported to the wire surface via
/// `factory_drone_protocol::mutation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Deserialize, Serialize)]
pub enum DroneCountChange {
    /// Absolute new total (matches the old immediate
    /// `set_station_drone_count`). Fails with
    /// [`DroneError::InFlightDronesExceedCount`] if the requested total
    /// is below the in-flight count for `mode`.
    Set(u16),
    /// Add `count` to the current total. Infallible at apply time
    /// (already-flying drones plus the increase always fit in the new
    /// total).
    Add(u16),
    /// Remove `count` from the available (non-in-flight) pool. Fails
    /// with [`DroneError::InsufficientAvailableDrones`] if `count`
    /// exceeds the current available.
    Remove(u16),
}

/// Error types for drone station operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DroneError {
    /// The station was not found.
    StationNotFound,
    /// Cannot set drone count below in-flight drones.
    InFlightDronesExceedCount { in_flight: u16, requested: u16 },
    /// Cannot remove more drones than are available (not in-flight).
    InsufficientAvailableDrones { available: u16, requested: u16 },
    /// Cannot set drone count below in-flight + pending-dispatched drones.
    /// Pending-dispatched drones have been committed by the scheduler but
    /// have not yet fired their `Dispatch` event on the per-segment
    /// scheduler-apply queue (the window between `T_decide` and
    /// `dispatch_tick = T_decide + drone_pipeline_delay`). A player drone-count
    /// reduction inside that window must not invalidate the pending dispatch,
    /// otherwise the Dispatch contract gate (`apply_scheduler_event`)
    /// trips in debug and a release-build
    /// phantom flight ships items without a drone.
    PendingDispatchesExceedCount {
        in_flight: u16,
        pending_dispatches: u16,
        requested: u16,
    },
    /// `Add` would overflow `u16`. The wire op is `DroneCountChange::Add(u16)`,
    /// so a malicious or buggy client can request a count above `u16::MAX -
    /// current_total`. Caught before any mutation runs.
    DroneCountOverflow { current_total: u16, requested: u16 },
    /// Station's segment belongs to a different world than the facade.
    CrossWorld {
        segment: SegmentId,
        facade_world: factory_types::WorldId,
    },
}

impl std::fmt::Display for DroneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StationNotFound => write!(f, "station not found"),
            Self::InFlightDronesExceedCount {
                in_flight,
                requested,
            } => write!(
                f,
                "cannot set drone count to {requested}: {in_flight} drones are in flight"
            ),
            Self::InsufficientAvailableDrones {
                available,
                requested,
            } => write!(
                f,
                "cannot remove {requested} drones: only {available} available"
            ),
            Self::PendingDispatchesExceedCount {
                in_flight,
                pending_dispatches,
                requested,
            } => write!(
                f,
                "cannot set drone count to {requested}: {in_flight} in flight + \
                 {pending_dispatches} pending dispatch (scheduler-committed, not yet departed)"
            ),
            Self::DroneCountOverflow {
                current_total,
                requested,
            } => write!(
                f,
                "drone count add overflows u16: current total {current_total} + requested {requested} > {}",
                u16::MAX
            ),
            Self::CrossWorld {
                segment,
                facade_world,
            } => write!(
                f,
                "station's segment {:?} does not belong to world {}",
                segment, facade_world.0
            ),
        }
    }
}

impl std::error::Error for DroneError {}

/// External-only reference to the segment power buffer a trip-energy
/// link names: a station's [`SpatialSegmentOp::SetStationPowerSource`]
/// or a depot's [`GhostOp::PlaceConstructionDepot`] power foot. Carries
/// the full `(segment, buffer, generation)` triple — the segment is
/// validated against the linking entity's own segment (the co-segment
/// constraint) rather than left implicit, so the wire shape already
/// names a segment if a future remote power foot (#205-class) relaxes
/// the constraint.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct PowerSourceWireRef {
    /// The buffer's owning segment (must equal the station's segment).
    pub segment: SegmentId,
    /// The buffer's slot id within that segment's `PowerBufferArrays`.
    pub buffer: PowerBufferId,
    /// The buffer's ABA generation claim (validated at apply; the
    /// stored link re-gates it at every read).
    pub generation: u16,
}

/// External-only validated station reference for spatial wire ops.
/// Mirrors `factory_core::world::wire_ops::SlotBankIdRef::External`
/// (the only variant the spatial wire pipeline accepts); the in-batch
/// / cross-batch Pending variants don't exist here (rationale:
/// the `SlotBankSpec`'s `seed` (`TransportSeed`) already carries initial drone counts via
/// `local_drones` / `global_drones`, so the AddStation + same-batch
/// SetStationDroneCount cross-batch pattern is workaround-able with
/// no functional loss).
///
/// Validation happens at apply time via pub
/// [`Universe::validate_slot_bank_ref`] — same ABA-validation primitive
/// `factory-protocol`'s wire pipeline uses internally.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct StationWireRef {
    pub id: SlotBankId,
    pub generation: u16,
}

// =============================================================================
// Wire envelopes (mirror factory_protocol::mutation)
// =============================================================================

/// Client → server request to apply spatial wire ops on a segment.
///
/// The client does NOT apply this locally — it waits for the server's
/// [`SpatialSegmentMutationScheduled`] response. Best-effort per-op
/// semantics (cf. `factory_protocol::mutation::SegmentMutationRequest`):
/// the server applies every op that validates at apply time; per-op
/// failures surface in [`AppliedSpatialSegmentMutation::operation_failures`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialSegmentMutationRequest {
    /// Client-local ID for matching the server's response.
    /// Monotonically increasing per client session.
    pub request_id: u64,
    /// Which segment to mutate.
    pub segment_id: SegmentId,
    /// The requested spatial mutation operations.
    pub operations: Vec<SpatialSegmentOp>,
}

/// Server → all clients (broadcast) — confirms a spatial mutation and
/// schedules it for apply at `apply_at_tick`.
///
/// Broadcast to ALL clients whose `assigned_worlds` includes the
/// segment's world. The originating client (if any) matches by
/// `request_id` and treats it as an ack; other clients queue the entry
/// for apply via the client's `scheduled_spatial` map.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialSegmentMutationScheduled {
    /// Echoed from the originating client's request. `0` for
    /// server-originated mutations (no request_id to echo).
    pub request_id: u64,
    /// Unique identifier for this scheduled entry. Used by
    /// `factory_protocol::CancelScheduledMutation` to name the entry
    /// for cancel (handles are unique across all families:
    /// Segment / SpatialSegment / PowerTopology / Universe).
    pub handle: ScheduledMutationHandle,
    /// Origin of this scheduled mutation — distinguishes player- vs
    /// server-driven mutations on broadcast.
    pub origin: ScheduledMutationOrigin,
    /// Which segment is being mutated.
    pub segment_id: SegmentId,
    /// The operations being performed (broadcast as-is).
    pub operations: Vec<SpatialSegmentOp>,
    /// Tick when the server validated and accepted the mutation.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the mutation. At the earliest
    /// `accepted_at_tick + min_apply_latency` (the lead-time
    /// floor, default 3); further in the future for a larger configured
    /// floor or per-mutation delay.
    pub apply_at_tick: Ticks,
}

impl factory_types::ScheduledMutation for SpatialSegmentMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

/// A spatial mutation that has been applied by the server at the
/// current tick.
///
/// Rides on
/// `factory_drone_protocol::SpatialTick` alongside `drone_outputs` —
/// the spatial-wire sibling of
/// `factory_protocol::ServerTick.segment_mutations_applied`. Carries
/// the per-op failures so the originating client + every other client
/// can verify lockstep apply outcomes. (Doc-link spelled qualified
/// rather than `[crate::SpatialTick]` because `SpatialTick` lives in
/// the sibling `factory-drone-protocol` crate, not this one.)
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedSpatialSegmentMutation {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// The handle this apply belongs to. Carries the same value that
    /// was broadcast via [`SpatialSegmentMutationScheduled::handle`].
    pub handle: ScheduledMutationHandle,
    /// Which segment was mutated.
    pub segment_id: SegmentId,
    /// The operations that were applied (echoed for client-side
    /// re-derivation).
    pub operations: Vec<SpatialSegmentOp>,
    /// Per-operation failures. Each entry is `(op_index, failure_info)`
    /// where `op_index` is the position in `operations`. Empty if
    /// every op committed cleanly. Sequence-order: failures are
    /// emitted in op_index order naturally (single-bin processing in
    /// [`apply_wire_spatial_segment_batch`]; no cross-bin merge to
    /// sort).
    pub operation_failures: Vec<(u32, SpatialOperationFailureInfo)>,
}

/// Per-op apply failure carried in
/// [`AppliedSpatialSegmentMutation::operation_failures`]. Mirrors
/// `factory_protocol::mutation::OperationFailureInfo`'s shape; kept
/// duplicated (string-based `reason` doesn't benefit from
/// a shared definition; the spatial-side wrapper formats `DroneError`
/// differently from factory-protocol's `MutationError` formatting).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialOperationFailureInfo {
    /// Human-readable description of the failure (typically a Debug-
    /// formatted error variant).
    pub reason: String,
    /// Whether the failure cascaded from a dependency. Always `false`
    /// for the current spatial wire ops (no cross-batch refs ⇒ no
    /// dependency chains); the field is preserved for shape parity
    /// with `factory_protocol`'s analogue.
    pub is_dependency_failure: bool,
}

/// Schedule-time rejection (whole-request abort, never per-op). The
/// originating client receives [`SpatialSegmentMutationRejected`]; no
/// broadcast.
///
/// **NO `StaleStationRef` variant** — stale refs are per-op failures
/// (see [`SpatialOperationFailureInfo`]). **NO apply-time variants**
/// — apply-time `SegmentMissing` is [`SpatialWireApplyError::SegmentMissing`],
/// surfaced via `BroadcastCancelled(ApplyFailed)` (matching
/// factory-protocol's pattern).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum SpatialMutationRejectionReason {
    /// World id not present in the universe at schedule time.
    UnknownWorld,
    /// Segment id not present in the universe at schedule time.
    UnknownSegment,
    /// Originating client lacked authorization for the target world
    /// (segment's owning world not in `assigned_worlds`).
    Unauthorized,
    /// `apply_at_tick = current_tick + delay` overflowed `Ticks`.
    DelayOverflow,
    /// Client is in `AwaitingResync` and the
    /// schedule must be rejected (mirrors
    /// `factory_protocol::mutation::SegmentMutationErrorKind::AwaitingResync`).
    /// Server-side belt-and-suspenders gate; the client-side
    /// `awaiting_resync` flag should normally catch the request before
    /// it reaches the wire.
    AwaitingResync,
    // Note: there is no `CrossWorldSegment` variant. The
    // segment-family schedule paths carry one because they take an
    // explicit `world_id` alongside the segment, which can mismatch
    // the segment's actual owner; the spatial
    // request shape (`SpatialSegmentMutationRequest`) carries only
    // `segment_id`, so the owning world is derived via
    // `world_for_segment` — a mismatch can't happen. If a future
    // request-shape change adds an explicit `world_id`, re-introduce
    // this variant with a `SPATIAL_PROTOCOL_VERSION` bump.
}

/// Server → originating client only — schedule-time rejection.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialSegmentMutationRejected {
    /// Echoed from the originating request.
    pub request_id: u64,
    /// Reason the schedule was rejected.
    pub error: SpatialMutationRejectionReason,
}

/// Apply-time hard error (whole-request abort, not per-op). Mirrors
/// `factory_protocol::mutation::WireApplyError`'s shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpatialWireApplyError {
    /// Target segment is gone (tombstoned between schedule and apply).
    SegmentMissing,
}

/// Outcome of running [`apply_wire_spatial_segment_batch`] against a
/// segment. Mirrors `factory_protocol::mutation::WireApplyOutcome`'s
/// shape, narrower (no `id_mappings`, no `op_results`).
#[derive(Debug, Clone)]
pub struct AppliedSpatialSegmentOutcome {
    /// The operations that were applied (echoed for the broadcast
    /// caller).
    pub operations: Vec<SpatialSegmentOp>,
    /// Per-op failures keyed by op_index. Empty on full success.
    pub operation_failures: Vec<(u32, SpatialOperationFailureInfo)>,
}

// =============================================================================
// apply_wire_spatial_segment_batch — the apply pipeline
// =============================================================================

/// Single source of truth for the spatial-wire-mutation apply
/// pipeline. Called by both server (`apply_pending_spatial_mutations_impl`)
/// and client (`apply_scheduled_spatial_mutations_impl`)
/// so they apply byte-identical effective ops to
/// byte-identical spatial state — load-bearing for lockstep determinism.
/// Mirrors [`factory_protocol::mutation::apply_wire_segment_batch`]
/// shape, narrower scope (External-only refs, no cascade, no
/// id_mappings, no op_results).
///
/// Pipeline:
/// 1. Apply-time `SegmentMissing` check → whole-request abort via
///    [`SpatialWireApplyError::SegmentMissing`].
/// 2. Per-op walk in wire (input) order:
///    a. ABA validation via pub [`Universe::validate_slot_bank_ref`].
///    Stale refs go to per-op failures
///    ([`SpatialOperationFailureInfo`]).
///    b. Apply via pub [`SpatialSim::apply_station_drone_count_change`]
///    which encapsulates the spatial mutators + cross-crate
///    cache-dirty mark. `DroneError` failures go to per-op failures.
/// 3. Return [`AppliedSpatialSegmentOutcome`] (echoed ops + failures).
///
/// **Sequence-order contract**: failures are emitted in op_index order
/// naturally — single-bin processing (one `match` arm on
/// `SpatialSegmentOp`) walks operations in wire input order and pushes
/// failures in that order, no cross-bin merge to sort. (`factory-protocol`'s
/// `apply_wire_segment_batch` also returns its own per-op failure
/// list in op_index order via the sort inside `commit_inner`;
/// the larger envelope it builds — `AppliedSegmentMutation.operation_failures`
/// — concatenates additional failure sources beyond the
/// `commit_inner` failures without a final cross-source sort, which
/// is a separate concern unrelated to this spatial-side pipeline.)
///
/// **Lock-order contract**: see
/// [`SpatialSim::apply_station_drone_count_change`] — segment-then-
/// spatial-then-segment (no nested locks).
///
/// [`factory_protocol::mutation::apply_wire_segment_batch`]:
///     https://docs.rs/factory-protocol/latest/factory_protocol/mutation/fn.apply_wire_segment_batch.html
pub fn apply_wire_spatial_segment_batch(
    universe: &Universe,
    spatial: &mut SpatialSim,
    segment_id: SegmentId,
    operations: Vec<SpatialSegmentOp>,
) -> Result<AppliedSpatialSegmentOutcome, SpatialWireApplyError> {
    if universe.segment_arc(segment_id).is_none() {
        return Err(SpatialWireApplyError::SegmentMissing);
    }
    let mut failures: Vec<(u32, SpatialOperationFailureInfo)> = Vec::new();
    for (op_index, op) in operations.iter().enumerate() {
        match op {
            SpatialSegmentOp::SetStationDroneCount {
                station,
                mode,
                change,
            } => {
                // ABA validation against the universe's per-array
                // generation sidecar — same primitive
                // `factory_protocol`'s wire pipeline uses internally.
                let station_ref = SlotBankRef::new(segment_id, station.id);
                if let Err(e) = universe.validate_slot_bank_ref(station_ref, station.generation) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!("StaleStationRef: {:?}", e),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // Apply via the pub SpatialSim seam (encapsulates the
                // private spatial mutators + cross-crate cache-dirty
                // mark). The seam internally re-validates `is_valid`
                // as defense in depth.
                if let Err(e) = spatial.apply_station_drone_count_change(
                    universe, segment_id, station.id, *mode, *change,
                ) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!(
                                "StationDroneOperationFailed({:?}): {:?}",
                                station.id, e
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
            SpatialSegmentOp::SetStationPowerSource { station, source } => {
                // Station ABA validation — same primitive as the
                // drone-count arm.
                let station_ref = SlotBankRef::new(segment_id, station.id);
                if let Err(e) = universe.validate_slot_bank_ref(station_ref, station.generation) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!("StaleStationRef: {:?}", e),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                let validated_source = match source {
                    None => None,
                    Some(src) => {
                        // Co-segment constraint (§4): the linked
                        // buffer must live in the station's own segment
                        // — it keeps the drain bucketed to
                        // `flight.src.segment`, inside the existing
                        // `CancelFlightRef` src/dst sweep coverage, and
                        // derivable from the flight's owner column.
                        if src.segment != segment_id {
                            failures.push((
                                op_index as u32,
                                SpatialOperationFailureInfo {
                                    reason: format!(
                                        "PowerSourceNotCoSegment(buffer segment {:?}, \
                                         station segment {:?})",
                                        src.segment, segment_id
                                    ),
                                    is_dependency_failure: false,
                                },
                            ));
                            continue;
                        }
                        // Buffer liveness + ABA generation at apply.
                        if let Err(e) = universe.validate_power_buffer_ref(
                            PowerBufferRef::new(src.segment, src.buffer),
                            src.generation,
                        ) {
                            failures.push((
                                op_index as u32,
                                SpatialOperationFailureInfo {
                                    reason: format!("StalePowerBufferRef: {:?}", e),
                                    is_dependency_failure: false,
                                },
                            ));
                            continue;
                        }
                        Some((src.buffer, PowerBufferGeneration::from_raw(src.generation)))
                    }
                };
                if let Err(e) = spatial.apply_station_power_source_change(
                    universe,
                    segment_id,
                    station.id,
                    validated_source,
                ) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!(
                                "StationPowerSourceOperationFailed({:?}): {:?}",
                                station.id, e
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
            SpatialSegmentOp::SetStationNetwork {
                station,
                network_id,
                network_generation,
            } => {
                // Station ABA validation — same primitive as the sibling arms.
                let station_ref = SlotBankRef::new(segment_id, station.id);
                if let Err(e) = universe.validate_slot_bank_ref(station_ref, station.generation) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!("StaleStationRef: {:?}", e),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // Target-network wire-ABA + liveness (the network-addressed
                // spatial-universe ops' gate). Reads only `drone_networks`
                // occupancy + generations — uniform on both peers.
                if let Err(e) = spatial.validate_drone_network_ref(*network_id, *network_generation)
                {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!("StaleDroneNetworkRef: {:?}", e),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // Apply via the pub SpatialSim seam. The no-op guard (target
                // == current network) is handled inside — it succeeds with no
                // side effect. A tombstoned station at apply surfaces as a
                // typed `StationNotFound` per-op failure (defense in depth).
                if let Err(e) = spatial.apply_station_network_change(
                    universe,
                    segment_id,
                    station.id,
                    *network_id,
                ) {
                    failures.push((
                        op_index as u32,
                        SpatialOperationFailureInfo {
                            reason: format!(
                                "StationNetworkOperationFailed({:?}): {:?}",
                                station.id, e
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
        }
    }
    Ok(AppliedSpatialSegmentOutcome {
        operations,
        operation_failures: failures,
    })
}

// =============================================================================
// Ghost wire family — client-originated ghost placement
// =============================================================================
//
// Mirrors the `SpatialSegmentMutation*` family above, with two scope-forced
// shape differences:
//  - **World-scoped request** (a copy-paste batch spans segments in a world),
//    so each [`GhostOp`] carries its own target `segment` rather than the
//    request carrying a single `segment_id`.
//  - **Non-empty `id_mappings`** ([`PlaceGhost`](GhostOp::PlaceGhost) allocates
//    a [`GhostId`]), unlike `SpatialSegmentOp` (no `Add*` ⇒ empty mappings).
//
// Like the spatial family, the apply pipeline ([`apply_wire_ghost_batch`]) is
// the single source of truth both server and client call, for lockstep
// determinism. The allocated `GhostId`s are computed locally + identically on
// every peer (deterministic free-list); the broadcast
// [`AppliedGhostMutation::id_mappings`] is a cross-check, never the id source.

/// Self-locating reference to a placed construction ghost. The
/// `id` embeds its originating segment ([`GhostId`]), so a world-scoped
/// `ConfigureGhost` / `CancelGhost` self-locates the segment + the per-segment
/// [`GhostArrays`](crate::GhostArrays) slot with no cross-segment ambiguity.
///
/// Two variants (the **non-removal** subset of the segment family's `*IdRef`
/// contract — there is no in-batch `Pending`, §3.3 of the design): `External`
/// for an already-applied ghost, `PendingInScheduled` for a ghost placed by an
/// earlier **still-pending** batch (resolved to `External` by
/// [`resolve_ghost_cross_batch_refs`] before apply).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GhostIdRef {
    /// Ref to an already-applied ghost. `generation` is the
    /// [`GhostArrays`](crate::GhostArrays) per-slot ABA stamp, validated at
    /// apply against the live slot (`is_active_slot && generations[seq] ==
    /// generation`) — a stale ref (slot reused) fails the op.
    External { id: GhostId, generation: u16 },
    /// Cross-batch ref to a ghost placed by an earlier **still-pending**
    /// `PlaceGhost` batch: the `handle` of that scheduled batch +
    /// the 0-based `op_index` of the `PlaceGhost` within it. The spatial-tier
    /// resolver pre-pass ([`resolve_ghost_cross_batch_refs`]) rewrites this to
    /// `External { id, generation }` by projecting the handle's
    /// [`GhostIdMappings`] before apply; an unresolvable ref (unknown /
    /// not-yet-applied / failed handle, or `op_index` out of range) surfaces as
    /// a per-op failure and the op is skipped.
    PendingInScheduled {
        handle: ScheduledMutationHandle,
        op_index: u16,
    },
}

/// Ghost-tier player mutation wire op family. **World-scoped** —
/// each op carries its own target `segment`/`ghost` (a paste spans segments).
///
/// `PlaceGhost`; `ConfigureGhost` — a config-class whole-spec replace
/// (copy-paste = a batch of these); `CancelGhost`.
/// `GhostIdRef::PendingInScheduled` carries the cross-batch refs.
///
/// The `spec` fields are **boxed**: a [`GhostSpec`] wraps the ~240-byte
/// core entity specs (via its `ConstructionSpec` target), and the tiny
/// `CancelGhost` variant would otherwise
/// make every `GhostOp` in a (potentially large copy-paste) batch carry that
/// footprint — the same `large_enum_variant` rationale as
/// [`ConstructionEvent::GhostPlaced`](crate::ConstructionEvent::GhostPlaced).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq)]
pub enum GhostOp {
    /// Place a construction ghost: store its [`GhostArrays`](crate::GhostArrays)
    /// row on `segment` (where the born-config `Add` also commits) at `coords`
    /// (the build destination), carrying the born-config `spec` (target +
    /// material bill).
    PlaceGhost {
        spec: Box<GhostSpec>,
        segment: SegmentId,
        coords: GlobalPosition,
    },
    /// Whole-spec replace of a placed ghost's born-config payload —
    /// target **and** material bill atomically (**config-class** — no
    /// `OpResult`). Allowed while the ghost is `Intent` (unrestricted) or
    /// while its construction drone is still `Outbound`; once dispatched
    /// the apply additionally requires `materials(new) == materials(old)`
    /// — the **D6 bill-equality gate** (a per-op `BillMismatch` failure
    /// otherwise), so the kit the drone picked up always equals
    /// `bill(current spec)` ("reconfigure = recipe change"; a
    /// building/cost swap requires cancel + re-place). Locked once the
    /// flight arrives (`Building` — the spec was baked into the commit).
    /// Copy-paste is a batch of these. Accepts both `External` +
    /// `PendingInScheduled` refs.
    ConfigureGhost {
        ghost: GhostIdRef,
        spec: Box<GhostSpec>,
    },
    /// Remove a placed ghost (drop its `GhostArrays` row + build-queue entry),
    /// **External ref only** (a `PendingInScheduled` cancel is a per-op
    /// `CancelTargetsPending` failure — cancelling a not-yet-placed ghost is the
    /// scheduled-mutation cancel mechanism, not a ghost-entity removal; mirrors
    /// the segment family's `Remove*` / `RemovalTargetsPending` discipline).
    /// Clean teardown while the ghost is `Intent`, or while its drone is still
    /// `Outbound` (recall). Once the build commits (`Building`) a
    /// cancel races the born-config `Add`'s apply: allowed iff it beats it
    /// (`apply_tick < add_apply_tick` → cancel-of-committed-`Add`),
    /// else a per-op `CancelLocked` failure (the build won the race). Re-queue /
    /// occupied-tile / bounded retry were validated as non-goals (the
    /// real `Add` failures are non-transient; occupied-tile is upper-layer).
    CancelGhost { ghost: GhostIdRef },
    /// Set this world's construction-drone fleet size (**config-class** — no
    /// `OpResult`; the world is the enclosing request's `world_id`). The
    /// spatial-tier capacity config: sets
    /// [`ConstructionDronePool::total`](crate::ConstructionDronePool), which
    /// caps how many ghosts can be in construction at once. Carries no ghost
    /// ref (like `PlaceGhost`). Capacity stays spatial-tier (never core
    /// `SlotBankSpec`), so `factory_protocol::PROTOCOL_VERSION` is untouched.
    SetConstructionCapacity { count: u16 },
    /// Set this world's construction **build time** in ticks (**config-class** —
    /// no `OpResult`; the world is the enclosing request's `world_id`). The
    /// spatial-tier build-time config: the born-config `Add` is
    /// scheduled `ticks` after the drone arrives (clamped up to the apply floor),
    /// so a larger value opens the cancel-of-committed-`Add` window. `0` ≡
    /// today's behavior (the `Add` applies at the apply floor after arrival).
    /// Carries no ghost ref (like `SetConstructionCapacity`); spatial-tier, so
    /// `factory_protocol::PROTOCOL_VERSION` is untouched.
    SetConstructionBuildTime { ticks: Ticks },
    /// Place this world's construction **depot** — the placed,
    /// powered building that holds + launches the world's construction
    /// drones. **One per world**: a second place is a per-op
    /// `DepotAlreadyPlaced` failure. The op **links** an embedder-created
    /// segment power buffer by generation-stamped ref (validated at
    /// apply — liveness + ABA generation, like the segment family's station
    /// refs); it creates **no** core entity, so the closed core never names
    /// "depot" and `factory_protocol::PROTOCOL_VERSION` is untouched.
    /// `capacity` seeds the depot pool's `total`
    /// (`SetConstructionCapacity` retunes it later).
    PlaceConstructionDepot {
        /// The depot building's segment — its spatial anchor (validated
        /// live + in this world; the depot dies with it).
        segment: SegmentId,
        /// The depot's position — every construction flight's origin.
        coords: GlobalPosition,
        /// The private segment power buffer backing dispatch
        /// (embedder-created). **Co-segment constraint**: the
        /// ref's `segment` must equal the op's `segment` field — the
        /// depot's power foot lives in its anchor segment, the same
        /// posture as [`SpatialSegmentOp::SetStationPowerSource`]. Buffer
        /// liveness + ABA generation are validated at apply; every later
        /// drain re-checks the claim via the segment `drain_checked` gate.
        power_source: PowerSourceWireRef,
        /// The depot's material station (embedder-created; its typed
        /// demand slots hold the build kits). Validated at
        /// apply like the buffer ref (segment-in-world + liveness + ABA
        /// generation) unless it is the
        /// [`ConstructionDepot::NO_MATERIAL_STATION`] sentinel — an
        /// unbacked depot dispatches bill-less ghosts only.
        material_station: SlotBankRef,
        /// The material station's ABA generation claim (validated at
        /// apply; recall/abort compose paths re-gate against it — the
        /// kit's owner identity).
        material_station_generation: u16,
        /// Initial construction-drone fleet size.
        capacity: u16,
    },
    /// Remove this world's construction depot (**config-class** — no
    /// `OpResult`). A per-op `NoDepot` failure when none is placed. Every
    /// in-flight construction flight is dropped with it (no home to return
    /// to): each live `Outbound` flight's ghost goes back to `Intent` + the
    /// build queue (it waits for a future depot), and the server releases
    /// the ledger reservations — the replicated
    /// [`SpatialSim::remove_construction_depot`] disposition, identical on
    /// every peer.
    RemoveConstructionDepot,
    /// Set this world's construction [`TransportCostConfig`]
    /// (**config-class** — no `OpResult`): the depot→ghost trip
    /// energy/duration knobs the dispatch decider prices each flight with.
    /// A default config resets to absent (hash-invariant). Affects only
    /// future dispatches — in-flight trips keep their stamped energy +
    /// absolute ticks. Well-formed for any config (costs saturate; travel
    /// is clamped to the leg horizon and the construction minimum leg).
    SetConstructionTransportCost { config: TransportCostConfig },
}

/// Client → server request to place ghosts in a world. **World-scoped**
/// (sibling of [`SpatialSegmentMutationRequest`], which is segment-scoped).
/// The client does NOT apply this locally — it waits for the server's
/// [`GhostMutationScheduled`] response, then both apply at `apply_at_tick`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct GhostMutationRequest {
    /// Client-local id for matching the server's response.
    pub request_id: u64,
    /// World the placements target (each op carries its own segment within it).
    pub world_id: WorldId,
    /// The requested ghost operations (best-effort per-op at apply).
    pub operations: Vec<GhostOp>,
}

/// Server → all clients (broadcast) — confirms a ghost mutation and schedules
/// it for apply at `apply_at_tick`. Sibling of [`SpatialSegmentMutationScheduled`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct GhostMutationScheduled {
    /// Echoed from the originating client's request (`0` for server-origin).
    pub request_id: u64,
    /// Unique scheduled-entry id (shared handle-space across all families).
    pub handle: ScheduledMutationHandle,
    /// Origin — distinguishes player- vs server-driven on broadcast.
    pub origin: ScheduledMutationOrigin,
    /// World the placements target.
    pub world_id: WorldId,
    /// The operations being performed (broadcast as-is, applied at `apply_at_tick`).
    pub operations: Vec<GhostOp>,
    /// Tick the server validated + accepted the mutation.
    pub accepted_at_tick: Ticks,
    /// Tick every peer applies the mutation (≥ `accepted_at_tick + min_apply_latency`).
    pub apply_at_tick: Ticks,
}

impl factory_types::ScheduledMutation for GhostMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

/// A ghost mutation applied by the server at the current tick. Rides
/// `factory_drone_protocol::SpatialTick::ghost_mutations_applied` — the
/// ghost-family sibling of `spatial_segment_mutations_applied`. Carries the
/// per-op failures + the allocated `GhostId`s so the originating client + every
/// other client can verify lockstep apply outcomes.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedGhostMutation {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// The handle this apply belongs to (broadcast via [`GhostMutationScheduled::handle`]).
    pub handle: ScheduledMutationHandle,
    /// World the placements targeted.
    pub world_id: WorldId,
    /// The operations that were applied (echoed for client-side re-derivation).
    pub operations: Vec<GhostOp>,
    /// Per-op failures keyed by `op_index` (empty on full success). Emitted in
    /// `op_index` order (single-bin walk — no cross-bin merge to sort).
    pub operation_failures: Vec<(u32, GhostOperationFailureInfo)>,
    /// Allocated `GhostId`s per placed op (cross-check + the originator's
    /// id-learning channel; never the authoritative id source — both peers
    /// allocate locally + identically).
    pub id_mappings: GhostIdMappings,
}

/// Per-op apply failure carried in [`AppliedGhostMutation::operation_failures`].
/// Mirrors [`SpatialOperationFailureInfo`]'s shape.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct GhostOperationFailureInfo {
    /// Human-readable description of the failure.
    pub reason: String,
    /// Whether the failure cascaded from a dependency. Always `false`
    /// (no cross-batch refs); preserved for shape parity with the spatial sibling.
    pub is_dependency_failure: bool,
}

/// Allocated `GhostId`s for a batch's successful placements, keyed by
/// `op_index`. Each tuple is `(op_index, ghost_id, slot_generation)` — the
/// `slot_generation` is the ABA stamp a future `GhostIdRef::External`
/// validates against. Sorted by `op_index` (single-bin walk), so it is
/// byte-identical across peers under the lockstep contract.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct GhostIdMappings {
    pub placements: Vec<(u32, GhostId, u16)>,
}

/// Schedule-time rejection (whole-request abort, never per-op). The originating
/// client receives [`GhostMutationRejected`]; no broadcast. Per-op segment /
/// spec failures are NOT here — they surface at apply in
/// [`AppliedGhostMutation::operation_failures`] (the spatial family's split).
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum GhostMutationRejectionReason {
    /// World id not present at schedule time.
    UnknownWorld,
    /// Originating client lacks authorization for the target world.
    Unauthorized,
    /// Client is in `AwaitingResync` (belt-and-suspenders gate, mirrors the
    /// spatial / segment families).
    AwaitingResync,
    /// `apply_at_tick = current_tick + delay` overflowed `Ticks`.
    DelayOverflow,
}

/// Server → originating client only — schedule-time rejection.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct GhostMutationRejected {
    /// Echoed from the originating request.
    pub request_id: u64,
    /// Reason the schedule was rejected.
    pub error: GhostMutationRejectionReason,
}

/// Apply-time hard error (whole-request abort, not per-op). Mirrors
/// [`SpatialWireApplyError`]'s shape, at the world grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GhostWireApplyError {
    /// Target world is gone (removed between schedule and apply).
    WorldMissing,
}

/// Outcome of running [`apply_wire_ghost_batch`]. Mirrors
/// [`AppliedSpatialSegmentOutcome`]'s shape, plus the `id_mappings`.
#[derive(Debug, Clone)]
pub struct AppliedGhostOutcome {
    /// The operations that were applied (echoed for the broadcast caller).
    pub operations: Vec<GhostOp>,
    /// Per-op failures keyed by `op_index` (empty on full success).
    pub operation_failures: Vec<(u32, GhostOperationFailureInfo)>,
    /// Allocated `GhostId`s per placed op.
    pub id_mappings: GhostIdMappings,
}

// =============================================================================
// SpatialUniverseOp — the spatial-tier UNIVERSE-scoped wire IR
// =============================================================================

/// Spatial-tier **universe-scoped** mutation wire op family — the drone-network
/// and transport-cost registry lifecycle. **Server-origin only**
/// (there is no `SpatialAddonRequest`/`SpatialAddonRejected` arm): the family
/// mirrors the core `factory_protocol::mutation::UniverseOp` posture — player
/// intent flows through embedder channels, server game logic decides, and the
/// op stream replicates the decision to every peer at the same `apply_at_tick`.
///
/// The state this family maintains is **universe-scoped** on `SpatialSim`
/// (`transport_cost_registry`, `drone_networks` + its generation sidecar +
/// `network_config_ids`) — all shipped unfiltered in `SpatialUniverseContext`
/// at welcome / full-resync. Apply arms read **only** that universe-universal
/// state, so both peers reach the same verdict and mint the same id
/// (read-after-apply — nothing on the wire).
///
/// Every apply-arm failure (out-of-bounds config id, stale/missing network ref)
/// is a **deterministic no-op + `tracing::warn!` identically on both peers** —
/// the tier has no `Cancelled` escalation. Schedule-time validation
/// ([`crate::SpatialSim`] callers) is best-effort UX; apply-time is the
/// authority (a pending earlier op can move "current" during the window).
///
/// Variant changes here are archived-shape changes — they bump
/// `SPATIAL_PROTOCOL_VERSION` (history in the `factory-drone-protocol`
/// changelog).
///
/// No `Eq` derive: [`TransportCostConfig`] is `PartialEq`-only (float-free but
/// not `Eq`-derived), matching [`GhostOp`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq)]
pub enum SpatialUniverseOp {
    /// Register a new [`TransportCostConfig`] in the universe-wide
    /// `transport_cost_registry`. Pure append; the id is minted `registry.len()`
    /// and is **read-after-apply** on every peer (registries seed in lockstep
    /// from `SpatialUniverseContext` and receive the identical op stream ⇒
    /// identical id; never carried on the wire). No side effects — nothing
    /// sleeps on transport cost. Shape mirrors the `AddSlotLimitConfig`.
    AddTransportCostConfig { config: TransportCostConfig },
    /// Replace the [`TransportCostConfig`] at `id`. **Unrestricted** (the
    /// `SetStackSizeConfig` argument transfers: a config change only alters
    /// *future* trip-cost computations, read fresh per scheduling pass; nothing
    /// sleeps on it, so no wake sweep). Apply re-checks bounds — an out-of-range
    /// `id` is a no-op-warn on both peers (keeps `registry.get` panic-free for
    /// every already-referencing network).
    SetTransportCostConfig {
        id: TransportCostConfigId,
        config: TransportCostConfig,
    },
    /// Add a drone network referencing the registry config `transport_cost_config_id`.
    /// The `DroneNetworkId` is minted lowest-freed-index-first (the generation
    /// bumps when a slot freed by `RemoveDroneNetwork` is reused) and is
    /// **read-after-apply** — deterministic on every peer since the map
    /// occupancy + free set are universe-universal (context-shipped +
    /// op-maintained) state. Apply re-checks the config id is in bounds (else
    /// the next scheduler pass panics on `registry.get`) + the id-space guard.
    /// Shape mirrors the `AddWorld`.
    AddDroneNetwork {
        transport_cost_config_id: TransportCostConfigId,
    },
    /// Switch drone network `network_id`'s transport-cost config to `config_id`.
    /// The `{network_id, generation}` pair is the wire-ABA generation gate
    /// (validated at apply via `SpatialSim::validate_drone_network_ref`; a
    /// stale/missing ref is a no-op-warn on both peers). Apply also re-checks
    /// `config_id` bounds.
    /// No wake (same argument as `SetTransportCostConfig`).
    SetDroneNetworkTransportCostConfig {
        network_id: DroneNetworkId,
        /// The network's wire-ABA generation claim.
        generation: u16,
        config_id: TransportCostConfigId,
    },
    /// Remove drone network `network_id`. The
    /// `{network_id, generation}` pair is the wire-ABA generation gate (a
    /// stale/missing ref is a no-op-warn on both peers). Apply runs the removal
    /// recipe: a **server-only** demand-expiry sweep (a `DemandExpired` cancel
    /// per pending demand + a `target_never_enqueued`-flagged cancel per
    /// decided-but-unenqueued flight — releasing each demander's reservation on
    /// both peers) followed by the **shared** structural drop of the network
    /// from `drone_networks` + `network_config_ids`. In-flight flights are
    /// deliberately untouched — their pre-enqueued segment-side legs complete
    /// deterministically on both peers, and the freed slot's generation bumps
    /// on the next `AddDroneNetwork` reuse. See
    /// [`SpatialSim::remove_drone_network`](crate::SpatialSim::remove_drone_network).
    RemoveDroneNetwork {
        network_id: DroneNetworkId,
        /// The network's wire-ABA generation claim.
        generation: u16,
    },
}

/// A spatial-tier universe-scoped mutation scheduled for future application.
/// **Server-origin only** — no `origin`/`request_id` fields (mirrors
/// `factory_protocol::mutation::UniverseMutationScheduled`). Rides the tag-0
/// addon frame as [`SpatialAddonScheduled::Universe`]; reshipped verbatim on
/// broadcast + connect-time / full-resync replay and re-applied at
/// `apply_at_tick` via
/// [`SpatialSim::apply_spatial_universe_op`](crate::SpatialSim::apply_spatial_universe_op)
/// — the single body both server and client run for lockstep determinism.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq)]
pub struct SpatialUniverseMutationScheduled {
    /// Unique scheduled-entry id, minted by the server's monotonic counter
    /// (shared across all wire families under `SERVER_ORIGIN_PREFIX`).
    pub handle: ScheduledMutationHandle,
    /// Tick at which every participant applies this op deterministically.
    pub apply_at_tick: Ticks,
    /// The op to apply.
    pub op: SpatialUniverseOp,
}

impl factory_types::ScheduledMutation for SpatialUniverseMutationScheduled {
    fn scheduled_handle(&self) -> ScheduledMutationHandle {
        self.handle
    }
}

// =============================================================================
// SpatialAddon* — tag-0 addon-frame discriminated wrappers
// =============================================================================
//
// The ghost + universe families ride `SPATIAL_ADDON_TAG` (tag 0) alongside the
// spatial-segment family (the locked decision: no new addon/tag). The
// generic addon-frame request / scheduled / rejected payloads thus carry
// multiple message types under one tag ⇒ the payload must be self-describing.
// These thin wrappers are the discriminator; the **applied** payload does not
// wrap (it rides a distinct typed `SpatialTick::ghost_mutations_applied` field;
// the server-origin universe family has no applied beacon).

/// The tag-0 addon-frame **request** payload: the spatial-segment family or the
/// ghost family. Decoded by the server's `handle_client_addon_mutation`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum SpatialAddonRequest {
    Segment(SpatialSegmentMutationRequest),
    Ghost(GhostMutationRequest),
}

/// The tag-0 addon-frame **scheduled** broadcast payload. Decoded by the
/// client's `apply_addon_scheduled`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum SpatialAddonScheduled {
    Segment(SpatialSegmentMutationScheduled),
    Ghost(GhostMutationScheduled),
    /// Server-origin universe-scoped spatial op. No `Request`/
    /// `Rejected` sibling arms (the family has no client-intent path).
    Universe(SpatialUniverseMutationScheduled),
}

/// The tag-0 addon-frame **rejected** payload (schedule-time, originating
/// client only). Decoded by the client's `apply_addon_mutation_rejected`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum SpatialAddonRejected {
    Segment(SpatialSegmentMutationRejected),
    Ghost(GhostMutationRejected),
}

// =============================================================================
// Ghost cross-batch ref resolver — the spatial-tier analog of
// `factory_protocol::resolver`, kept ENTIRELY off the segment tier so
// `factory_protocol::PROTOCOL_VERSION` needs no bump (the wire-visible
// `AppliedMappings` enum gains no `Ghost` variant).
// =============================================================================

/// Read-only view over a participant's ghost-handle-mappings mirror. The
/// resolver projects a [`GhostIdRef::PendingInScheduled`] ref's
/// `(handle, op_index)` against the applied placements of `handle`. Sibling of
/// `factory_protocol::resolver::HandleMappingLookup`, narrower (ghosts are a
/// single world-scoped tier — no cross-segment / cross-scope contract; a
/// foreign-world ref is caught at apply by the `External` segment-in-world
/// check, §4.2 of the design).
pub trait GhostHandleMappingLookup {
    /// The applied placements for a ghost handle whose apply succeeded, else
    /// `None` (unknown / still-scheduled / failed handle).
    fn get_applied_ghost_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&GhostIdMappings>;
}

/// Empty-store impl — for callers with no cross-batch refs to resolve (tests,
/// parity scenarios, and any `External`-only batch). Every `PendingInScheduled`
/// ref resolves to `UnresolvedHandle`.
impl GhostHandleMappingLookup for () {
    fn get_applied_ghost_mapping(
        &self,
        _handle: ScheduledMutationHandle,
    ) -> Option<&GhostIdMappings> {
        None
    }
}

/// Bare-map impl on the client's wire-shape mirror
/// (`HashMap<ScheduledMutationHandle, GhostIdMappings>`), populated at local
/// ghost-apply time. The server uses a `HandleIndexView`-style adapter instead
/// (its mappings live in the per-handle lifecycle entry).
impl GhostHandleMappingLookup
    for std::collections::HashMap<ScheduledMutationHandle, GhostIdMappings>
{
    fn get_applied_ghost_mapping(
        &self,
        handle: ScheduledMutationHandle,
    ) -> Option<&GhostIdMappings> {
        self.get(&handle)
    }
}

/// Per-op cross-batch ref resolution failure. Rendered into a
/// [`GhostOperationFailureInfo`] (`is_dependency_failure = true`) by
/// `apply_wire_ghost_batch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GhostRefResolutionError {
    /// The referenced handle is unknown / still-scheduled / failed, or its
    /// applied placements have no entry at `op_index` (the referenced
    /// `PlaceGhost` op itself failed).
    UnresolvedHandle {
        handle: ScheduledMutationHandle,
        op_index: u16,
    },
    /// A `CancelGhost` carried a `PendingInScheduled` ref.
    /// Removal targets a real ghost only; cancelling a not-yet-placed ghost is
    /// the scheduled-mutation cancel mechanism. `op_index` is the referenced
    /// op within the pending batch.
    CancelTargetsPending { op_index: u16 },
}

/// Rewrites every [`GhostIdRef::PendingInScheduled`] ref on `ops` to
/// [`GhostIdRef::External`] where the referenced handle applied successfully.
/// Rewrites in place; returns the per-op `(op_index, error)` for
/// refs that could not be resolved — the caller skips those ops. A single
/// shallow pass (each [`GhostOp`] carries at most one ref, checked directly), so
/// unlike the segment resolver there is no deep nested-ref structure and no
/// `has_cross_batch_refs` pre-scan; an all-`External` / `PlaceGhost`-only batch
/// returns an empty `Vec` after the trivial walk. Mirrors
/// `factory_protocol::resolver::resolve_cross_batch_refs`; run by **both** server
/// and client (against a byte-identical mapping set) so the effective ops are
/// identical — load-bearing for lockstep.
///
/// **Same-tick** cross-batch resolution works because the apply drains its tick
/// bucket handle-sorted and records each applied handle's mappings into the
/// lookup *before* the next handle's resolver runs (the place batch has the
/// lower handle, so its mappings are visible to a same-tick configure batch).
pub fn resolve_ghost_cross_batch_refs<H: GhostHandleMappingLookup>(
    ops: &mut [GhostOp],
    lookup: &H,
) -> Vec<(u32, GhostRefResolutionError)> {
    let mut failures: Vec<(u32, GhostRefResolutionError)> = Vec::new();
    for (i, op) in ops.iter_mut().enumerate() {
        let op_index = i as u32;
        match op {
            // No ref to resolve. (The depot ops' buffer ref is a core-entity
            // generation stamp, not a ghost-batch cross-ref.)
            GhostOp::PlaceGhost { .. }
            | GhostOp::SetConstructionCapacity { .. }
            | GhostOp::SetConstructionBuildTime { .. }
            | GhostOp::PlaceConstructionDepot { .. }
            | GhostOp::RemoveConstructionDepot
            | GhostOp::SetConstructionTransportCost { .. } => {}
            // Configure accepts a cross-batch ref: rewrite it to `External`,
            // or fail it (the op is then skipped by the apply walk).
            GhostOp::ConfigureGhost { ghost, .. } => {
                if let GhostIdRef::PendingInScheduled {
                    handle,
                    op_index: ref_op,
                } = *ghost
                {
                    match resolve_one_ghost_ref(lookup, handle, ref_op) {
                        Ok((id, generation)) => *ghost = GhostIdRef::External { id, generation },
                        Err(e) => failures.push((op_index, e)),
                    }
                }
            }
            // Cancel is a removal op: it targets a REAL ghost, so a
            // cross-batch ref is rejected (`CancelTargetsPending`) rather than
            // rewritten — cancelling a not-yet-placed ghost belongs to the
            // scheduled-mutation cancel mechanism, not entity removal. Mirrors
            // the segment family's `RemovalTargetsPending` discipline.
            GhostOp::CancelGhost { ghost } => {
                if let GhostIdRef::PendingInScheduled {
                    op_index: ref_op, ..
                } = *ghost
                {
                    failures.push((
                        op_index,
                        GhostRefResolutionError::CancelTargetsPending { op_index: ref_op },
                    ));
                }
            }
        }
    }
    failures
}

/// Projects a single `(handle, op_index)` against `handle`'s applied placements.
fn resolve_one_ghost_ref<H: GhostHandleMappingLookup>(
    lookup: &H,
    handle: ScheduledMutationHandle,
    op_index: u16,
) -> Result<(GhostId, u16), GhostRefResolutionError> {
    if let Some(mappings) = lookup.get_applied_ghost_mapping(handle) {
        for (pi, ghost_id, generation) in &mappings.placements {
            if *pi == op_index as u32 {
                return Ok((*ghost_id, *generation));
            }
        }
    }
    Err(GhostRefResolutionError::UnresolvedHandle { handle, op_index })
}

/// Walks `ops` and extends `out` with every [`ScheduledMutationHandle`] named by
/// a [`GhostIdRef::PendingInScheduled`] ref. The server's spatial
/// resync path uses this to decide which applied-handle [`GhostIdMappings`] to
/// reship so a resyncing client resolves its pending cross-batch refs locally
/// (the `SpatialWorldBundle.ghost_handle_mappings` analog of the segment
/// family's `collect_referenced_handles` → `handle_id_mappings`).
pub fn collect_ghost_referenced_handles(ops: &[GhostOp], out: &mut Vec<ScheduledMutationHandle>) {
    for op in ops {
        if let GhostOp::ConfigureGhost {
            ghost: GhostIdRef::PendingInScheduled { handle, .. },
            ..
        } = op
        {
            out.push(*handle);
        }
    }
}

// =============================================================================
// apply_wire_ghost_batch — the ghost apply pipeline
// =============================================================================

/// Spec well-formedness predicate.
///
/// The library validates **well-formedness only** — not footprint / collision /
/// placement-legality (those are upper-layer, `docs/claude/scope-boundaries.md`).
/// The `target` half stays conservatively unvalidated (no cheap pure
/// predicate is justified for the current `ConstructionSpec` variants;
/// the born-config `Add`'s own apply-time validation is the real
/// backstop — a bad target surfaces as the `Add`'s `operation_failures`,
/// routed by the server bridge). The **material bill** is validated
/// structurally: at most [`MAX_GHOST_MATERIAL_LINES`] lines (a
/// wire-carried spec must not smuggle an unbounded allocation into the
/// hashed ghost row) and every line's `qty > 0` (a zero-quantity line
/// would enqueue a no-op withdraw and a zero-item deposit-back — noise
/// with no meaning). The `MalformedSpec` per-op failure path in
/// `apply_wire_ghost_batch` is the seam future validation tightens
/// without a wire change.
fn ghost_spec_well_formed(spec: &GhostSpec) -> bool {
    spec.materials.len() <= MAX_GHOST_MATERIAL_LINES
        && spec.materials.iter().all(|&(_, qty)| qty > 0)
}

/// Single source of truth for the ghost-wire-mutation apply pipeline. Called by
/// both server (`apply_pending_ghost_mutations_impl`) and client
/// (`apply_scheduled_ghost_mutations_impl`) so they apply byte-identical
/// effective ops to byte-identical spatial state — load-bearing for lockstep
/// determinism. Mirrors [`apply_wire_spatial_segment_batch`], world-scoped + with
/// `id_mappings`.
///
/// Pipeline:
/// 1. Apply-time world-missing check → whole-request abort via
///    [`GhostWireApplyError::WorldMissing`] (the server maps it to
///    `BroadcastCancelled(ApplyFailed)`, mirroring spatial `SegmentMissing`).
/// 2. Per-op walk in wire (input) order:
///    - [`GhostOp::PlaceGhost`]: a segment-in-world check
///      (`world_for_segment(segment) == Some(world)` covers liveness +
///      ownership; stale/foreign → per-op failure), then spec well-formedness
///      (`ghost_spec_well_formed`; reject → per-op failure), then a
///      deterministic allocate + store via [`SpatialSim::place_ghost`] recording
///      `(op_index, ghost_id, generation)` in `id_mappings`.
///    - [`GhostOp::ConfigureGhost`] (**config-class** — allocates
///      nothing, no `id_mappings` entry): validate the `External` ref
///      (segment-in-world covers a cross-world/tombstoned-segment ref; live slot;
///      ABA `generation` match → else `StaleGhostRef`), then the **config-lockout**
///      (the replicated [`GhostState`] must be `Intent` → else `ConfigLocked`;
///      the build-started analog of the reconfiguration lockout), then spec
///      well-formedness, then a whole-spec replace via
///      [`SpatialSim::reconfigure_ghost`]. Each gate is a per-op failure (the
///      rest of the paste still applies).
/// 3. Return the echoed ops + per-op failures + id_mappings.
///
/// **Sequence-order contract**: failures + id_mappings are emitted in `op_index`
/// order (single-bin walk, no cross-bin merge) ⇒ byte-identical across peers.
///
/// A placed ghost starts in [`GhostState::Intent`], enqueued for a construction
/// drone; the build-completion tick is set on its **flight** at dispatch,
/// not here. The only apply-tick-sensitive step is the
/// cancel-of-committed-`Add` window predicate, which reads the supplied
/// `apply_at_tick`.
///
/// This is the clock-deriving wrapper for callers without a replicated apply
/// tick (tests / parity harnesses): it derives `apply_at_tick` as
/// `current_tick() + 1` (the pre-tick apply slot). The lockstep production
/// callers (`apply_pending_ghost_mutations_impl` /
/// `apply_scheduled_ghost_mutations_impl`) call [`apply_wire_ghost_batch_at`]
/// with the **replicated wire `apply_at_tick`** instead, so the predicate
/// is a pure function of replicated state regardless of local drain timing.
pub fn apply_wire_ghost_batch<H: GhostHandleMappingLookup>(
    universe: &Universe,
    spatial: &mut SpatialSim,
    ghost_handle_lookup: &H,
    world_id: WorldId,
    operations: Vec<GhostOp>,
) -> Result<AppliedGhostOutcome, GhostWireApplyError> {
    let apply_at_tick = universe.current_tick() + 1;
    apply_wire_ghost_batch_at(
        universe,
        spatial,
        ghost_handle_lookup,
        world_id,
        apply_at_tick,
        operations,
    )
}

/// [`apply_wire_ghost_batch`] with an explicit `apply_at_tick` — the lockstep
/// entry point both production callers use. `apply_at_tick` is the batch's
/// **replicated** apply tick (the server's scheduled `apply_at_tick`, broadcast
/// on `GhostMutationScheduled`), so the cancel-of-committed-`Add` predicate
/// (`apply_at_tick < add_apply_tick`) is a pure function of replicated state —
/// server and every client decide identically even if a client were to drain an
/// overdue bin at a later local tick.
pub fn apply_wire_ghost_batch_at<H: GhostHandleMappingLookup>(
    universe: &Universe,
    spatial: &mut SpatialSim,
    ghost_handle_lookup: &H,
    world_id: WorldId,
    apply_at_tick: Ticks,
    mut operations: Vec<GhostOp>,
) -> Result<AppliedGhostOutcome, GhostWireApplyError> {
    if universe.world(world_id).is_none() {
        return Err(GhostWireApplyError::WorldMissing);
    }
    // This batch's replicated apply tick — the cancel-of-committed-
    // `Add` window predicate reads it. Supplied by the caller (the wire
    // `apply_at_tick`) rather than recomputed from the local clock, so a client
    // draining an overdue bin still matches the server's verdict.
    let apply_tick = apply_at_tick;
    // Echo the PRE-rewrite ops back to the broadcast caller so each participant
    // can run the resolver independently against its own mirror (lockstep) —
    // mirrors the segment family's `broadcast_operations` (lib.rs apply path).
    let broadcast_operations = operations.clone();
    // Cross-batch resolver pre-pass: rewrite resolvable
    // `PendingInScheduled` configure refs to `External` in place; unresolved
    // refs (and any `CancelGhost { PendingInScheduled }`) become per-op
    // failures (the op stays `PendingInScheduled` and is skipped by the walk
    // below). Seeds `failures` in op order.
    let mut failures: Vec<(u32, GhostOperationFailureInfo)> =
        resolve_ghost_cross_batch_refs(&mut operations, ghost_handle_lookup)
            .into_iter()
            .map(|(op_index, err)| {
                let reason = match err {
                    GhostRefResolutionError::UnresolvedHandle { handle, op_index } => {
                        format!("UnresolvedHandle({:?}, op_index={})", handle, op_index)
                    }
                    GhostRefResolutionError::CancelTargetsPending { op_index } => {
                        format!("CancelTargetsPending(op_index={})", op_index)
                    }
                };
                (
                    op_index,
                    GhostOperationFailureInfo {
                        reason,
                        is_dependency_failure: true,
                    },
                )
            })
            .collect();
    let mut placements: Vec<(u32, GhostId, u16)> = Vec::new();
    for (op_index, op) in operations.iter().enumerate() {
        let op_index = op_index as u32;
        match op {
            GhostOp::PlaceGhost {
                spec,
                segment,
                coords,
            } => {
                // Per-op segment validation: live AND in this world. A
                // tombstoned/foreign segment fails this op only — the rest of
                // the batch still applies (best-effort per-op).
                if universe.world_for_segment(*segment) != Some(world_id) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownSegment({:?})", segment),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                if !ghost_spec_well_formed(spec) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("MalformedSpec({})", spec.target.variant_name()),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // Deterministic allocate + store on BOTH server and client.
                let (ghost_id, generation) =
                    spatial.place_ghost(world_id, *segment, (**spec).clone(), *coords);
                placements.push((op_index, ghost_id, generation));
            }
            GhostOp::ConfigureGhost { ghost, spec } => {
                // After the resolver pre-pass an unresolved `PendingInScheduled`
                // ref stays unrewritten; its `UnresolvedHandle` failure is
                // already in `failures`, so skip (no double-report).
                let (id, generation) = match ghost {
                    GhostIdRef::External { id, generation } => (id, generation),
                    GhostIdRef::PendingInScheduled { .. } => continue,
                };
                // (1) Segment live AND in this world — covers a tombstoned
                // segment and a cross-world ref uniformly (the `GhostId`
                // self-locates its segment; a foreign-world ghost's segment is
                // not in `world_id`). Per-op (the rest of the paste applies).
                if universe.world_for_segment(id.originating_segment()) != Some(world_id) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownGhost({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (2) Live slot. `None` ⇒ out-of-range / tombstoned (e.g. the
                // ghost already built + torn down).
                let Some((slot_generation, state)) = spatial.ghost_row_status(*id) else {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownGhost({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                };
                // (3) ABA generation match — a stale ref to a reused slot fails.
                if slot_generation != *generation {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!(
                                "StaleGhostRef({:?}, claimed={}, slot={})",
                                id, generation, slot_generation
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (4) Config-lockout (relaxed) — a configure is
                // allowed while the ghost is `Intent` (unrestricted), OR while its
                // construction drone is still `Outbound` (the spec the drone builds
                // is read at arrival, so the configure rewrites the build payload
                // for free). Once the flight arrives (flips `Returning` — the
                // born-config `Add` is committed) the ghost locks out (the
                // ghost-tier analog of the reconfiguration lockout). The predicate
                // reads the replicated flight + ghost state, identical on every peer.
                let (configurable, dispatched) = match state {
                    GhostState::Intent => (true, false),
                    GhostState::Construction { flight } => (
                        spatial.ghost_flight_is_outbound(universe, *id, flight),
                        true,
                    ),
                    // Building (drone arrived, born-config `Add` scheduled): the
                    // spec was captured into the commit at arrival, so a configure
                    // can no longer change what the `Add` builds — always locked.
                    // Only a whole-build cancel is meaningful once
                    // committed.
                    GhostState::Building { .. } => (false, false),
                };
                if !configurable {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("ConfigLocked({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (4b) The D6 bill-equality gate: once dispatched (a
                // `Construction` ghost — its drone reserved/picked the kit
                // against the OLD bill), the whole-spec replace must keep
                // the bill byte-identical (`Vec` equality — line order is
                // load-bearing: line index pairs each bill entry with its
                // flight `MaterialLine`), so kit == bill(current spec) at
                // every point after dispatch and pickup / deposit-back /
                // abort all derive from the same replicated spec. Recipe
                // (target) changes pass; a bill change requires cancel +
                // re-place. Both operands are replicated → every peer
                // decides identically. While `Intent`: unrestricted
                // (nothing reserved or picked yet).
                if dispatched
                    && let Some(old_bill) = spatial.ghost_materials(*id)
                    && old_bill != spec.materials
                {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("BillMismatch({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (5) Spec well-formedness (the same conservative v1 bar as
                // `PlaceGhost`; the born-config `Add` apply is the real backstop).
                if !ghost_spec_well_formed(spec) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("MalformedSpec({})", spec.target.variant_name()),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (6) Whole-spec replace — deterministic on BOTH peers. No
                // `id_mappings` entry (a configure allocates nothing).
                let reconfigured = spatial.reconfigure_ghost(*id, (**spec).clone());
                debug_assert!(
                    reconfigured,
                    "reconfigure_ghost on a slot just validated live"
                );
            }
            GhostOp::CancelGhost { ghost } => {
                // Cancel accepts an `External` ref only (the resolver already
                // failed a `PendingInScheduled` cancel as `CancelTargetsPending`,
                // leaving it unrewritten ⇒ skip here, no double-report).
                let GhostIdRef::External { id, generation } = ghost else {
                    continue;
                };
                // (1) Segment live AND in this world (covers cross-world /
                // tombstoned-segment uniformly).
                if universe.world_for_segment(id.originating_segment()) != Some(world_id) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownGhost({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (2) Live slot + (3) ABA generation match.
                let Some((slot_generation, state)) = spatial.ghost_row_status(*id) else {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownGhost({:?})", id),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                };
                if slot_generation != *generation {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!(
                                "StaleGhostRef({:?}, claimed={}, slot={})",
                                id, generation, slot_generation
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // (4) Cancel-lockout (relaxed) + (5) teardown — a
                // cancel is allowed while the ghost is:
                //   * `Intent` — clean teardown (drop the row + build-queue entry);
                //   * `Construction { Outbound }` — recall the drone (free the pool,
                //     drop the flight + the ghost — Option A);
                //   * `Building` with the born-config `Add` not yet applied
                //     (`apply_tick < add_apply_tick`) — the
                //     cancel-of-committed-`Add`: drop the ghost row (replicated) and
                //     request the server bridge to `cancel_scheduled` the `Add`
                //     (server-only; clients drop it from the broadcast `Cancelled`).
                // Once the `Add` applies (`apply_tick >= add_apply_tick`) the ghost
                // locks out (the build won the race). The predicate reads the
                // replicated flight + ghost state (incl. the hashed
                // `Building.add_apply_tick`), identical on every peer; recall /
                // teardown are pure functions of prior state.
                match state {
                    GhostState::Intent => {
                        let removed = spatial.remove_ghost(universe, *id);
                        debug_assert!(removed, "remove_ghost on a slot just validated live");
                    }
                    GhostState::Construction { flight }
                        if spatial.ghost_flight_is_outbound(universe, *id, flight) =>
                    {
                        spatial.recall_ghost_flight(universe, *id, flight);
                    }
                    GhostState::Building {
                        add_apply_tick,
                        add_handle,
                    } if apply_tick < add_apply_tick => {
                        // Cancel-of-committed-`Add`: request the bridge to cancel
                        // the scheduled `Add` (server-only — guaranteed to succeed
                        // since `apply_tick < add_apply_tick` means the `Add` is
                        // still scheduled when the bridge runs), then drop the ghost
                        // row on both peers.
                        spatial.request_add_cancel(add_handle);
                        let removed = spatial.remove_ghost(universe, *id);
                        debug_assert!(removed, "remove_ghost on a slot just validated live");
                    }
                    _ => {
                        failures.push((
                            op_index,
                            GhostOperationFailureInfo {
                                reason: format!("CancelLocked({:?})", id),
                                is_dependency_failure: false,
                            },
                        ));
                        continue;
                    }
                }
            }
            GhostOp::SetConstructionCapacity { count } => {
                // Config-class spatial-tier capacity op: set this
                // world's construction-drone fleet size (the depot pool's
                // `total`). Carries no ref + allocates no id_mapping.
                // Replicated — server + every client apply the identical value
                // at the same `apply_at_tick`, so the per-world hashed pool
                // converges. Capacity is a **depot property**: a world with no
                // depot fails per-op (`NoDepot`), identically on every peer
                // (the depot is replicated state).
                if !spatial.set_construction_capacity(world_id, *count) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("NoDepot({:?})", world_id),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
            GhostOp::SetConstructionBuildTime { ticks } => {
                // Config-class spatial-tier build-time op: set this
                // world's construction build time. Well-formed for any `ticks`;
                // carries no ref + allocates no id_mapping. Replicated — server +
                // every client apply the identical value at the same
                // `apply_at_tick`, so the per-world hashed build time converges.
                spatial.set_construction_build_time(world_id, *ticks);
            }
            GhostOp::PlaceConstructionDepot {
                segment,
                coords,
                power_source,
                material_station,
                material_station_generation,
                capacity,
            } => {
                // Depot placement: LINK embedder-created core entities (the
                // power buffer + the material station) by generation-stamped
                // ref; create no core entity. Per-op gates, each over
                // replicated state (identical verdict on every peer):
                // segment live + in this world; buffer ref co-segment +
                // live + ABA generation match; material-station ref (unless
                // the unbacked sentinel) segment-in-world + live + ABA
                // generation match; one depot per world.
                if universe.world_for_segment(*segment) != Some(world_id) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("UnknownSegment({:?})", segment),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                // Co-segment constraint (§4): the depot's power foot
                // must live in its anchor segment — it keeps every arrival
                // drain bucketed to a segment whose death also kills the
                // depot (no third-segment drain escapes the orphan
                // reconcile), the `SetStationPowerSource` posture.
                if power_source.segment != *segment {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!(
                                "PowerSourceNotCoSegment(buffer segment {:?}, depot segment {:?})",
                                power_source.segment, segment
                            ),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                if let Err(e) = universe.validate_power_buffer_ref(
                    PowerBufferRef::new(power_source.segment, power_source.buffer),
                    power_source.generation,
                ) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("StalePowerBufferRef: {:?}", e),
                            is_dependency_failure: false,
                        },
                    ));
                    continue;
                }
                if !material_station.local.is_none() {
                    if universe.world_for_segment(material_station.segment) != Some(world_id) {
                        failures.push((
                            op_index,
                            GhostOperationFailureInfo {
                                reason: format!(
                                    "MaterialStationSegmentUnknown({:?})",
                                    material_station.segment
                                ),
                                is_dependency_failure: false,
                            },
                        ));
                        continue;
                    }
                    if let Err(e) = universe
                        .validate_slot_bank_ref(*material_station, *material_station_generation)
                    {
                        failures.push((
                            op_index,
                            GhostOperationFailureInfo {
                                reason: format!("StaleMaterialStationRef: {:?}", e),
                                is_dependency_failure: false,
                            },
                        ));
                        continue;
                    }
                }
                let placed = spatial.place_construction_depot(
                    world_id,
                    ConstructionDepot {
                        segment: *segment,
                        coords: *coords,
                        pool: ConstructionDronePool {
                            total: *capacity,
                            in_flight: 0,
                        },
                        power_buffer: power_source.buffer,
                        power_buffer_generation: PowerBufferGeneration::from_raw(
                            power_source.generation,
                        ),
                        material_station: *material_station,
                        material_station_generation: *material_station_generation,
                    },
                );
                if !placed {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("DepotAlreadyPlaced({:?})", world_id),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
            GhostOp::RemoveConstructionDepot => {
                // Depot removal: drops the depot + its world's in-flight
                // construction flights (each live Outbound ghost requeues to
                // Intent; the server releases the ledger) — the replicated
                // `teardown_depot` disposition, identical on every peer.
                if !spatial.remove_construction_depot(universe, world_id) {
                    failures.push((
                        op_index,
                        GhostOperationFailureInfo {
                            reason: format!("NoDepot({:?})", world_id),
                            is_dependency_failure: false,
                        },
                    ));
                }
            }
            GhostOp::SetConstructionTransportCost { config } => {
                // Config-class spatial-tier trip-cost op. Well-formed for any
                // config (costs saturate; travel clamps to the leg horizon +
                // the construction minimum leg); carries no ref + allocates
                // no id_mapping. Replicated — identical on every peer.
                spatial.set_construction_transport_cost(world_id, config.clone());
            }
        }
    }
    // Resolver failures (seeded first, in op order) + walk failures (appended
    // in op order) are each op-ordered but interleaved; a stable sort by
    // `op_index` restores the global op order (deterministic ⇒ byte-identical
    // on every peer). An op is either resolver-failed or walk-processed, never
    // both, so there are no duplicate keys.
    failures.sort_by_key(|(op_index, _)| *op_index);
    Ok(AppliedGhostOutcome {
        // Echo the PRE-rewrite ops (with `PendingInScheduled` intact) so the
        // broadcast caller's recipients re-run the resolver against their own
        // mirror — the segment family's `broadcast_operations` contract.
        operations: broadcast_operations,
        operation_failures: failures,
        id_mappings: GhostIdMappings { placements },
    })
}
