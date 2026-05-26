//! Spatial-tier mutation wire envelope (Phase 7e — #108; relocated
//! from `factory-spatial-protocol` by Phase 7e-followup — #115).
//!
//! Mirrors `factory_protocol::mutation`'s shape for the spatial wire
//! family: player-issued mutations that touch spatial-owned state.
//! The first (and currently only) spatial wire op is
//! [`SpatialSegmentOp::SetStationDroneCount`], relocated from
//! `factory_protocol::SegmentOp` per closed-core-boundary §3.
//!
//! ## Home (Phase 7e-followup — #115)
//!
//! Lives in `factory-spatial` (the implementation crate) and is
//! re-exported from `factory_spatial_protocol::mutation` for the wire-
//! surface consumers. The relocation was driven by the deferred
//! server/client integration: [`crate::SpatialWorldBundle`]'s new
//! `pending_spatial_segment_mutations` field references
//! [`SpatialSegmentMutationScheduled`]; keeping the wire-envelope types
//! here avoids a `factory-spatial → factory-spatial-protocol` cycle
//! (the existing direction is the reverse). Public API surface
//! unchanged for consumers — they still see
//! `factory_spatial_protocol::mutation::*` via re-export.
//!
//! ## Scope vs `factory_protocol::mutation`
//!
//! Narrower:
//! - **External-only refs** ([`StationWireRef`]). No `Pending` /
//!   cross-batch ref variant — Phase 7e dropped that support (a
//!   player who needs to set drone counts at AddStation time uses
//!   `StationSpec.local_drones` / `global_drones` directly; no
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

use factory_core::world::{DroneCountChange, Universe};
use factory_types::{
    ScheduledMutationHandle, ScheduledMutationOrigin, SegmentId, StationId, StationRef, Ticks,
    TransportMode,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::SpatialSim;

// =============================================================================
// SpatialSegmentOp — the wire IR
// =============================================================================

/// Spatial-tier player mutation wire op family. **External-only refs**
/// — no Pending / cross-batch ref variant.
///
/// First (and only) variant is [`Self::SetStationDroneCount`], the
/// Phase-7e relocation target from `factory_protocol::SegmentOp`. Future
/// spatial wire ops (e.g. if construction drones gain a player
/// command flow) would join this enum.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
pub enum SpatialSegmentOp {
    /// Change a station's drone count for one [`TransportMode`]. Apply
    /// failures (insufficient available drones / in-flight floor)
    /// surface in [`AppliedSpatialSegmentMutation::operation_failures`]
    /// as [`SpatialOperationFailureInfo`] with the wrapped
    /// [`factory_core::drone::DroneError`] formatted into the `reason`
    /// string. Stale [`StationWireRef`] (generation mismatch) similarly
    /// surfaces as per-op [`SpatialOperationFailureInfo`].
    SetStationDroneCount {
        station: StationWireRef,
        mode: TransportMode,
        change: DroneCountChange,
    },
}

/// External-only validated station reference for spatial wire ops.
/// Mirrors `factory_core::world::wire_ops::StationIdRef::External`
/// (the only variant the spatial wire pipeline accepts); the in-batch
/// / cross-batch Pending variants don't exist here — Phase 7e dropped
/// cross-batch ref support for the relocated wire op (rationale:
/// `StationSpec` already carries initial drone counts via
/// `local_drones` / `global_drones`, so the AddStation + same-batch
/// SetStationDroneCount cross-batch pattern is workaround-able with
/// no functional loss).
///
/// Validation happens at apply time via pub
/// [`Universe::validate_station_ref`] — same ABA-validation primitive
/// `factory-protocol`'s wire pipeline uses internally.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct StationWireRef {
    pub id: StationId,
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
    /// Tick when all clients apply the mutation. May equal
    /// `accepted_at_tick + 1` (immediate) or be further in the
    /// future (construction delay, configured by the game layer).
    pub apply_at_tick: Ticks,
}

/// A spatial mutation that has been applied by the server at the
/// current tick.
///
/// Phase 7e-followup (#115): rides a new field on
/// `factory_spatial_protocol::SpatialTick` alongside `drone_outputs` —
/// the spatial-wire sibling of
/// `factory_protocol::ServerTick.segment_mutations_applied`. Carries
/// the per-op failures so the originating client + every other client
/// can verify lockstep apply outcomes. (Doc-link spelled qualified
/// rather than `[crate::SpatialTick]` because `SpatialTick` lives in
/// the sibling `factory-spatial-protocol` crate, not this one.)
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
/// duplicated (Phase 7e — string-based `reason` doesn't benefit from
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
    /// Phase 7e-followup (#115): client is in `AwaitingResync` and the
    /// schedule must be rejected (mirrors
    /// `factory_protocol::mutation::SegmentMutationErrorKind::AwaitingResync`).
    /// Server-side belt-and-suspenders gate; the client-side
    /// `awaiting_resync` flag should normally catch the request before
    /// it reaches the wire.
    AwaitingResync,
    // Note: there is no `CrossWorldSegment` variant. The
    // segment-family rejection enum carries it because
    // `SegmentMutationRequest` historically grew a `world_id` field
    // that could mismatch the segment's actual owner; the spatial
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
/// pipeline. Called by both server (`apply_pending_spatial_mutations_impl`
/// — post-#108 Commit B) and client (`apply_scheduled_spatial_mutations_impl`
/// — post-#108 Commit B) so they apply byte-identical effective ops to
/// byte-identical spatial state — load-bearing for lockstep determinism.
/// Mirrors [`factory_protocol::mutation::apply_wire_segment_batch`]
/// shape, narrower scope (External-only refs, no cascade, no
/// id_mappings, no op_results).
///
/// Pipeline:
/// 1. Apply-time `SegmentMissing` check → whole-request abort via
///    [`SpatialWireApplyError::SegmentMissing`].
/// 2. Per-op walk in wire (input) order:
///    a. ABA validation via pub [`Universe::validate_station_ref`].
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
/// list in op_index order via the Phase-7b sort inside `commit_inner`;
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
                let station_ref = StationRef::new(segment_id, station.id);
                if let Err(e) = universe.validate_station_ref(station_ref, station.generation) {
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
                // as defense in depth (R2-S1 fold).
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
        }
    }
    Ok(AppliedSpatialSegmentOutcome {
        operations,
        operation_failures: failures,
    })
}
