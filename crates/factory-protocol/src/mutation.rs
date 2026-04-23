//! Protocol messages for mutation requests and responses.
//!
//! These types define the wire format for client-initiated mutations
//! (building placement, removal, recipe changes) and server responses
//! (scheduling, application results, rejections).
//!
//! # Message Flow
//!
//! 1. Client sends `MutationRequest` with operations + metadata
//! 2. Server validates and schedules → broadcasts `MutationScheduled` to all clients
//!    (or sends `MutationRejected` to originating client)
//! 3. At `apply_at_tick`, server applies mutation → includes `AppliedMutation` in `ServerTick`
//! 4. All clients apply the same mutation at the same tick (deterministic)

use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};
use factory_core::world::ItemLossReport;
use factory_types::{
    BeltId, FactoryId, FluidNodeId, FluidTankId, PassiveFluidSourceId, RouterId, SegmentId,
    StationId, StorageId, Ticks,
};
use rkyv::{Archive, Deserialize, Serialize};

// Re-export the shared wire IR + executor so callers that reach for
// `factory_protocol::mutation::{MutationOp, apply_ops_to_mutation,
// validate_wire_ops}` don't have to know the definitions now live in
// factory-core. Keeping the re-export here also avoids a wire-level crate
// boundary hop for consumers that already import from this module.
pub use factory_core::world::{
    MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError, apply_ops_to_mutation,
    collect_wire_validation_failures, validate_wire_ops,
};

/// Build `IdMappings` from a [`CommitResult`], pairing each real id with
/// the generation its per-array sidecar held at allocation time.
///
/// Every pending id in a `{kind}_id_map` must have a matching entry in
/// `{kind}_generations` — populated in the same `add_*_to_segment`
/// helpers that populate the id maps. A missing entry is a builder bug;
/// the panic below catches it loudly. Silently defaulting to generation
/// 0 would produce wire mappings that pass validation on fresh slots
/// but break the moment a slot is reused.
///
/// Pure function of `CommitResult` — no server/client state. Both the
/// server's post-apply broadcast path and the client's local
/// [`crate::resolver::HandleMappingLookup`] mirror call this. The
/// returned per-kind `Vec`s are sorted by `pending_index` so the
/// structure is byte-identical across participants under the Path A
/// lockstep contract — the underlying `{kind}_id_map` HashMaps use
/// `RandomState` with process-local seeds, so raw iteration order is
/// nondeterministic and would diverge the serialized form even when
/// the contents agree.
///
/// [`CommitResult`]: factory_core::world::CommitResult
pub fn build_id_mappings(result: &factory_core::world::CommitResult) -> IdMappings {
    const MISSING_GEN: &str = "pending id in id_map has no matching generations entry";
    fn sorted<P: Copy, I: Copy>(
        id_map: &std::collections::HashMap<P, I>,
        get_generation: impl Fn(&P) -> Option<u16>,
        extract_pending: impl Fn(P) -> u16,
    ) -> Vec<(u16, I, u16)> {
        let mut out: Vec<(u16, I, u16)> = id_map
            .iter()
            .map(|(pending, actual)| {
                let generation = get_generation(pending).expect(MISSING_GEN);
                (extract_pending(*pending), *actual, generation)
            })
            .collect();
        out.sort_by_key(|(pending_index, _, _)| *pending_index);
        out
    }
    IdMappings {
        factories: sorted(
            &result.factory_id_map,
            |p| result.factory_generations.get(p).copied(),
            |p| p.0,
        ),
        storages: sorted(
            &result.storage_id_map,
            |p| result.storage_generations.get(p).copied(),
            |p| p.0,
        ),
        routers: sorted(
            &result.router_id_map,
            |p| result.router_generations.get(p).copied(),
            |p| p.0,
        ),
        belts: sorted(
            &result.belt_id_map,
            |p| result.belt_generations.get(p).copied(),
            |p| p.0,
        ),
        stations: sorted(
            &result.station_id_map,
            |p| result.station_generations.get(p).copied(),
            |p| p.0,
        ),
        fluid_nodes: sorted(
            &result.fluid_node_id_map,
            |p| result.fluid_node_generations.get(p).copied(),
            |p| p.0,
        ),
        fluid_tanks: sorted(
            &result.fluid_tank_id_map,
            |p| result.fluid_tank_generations.get(p).copied(),
            |p| p.0,
        ),
        fluid_sources: sorted(
            &result.fluid_source_id_map,
            |p| result.fluid_source_generations.get(p).copied(),
            |p| p.0,
        ),
    }
}

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a mutation on a segment.
///
/// The client does NOT apply this locally — it waits for the server's
/// `MutationScheduled` response. The game frontend MAY show a ghost/placeholder
/// visual, but that is purely cosmetic (not managed by factory-lib).
///
/// Commit semantics are best-effort per-op: the server applies every op
/// that validates at apply time, and any that fail surface in
/// [`AppliedMutation::operation_failures`]. There is no all-or-nothing
/// mode — upper layers that want all-or-nothing guarantees must
/// construct batches they've already locally validated, or treat any
/// non-empty `operation_failures` as a full-batch failure themselves.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct MutationRequest {
    /// Client-local ID for matching the server's response.
    /// Monotonically increasing per client session.
    pub request_id: u64,
    /// Optional client-pre-assigned [`ScheduledMutationHandle`]. When
    /// `Some`, the top 32 bits must equal the submitting client's
    /// assigned prefix (see [`crate::ScheduledMutationHandle`] for the
    /// layout); the server rejects mismatched prefixes with
    /// [`MutationErrorKind::HandleUnauthorized`]. When `None`, the server
    /// allocates a handle from the reserved server-origin range
    /// ([`crate::SERVER_ORIGIN_PREFIX`]) — the fallback used by
    /// pre-welcome / offline / test call paths that don't need
    /// cross-batch ref continuity.
    pub handle: Option<ScheduledMutationHandle>,
    /// Which segment to mutate.
    pub segment_id: SegmentId,
    /// The requested mutation operations.
    pub operations: Vec<MutationOp>,
    /// Per-operation opaque metadata (indexed parallel to operations).
    /// Core protocol treats as opaque bytes; game layer encodes/decodes
    /// positions, visuals, and other game-specific data.
    pub operation_metadata: Vec<Option<Vec<u8>>>,
}

// `MutationOp` lives in `factory_core::world::wire_ops`; re-exported at the
// top of this module so existing `factory_protocol::mutation::MutationOp`
// paths keep working.

// =============================================================================
// Server → All Clients (broadcast)
// =============================================================================

/// Server confirms a mutation and schedules it for all clients.
///
/// Broadcast to ALL clients. The originating client (if any) matches by
/// `request_id` and treats it as an ack; other clients queue the entry
/// for apply. Non-originators can also inspect [`Self::origin`] to
/// distinguish player-driven mutations from server-driven ones.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct MutationScheduled {
    /// Echoed from the originating client's request. `0` for server-
    /// originated mutations that have no request_id to echo (clients
    /// should rely on [`Self::origin`] instead of matching request_id
    /// for server-origin entries).
    pub request_id: u64,
    /// Unique identifier for this scheduled entry. Used by
    /// [`crate::CancelScheduledMutation`] to name the entry for cancel
    /// and — in Phase 9 — by future `FactoryIdRef::PendingInScheduled`
    /// refs for cross-batch entity resolution.
    pub handle: ScheduledMutationHandle,
    /// Origin of this scheduled mutation. `Client(ClientId)` for player-
    /// initiated submissions; `Server` for upper-layer-game-rules /
    /// construction-drone / NPC / timed-event mutations injected via
    /// `ServerSubsystem::schedule_server_mutation`.
    pub origin: ScheduledMutationOrigin,
    /// Which segment is being mutated.
    pub segment_id: SegmentId,
    /// The operations being performed (same as request, possibly normalized).
    pub operations: Vec<MutationOp>,
    /// Passthrough metadata from the request.
    pub operation_metadata: Vec<Option<Vec<u8>>>,
    /// Tick when the server validated and accepted the mutation.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the mutation.
    /// May equal `accepted_at_tick + 1` (immediate) or be further in the future
    /// (construction delay, configured by the game layer).
    pub apply_at_tick: Ticks,
}

/// A mutation that has been applied by the server at the current tick.
///
/// Included in `ServerTick::mutations_applied` for the tick when the mutation
/// takes effect. Contains ID mappings so clients can resolve pending IDs
/// to actual entity IDs assigned by the server.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct AppliedMutation {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// The [`ScheduledMutationHandle`] this apply belongs to. Carries
    /// the same value that was broadcast via
    /// [`MutationScheduled::handle`]. Lets non-originating clients
    /// correlate the authoritative `id_mappings` against the entry
    /// they locally populated in `handle_mappings`, so a Path A
    /// lockstep divergence surfaces immediately at apply time (instead
    /// of waiting for the next checksum cadence or a later
    /// cross-batch-ref resolution failure).
    pub handle: ScheduledMutationHandle,
    /// Which segment was mutated.
    pub segment_id: SegmentId,
    /// The operations that were applied.
    pub operations: Vec<MutationOp>,
    /// Passthrough metadata from the request.
    pub operation_metadata: Vec<Option<Vec<u8>>>,
    /// Mapping from pending indices to actual entity IDs.
    pub id_mappings: IdMappings,
    /// Report of any items lost during removal operations.
    pub item_loss: ItemLossReport,
    /// Per-operation failures. Each entry is `(op_index, failure_info)`
    /// where `op_index` is the position in `operations`. Empty if every
    /// op committed cleanly.
    pub operation_failures: Vec<(u32, OperationFailureInfo)>,
}

/// Describes why a single operation failed during apply.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct OperationFailureInfo {
    /// Human-readable description of the error.
    pub reason: String,
    /// Whether this was a direct failure or cascaded from a dependency.
    pub is_dependency_failure: bool,
}

/// Mapping from pending ids to `(pending_index, actual_id, generation)`.
///
/// `pending_index` is the 0-based index within the `operations` list for
/// `Add*` ops of that kind. For example, if `operations` contains two
/// `AddFactory` ops, the first gets `pending_index = 0` and the second gets
/// `pending_index = 1`. The index matches the `u16` inside the corresponding
/// `Pending*Id` produced by the builder.
///
/// `generation` is the per-array sidecar value captured at the moment the
/// entity was allocated. Clients record it alongside the id so later wire
/// mutations that reference the entity as `Existing { id, generation }`
/// carry the claim needed by `validate_wire_ops`.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct IdMappings {
    pub factories: Vec<(u16, FactoryId, u16)>,
    pub storages: Vec<(u16, StorageId, u16)>,
    pub routers: Vec<(u16, RouterId, u16)>,
    pub belts: Vec<(u16, BeltId, u16)>,
    pub stations: Vec<(u16, StationId, u16)>,
    /// Fluid-node id mappings. Fluid nodes have no per-slot generation
    /// sidecar today, so the third tuple element is always `0` — it remains
    /// in the schema for wire-format symmetry with the other kinds and to
    /// let a future per-node sidecar be adopted without a further wire
    /// break.
    pub fluid_nodes: Vec<(u16, FluidNodeId, u16)>,
    /// Fluid-tank id mappings. First fluid-kind mapping with a real
    /// generation: clients record the third tuple element and supply it
    /// back via `FluidTankIdRef::Existing { id, generation }` so later
    /// wire ops pass `validate_wire_ops`.
    pub fluid_tanks: Vec<(u16, FluidTankId, u16)>,
    /// Passive-fluid-source id mappings. Second fluid-kind mapping with a
    /// real per-slot generation sidecar (after tanks). Used by
    /// `{Remove,Attach,Detach}PassiveFluidSource` wire ops that cite the
    /// generation on `Existing` refs.
    pub fluid_sources: Vec<(u16, PassiveFluidSourceId, u16)>,
}

// =============================================================================
// Server → Originating Client Only
// =============================================================================

/// Server rejects a client's mutation request.
///
/// Sent only to the originating client, not broadcast.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct MutationRejected {
    /// Echoed from the client's request.
    pub request_id: u64,
    /// Why the mutation was rejected.
    pub error: MutationErrorKind,
}

/// Categories of mutation rejection errors.
///
/// Categorized by appropriate client response:
/// - Validation errors: don't retry (fix the request)
/// - Conflict errors: refresh state, possibly retry
/// - Protocol errors: reconnect
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum MutationErrorKind {
    /// Referenced entity not found (wrong ID, unknown segment, or slot freed
    /// without reuse).
    NodeNotFound { description: String },
    /// Operation is structurally invalid.
    InvalidOperation { reason: String },
    /// Client is not authorized to mutate this segment.
    SegmentNotAssigned,
    /// An `Existing` wire ref did not resolve to a live slot matching the
    /// caller's generation claim. `op_index` is the position within the
    /// request's `operations` vec; `kind` identifies which entity kind the
    /// failing ref pointed at.
    ///
    /// `actual_gen = Some(n)` means the slot is alive but the caller's
    /// claimed generation differed (`Mismatch`). `actual_gen = None` means
    /// the slot is empty or freed without reuse (`NotFound`) — the caller
    /// was probably holding a stale id from before a removal.
    StaleReference {
        op_index: u32,
        kind: WireRefKind,
        claimed_gen: u16,
        actual_gen: Option<u16>,
    },
    /// Another mutation is pending on overlapping entities.
    ConcurrentModification,
    /// Client supplied a [`ScheduledMutationHandle`] whose prefix doesn't
    /// match the submitting client's assigned prefix. Covers both "client
    /// spoofed another client's prefix" and "client submitted a handle
    /// with `prefix == 0` (reserved for server-allocated handles)". The
    /// client should fall back to `handle = None` and let the server
    /// allocate, or wait for its welcome-time prefix assignment to
    /// propagate.
    HandleUnauthorized {
        handle: ScheduledMutationHandle,
        expected_prefix: u32,
    },
    /// Client submitted a handle whose prefix is correct, but the handle
    /// is already present in the server's handle index (either the
    /// client reused a sequence number it previously submitted, or two
    /// in-flight submissions collided). The correct client behavior is
    /// to advance its seq and retry with a fresh handle.
    HandleInUse { handle: ScheduledMutationHandle },
    /// A `PendingInScheduled { handle, op_index }` cross-batch ref in
    /// the submitted batch could not be resolved at apply time.
    ///
    /// Surfaces as a per-op failure in
    /// [`AppliedMutation::operation_failures`]; the rest of the batch
    /// applies normally per best-effort commit semantics.
    ///
    /// Causes:
    ///
    /// - The referenced handle never existed (stale client state or
    ///   forgery).
    /// - The referenced batch was rejected, cancelled, or its apply
    ///   failed — no `IdMappings` entry exists.
    /// - **Same-tick forward ref**: the referenced batch sits later in
    ///   the tick's apply vec than the referencing batch. The server
    ///   drains the vec in insertion order without topological sorting,
    ///   so same-tick resolution depends on the ordering the server
    ///   observed submissions in — not something the submitting client
    ///   can reason about from its own perspective. Clients expecting
    ///   a cross-batch ref to resolve should space the referencing
    ///   batch to a later `apply_at_tick` (natural consequence of the
    ///   default 1-tick floor: resubmit the next tick).
    /// - `op_index` is out of range for the referenced handle's
    ///   `Add{Kind}` count.
    /// - `kind` doesn't match the actual entity kind the ref is used as
    ///   (e.g. a `FactoryIdRef::PendingInScheduled` pointing at an
    ///   op_index that named an `AddRouter`). The resolver reads the
    ///   kind-specific slice of `IdMappings` and reports the miss as an
    ///   out-of-range op_index — kind mismatch is indistinguishable
    ///   from op_index OOR from the failure payload.
    UnresolvedHandle {
        handle: ScheduledMutationHandle,
        /// Position within the referenced batch's `operations` of the
        /// `Add{Kind}` the caller wanted to reference.
        op_index: u16,
        /// Which entity kind the cross-batch ref was used as.
        kind: WireRefKind,
    },
    /// Internal mutation error from the segment.
    MutationFailed { reason: String },
}

// `apply_ops_to_mutation` lives in `factory_core::world::wire_ops`;
// re-exported at the top of this module.

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::RouterPortSlot;
    use factory_core::logistics::StorageMode;
    use factory_core::logistics::router::RouterPortKind;
    use factory_core::production::Recipe;
    use factory_core::world::{
        BeltEnd, BeltIdRef, FactoryIdRef, FactorySpec, RouterIdRef, RouterSpec, StorageSpec,
    };
    use factory_types::{ItemBatch, PowerRole, SlotLimitConfigId};

    /// Serialize and deserialize via rkyv zero-copy archive, returning the deserialized value.
    macro_rules! roundtrip {
        ($value:expr, $ty:ty) => {{
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&$value).unwrap();
            rkyv::from_bytes::<$ty, rkyv::rancor::Error>(&bytes).unwrap()
        }};
    }

    // =========================================================================
    // MutationRequest Tests
    // =========================================================================

    #[test]
    fn mutation_request_roundtrip_empty() {
        let req = MutationRequest {
            request_id: 42,
            handle: None,
            segment_id: SegmentId::new(1, 0),
            operations: vec![],
            operation_metadata: vec![],
        };
        let rt = roundtrip!(req, MutationRequest);
        assert_eq!(rt.request_id, 42);
        assert_eq!(rt.segment_id.index, 1);
        assert!(rt.operations.is_empty());
        assert!(rt.handle.is_none());
    }

    #[test]
    fn mutation_request_roundtrip_with_handle() {
        // Client-supplied handle survives serialization intact.
        let req = MutationRequest {
            request_id: 99,
            handle: Some(crate::ScheduledMutationHandle::new(7, 42)),
            segment_id: SegmentId::new(0, 0),
            operations: vec![],
            operation_metadata: vec![],
        };
        let rt = roundtrip!(req, MutationRequest);
        let h = rt.handle.expect("handle preserved");
        assert_eq!(h.prefix(), 7);
        assert_eq!(h.seq(), 42);
    }

    #[test]
    fn mutation_request_roundtrip_with_ops() {
        let req = MutationRequest {
            request_id: 1,
            handle: None,
            segment_id: SegmentId::new(0, 0),
            operations: vec![
                MutationOp::AddStorage {
                    spec: StorageSpec::new(1000, SlotLimitConfigId::NONE),
                },
                MutationOp::RemoveBelt {
                    belt: BeltIdRef::existing(BeltId::new(5), 0),
                },
            ],
            operation_metadata: vec![None, Some(vec![1, 2, 3])],
        };
        let rt = roundtrip!(req, MutationRequest);
        assert_eq!(rt.operations.len(), 2);
        assert_eq!(rt.operation_metadata.len(), 2);
        assert!(rt.operation_metadata[0].is_none());
        assert_eq!(rt.operation_metadata[1].as_ref().unwrap(), &[1, 2, 3]);
    }

    // =========================================================================
    // MutationOp Variant Tests
    // =========================================================================

    #[test]
    fn mutation_op_add_factory_roundtrip() {
        let op = MutationOp::AddFactory {
            spec: FactorySpec {
                input_requirements: None,
                output_products: None,
                power_role: PowerRole::None,
                power_node_id: None,
                ticks_per_cycle: 60,
                num_inputs: 0,
                num_outputs: 1,
                slot_limit_config_id: SlotLimitConfigId::NONE,
                output_stack_size: None,
                input_filters: None,
                fluid_inputs: vec![],
                fluid_outputs: vec![],
                research_contributions: vec![],
            },
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::AddFactory { spec } => {
                assert_eq!(spec.ticks_per_cycle, 60);
                assert_eq!(spec.num_outputs, 1);
            }
            _ => panic!("expected AddFactory"),
        }
    }

    #[test]
    fn mutation_op_add_storage_roundtrip() {
        let op = MutationOp::AddStorage {
            spec: StorageSpec {
                capacity: 500,
                slot_limit_config_id: SlotLimitConfigId::NONE,
                output_stack_size: Some(10),
                initial_contents: vec![],
                mode: StorageMode::Fifo,
            },
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::AddStorage { spec } => {
                assert_eq!(spec.capacity, 500);
                assert_eq!(spec.output_stack_size, Some(10));
            }
            _ => panic!("expected AddStorage"),
        }
    }

    #[test]
    fn mutation_op_add_router_roundtrip() {
        let op = MutationOp::AddRouter {
            spec: RouterSpec {
                priority_input_count: 1,
                rr_input_count: 2,
                priority_output_count: 0,
                rr_output_count: 3,
            },
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::AddRouter { spec } => {
                assert_eq!(spec.priority_input_count, 1);
                assert_eq!(spec.rr_output_count, 3);
            }
            _ => panic!("expected AddRouter"),
        }
    }

    #[test]
    fn mutation_op_remove_factory_roundtrip() {
        let op = MutationOp::RemoveFactory {
            factory: FactoryIdRef::existing(FactoryId::new(3), 7),
            cascade: true,
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::RemoveFactory {
                factory: FactoryIdRef::Existing { id, generation },
                cascade,
            } => {
                assert_eq!(id.idx(), 3);
                assert_eq!(generation, 7);
                assert!(cascade);
            }
            _ => panic!("expected RemoveFactory with existing ref"),
        }
    }

    #[test]
    fn mutation_op_set_recipe_roundtrip() {
        let op = MutationOp::SetFactoryRecipe {
            factory: FactoryIdRef::existing(FactoryId::new(0), 0),
            recipe: Recipe {
                input_requirements: vec![ItemBatch {
                    item_type: 1,
                    quantity: 2,
                }],
                output_products: vec![ItemBatch {
                    item_type: 3,
                    quantity: 4,
                }],
                fluid_inputs: vec![],
                fluid_outputs: vec![],
                research_contributions: vec![],
            },
            ticks_per_cycle: 120,
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::SetFactoryRecipe {
                recipe,
                ticks_per_cycle,
                ..
            } => {
                assert_eq!(recipe.input_requirements.len(), 1);
                assert_eq!(recipe.input_requirements[0].item_type, 1);
                assert_eq!(recipe.output_products.len(), 1);
                assert_eq!(recipe.output_products[0].item_type, 3);
                assert_eq!(ticks_per_cycle, 120);
            }
            _ => panic!("expected SetFactoryRecipe"),
        }
    }

    #[test]
    fn mutation_op_connect_belt_to_router_roundtrip() {
        let op = MutationOp::ConnectBeltToRouter {
            belt: BeltIdRef::existing(BeltId::new(1), 4),
            belt_end: BeltEnd::Front,
            router: RouterIdRef::existing(RouterId::new(2), 9),
            port_slot: RouterPortSlot::new(RouterPortKind::RoundRobin, 3),
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::ConnectBeltToRouter {
                belt:
                    BeltIdRef::Existing {
                        id: belt,
                        generation: belt_gen,
                    },
                belt_end,
                router:
                    RouterIdRef::Existing {
                        id: router,
                        generation: router_gen,
                    },
                port_slot,
            } => {
                assert_eq!(belt.idx(), 1);
                assert_eq!(belt_gen, 4);
                assert_eq!(belt_end, BeltEnd::Front);
                assert_eq!(router.idx(), 2);
                assert_eq!(router_gen, 9);
                assert_eq!(port_slot.kind, RouterPortKind::RoundRobin);
                assert_eq!(port_slot.index, 3);
            }
            _ => panic!("expected ConnectBeltToRouter with existing refs"),
        }
    }

    // =========================================================================
    // Server Response Tests
    // =========================================================================

    #[test]
    fn mutation_scheduled_roundtrip() {
        use crate::{ClientId, ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = MutationScheduled {
            request_id: 99,
            handle: ScheduledMutationHandle(17),
            origin: ScheduledMutationOrigin::Client(ClientId(5)),
            segment_id: SegmentId::new(0, 0),
            operations: vec![MutationOp::ClearFactoryRecipe {
                factory: FactoryIdRef::existing(FactoryId::new(0), 0),
            }],
            operation_metadata: vec![None],
            accepted_at_tick: 100,
            apply_at_tick: 101,
        };
        let rt = roundtrip!(msg, MutationScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.handle.0, 17);
        assert!(matches!(
            rt.origin,
            ScheduledMutationOrigin::Client(ClientId(5))
        ));
        assert_eq!(rt.accepted_at_tick, 100);
        assert_eq!(rt.apply_at_tick, 101);
        assert_eq!(rt.operations.len(), 1);
    }

    #[test]
    fn mutation_scheduled_server_origin_roundtrip() {
        use crate::{ScheduledMutationHandle, ScheduledMutationOrigin};

        let msg = MutationScheduled {
            request_id: 0,
            handle: ScheduledMutationHandle(u64::MAX - 3),
            origin: ScheduledMutationOrigin::Server,
            segment_id: SegmentId::new(2, 0),
            operations: vec![],
            operation_metadata: vec![],
            accepted_at_tick: 50,
            apply_at_tick: 55,
        };
        let rt = roundtrip!(msg, MutationScheduled);
        assert_eq!(rt.handle.0, u64::MAX - 3);
        assert!(matches!(rt.origin, ScheduledMutationOrigin::Server));
    }

    #[test]
    fn applied_mutation_roundtrip() {
        let msg = AppliedMutation {
            request_id: 7,
            handle: ScheduledMutationHandle::new(1, 99),
            segment_id: SegmentId::new(2, 0),
            operations: vec![MutationOp::AddRouter {
                spec: RouterSpec {
                    priority_input_count: 1,
                    rr_input_count: 0,
                    priority_output_count: 0,
                    rr_output_count: 1,
                },
            }],
            operation_metadata: vec![Some(vec![42])],
            id_mappings: IdMappings {
                fluid_sources: vec![],
                fluid_tanks: vec![],
                factories: vec![],
                storages: vec![],
                routers: vec![(0, RouterId::new(3), 0)],
                belts: vec![],
                stations: vec![],
                fluid_nodes: vec![],
            },
            item_loss: ItemLossReport::default(),
            operation_failures: vec![],
        };
        let rt = roundtrip!(msg, AppliedMutation);
        assert_eq!(rt.request_id, 7);
        assert_eq!(rt.id_mappings.routers.len(), 1);
        assert_eq!(rt.id_mappings.routers[0].0, 0);
        assert_eq!(rt.id_mappings.routers[0].1.idx(), 3);
        assert!(!rt.item_loss.has_losses());
    }

    #[test]
    fn id_mappings_roundtrip() {
        let mappings = IdMappings {
            fluid_sources: vec![(0, PassiveFluidSourceId::new(5), 6)],
            fluid_tanks: vec![(0, FluidTankId::new(3), 4)],
            factories: vec![(0, FactoryId::new(10), 0), (1, FactoryId::new(11), 2)],
            storages: vec![(0, StorageId::new(5), 0)],
            routers: vec![],
            belts: vec![(0, BeltId::new(20), 0), (1, BeltId::new(21), 5)],
            stations: vec![],
            fluid_nodes: vec![(0, FluidNodeId(7), 0)],
        };
        let rt = roundtrip!(mappings, IdMappings);
        assert_eq!(rt.factories.len(), 2);
        assert_eq!(rt.storages.len(), 1);
        assert!(rt.routers.is_empty());
        assert_eq!(rt.belts.len(), 2);
    }

    // =========================================================================
    // Rejection Tests
    // =========================================================================

    #[test]
    fn mutation_rejected_roundtrip() {
        let msg = MutationRejected {
            request_id: 13,
            error: MutationErrorKind::StaleReference {
                op_index: 2,
                kind: WireRefKind::Factory,
                claimed_gen: 1,
                actual_gen: Some(3),
            },
        };
        let rt = roundtrip!(msg, MutationRejected);
        assert_eq!(rt.request_id, 13);
        match rt.error {
            MutationErrorKind::StaleReference {
                op_index,
                kind,
                claimed_gen,
                actual_gen,
            } => {
                assert_eq!(op_index, 2);
                assert_eq!(kind, WireRefKind::Factory);
                assert_eq!(claimed_gen, 1);
                assert_eq!(actual_gen, Some(3));
            }
            _ => panic!("expected StaleReference"),
        }
    }

    #[test]
    fn stale_reference_not_found_roundtrip() {
        // `NotFound` path: slot is tombstoned or never existed; `actual_gen`
        // is `None`.
        let msg = MutationRejected {
            request_id: 21,
            error: MutationErrorKind::StaleReference {
                op_index: 0,
                kind: WireRefKind::Belt,
                claimed_gen: 5,
                actual_gen: None,
            },
        };
        let rt = roundtrip!(msg, MutationRejected);
        match rt.error {
            MutationErrorKind::StaleReference {
                kind, actual_gen, ..
            } => {
                assert_eq!(kind, WireRefKind::Belt);
                assert!(actual_gen.is_none());
            }
            _ => panic!("expected StaleReference"),
        }
    }

    // =========================================================================
    // Wire IR end-to-end: pending refs across apply_ops_to_mutation
    // =========================================================================

    /// Constructs `Vec<MutationOp>` with a downstream op that references an
    /// entity via `Pending(...)`, runs it through `apply_ops_to_mutation`,
    /// commits, and verifies the pending ref resolved correctly. This
    /// exercises the Phase 2 central claim (wire ops can reference entities
    /// added earlier in the same batch) end-to-end through the shared
    /// executor — not just the builder path.
    #[test]
    fn apply_ops_to_mutation_resolves_pending_factory_ref() {
        use factory_core::production::Recipe;
        use factory_core::world::{PendingFactoryId, Segment};
        use factory_types::SlotLimitConfigId;

        let mut segment = Segment::new(
            vec![],
            Default::default(),
            Default::default(),
            vec![],
            Default::default(),
            vec![],
        );

        let ops = vec![
            MutationOp::AddFactory {
                // Config id 0 is the unlimited config that `commit_default`
                // installs via `SlotLimitConfigRegistry::with_unlimited`.
                spec: FactorySpec::simple(vec![], vec![], 60, 0, 1, SlotLimitConfigId(0)),
            },
            MutationOp::SetFactoryRecipe {
                factory: FactoryIdRef::Pending(PendingFactoryId(0)),
                recipe: Recipe {
                    input_requirements: vec![],
                    output_products: vec![],
                    fluid_inputs: vec![],
                    fluid_outputs: vec![],
                    research_contributions: vec![],
                },
                ticks_per_cycle: 30,
            },
            MutationOp::RemoveFactory {
                factory: FactoryIdRef::Pending(PendingFactoryId(0)),
                cascade: true,
            },
        ];

        let mut mutation = segment.begin_mutation();
        apply_ops_to_mutation(&mut mutation, &ops);
        let result = mutation.commit_default().expect("atomic commit");

        // The pending factory was added, its recipe was set via a pending
        // ref, then it was removed via the same pending ref — all within
        // one wire-IR batch with no round-trip to learn the real id.
        let real_id = result
            .factory_id_map
            .get(&PendingFactoryId(0))
            .copied()
            .expect("pending→real mapping recorded");
        assert!(result.removed_factories.contains(&real_id));
    }

    #[test]
    fn mutation_error_variants_roundtrip() {
        let variants = vec![
            MutationErrorKind::NodeNotFound {
                description: "factory 5 not found".into(),
            },
            MutationErrorKind::InvalidOperation {
                reason: "belt too short".into(),
            },
            MutationErrorKind::SegmentNotAssigned,
            MutationErrorKind::ConcurrentModification,
            MutationErrorKind::MutationFailed {
                reason: "internal error".into(),
            },
        ];
        for variant in variants {
            let rejected = MutationRejected {
                request_id: 0,
                error: variant,
            };
            let rt = roundtrip!(rejected, MutationRejected);
            assert_eq!(rt.request_id, 0);
        }
    }
}
