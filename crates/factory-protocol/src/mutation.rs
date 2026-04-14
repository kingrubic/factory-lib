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

use factory_core::logistics::RouterPortSlot;
use factory_core::production::Recipe;
use factory_core::world::{
    BeltEnd, FactorySpec, ItemLossReport, PendingEdgeSpec, RouterSpec, StationSpec, StorageSpec,
};
use factory_types::{BeltId, FactoryId, RouterId, SegmentId, StorageId, Ticks};
use rkyv::{Archive, Deserialize, Serialize};

// =============================================================================
// Client → Server
// =============================================================================

/// Client requests a mutation on a segment.
///
/// The client does NOT apply this locally — it waits for the server's
/// `MutationScheduled` response. The game frontend MAY show a ghost/placeholder
/// visual, but that is purely cosmetic (not managed by factory-lib).
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct MutationRequest {
    /// Client-local ID for matching the server's response.
    /// Monotonically increasing per client session.
    pub request_id: u64,
    /// Which segment to mutate.
    pub segment_id: SegmentId,
    /// The requested mutation operations.
    pub operations: Vec<MutationOp>,
    /// Per-operation opaque metadata (indexed parallel to operations).
    /// Core protocol treats as opaque bytes; game layer encodes/decodes
    /// positions, visuals, and other game-specific data.
    pub operation_metadata: Vec<Option<Vec<u8>>>,
    /// How to commit this mutation batch.
    /// `Atomic` (default): all-or-nothing — any failure rejects the entire batch.
    /// `BestEffort`: apply what succeeds, report per-operation failures.
    pub commit_mode: CommitMode,
}

/// How a mutation batch should be committed.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CommitMode {
    /// All operations succeed or all fail (default).
    #[default]
    Atomic,
    /// Apply as many operations as possible; report which ones failed.
    BestEffort,
}

/// A single mutation operation mirroring the `SegmentMutation` API.
///
/// Each variant maps to a method on `SegmentMutation`. The server validates
/// and replays these operations to apply the mutation.
///
/// Note: not every `SegmentMutation` method is exposed on the wire yet —
/// e.g. `SegmentMutation::remove_station` exists locally but has no
/// `RemoveStation` variant here. Add new variants as features need to cross
/// the network boundary.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub enum MutationOp {
    /// Add a new factory. Maps to `SegmentMutation::add_factory`.
    AddFactory { spec: FactorySpec },
    /// Add a new storage container. Maps to `SegmentMutation::add_storage`.
    AddStorage { spec: StorageSpec },
    /// Add a new router. Maps to `SegmentMutation::add_router`.
    AddRouter { spec: RouterSpec },
    /// Add a new belt edge. Maps to `SegmentMutation::add_edge`.
    AddEdge { spec: PendingEdgeSpec },
    /// Add a new station. Maps to `SegmentMutation::add_station`.
    AddStation { spec: StationSpec },
    /// Remove a factory (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_factory` / `remove_factory_only`.
    RemoveFactory { id: FactoryId, cascade: bool },
    /// Remove a storage container (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_storage` / `remove_storage_only`.
    RemoveStorage { id: StorageId, cascade: bool },
    /// Remove a router (and optionally cascade-remove connected belts).
    /// Maps to `SegmentMutation::remove_router` / `remove_router_only`.
    RemoveRouter { id: RouterId, cascade: bool },
    /// Remove a belt. Maps to `SegmentMutation::remove_belt`.
    RemoveBelt { id: BeltId },
    /// Set a factory's recipe. Maps to `SegmentMutation::set_factory_recipe`.
    SetFactoryRecipe {
        factory_id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Clear a factory's recipe. Maps to `SegmentMutation::clear_factory_recipe`.
    ClearFactoryRecipe { factory_id: FactoryId },
    /// Resize factory buffers. Maps to `SegmentMutation::resize_factory_buffers`.
    ResizeFactoryBuffers {
        factory_id: FactoryId,
        target_inputs: usize,
        target_outputs: usize,
    },
    /// Set recipe with buffer resize. Maps to `SegmentMutation::set_factory_recipe_with_buffers`.
    /// Buffer counts are derived from the recipe. Fluid buffer capacities use defaults.
    SetFactoryRecipeWithBuffers {
        factory_id: FactoryId,
        recipe: Recipe,
        ticks_per_cycle: u16,
    },
    /// Connect a belt end to a router. Maps to `SegmentMutation::connect_belt_to_router`.
    ConnectBeltToRouter {
        belt_id: BeltId,
        belt_end: BeltEnd,
        router_id: RouterId,
        port_slot: RouterPortSlot,
    },
    /// Disconnect a belt end. Maps to `SegmentMutation::disconnect_belt_end`.
    DisconnectBeltEnd { belt_id: BeltId, belt_end: BeltEnd },
}

// =============================================================================
// Server → All Clients (broadcast)
// =============================================================================

/// Server confirms a mutation and schedules it for all clients.
///
/// Broadcast to ALL clients. The originating client matches by `request_id`
/// and treats it as an ack. Other clients treat `request_id` as opaque.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct MutationScheduled {
    /// Echoed from the originating client's request.
    pub request_id: u64,
    /// Which segment is being mutated.
    pub segment_id: SegmentId,
    /// The operations being performed (same as request, possibly normalized).
    pub operations: Vec<MutationOp>,
    /// Passthrough metadata from the request.
    pub operation_metadata: Vec<Option<Vec<u8>>>,
    /// Tick when the server validated and accepted the mutation.
    pub accepted_at_tick: Ticks,
    /// Tick when all clients apply the mutation atomically.
    /// May equal `accepted_at_tick + 1` (immediate) or be further in the future
    /// (construction delay, configured by the game layer).
    pub apply_at_tick: Ticks,
    /// The commit mode for this mutation (passthrough from request).
    pub commit_mode: CommitMode,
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
    /// Per-operation failures for best-effort commits.
    /// Each entry is `(op_index, failure_info)` where `op_index` is the position
    /// in `operations`. Empty for atomic commits.
    pub operation_failures: Vec<(u32, OperationFailureInfo)>,
}

/// Describes why a single operation failed in a best-effort commit.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct OperationFailureInfo {
    /// Human-readable description of the error.
    pub reason: String,
    /// Whether this was a direct failure or cascaded from a dependency.
    pub is_dependency_failure: bool,
}

/// Mapping from pending operation indices to actual entity IDs.
///
/// Each entry is `(pending_index, actual_id)` where `pending_index` is the
/// 0-based index within the `operations` list for add operations of that type.
/// For example, if operations contains two `AddFactory` ops, the first gets
/// pending_index 0 and the second gets pending_index 1.
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default)]
pub struct IdMappings {
    pub factories: Vec<(u32, FactoryId)>,
    pub storages: Vec<(u32, StorageId)>,
    pub routers: Vec<(u32, RouterId)>,
    pub belts: Vec<(u32, BeltId)>,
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
    /// Referenced entity not found (wrong ID or stale generation).
    NodeNotFound { description: String },
    /// Operation is structurally invalid.
    InvalidOperation { reason: String },
    /// Client is not authorized to mutate this segment.
    SegmentNotAssigned,
    /// Entity was removed and slot reused (generation mismatch).
    StaleReference { expected_gen: u32, actual_gen: u32 },
    /// Another mutation is pending on overlapping entities.
    ConcurrentModification,
    /// Internal mutation error from the segment.
    MutationFailed { reason: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use factory_core::logistics::StorageMode;
    use factory_core::logistics::router::RouterPortKind;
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
            segment_id: SegmentId::new(1, 0),
            operations: vec![],
            operation_metadata: vec![],
            commit_mode: CommitMode::Atomic,
        };
        let rt = roundtrip!(req, MutationRequest);
        assert_eq!(rt.request_id, 42);
        assert_eq!(rt.segment_id.index, 1);
        assert!(rt.operations.is_empty());
    }

    #[test]
    fn mutation_request_roundtrip_with_ops() {
        let req = MutationRequest {
            request_id: 1,
            segment_id: SegmentId::new(0, 0),
            operations: vec![
                MutationOp::AddStorage {
                    spec: StorageSpec::new(1000, SlotLimitConfigId::NONE),
                },
                MutationOp::RemoveBelt { id: BeltId::new(5) },
            ],
            operation_metadata: vec![None, Some(vec![1, 2, 3])],
            commit_mode: CommitMode::BestEffort,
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
            id: FactoryId::new(3),
            cascade: true,
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::RemoveFactory { id, cascade } => {
                assert_eq!(id.idx(), 3);
                assert!(cascade);
            }
            _ => panic!("expected RemoveFactory"),
        }
    }

    #[test]
    fn mutation_op_set_recipe_roundtrip() {
        let op = MutationOp::SetFactoryRecipe {
            factory_id: FactoryId::new(0),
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
            belt_id: BeltId::new(1),
            belt_end: BeltEnd::Front,
            router_id: RouterId::new(2),
            port_slot: RouterPortSlot::new(RouterPortKind::RoundRobin, 3),
        };
        let rt = roundtrip!(op, MutationOp);
        match rt {
            MutationOp::ConnectBeltToRouter {
                belt_id,
                belt_end,
                router_id,
                port_slot,
            } => {
                assert_eq!(belt_id.idx(), 1);
                assert_eq!(belt_end, BeltEnd::Front);
                assert_eq!(router_id.idx(), 2);
                assert_eq!(port_slot.kind, RouterPortKind::RoundRobin);
                assert_eq!(port_slot.index, 3);
            }
            _ => panic!("expected ConnectBeltToRouter"),
        }
    }

    // =========================================================================
    // Server Response Tests
    // =========================================================================

    #[test]
    fn mutation_scheduled_roundtrip() {
        let msg = MutationScheduled {
            request_id: 99,
            segment_id: SegmentId::new(0, 0),
            operations: vec![MutationOp::ClearFactoryRecipe {
                factory_id: FactoryId::new(0),
            }],
            operation_metadata: vec![None],
            accepted_at_tick: 100,
            apply_at_tick: 101,
            commit_mode: CommitMode::Atomic,
        };
        let rt = roundtrip!(msg, MutationScheduled);
        assert_eq!(rt.request_id, 99);
        assert_eq!(rt.accepted_at_tick, 100);
        assert_eq!(rt.apply_at_tick, 101);
        assert_eq!(rt.operations.len(), 1);
    }

    #[test]
    fn applied_mutation_roundtrip() {
        let msg = AppliedMutation {
            request_id: 7,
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
                factories: vec![],
                storages: vec![],
                routers: vec![(0, RouterId::new(3))],
                belts: vec![],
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
            factories: vec![(0, FactoryId::new(10)), (1, FactoryId::new(11))],
            storages: vec![(0, StorageId::new(5))],
            routers: vec![],
            belts: vec![(0, BeltId::new(20)), (1, BeltId::new(21))],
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
                expected_gen: 1,
                actual_gen: 3,
            },
        };
        let rt = roundtrip!(msg, MutationRejected);
        assert_eq!(rt.request_id, 13);
        match rt.error {
            MutationErrorKind::StaleReference {
                expected_gen,
                actual_gen,
            } => {
                assert_eq!(expected_gen, 1);
                assert_eq!(actual_gen, 3);
            }
            _ => panic!("expected StaleReference"),
        }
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
