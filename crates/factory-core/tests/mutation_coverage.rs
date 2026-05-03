//! Tests for improving coverage of the mutation API.
//!
//! This test file targets uncovered paths in universe/mutation.rs including:
//! - Router operations (add, remove, cascade)
//! - Storage removal with items
//! - FactorySpec builder methods
//! - Error paths (InvalidEdgeEndpoint, StorageNotFound, etc.)

#[path = "common/mod.rs"]
mod common;

use common::{BeltOrderChecker, empty_segment, run_checked, run_segment_checked};

use factory_core::logistics::buffer::BufferFilter;
use factory_core::logistics::{SlotLimitConfig, SlotLimitConfigRegistry, Stack, StackSizeConfig};
use factory_core::utils::TombstonedArrays;
use factory_core::world::mutation::{
    BuilderBeltEndpointRef, BuilderBufferedNodeRef, BuilderConnectionTarget,
    BuilderPendingEdgeSpec, FactorySpec, FailureKind, MutationError, RouterSpec, StorageSpec,
};
use factory_types::{BeltDistance, BeltSpeed, FactoryId, RouterId, SlotLimitConfigId, StorageId};

/// Assert that `failures` has exactly one `StaleRef` entry at `op_index: 0`
/// matching the expected kind and detail. Shared by the wire-ingress
/// tombstone/mismatch tests so each test body stays focused on its
/// setup rather than a 15-line match block.
fn assert_single_stale_ref(
    failures: &[factory_core::world::wire_ops::WireValidationError],
    expected_kind: factory_core::world::wire_ops::WireRefKind,
    expected_detail: factory_core::world::wire_ops::WireStaleRefDetail,
    context: &str,
) {
    use factory_core::world::wire_ops::WireValidationError;
    assert_eq!(
        failures.len(),
        1,
        "{context}: must produce exactly one failure"
    );
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0, "{context}: op_index must be 0");
            assert_eq!(*kind, expected_kind, "{context}: wrong ref kind");
            assert_eq!(*error, expected_detail, "{context}: wrong stale-ref detail");
        }
        other => panic!("{context}: expected StaleRef, got {other:?}"),
    }
}

// =============================================================================
// FactorySpec Builder Methods
// =============================================================================

#[test]
fn test_factory_spec_with_output_stack_size() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let spec = FactorySpec::simple(vec![], vec![], 10, 1, 1, cfg).with_output_stack_size(5);
    assert_eq!(spec.output_stack_size, Some(5));
}

#[test]
fn test_factory_spec_with_input_filters() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let filters = vec![BufferFilter::Typed(1), BufferFilter::RejectAll];
    let spec =
        FactorySpec::simple(vec![], vec![], 10, 2, 1, cfg).with_input_filters(filters.clone());
    assert_eq!(spec.input_filters, Some(filters));
}

#[test]
fn test_factory_spec_with_power_producer() {
    use factory_types::PowerRole;
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let spec = FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg).with_power_producer(1000);
    assert_eq!(spec.power_role, PowerRole::producer(1000));
}

// =============================================================================
// StorageSpec
// =============================================================================

#[test]
fn test_storage_spec_with_contents() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let contents = vec![Stack {
        item_type: 1,
        item_count: 50,
    }];
    let spec = StorageSpec::with_contents(100, cfg, contents.clone());
    assert_eq!(spec.capacity, 100);
    assert_eq!(spec.slot_limit_config_id, cfg);
    assert_eq!(spec.initial_contents.len(), 1);
    assert_eq!(spec.initial_contents[0].item_type, 1);
    assert_eq!(spec.initial_contents[0].item_count, 50);
}

// =============================================================================
// Storage Removal with Items
// =============================================================================

#[test]
fn test_remove_storage_reports_item_loss() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a storage with items
    let storage_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_storage(StorageSpec::with_contents(
            100,
            cfg,
            vec![Stack {
                item_type: 1,
                item_count: 25,
            }],
        ));
        let result = mutation.commit_default().unwrap();
        result.storage(pending).unwrap()
    };

    // Remove the storage
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_storage(storage_id);
        let result = mutation.commit_default().unwrap();

        // Check item loss report
        assert!(result.item_loss.has_losses());
        assert_eq!(result.item_loss.storage_items.len(), 1);
        assert_eq!(result.item_loss.storage_items[0].0, storage_id);
        // Storage may split items into multiple slots, so check total count instead
        assert_eq!(result.item_loss.total_item_count(), 25);
    }
}

// =============================================================================
// Router Operations
// =============================================================================

#[test]
fn test_add_router_via_mutation() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();

    // Create a simple chain: Storage -> Belt -> Router -> Belt -> Storage
    let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));
    let storage2 = mutation.add_storage(StorageSpec::new(100, cfg));

    // Create a router first (edges will reference it)
    let router = mutation.add_router(RouterSpec {
        priority_input_count: 1,
        rr_input_count: 0,
        priority_output_count: 1,
        rr_output_count: 0,
    });

    // Belt from storage1 to router (priority input)
    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
            storage1, 0,
        )),
        to: BuilderBeltEndpointRef::pending_router_priority(router),
        belt_length: 1000,
        belt_speed: 100,
    });

    // Belt from router (priority output) to storage2
    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::pending_router_priority(router),
        to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
            storage2, 0,
        )),
        belt_length: 1000,
        belt_speed: 100,
    });

    let result = mutation.commit_default().unwrap();

    assert!(result.router(router).is_some());
    assert_eq!(segment.router_arrays().len(), 1);
}

#[test]
fn test_remove_router_cascade() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a router with a belt as input
    let router_id = {
        let mut mutation = segment.begin_mutation();

        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage1, 0,
            )),
            to: BuilderBeltEndpointRef::pending_router_priority(router),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    // Remove the router with cascade
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router(router_id);
        let _result = mutation.commit_default().unwrap();

        // Router should be marked as invalid
        assert!(!segment.router_arrays().is_valid(router_id));

        // Note: Router belts may or may not be removed depending on graph structure
        // The test verifies router removal works; belt cascade depends on graph edges
    }
}

#[test]
fn test_remove_router_only() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let router_id = {
        let mut mutation = segment.begin_mutation();

        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage1, 0,
            )),
            to: BuilderBeltEndpointRef::pending_router_priority(router),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    // Remove router without cascade (leaves belts dangling)
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router_only(router_id);
        let _result = mutation.commit_default().unwrap();

        // Router should be invalid
        assert!(!segment.router_arrays().is_valid(router_id));

        // Belts should still exist (no cascade)
        assert_eq!(segment.belts().len(), 1);
    }
}

// =============================================================================
// Error Paths
// =============================================================================

#[test]
fn test_invalid_edge_endpoint_pending_factory() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();

    // Try to create an edge with an invalid pending factory ID
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let invalid_factory =
        factory_core::world::mutation::PendingFactoryId::from_position_for_tests(999);
    let storage = mutation.add_storage(StorageSpec::new(100, cfg));

    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::pending_factory(invalid_factory, 0),
        to: BuilderBeltEndpointRef::pending_storage(storage),
        belt_length: 1000,
        belt_speed: 100,
    });

    let result = mutation.commit_default();
    assert!(result.is_err());

    let err = result.unwrap_err();
    if let MutationError::InvalidEdgeEndpoint { endpoint, .. } = err.expect_direct() {
        assert_eq!(
            *endpoint,
            BuilderConnectionTarget::pending_factory(invalid_factory, 0)
        );
    } else {
        panic!("Expected InvalidEdgeEndpoint error, got {:?}", err);
    }
}

#[test]
fn test_invalid_edge_endpoint_pending_storage() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg));
    let invalid_storage =
        factory_core::world::mutation::PendingStorageId::from_position_for_tests(999);

    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::pending_factory(factory, 0),
        to: BuilderBeltEndpointRef::pending_storage(invalid_storage),
        belt_length: 1000,
        belt_speed: 100,
    });

    let result = mutation.commit_default();
    assert!(result.is_err());

    let err = result.unwrap_err();
    if let MutationError::InvalidEdgeEndpoint { endpoint, .. } = err.expect_direct() {
        assert_eq!(
            *endpoint,
            BuilderConnectionTarget::pending_storage(invalid_storage, 0)
        );
    } else {
        panic!("Expected InvalidEdgeEndpoint error, got {:?}", err);
    }
}

#[test]
fn test_storage_not_found_error() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg));
    let nonexistent_storage = StorageId::new(999);

    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::pending_factory(factory, 0),
        to: BuilderBeltEndpointRef::storage(nonexistent_storage),
        belt_length: 1000,
        belt_speed: 100,
    });

    let result = mutation.commit_default();
    assert!(result.is_err());

    let err = result.unwrap_err();
    if let MutationError::StorageNotFound(id) = err.expect_direct() {
        assert_eq!(*id, nonexistent_storage);
    } else {
        panic!("Expected StorageNotFound error, got {:?}", err);
    }
}

#[test]
fn test_factory_not_found_error() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let storage = mutation.add_storage(StorageSpec::new(100, cfg));
    let nonexistent_factory = FactoryId::new(999);

    mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::factory(nonexistent_factory, 0),
        to: BuilderBeltEndpointRef::pending_storage(storage),
        belt_length: 1000,
        belt_speed: 100,
    });

    let result = mutation.commit_default();
    assert!(result.is_err());

    let err = result.unwrap_err();
    if let MutationError::FactoryNotFound(id) = err.expect_direct() {
        assert_eq!(*id, nonexistent_factory);
    } else {
        panic!("Expected FactoryNotFound error, got {:?}", err);
    }
}

// =============================================================================
// Error Display Tests
// =============================================================================

#[test]
fn test_error_display_storage_not_found() {
    let error = MutationError::StorageNotFound(StorageId::new(5));
    let display = format!("{}", error);
    assert!(display.contains("Storage not found"));
}

#[test]
fn test_error_display_router_not_found() {
    let error = MutationError::RouterNotFound(RouterId::new(3));
    let display = format!("{}", error);
    assert!(display.contains("Router not found"));
}

#[test]
fn test_error_display_invalid_edge_endpoint() {
    let error = MutationError::InvalidEdgeEndpoint {
        endpoint: BuilderConnectionTarget::pending_factory(
            factory_core::world::mutation::PendingFactoryId::from_position_for_tests(5),
            0,
        ),
    };
    let display = format!("{}", error);
    assert!(display.contains("Invalid edge endpoint"));
}

#[test]
fn test_error_display_dangling_edge() {
    let error = MutationError::DanglingEdge {
        belt: factory_types::BeltId::new(2),
    };
    let display = format!("{}", error);
    assert!(display.contains("both endpoints dead"));
}

#[test]
fn test_error_display_node_has_connections() {
    let error = MutationError::NodeHasConnections {
        node: BuilderBufferedNodeRef::ExistingFactory(FactoryId::new(1)),
    };
    let display = format!("{}", error);
    assert!(display.contains("connections"));
}

// =============================================================================
// CommitResult Lookups
// =============================================================================

#[test]
fn test_commit_result_router_lookup() {
    let mut result = factory_core::world::mutation::CommitResult::default();

    let pending = factory_core::world::mutation::PendingRouterId::from_position_for_tests(0);
    let actual = RouterId::new(10);
    result.added_routers.push(Some((actual, 0)));

    assert_eq!(result.router(pending), Some(actual));
    assert_eq!(
        result.router(factory_core::world::mutation::PendingRouterId::from_position_for_tests(1)),
        None
    );
}

#[test]
fn test_commit_result_belt_lookup() {
    let mut result = factory_core::world::mutation::CommitResult::default();

    let pending = factory_core::world::mutation::PendingBeltId::from_position_for_tests(0);
    let actual = factory_types::BeltId::new(7);
    result.added_belts.push(Some((actual, 0)));

    assert_eq!(result.belt(pending), Some(actual));
    assert_eq!(
        result.belt(factory_core::world::mutation::PendingBeltId::from_position_for_tests(1)),
        None
    );
}

// =============================================================================
// Remove Storage Only (without cascade)
// =============================================================================

#[test]
fn test_remove_storage_only() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let (storage_id, _factory_id) = {
        let mut mutation = segment.begin_mutation();
        let storage = mutation.add_storage(StorageSpec::new(100, cfg));
        let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 0, cfg));

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_storage(storage),
            to: BuilderBeltEndpointRef::pending_factory(factory, 0),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        (
            result.storage(storage).unwrap(),
            result.factory(factory).unwrap(),
        )
    };

    // Remove storage without cascade (should leave belt dangling)
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_storage_only(storage_id);
        let _result = mutation.commit_default().unwrap();

        // Belt should still exist (no cascade)
        assert_eq!(segment.belts().len(), 1);
    }
}

// =============================================================================
// Remove Factory Only (without cascade)
// =============================================================================

#[test]
fn test_remove_factory_only() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg));
        let storage = mutation.add_storage(StorageSpec::new(100, cfg));

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(factory, 0),
            to: BuilderBeltEndpointRef::pending_storage(storage),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        result.factory(factory).unwrap()
    };

    // Remove factory without cascade
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_factory_only(factory_id);
        let _result = mutation.commit_default().unwrap();

        // Factory should be invalid
        assert!(!segment.factory_arrays().is_valid(factory_id));

        // Belt should still exist (no cascade)
        assert_eq!(segment.belts().len(), 1);
    }
}

// =============================================================================
// Belt Removal
// =============================================================================

#[test]
fn test_remove_belt() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let belt_id = {
        let mut mutation = segment.begin_mutation();
        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));
        let storage2 = mutation.add_storage(StorageSpec::new(100, cfg));

        let belt = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_storage(storage1),
            to: BuilderBeltEndpointRef::pending_storage(storage2),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        result.belt(belt).unwrap()
    };

    // Remove the belt
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_belt(belt_id);
        let _result = mutation.commit_default().unwrap();

        // Belt should be marked as invalid
        assert!(!segment.belt_sleep_arrays().is_valid(belt_id));
    }
}

// =============================================================================
// CompactionResult
// =============================================================================

#[test]
fn test_compaction_result_has_remaps() {
    let mut result = factory_core::world::mutation::CompactionResult::default();
    assert!(!result.has_remaps());

    result
        .factory_remap
        .insert(FactoryId::new(0), FactoryId::new(1));
    assert!(result.has_remaps());
}

// =============================================================================
// No-Recipe Factory Operations
// =============================================================================

#[test]
fn test_factory_spec_without_recipe() {
    use factory_types::PowerRole;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();

    // Create a no-recipe factory spec with power consumer role
    let spec = FactorySpec::without_recipe(PowerRole::consumer(1000), 1, 1, cfg);

    assert!(spec.is_no_recipe());
    assert_eq!(spec.power_role, PowerRole::consumer(1000));
}

#[test]
fn test_create_no_recipe_factory() {
    use factory_core::production::FactoryStatus;
    use factory_types::PowerRole;

    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a factory without a recipe
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 0, 0, cfg));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Verify factory exists but has no recipe
    assert!(segment.factory_arrays().is_valid(factory_id));
    assert!(
        segment
            .factory_arrays()
            .config(factory_id)
            .unwrap()
            .is_no_recipe()
    );

    // Factory should report NoRecipe status
    assert_eq!(
        segment.factory_status(factory_id, &registry),
        Some(FactoryStatus::NoRecipe)
    );
}

#[test]
fn test_set_factory_recipe_via_mutation() {
    use factory_core::production::Recipe;
    use factory_core::world::mutation::RecipeChangeInfo;
    use factory_types::{ItemBatch, PowerRole};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a factory without a recipe (but with 1 input + 1 output buffer slot)
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 1, 1, cfg));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Verify factory has no recipe
    assert!(
        segment
            .factory_arrays()
            .config(factory_id)
            .unwrap()
            .is_no_recipe()
    );

    // Buffers were pre-allocated at creation (num_inputs=1, num_outputs=1)
    assert_eq!(
        segment.factory_arrays().input_buffer_ids(factory_id).len(),
        1
    );
    assert_eq!(
        segment.factory_arrays().output_buffer_ids(factory_id).len(),
        1
    );

    // Set a recipe (buffers already exist)
    let recipe = Recipe {
        input_requirements: vec![ItemBatch {
            item_type: 1,
            quantity: 2,
        }],
        output_products: vec![ItemBatch {
            item_type: 2,
            quantity: 1,
        }],
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    };

    {
        let mut mutation = segment.begin_mutation();
        mutation.set_factory_recipe(factory_id, recipe.clone(), 10);
        let result = mutation.commit_default().unwrap();

        // Check recipe change was reported
        assert_eq!(result.recipe_changes.len(), 1);
        match &result.recipe_changes[0] {
            RecipeChangeInfo::Set { factory, .. } => {
                assert_eq!(*factory, factory_id);
            }
            _ => panic!("Expected RecipeChangeInfo::Set"),
        }
    }

    // Verify factory now has a recipe
    let config = segment.factory_arrays().config(factory_id).unwrap();
    assert!(!config.is_no_recipe());
    assert_eq!(config.input_requirements().len(), 1);
    assert_eq!(config.output_products().len(), 1);
}

#[test]
fn test_clear_factory_recipe_via_mutation() {
    use factory_core::world::mutation::RecipeChangeInfo;
    use factory_types::ItemBatch;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a factory with a recipe
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            10,
            1,
            1,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Verify factory has a recipe
    assert!(
        !segment
            .factory_arrays()
            .config(factory_id)
            .unwrap()
            .is_no_recipe()
    );

    // Clear the recipe (buffers preserved)
    {
        let mut mutation = segment.begin_mutation();
        mutation.clear_factory_recipe(factory_id);
        let result = mutation.commit_default().unwrap();

        // Check recipe change was reported
        assert_eq!(result.recipe_changes.len(), 1);
        match &result.recipe_changes[0] {
            RecipeChangeInfo::Clear { factory, .. } => {
                assert_eq!(*factory, factory_id);
            }
            _ => panic!("Expected RecipeChangeInfo::Clear"),
        }
    }

    // Verify factory now has no recipe
    assert!(
        segment
            .factory_arrays()
            .config(factory_id)
            .unwrap()
            .is_no_recipe()
    );

    // Verify buffers are preserved (not removed)
    assert_eq!(
        segment.factory_arrays().input_buffer_ids(factory_id).len(),
        1
    );
    assert_eq!(
        segment.factory_arrays().output_buffer_ids(factory_id).len(),
        1
    );
}

#[test]
fn test_change_factory_recipe_via_mutation() {
    use factory_core::production::Recipe;
    use factory_core::world::mutation::RecipeChangeInfo;
    use factory_types::ItemBatch;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a factory with a recipe
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            10,
            1,
            1,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Change to a different recipe (more inputs/outputs) using convenience method
    let new_recipe = Recipe {
        input_requirements: vec![
            ItemBatch {
                item_type: 10,
                quantity: 2,
            },
            ItemBatch {
                item_type: 11,
                quantity: 1,
            },
        ],
        output_products: vec![
            ItemBatch {
                item_type: 20,
                quantity: 1,
            },
            ItemBatch {
                item_type: 21,
                quantity: 1,
            },
        ],
        fluid_inputs: Vec::new(),
        fluid_outputs: Vec::new(),
        research_contributions: Vec::new(),
    };

    {
        let mut mutation = segment.begin_mutation();
        mutation.set_factory_recipe_with_buffers(factory_id, new_recipe.clone(), 20, 0, 0);
        let result = mutation.commit_default().unwrap();

        // Check buffer resize, fluid buffer resize, and recipe set were reported
        assert_eq!(result.recipe_changes.len(), 3);

        // First: item buffer resize
        match &result.recipe_changes[0] {
            RecipeChangeInfo::BufferResize {
                factory,
                new_input_buffers,
                new_output_buffers,
                ..
            } => {
                assert_eq!(*factory, factory_id);
                // Recipe went from 1 input to 2, so 1 new buffer
                assert_eq!(new_input_buffers.len(), 1);
                // Recipe went from 1 output to 2, so 1 new buffer
                assert_eq!(new_output_buffers.len(), 1);
            }
            _ => panic!("Expected RecipeChangeInfo::BufferResize"),
        }

        // Second: fluid buffer resize (no fluids in this recipe, so no-op)
        match &result.recipe_changes[1] {
            RecipeChangeInfo::FluidBufferResize { factory, .. } => {
                assert_eq!(*factory, factory_id);
            }
            _ => panic!("Expected RecipeChangeInfo::FluidBufferResize"),
        }

        // Third: recipe set
        match &result.recipe_changes[2] {
            RecipeChangeInfo::Set { factory, .. } => {
                assert_eq!(*factory, factory_id);
            }
            _ => panic!("Expected RecipeChangeInfo::Set"),
        }
    }

    // Verify factory has the new recipe
    let config = segment.factory_arrays().config(factory_id).unwrap();
    assert!(!config.is_no_recipe());
    assert_eq!(config.input_requirements().len(), 2);
    assert_eq!(config.output_products().len(), 2);
}

// =============================================================================
// Dangling Belt Tests
// =============================================================================

use factory_core::world::mutation::{BeltEnd, BeltModificationOp};
use factory_types::{ITEM_SIZE, PowerRole};

#[test]
fn add_dangling_belt_fully_disconnected() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();

    let belt_id = result.belt(pending).unwrap();
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 4
    );
    assert_eq!(segment.belt_count(), 1);
}

#[test]
fn add_dangling_belt_from_factory() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // First add a factory
    let mut mutation = segment.begin_mutation();
    let factory = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 0, 1, cfg));
    let belt = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
            factory, 0,
        )),
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();

    let belt_id = result.belt(belt).unwrap();
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 4
    );

    // The belt should have input (from factory) but no output
    assert!(segment.belt_has_input(belt_id));
    assert!(!segment.belt_has_output(belt_id));
}

#[test]
fn add_dangling_belt_to_factory() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let factory = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 1, 0, cfg));
    let belt = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(factory, 0)),
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();

    let belt_id = result.belt(belt).unwrap();
    assert!(!segment.belt_has_input(belt_id));
    assert!(segment.belt_has_output(belt_id));
}

#[test]
fn extend_dangling_belt_back() {
    let mut segment = empty_segment();

    // Create a disconnected belt
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Extend back
    let mut mutation = segment.begin_mutation();
    mutation.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
    let result = mutation.commit_default().unwrap();

    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 6
    );
    assert_eq!(result.belt_modifications.len(), 1);
    assert_eq!(
        result.belt_modifications[0].operation,
        BeltModificationOp::Extended {
            end: BeltEnd::Back,
            amount: ITEM_SIZE as BeltDistance * 2,
        }
    );
}

#[test]
fn extend_connected_end_errors() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a belt connected to a factory on the source side
    let mut mutation = segment.begin_mutation();
    let factory = mutation.add_factory(FactorySpec::without_recipe(PowerRole::None, 0, 1, cfg));
    let belt = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
            factory, 0,
        )),
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(belt).unwrap();

    // Try to extend the connected (back/source) end — should error
    let mut mutation = segment.begin_mutation();
    mutation.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance);
    let err = mutation.commit_default().unwrap_err();
    assert!(matches!(
        err.expect_direct(),
        MutationError::CannotExtendConnectedEnd { .. }
    ));

    // Extending the dangling (front) end should succeed
    let mut mutation = segment.begin_mutation();
    mutation.extend_belt(belt_id, BeltEnd::Front, ITEM_SIZE as BeltDistance);
    let result = mutation.commit_default().unwrap();
    assert_eq!(result.belt_modifications.len(), 1);
}

#[test]
fn shrink_belt_displaces_items() {
    let mut segment = empty_segment();

    // Create a disconnected belt and add items to it
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add an item to the belt
    segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1));

    // Shrink from back — should displace the item
    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance);
    let result = mutation.commit_default().unwrap();

    assert_eq!(result.belt_modifications.len(), 1);
    assert_eq!(
        result.belt_modifications[0].operation,
        BeltModificationOp::Shrunk {
            end: BeltEnd::Back,
            amount: ITEM_SIZE as BeltDistance,
        }
    );
    assert_eq!(result.belt_modifications[0].displaced_items.len(), 1);
    assert_eq!(result.belt_modifications[0].displaced_items[0].item_type, 1);
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 3
    );
}

#[test]
fn shrink_exceeds_length_errors() {
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 2,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Try to shrink more than belt length
    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Front, ITEM_SIZE as BeltDistance * 2);
    let err = mutation.commit_default().unwrap_err();
    assert!(matches!(
        err.expect_direct(),
        MutationError::ShrinkExceedsBeltLength { .. }
    ));
}

// =============================================================================
// Dangling Belt Execution Tests
// =============================================================================

/// A fully disconnected belt with items can be ticked without panicking,
/// and items remain on the belt (nowhere to go).
#[test]
fn dangling_belt_ticks_without_panic() {
    let mut segment = empty_segment();

    // Create a fully disconnected belt
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add one item (add_item sets empty_space_back=0, so only one at a time)
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    // Wake the belt so it actually runs during tick
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }

    // Tick multiple times — should not panic
    run_segment_checked(&mut segment, &[], 20);

    // Item should still be on the belt (stalled at front, no output)
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);
}

/// A belt connected to a source factory (no sink) receives items that stall at the front.
#[test]
fn dangling_belt_from_factory_receives_items() {
    use factory_core::world::Universe;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = empty_segment();
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Add a source factory with an output belt that has no sink
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![factory_types::ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                1, // 1 tick per cycle
                0,
                1,
                cfg,
            ));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
                    factory, 0,
                )),
                to: BuilderBeltEndpointRef::Dangling,
                belt_length: ITEM_SIZE as BeltDistance * 8,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId::from_position_for_tests(0))
        .unwrap();

    // Run enough ticks for factory to produce and items to flow onto belt
    run_checked(&mut universe, segment_id, 20);

    // Items should be on the belt, stalled at front (no output endpoint)
    let seg_lock = universe.segment(segment_id).unwrap();
    let seg = seg_lock.lock().unwrap();
    let belt = &seg.belts()[belt_id.idx()];
    assert!(
        belt.item_count() > 0,
        "Belt should have received items from factory"
    );
}

/// A belt connected to a factory input (no source) delivers manually-placed items.
#[test]
fn dangling_belt_to_factory_delivers_items() {
    use factory_core::world::Universe;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let segment = empty_segment();
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Add a consumer factory with an input belt that has no source
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let factory = mutation.add_factory(FactorySpec::simple(
                vec![factory_types::ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                vec![factory_types::ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                60, // long cycle so we can observe input consumption
                1,
                1,
                cfg,
            ));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::Dangling,
                to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_factory(
                    factory, 0,
                )),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId::from_position_for_tests(0))
        .unwrap();

    // Manually place items on the belt
    {
        let seg_lock = universe.segment(segment_id).unwrap();
        let mut seg = seg_lock.lock().unwrap();
        seg.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1));
        seg.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1));
    }

    // Run enough ticks for items to travel and be consumed
    run_checked(&mut universe, segment_id, 20);

    // Items should have left the belt (delivered to factory input buffer)
    let seg_lock = universe.segment(segment_id).unwrap();
    let seg = seg_lock.lock().unwrap();
    let belt = &seg.belts()[belt_id.idx()];
    assert!(
        belt.item_count() < 2,
        "Belt should have delivered at least some items to factory"
    );
}

// =============================================================================
// Extend/Shrink + Execution Round-Trip Tests
// =============================================================================

/// After extending a disconnected belt, ticking should work correctly.
#[test]
fn extend_belt_then_tick() {
    let mut segment = empty_segment();

    // Create a disconnected belt
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 4,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add an item
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    // Extend from back
    let mut mutation = segment.begin_mutation();
    mutation.extend_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
    mutation.commit_default().unwrap();

    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 6
    );

    // Wake belt and tick — should not panic, item should remain (stalled at front)
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    run_segment_checked(&mut segment, &[], 10);

    // Item should still be on the belt (no output to drain to)
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);
}

/// After shrinking a belt (displacing some items), ticking should work correctly.
#[test]
fn shrink_belt_then_tick() {
    let mut segment = empty_segment();

    // Create a disconnected belt
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 6,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add one item (only one fits at back without advancing)
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    assert_eq!(segment.belts()[belt_id.idx()].item_count(), 1);

    // Shrink from back by enough to displace the item
    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 2);
    let result = mutation.commit_default().unwrap();

    // Should have modification info
    assert!(!result.belt_modifications.is_empty());
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 4
    );

    // Wake the belt and tick — should not panic regardless of item state
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    run_segment_checked(&mut segment, &[], 10);
}

// =============================================================================
// Multi-Item Shrink Tests
// =============================================================================

/// Shrinking through multiple items displaces them correctly while preserving others.
#[test]
fn shrink_displaces_multiple_items() {
    let config = StackSizeConfig::default();
    let (registry, _) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a long belt (8 item slots)
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 8,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add item, wake belt, advance, add another, repeat to spread items across belt
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }
    // Advance 2 ticks so item moves forward and frees back space
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(2, 1)));
    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);
    segment.prepare_sync_bitmaps();
    segment.run(&[], &config, &registry);

    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(3, 1)));

    let items_before = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(items_before, 3, "Should have 3 items on belt");

    // Shrink from back by 3 item slots — should displace the rearmost items
    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Back, ITEM_SIZE as BeltDistance * 3);
    let result = mutation.commit_default().unwrap();

    let total_displaced: u32 = result.belt_modifications[0]
        .displaced_items
        .iter()
        .map(|ms| ms.multiplicity as u32)
        .sum();

    let items_after = segment.belts()[belt_id.idx()].item_count();

    // Items preserved + displaced should equal original
    assert_eq!(
        items_after as u32 + total_displaced,
        items_before as u32,
        "No items should be lost: {} on belt + {} displaced != {} original",
        items_after,
        total_displaced,
        items_before,
    );

    // Should have displaced at least 1 item
    assert!(
        total_displaced >= 1,
        "Expected at least 1 displaced item, got {}",
        total_displaced
    );

    // Belt should be shorter
    assert_eq!(
        segment.belts()[belt_id.idx()].length(),
        ITEM_SIZE as BeltDistance * 5
    );

    // Remaining items should be valid (no panic on tick)
    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    run_segment_checked(&mut segment, &[], 5);
}

/// Shrinking from the front displaces items that are at the front of the belt.
#[test]
fn shrink_from_front_displaces_items() {
    let mut segment = empty_segment();

    // Create a belt
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_edge(BuilderPendingEdgeSpec {
        from: BuilderBeltEndpointRef::Dangling,
        to: BuilderBeltEndpointRef::Dangling,
        belt_length: ITEM_SIZE as BeltDistance * 6,
        belt_speed: ITEM_SIZE as BeltSpeed,
    });
    let result = mutation.commit_default().unwrap();
    let belt_id = result.belt(pending).unwrap();

    // Add one item and advance it to the front
    assert!(segment.belts_mut()[belt_id.idx()].add_item(Stack::new(1, 1)));
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, 0);
    }

    // Run belt until item reaches the front (stalls there since no output)
    run_segment_checked(&mut segment, &[], 10);

    let items_before = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(
        items_before, 1,
        "Item should still be on belt (stalled at front)"
    );

    // Shrink from front — should displace the item at the front
    let mut mutation = segment.begin_mutation();
    mutation.shrink_belt(belt_id, BeltEnd::Front, ITEM_SIZE as BeltDistance * 2);
    let result = mutation.commit_default().unwrap();

    let total_displaced: u32 = result.belt_modifications[0]
        .displaced_items
        .iter()
        .map(|ms| ms.multiplicity as u32)
        .sum();

    // Item was at the front, so shrinking from front should displace it
    assert!(
        total_displaced > 0,
        "Expected displaced items when shrinking from front where items are queued"
    );

    // Total items (on belt + displaced) should equal original count
    let items_after = segment.belts()[belt_id.idx()].item_count();
    assert_eq!(
        items_after as u32 + total_displaced,
        items_before as u32,
        "No items should be lost: {} on belt + {} displaced != {} original",
        items_after,
        total_displaced,
        items_before,
    );

    // Belt ticks cleanly after shrink
    let tick = segment.current_tick();
    {
        let mut mutation = segment.begin_mutation();
        mutation.wake_belt(belt_id, tick);
    }
    run_segment_checked(&mut segment, &[], 5);
}

// =============================================================================
// Mutation + Continued Execution Tests
// =============================================================================

/// After removing one of two source factories (cascade), the remaining factory
/// continues producing and the segment runs without panicking.
#[test]
fn remove_factory_cascade_then_continue_execution() {
    use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_core::world::Universe;
    use factory_types::{FactoryId, StorageId, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Two sources feeding the same storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::source(2, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 0)
        .build_for_world(&universe, world);

    let segment_id = universe.add_segment(world, segment).unwrap();
    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));

    // Run to establish steady state
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_before = universe.storage_item_count(storage_ref).unwrap();
    assert!(items_before > 0, "both factories should be producing");

    // Remove factory 0 (cascade removes its belt too)
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_factory(FactoryId::new(0));
        })
        .unwrap()
        .unwrap();

    // Continue running — should not panic, factory 1 keeps producing
    checker.reset_from_world(&universe);
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
    }

    let items_after = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        items_after > items_before,
        "remaining factory should keep producing: before={items_before}, after={items_after}"
    );
}

/// After removing one of two storages (cascade), the remaining storage continues
/// receiving items and the segment runs without panicking.
#[test]
fn remove_storage_cascade_then_continue_execution() {
    use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
    use factory_core::world::Universe;
    use factory_types::StorageRef;

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Two sources, each feeding a separate storage
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node, 100))
        .factory(FactoryBuilder::source(2, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .storage(10_000, cfg)
        .connect_factory_to_storage(0, 0)
        .connect_factory_to_storage(1, 1)
        .build_for_world(&universe, world);

    let segment_id = universe.add_segment(world, segment).unwrap();
    let storage_b = StorageRef::new(segment_id, StorageId::new(1));

    // Run to establish flow
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_b_before = universe.storage_item_count(storage_b).unwrap();
    assert!(items_b_before > 0, "storage B should have items");

    // Remove storage A (cascade removes its belt)
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_storage(StorageId::new(0));
        })
        .unwrap()
        .unwrap();

    // Continue running — should not panic
    checker.reset_from_world(&universe);
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
    }

    let items_b_after = universe.storage_item_count(storage_b).unwrap();
    assert!(
        items_b_after > items_b_before,
        "remaining storage should keep receiving: before={items_b_before}, after={items_b_after}"
    );
}

/// After removing a router (cascade), the source factory stalls because its
/// outputs are gone, and the segment runs without panicking.
#[test]
fn remove_router_cascade_then_continue_execution() {
    use factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
    use factory_core::world::Universe;
    use factory_types::{RouterId, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Source → Router (splitter) → [Storage A, Storage B]
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .storage(10_000, cfg)
        .splitter(
            Endpoint::factory(0),
            0,
            [Endpoint::storage(0), Endpoint::storage(1)],
        )
        .build_for_world(&universe, world);

    let segment_id = universe.add_segment(world, segment).unwrap();
    let storage_a = StorageRef::new(segment_id, StorageId::new(0));
    let storage_b = StorageRef::new(segment_id, StorageId::new(1));

    // Run to establish flow
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_a = universe.storage_item_count(storage_a).unwrap();
    let items_b = universe.storage_item_count(storage_b).unwrap();
    assert!(
        items_a > 0 && items_b > 0,
        "both storages should have items"
    );

    // Remove router (cascade removes all connected belts)
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_router(RouterId::new(0));
        })
        .unwrap()
        .unwrap();

    // Continue running — no panic
    checker.reset_from_world(&universe);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }

    // Storages should not gain new items (all routes gone)
    let items_a_after = universe.storage_item_count(storage_a).unwrap();
    let items_b_after = universe.storage_item_count(storage_b).unwrap();
    assert_eq!(
        items_a_after, items_a,
        "storage A should not gain items after router removal"
    );
    assert_eq!(
        items_b_after, items_b,
        "storage B should not gain items after router removal"
    );
}

/// Adding a factory to a running segment mid-simulation: the new factory wakes
/// and produces items alongside the original.
#[test]
fn add_factory_to_running_segment_integrates_into_execution() {
    use factory_core::world::Universe;
    use factory_core::world::mutation::{
        BuilderBeltEndpointRef, BuilderConnectionTarget, BuilderPendingEdgeSpec, FactorySpec,
    };
    use factory_types::{ItemBatch, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(2000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Start with an empty segment, add one source → storage via mutation
    let segment = empty_segment();
    let segment_id = universe.add_segment(world, segment).unwrap();

    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                5,
                0,
                1,
                cfg,
            ));
            let storage = mutation.add_storage(StorageSpec::new(10_000, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(source, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let storage_id = commit
        .storage(factory_core::world::mutation::PendingStorageId::from_position_for_tests(0))
        .unwrap();
    let storage_ref = StorageRef::new(segment_id, storage_id);

    // Run 100 ticks (steady state with one source)
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_at_100 = universe.storage_item_count(storage_ref).unwrap();
    assert!(items_at_100 > 0, "first source should produce");

    // Add a second source feeding the same storage
    universe
        .mutate_segment(segment_id, |mutation| {
            let source2 = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                5,
                0,
                1,
                cfg,
            ));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(source2, 0),
                to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::storage(
                    storage_id, 0,
                )),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    // Run 100 more ticks
    checker.reset_from_world(&universe);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_at_200 = universe.storage_item_count(storage_ref).unwrap();
    let growth_after_mutation = items_at_200 - items_at_100;

    // With two sources, growth in the second 100 ticks should be significantly
    // more than the first 100 ticks (allowing for ramp-up time of the new source).
    assert!(
        growth_after_mutation > items_at_100,
        "two sources should produce more than one: first_100={items_at_100}, second_100={growth_after_mutation}"
    );
}

/// reconnect_edge redirects a belt from one storage to another; items flow to
/// the new destination after the reconnection.
#[test]
fn reconnect_edge_redirects_belt_to_new_storage() {
    use factory_core::world::Universe;
    use factory_core::world::mutation::{
        BeltEnd, BuilderBeltEndpointRef, BuilderConnectionTarget, BuilderPendingEdgeSpec,
        FactorySpec,
    };
    use factory_types::{ItemBatch, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment = empty_segment();
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Source → Belt → Storage A; Storage B exists unconnected
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                5,
                0,
                1,
                cfg,
            ));
            let storage_a = mutation.add_storage(StorageSpec::new(10_000, cfg));
            let _storage_b = mutation.add_storage(StorageSpec::new(10_000, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(source, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage_a),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let belt_id = commit
        .belt(factory_core::world::mutation::PendingBeltId::from_position_for_tests(0))
        .unwrap();
    let storage_a_id = commit
        .storage(factory_core::world::mutation::PendingStorageId::from_position_for_tests(0))
        .unwrap();
    let storage_b_id = commit
        .storage(factory_core::world::mutation::PendingStorageId::from_position_for_tests(1))
        .unwrap();
    let storage_a = StorageRef::new(segment_id, storage_a_id);
    let storage_b = StorageRef::new(segment_id, storage_b_id);

    // Run 50 ticks — items flow to storage A
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..50 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_a_before = universe.storage_item_count(storage_a).unwrap();
    assert!(items_a_before > 0, "items should flow to storage A");
    assert_eq!(
        universe.storage_item_count(storage_b).unwrap(),
        0,
        "storage B should be empty"
    );

    // Disconnect front (storage A end), then connect to storage B
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.disconnect_belt_end(belt_id, BeltEnd::Front);
        })
        .unwrap()
        .unwrap();

    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.connect_dangling_end(
                belt_id,
                BeltEnd::Front,
                BuilderConnectionTarget::storage(storage_b_id, 0),
            );
        })
        .unwrap()
        .unwrap();

    // Run 200 ticks — items should now flow to storage B
    checker.reset_from_world(&universe);
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
    }

    let items_a_after = universe.storage_item_count(storage_a).unwrap();
    let items_b_after = universe.storage_item_count(storage_b).unwrap();

    // Storage A should not grow (may gain a few items that were in transit)
    assert!(
        items_a_after <= items_a_before + 5,
        "storage A should stop growing: before={items_a_before}, after={items_a_after}"
    );
    assert!(
        items_b_after > 0,
        "storage B should receive items after reconnection"
    );
}

/// After removing one output branch of a router splitter, items still flow
/// through the remaining branch.
#[test]
fn remove_one_router_output_branch_other_continues() {
    use factory_core::utils::builders::{Endpoint, FactoryBuilder, SegmentBuilder};
    use factory_core::world::Universe;
    use factory_types::{BeltId, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    // Source → Router (splitter) → [Storage A (belt 1), Storage B (belt 2)]
    // Belt 0: source → router, Belt 1: router → storage 0, Belt 2: router → storage 1
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(1, 1, 5).with_power_consumer(power_node, 100))
        .storage(10_000, cfg)
        .storage(10_000, cfg)
        .splitter(
            Endpoint::factory(0),
            0,
            [Endpoint::storage(0), Endpoint::storage(1)],
        )
        .build_for_world(&universe, world);

    let segment_id = universe.add_segment(world, segment).unwrap();
    let storage_a = StorageRef::new(segment_id, StorageId::new(0));
    let storage_b = StorageRef::new(segment_id, StorageId::new(1));

    // Run to establish flow
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_a = universe.storage_item_count(storage_a).unwrap();
    let items_b = universe.storage_item_count(storage_b).unwrap();
    assert!(
        items_a > 0 && items_b > 0,
        "both storages should have items"
    );

    // Remove belt to storage A (belt index 1 in the segment)
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_belt(BeltId::new(1));
        })
        .unwrap()
        .unwrap();

    // Run 200 more ticks
    checker.reset_from_world(&universe);
    for _ in 0..200 {
        universe.run();
        checker.verify_world(&universe);
    }

    let items_a_after = universe.storage_item_count(storage_a).unwrap();
    let items_b_after = universe.storage_item_count(storage_b).unwrap();

    // Storage A should not gain items (belt removed)
    assert_eq!(
        items_a_after, items_a,
        "storage A should be frozen after belt removal"
    );
    // Storage B should keep receiving items
    assert!(
        items_b_after > items_b,
        "storage B should keep growing: before={items_b}, after={items_b_after}"
    );
}

/// Full lifecycle: add → run → remove → run → add → run.
/// Verifies the segment remains functional through multiple mutation cycles.
#[test]
fn lifecycle_add_run_remove_run() {
    use factory_core::world::Universe;
    use factory_core::world::mutation::{
        BuilderBeltEndpointRef, BuilderConnectionTarget, BuilderPendingEdgeSpec, FactorySpec,
    };
    use factory_types::{ItemBatch, StorageRef};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(2000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let segment = empty_segment();
    let segment_id = universe.add_segment(world, segment).unwrap();

    // Phase 1: Add source → storage
    let commit = universe
        .mutate_segment(segment_id, |mutation| {
            let source = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 1,
                    quantity: 1,
                }],
                5,
                0,
                1,
                cfg,
            ));
            let storage = mutation.add_storage(StorageSpec::new(10_000, cfg));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(source, 0),
                to: BuilderBeltEndpointRef::pending_storage(storage),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    let factory_id = commit
        .factory(factory_core::world::mutation::PendingFactoryId::from_position_for_tests(0))
        .unwrap();
    let storage_id = commit
        .storage(factory_core::world::mutation::PendingStorageId::from_position_for_tests(0))
        .unwrap();
    let storage_ref = StorageRef::new(segment_id, storage_id);

    // Run 100 ticks
    let mut checker = BeltOrderChecker::from_world(&universe, &[segment_id]);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_phase1 = universe.storage_item_count(storage_ref).unwrap();
    assert!(items_phase1 > 0, "source should produce items");

    // Phase 2: Remove factory (cascade)
    universe
        .mutate_segment(segment_id, |mutation| {
            mutation.remove_factory(factory_id);
        })
        .unwrap()
        .unwrap();

    // Run 100 more ticks — no panic, no new items
    checker.reset_from_world(&universe);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_phase2 = universe.storage_item_count(storage_ref).unwrap();
    assert_eq!(
        items_phase2, items_phase1,
        "no new items after factory removal"
    );

    // Phase 3: Add a new source → same storage
    universe
        .mutate_segment(segment_id, |mutation| {
            let source2 = mutation.add_factory(FactorySpec::simple(
                vec![],
                vec![ItemBatch {
                    item_type: 2,
                    quantity: 1,
                }],
                5,
                0,
                1,
                cfg,
            ));
            mutation.add_edge(BuilderPendingEdgeSpec {
                from: BuilderBeltEndpointRef::pending_factory(source2, 0),
                to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::storage(
                    storage_id, 0,
                )),
                belt_length: ITEM_SIZE as BeltDistance * 4,
                belt_speed: ITEM_SIZE as BeltSpeed,
            });
        })
        .unwrap()
        .unwrap();

    // Run 100 more ticks
    checker.reset_from_world(&universe);
    for _ in 0..100 {
        universe.run();
        checker.verify_world(&universe);
    }
    let items_phase3 = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        items_phase3 > items_phase2,
        "new source should resume production: phase2={items_phase2}, phase3={items_phase3}"
    );
}

// =============================================================================
// Buffer Item Loss on Entity Removal
// =============================================================================

/// Removing a factory that has items in its input/output buffers should report
/// those items in `result.item_loss.factory_buffers`.
#[test]
fn test_remove_factory_reports_buffer_item_loss() {
    use factory_types::ItemBatch;

    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a factory with 1 input and 1 output buffer
    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            60,
            1,
            1,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Push items into the input buffer
    {
        let input_ids = segment
            .factory_arrays()
            .input_buffer_ids(factory_id)
            .to_vec();
        assert!(!input_ids.is_empty(), "factory should have input buffers");
        assert!(
            segment.connection_buffers().is_input_item(input_ids[0]),
            "expected InputItem buffer for factory input"
        );
        let leftover = {
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(input_ids[0], 1, 5, &registry)
                .unwrap()
        };
        assert_eq!(leftover, 0, "should accept all items");
    }

    // Push items into the output buffer
    {
        let output_ids = segment
            .factory_arrays()
            .output_buffer_ids(factory_id)
            .to_vec();
        assert!(!output_ids.is_empty(), "factory should have output buffers");
        assert!(
            segment.connection_buffers().is_output_item(output_ids[0]),
            "expected OutputItem buffer for factory output"
        );
        let leftover = {
            let mut mutation = segment.begin_mutation();
            mutation
                .buffer_inc_item_count(output_ids[0], 2, 3, &registry)
                .unwrap()
        };
        assert_eq!(leftover, 0, "should accept all items");
    }

    // Remove the factory (cascade)
    let result = {
        let mut mutation = segment.begin_mutation();
        mutation.remove_factory(factory_id);
        mutation.commit_default().unwrap()
    };

    // Check item loss report
    assert!(result.item_loss.has_losses());
    assert_eq!(result.item_loss.factory_buffers.len(), 1);
    let (lost_factory_id, lost_stacks) = &result.item_loss.factory_buffers[0];
    assert_eq!(*lost_factory_id, factory_id);

    let total_lost: u32 = lost_stacks.iter().map(|s| s.item_count as u32).sum();
    assert_eq!(total_lost, 8, "should lose 5 input + 3 output items");
}

/// Removing a router that has items in its stack buffers should report
/// those items in `result.item_loss.router_buffers`.
#[test]
fn test_remove_router_reports_buffer_item_loss() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create a router with belts to get active connection buffers
    let (router_id, _belt_ids) = {
        let mut mutation = segment.begin_mutation();
        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));
        let storage2 = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        let belt1 = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage1, 0,
            )),
            to: BuilderBeltEndpointRef::pending_router_priority(router),
            belt_length: 1000,
            belt_speed: 100,
        });

        let belt2 = mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_router_priority(router),
            to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage2, 0,
            )),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        let rid = result.router(router).unwrap();
        let b1 = result.belt(belt1).unwrap();
        let b2 = result.belt(belt2).unwrap();
        (rid, vec![b1, b2])
    };

    // Find the router's input buffer and push a stack into it
    {
        let input_buffers = segment
            .router_arrays()
            .priority_input_connections(router_id)
            .to_vec();
        assert!(
            !input_buffers.is_empty(),
            "router should have input connections"
        );
        assert!(
            segment
                .connection_buffers()
                .is_input_stack(input_buffers[0]),
            "expected InputStack buffer for router input"
        );
        assert!(
            {
                let mut mutation = segment.begin_mutation();
                mutation.buffer_stack_put(input_buffers[0], Stack::new(1, 7))
            },
            "should accept stack"
        );
    }

    // Remove the router (cascade)
    let result = {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router(router_id);
        mutation.commit_default().unwrap()
    };

    // Check item loss report
    assert!(result.item_loss.has_losses());
    assert!(!result.item_loss.router_buffers.is_empty());

    let total_lost: u32 = result
        .item_loss
        .router_buffers
        .iter()
        .filter(|(rid, _)| *rid == router_id)
        .map(|(_, stack)| stack.item_count as u32)
        .sum();
    assert_eq!(total_lost, 7, "should lose 7 items from router buffer");
}

// =============================================================================
// Buffer Deallocation on Entity Removal
// =============================================================================

/// Removing a factory should deallocate its connection buffer slots from the pool.
#[test]
fn test_remove_factory_deallocates_connection_buffers() {
    use factory_types::ItemBatch;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let factory_id = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![ItemBatch {
                item_type: 2,
                quantity: 1,
            }],
            60,
            1,
            1,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Record buffer IDs and pool size before removal
    let input_ids = segment
        .factory_arrays()
        .input_buffer_ids(factory_id)
        .to_vec();
    let output_ids = segment
        .factory_arrays()
        .output_buffer_ids(factory_id)
        .to_vec();
    let buffers_before = segment.connection_buffers().len();
    assert!(buffers_before >= input_ids.len() + output_ids.len());

    // Remove factory
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_factory(factory_id);
        mutation.commit_default().unwrap();
    }

    let buffers_after = segment.connection_buffers().len();
    assert_eq!(
        buffers_after,
        buffers_before - input_ids.len() - output_ids.len(),
        "buffer pool should shrink by the number of factory buffers"
    );

    // Old buffer IDs should no longer be valid
    for buf_id in input_ids.iter().chain(output_ids.iter()) {
        assert!(
            !segment.connection_buffers().is_valid(*buf_id),
            "old buffer ID should be invalid after removal"
        );
    }
}

/// Removing a router should deallocate its connection buffer slots from the pool.
#[test]
fn test_remove_router_deallocates_connection_buffers() {
    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let router_id = {
        let mut mutation = segment.begin_mutation();
        let storage1 = mutation.add_storage(StorageSpec::new(100, cfg));
        let storage2 = mutation.add_storage(StorageSpec::new(100, cfg));

        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 1,
            rr_output_count: 0,
        });

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage1, 0,
            )),
            to: BuilderBeltEndpointRef::pending_router_priority(router),
            belt_length: 1000,
            belt_speed: 100,
        });

        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_router_priority(router),
            to: BuilderBeltEndpointRef::Connected(BuilderConnectionTarget::pending_storage(
                storage2, 0,
            )),
            belt_length: 1000,
            belt_speed: 100,
        });

        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    // Count router buffers (input + output connections)
    let router_buffer_count = segment
        .router_arrays()
        .priority_input_connections(router_id)
        .len()
        + segment
            .router_arrays()
            .priority_output_connections(router_id)
            .len();
    assert!(
        router_buffer_count >= 2,
        "router should have at least 2 buffers"
    );

    let buffers_before = segment.connection_buffers().len();

    // Remove router (cascade)
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router(router_id);
        mutation.commit_default().unwrap();
    }

    let buffers_after = segment.connection_buffers().len();
    assert!(
        buffers_after < buffers_before,
        "buffer pool should shrink after router removal: before={buffers_before}, after={buffers_after}"
    );
}

// =============================================================================
// Slot Reuse After Create/Remove/Create Cycles
// =============================================================================

/// Creating a factory, removing it, then creating another should reuse the slot
/// with an incremented generation. The old ID should be invalid.
#[test]
fn test_factory_create_remove_create_reuses_slots() {
    use factory_types::ItemBatch;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    // Create first factory
    let factory_id_1 = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(
            vec![ItemBatch {
                item_type: 1,
                quantity: 1,
            }],
            vec![],
            10,
            1,
            0,
            cfg,
        ));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    assert!(segment.factory_arrays().is_valid(factory_id_1));
    let array_len_after_first = segment.factory_arrays().len();

    // Remove it
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_factory(factory_id_1);
        mutation.commit_default().unwrap();
    }

    assert!(!segment.factory_arrays().is_valid(factory_id_1));

    // Create a second factory — should reuse the slot
    let factory_id_2 = {
        let mut mutation = segment.begin_mutation();
        let pending = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg));
        let result = mutation.commit_default().unwrap();
        result.factory(pending).unwrap()
    };

    // Same slot index; the sidecar has been bumped on reuse (post-#81).
    assert_eq!(
        factory_id_2.idx(),
        factory_id_1.idx(),
        "second factory should reuse the same slot index"
    );
    let sidecar = segment
        .factory_arrays()
        .generation(factory_id_1.idx())
        .expect("slot in range");
    assert_ne!(
        sidecar, 0,
        "sidecar should be bumped after remove+reuse of the slot"
    );

    // Array should not have grown
    assert_eq!(
        segment.factory_arrays().len(),
        array_len_after_first,
        "array should not grow when reusing slots"
    );

    // Post-#81: factory_id_1 and factory_id_2 are equal as narrow ids.
    // Internal `is_valid` is pure liveness, so the reused slot is valid.
    // Wire-level ABA protection against reuse lives in
    // `Universe::validate_factory_ref`, which consults the sidecar.
    assert_eq!(factory_id_1, factory_id_2);
    assert!(segment.factory_arrays().is_valid(factory_id_2));
}

/// Creating a router, removing it, then creating another should reuse the slot
/// with an incremented generation. The old ID should be invalid.
#[test]
fn test_router_create_remove_create_reuses_slots() {
    let mut segment = empty_segment();

    // Create first router (with belts for it to have connections)
    let router_id_1 = {
        let mut mutation = segment.begin_mutation();
        let router = mutation.add_router(RouterSpec {
            priority_input_count: 1,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    assert!(segment.router_arrays().is_valid(router_id_1));
    let array_len_after_first = segment.router_arrays().len();

    // Remove it
    {
        let mut mutation = segment.begin_mutation();
        mutation.remove_router(router_id_1);
        mutation.commit_default().unwrap();
    }

    assert!(!segment.router_arrays().is_valid(router_id_1));

    // Create a second router — should reuse the slot
    let router_id_2 = {
        let mut mutation = segment.begin_mutation();
        let router = mutation.add_router(RouterSpec {
            priority_input_count: 0,
            rr_input_count: 0,
            priority_output_count: 0,
            rr_output_count: 0,
        });
        let result = mutation.commit_default().unwrap();
        result.router(router).unwrap()
    };

    // Same narrow index but the sidecar generation should have been bumped.
    assert_eq!(
        router_id_2.idx(),
        router_id_1.idx(),
        "second router should reuse the same slot index"
    );
    assert_ne!(
        segment.router_arrays().generation(router_id_2.idx()),
        Some(0),
        "reused slot should have a non-zero sidecar generation"
    );

    // Array should not have grown
    assert_eq!(
        segment.router_arrays().len(),
        array_len_after_first,
        "array should not grow when reusing slots"
    );

    // Post-#79: `RouterId` is a narrow `u16` slot index and `is_valid`
    // is pure liveness — the reused slot returns true for both handles.
    // ABA protection moves to `Universe::validate_router_ref` via the
    // sidecar generation, exercised by `router_sidecar_tests`.
    assert!(segment.router_arrays().is_valid(router_id_2));
}

// =============================================================================
// Best-Effort Commit Tests
// =============================================================================

mod best_effort {
    use super::*;
    use factory_core::world::mutation::FailureKind;
    use factory_types::SlotLimitConfigId;

    #[test]
    fn all_ops_succeed_returns_ok() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, cfg));
        let s = mutation.add_storage(StorageSpec::new(100, cfg));
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(f, 0),
            to: BuilderBeltEndpointRef::pending_storage(s),
            belt_length: 1000,
            belt_speed: 10,
        });
        let result = mutation.commit_default().expect("commit succeeded");

        assert_eq!(
            result
                .added_factories
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        assert_eq!(
            result.added_storages.iter().filter(|s| s.is_some()).count(),
            1
        );
        assert_eq!(result.added_belts.iter().filter(|s| s.is_some()).count(), 1);
    }

    #[test]
    fn factory_failure_cascades_to_dependent_belt() {
        let mut segment = empty_segment();
        let (_, good_cfg) = SlotLimitConfigRegistry::with_unlimited();
        let bad_cfg = SlotLimitConfigId(99); // Not registered

        let mut mutation = segment.begin_mutation();
        // This factory will fail — bad config ID
        let bad_f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, bad_cfg));
        // This storage will succeed
        let s = mutation.add_storage(StorageSpec::new(100, good_cfg));
        // This belt depends on the failed factory — should cascade
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(bad_f, 0),
            to: BuilderBeltEndpointRef::pending_storage(s),
            belt_length: 1000,
            belt_speed: 10,
        });
        let cf = mutation.commit_default().unwrap_err();

        assert_eq!(cf.failures.len(), 2);

        // Factory failure (op index 0)
        let (idx0, ref fail0) = cf.failures[0];
        assert_eq!(idx0, 0);
        assert_eq!(fail0.kind, FailureKind::Direct);
        assert!(matches!(
            fail0.error,
            MutationError::InvalidSlotLimitConfigId { .. }
        ));

        // Belt dependency failure (op index 2)
        let (idx1, ref fail1) = cf.failures[1];
        assert_eq!(idx1, 2);
        assert_eq!(fail1.kind, FailureKind::DependencyFailed);

        // Storage succeeded
        assert_eq!(
            cf.partial_result
                .added_storages
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        // Factory and belt did not
        assert!(
            cf.partial_result
                .added_factories
                .iter()
                .all(|s| s.is_none())
        );
        assert!(cf.partial_result.added_belts.iter().all(|s| s.is_none()));
    }

    #[test]
    fn independent_edge_failure_does_not_cascade() {
        let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
        let mut segment = empty_segment();

        let mut mutation = segment.begin_mutation();
        let f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, cfg));
        let s = mutation.add_storage(StorageSpec::new(100, cfg));
        // Good belt
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(f, 0),
            to: BuilderBeltEndpointRef::pending_storage(s),
            belt_length: 1000,
            belt_speed: 10,
        });
        // Bad belt — references a non-existent existing factory
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::factory(FactoryId::new(999), 0),
            to: BuilderBeltEndpointRef::Dangling,
            belt_length: 500,
            belt_speed: 5,
        });
        let cf = mutation.commit_default().unwrap_err();

        // Only the bad edge failed
        assert_eq!(cf.failures.len(), 1);
        let (idx, ref fail) = cf.failures[0];
        assert_eq!(idx, 3); // op index 3 (factory=0, storage=1, good_belt=2, bad_belt=3)
        assert_eq!(fail.kind, FailureKind::Direct);

        // Good entities all succeeded
        assert_eq!(
            cf.partial_result
                .added_factories
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        assert_eq!(
            cf.partial_result
                .added_storages
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        assert_eq!(
            cf.partial_result
                .added_belts
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
    }

    #[test]
    fn storage_failure_cascades_to_belt() {
        let mut segment = empty_segment();
        let (_, good_cfg) = SlotLimitConfigRegistry::with_unlimited();
        let bad_cfg = SlotLimitConfigId(99);

        let mut mutation = segment.begin_mutation();
        let f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, good_cfg));
        let bad_s = mutation.add_storage(StorageSpec::new(100, bad_cfg));
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(f, 0),
            to: BuilderBeltEndpointRef::pending_storage(bad_s),
            belt_length: 1000,
            belt_speed: 10,
        });
        let cf = mutation.commit_default().unwrap_err();

        assert_eq!(cf.failures.len(), 2);

        // Storage failure
        let (_, ref fail0) = cf.failures[0];
        assert_eq!(fail0.kind, FailureKind::Direct);

        // Belt dependency failure
        let (_, ref fail1) = cf.failures[1];
        assert_eq!(fail1.kind, FailureKind::DependencyFailed);

        // Factory succeeded
        assert_eq!(
            cf.partial_result
                .added_factories
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
    }

    #[test]
    fn mixed_success_and_failure_commit_result_correct() {
        let mut segment = empty_segment();
        let (_, good_cfg) = SlotLimitConfigRegistry::with_unlimited();
        let bad_cfg = SlotLimitConfigId(99);

        let mut mutation = segment.begin_mutation();
        // Good factory (op 0)
        let good_f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, good_cfg));
        // Bad factory (op 1)
        let bad_f = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 1, 1, bad_cfg));
        // Good storage (op 2)
        let good_s = mutation.add_storage(StorageSpec::new(100, good_cfg));
        // Belt to good factory — succeeds (op 3)
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(good_f, 0),
            to: BuilderBeltEndpointRef::pending_storage(good_s),
            belt_length: 1000,
            belt_speed: 10,
        });
        // Belt to bad factory — cascaded failure (op 4)
        mutation.add_edge(BuilderPendingEdgeSpec {
            from: BuilderBeltEndpointRef::pending_factory(bad_f, 0),
            to: BuilderBeltEndpointRef::Dangling,
            belt_length: 500,
            belt_speed: 5,
        });
        let cf = mutation.commit_default().unwrap_err();

        // Two failures: bad factory (op 1) + dependent belt (op 4)
        assert_eq!(cf.failures.len(), 2);
        assert_eq!(cf.failures[0].0, 1); // bad factory
        assert_eq!(cf.failures[1].0, 4); // dependent belt

        // Good entities in result
        assert_eq!(
            cf.partial_result
                .added_factories
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        assert!(cf.partial_result.factory(good_f).is_some());
        assert_eq!(
            cf.partial_result
                .added_storages
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
        assert_eq!(
            cf.partial_result
                .added_belts
                .iter()
                .filter(|s| s.is_some())
                .count(),
            1
        );
    }

    #[test]
    fn empty_commit_succeeds() {
        let mut segment = empty_segment();
        let mutation = segment.begin_mutation();
        let result = mutation.commit_default().expect("commit succeeded");

        assert!(result.added_factories.iter().all(|s| s.is_none()));
    }
}

// =============================================================================
// Intra-batch pending refs
// =============================================================================

/// In one batch: add a factory, then set its recipe by pending ref, then
/// remove it by pending ref. Validates the resolution path in commit() for
/// `FactoryIdRef::Pending`.
#[test]
fn test_intra_batch_pending_factory_ref_set_recipe_then_remove() {
    use factory_core::production::Recipe;

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, cfg));
    mutation.set_factory_recipe(
        pending,
        Recipe {
            input_requirements: vec![],
            output_products: vec![],
            fluid_inputs: vec![],
            fluid_outputs: vec![],
            research_contributions: vec![],
        },
        30,
    );
    mutation.remove_factory(pending);
    let result = mutation.commit_default().expect("atomic commit");

    // The factory was added and then removed in the same batch; id_map still
    // records the mapping because the factory existed at the time of recipe
    // set, and `removed_factories` holds the resolved real id.
    let real_id = result
        .factory(pending)
        .expect("pending→real mapping recorded");
    assert!(
        result.removed_factories.contains(&real_id),
        "pending factory should be removed via its pending ref",
    );
}

/// Best-effort: when an `AddFactory` fails, a downstream `SetFactoryRecipe`
/// targeting the pending ref is silently skipped (not counted as a direct
/// failure — the dependency failure is the add op).
#[test]
fn test_intra_batch_pending_ref_skipped_when_add_fails() {
    use factory_core::production::Recipe;

    let bad_cfg = SlotLimitConfigId(99); // unregistered → add_factory fails
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let bad_pending = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 1, bad_cfg));
    mutation.set_factory_recipe(
        bad_pending,
        Recipe {
            input_requirements: vec![],
            output_products: vec![],
            fluid_inputs: vec![],
            fluid_outputs: vec![],
            research_contributions: vec![],
        },
        30,
    );
    let cf = mutation.commit_default().unwrap_err();

    // The add fails directly; the set_recipe is reported as a dependency
    // failure (symmetric with edge_adds / reconnects). Two failure entries:
    // one Direct for the add, one DependencyFailed for the recipe set.
    assert_eq!(cf.failures.len(), 2);
    assert_eq!(cf.failures[0].0, 0); // op 0 = add
    assert!(matches!(cf.failures[0].1.kind, FailureKind::Direct,));
    assert_eq!(cf.failures[1].0, 1); // op 1 = set_recipe
    assert!(matches!(
        cf.failures[1].1.kind,
        FailureKind::DependencyFailed,
    ));
    assert!(
        cf.partial_result
            .added_factories
            .iter()
            .all(|s| s.is_none())
    );
}

// =============================================================================
// Fluid-node wire path
// =============================================================================

/// Sanity: `SegmentMutation::add_fluid_node` + `remove_fluid_node` committed
/// in one batch populates `added_fluid_nodes` and `removed_fluid_nodes`, and
/// the pending ref in the remove op resolves against the add.
#[test]
fn test_fluid_node_add_then_remove_in_one_batch() {
    use factory_core::world::mutation::PendingFluidNodeId;

    let mut segment = empty_segment();
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_fluid_node();
    mutation.remove_fluid_node(pending);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_node = commit
        .fluid_node(pending)
        .expect("add_fluid_node populates added_fluid_nodes");
    assert_eq!(
        pending,
        PendingFluidNodeId::from_position_for_tests(0),
        "first add_fluid_node allocates index 0",
    );
    let (removed_id, _removal_result) = commit
        .removed_fluid_nodes
        .first()
        .expect("remove_fluid_node populates removed_fluid_nodes");
    assert_eq!(*removed_id, real_node);
}

/// Wire path: `MutationOp::AddFluidNode` + `MutationOp::RemoveFluidNode` with
/// a `Pending` ref resolves end-to-end through `apply_ops_to_mutation`.
#[test]
fn test_wire_add_remove_fluid_node_with_pending_ref() {
    use factory_core::world::mutation::PendingFluidNodeId;
    use factory_core::world::wire_ops::{MutationOp, apply_ops_to_mutation};
    use factory_core::world::{FluidNodeIdRef, Segment};

    let mut segment = Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );

    let ops = vec![
        MutationOp::AddFluidNode,
        MutationOp::RemoveFluidNode {
            node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0)),
        },
    ];

    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &ops);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_node = commit
        .fluid_node(PendingFluidNodeId::from_position_for_tests(0))
        .expect("AddFluidNode populates added_fluid_nodes");
    let (removed_id, _removal) = commit
        .removed_fluid_nodes
        .first()
        .expect("RemoveFluidNode populates removed_fluid_nodes");
    assert_eq!(*removed_id, real_node);
}

/// Builder path: `SegmentMutation::add_fluid_node` ×2 → `connect_fluid_nodes`
/// → `disconnect_fluid_nodes` in one batch. Pending refs in the connect and
/// disconnect ops resolve against the adds. Commit populates
/// `fluid_connections` and `fluid_disconnections` in op order.
#[test]
fn test_fluid_node_connect_disconnect_in_one_batch() {
    use factory_core::world::mutation::PendingFluidNodeId;

    let mut segment = empty_segment();
    let mut mutation = segment.begin_mutation();
    let a = mutation.add_fluid_node();
    let b = mutation.add_fluid_node();
    mutation.connect_fluid_nodes(a, b);
    mutation.disconnect_fluid_nodes(a, b);
    let commit = mutation.commit_default().expect("atomic commit");

    assert_eq!(a, PendingFluidNodeId::from_position_for_tests(0));
    assert_eq!(b, PendingFluidNodeId::from_position_for_tests(1));
    let real_a = commit
        .fluid_node(a)
        .expect("add_fluid_node populates added_fluid_nodes for a");
    let real_b = commit
        .fluid_node(b)
        .expect("add_fluid_node populates added_fluid_nodes for b");
    assert_ne!(real_a, real_b);

    assert_eq!(
        commit.fluid_connections.len(),
        1,
        "connect_fluid_nodes populates fluid_connections",
    );
    assert_eq!(
        commit.fluid_disconnections.len(),
        1,
        "disconnect_fluid_nodes populates fluid_disconnections",
    );
    // Connecting two freshly-added singleton networks must merge them; the
    // connection result carries the graph-level topology change.
    let merge = &commit.fluid_connections[0];
    assert!(
        merge.connection.absorbed_network.is_some(),
        "connect across two singleton networks must absorb one side",
    );
}

/// Wire path: `MutationOp::AddFluidNode` ×2 → `ConnectFluidNodes` →
/// `DisconnectFluidNodes` with `FluidNodeIdRef::Pending` refs resolves
/// end-to-end through `apply_ops_to_mutation` and populates the per-op
/// result vectors on `CommitResult`.
#[test]
fn test_wire_connect_disconnect_fluid_nodes_with_pending_refs() {
    use factory_core::world::mutation::PendingFluidNodeId;
    use factory_core::world::wire_ops::{MutationOp, apply_ops_to_mutation};
    use factory_core::world::{FluidNodeIdRef, Segment};

    let mut segment = Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );

    let pending_a = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0));
    let pending_b = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(1));
    let ops = vec![
        MutationOp::AddFluidNode,
        MutationOp::AddFluidNode,
        MutationOp::ConnectFluidNodes {
            a: pending_a,
            b: pending_b,
        },
        MutationOp::DisconnectFluidNodes {
            a: pending_a,
            b: pending_b,
        },
    ];

    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &ops);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_a = commit
        .fluid_node(PendingFluidNodeId::from_position_for_tests(0))
        .expect("AddFluidNode populates added_fluid_nodes for index 0");
    let real_b = commit
        .fluid_node(PendingFluidNodeId::from_position_for_tests(1))
        .expect("AddFluidNode populates added_fluid_nodes for index 1");
    assert_ne!(real_a, real_b);
    assert_eq!(
        commit.fluid_connections.len(),
        1,
        "ConnectFluidNodes wire op populates fluid_connections",
    );
    assert_eq!(
        commit.fluid_disconnections.len(),
        1,
        "DisconnectFluidNodes wire op populates fluid_disconnections",
    );
}

/// Builder path: `SegmentMutation::add_tank` via a pending node ref, then
/// `remove_tank` via the pending tank ref. Exercises the
/// `added_fluid_tanks` / `removed_tanks` population end-to-end within a
/// single atomic batch.
#[test]
fn test_tank_add_then_remove_in_one_batch() {
    use factory_core::world::mutation::{PendingFluidNodeId, PendingFluidTankId};

    let mut segment = empty_segment();
    let mut mutation = segment.begin_mutation();
    let node = mutation.add_fluid_node();
    let tank = mutation.add_tank(node, 2_500);
    mutation.remove_tank(tank);
    let commit = mutation.commit_default().expect("atomic commit");

    assert_eq!(node, PendingFluidNodeId::from_position_for_tests(0));
    assert_eq!(tank, PendingFluidTankId::from_position_for_tests(0));
    let real_tank = commit
        .fluid_tank(tank)
        .expect("add_tank populates added_fluid_tanks");
    let (removed_id, removed_cap) = commit
        .removed_tanks
        .first()
        .copied()
        .expect("remove_tank populates removed_tanks");
    assert_eq!(removed_id, real_tank);
    assert_eq!(removed_cap, 2_500);
    // Fresh allocation: generation sidecar starts at 0.
    assert_eq!(
        commit
            .added_fluid_tanks
            .get(tank.position_for_tests() as usize)
            .and_then(|s| s.as_ref())
            .map(|(_, generation)| *generation),
        Some(0),
        "first add_tank on a fresh segment has generation 0",
    );
}

/// Wire path: a batch of `AddFluidNode`, `AddTank { node: Pending(0), … }`,
/// and `RemoveTank { tank: Pending(0) }` fed through `apply_ops_to_mutation`
/// resolves both pending refs end-to-end and populates the tank id map
/// alongside `removed_tanks`.
#[test]
fn test_wire_add_remove_tank_with_pending_refs() {
    use factory_core::world::mutation::{PendingFluidNodeId, PendingFluidTankId};
    use factory_core::world::wire_ops::{MutationOp, apply_ops_to_mutation};
    use factory_core::world::{FluidNodeIdRef, FluidTankIdRef, Segment};

    let mut segment = Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );

    let ops = vec![
        MutationOp::AddFluidNode,
        MutationOp::AddTank {
            node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0)),
            capacity: 1_000,
        },
        MutationOp::RemoveTank {
            tank: FluidTankIdRef::Pending(PendingFluidTankId::from_position_for_tests(0)),
        },
    ];

    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &ops);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_tank = commit
        .fluid_tank(PendingFluidTankId::from_position_for_tests(0))
        .expect("AddTank populates added_fluid_tanks");
    let (removed_id, removed_cap) = commit
        .removed_tanks
        .first()
        .copied()
        .expect("RemoveTank populates removed_tanks");
    assert_eq!(removed_id, real_tank);
    assert_eq!(removed_cap, 1_000);
}

/// Wire-ingress ABA: a stale `FluidTankIdRef::External { generation: 0 }`
/// claim on a slot that was freed and reallocated (slot alive, current
/// generation = 1) must be rejected as
/// `WireStaleRefDetail::Mismatch { claimed_generation: 0, current_generation: 1 }`
/// — the live-slot-with-wrong-gen case. Distinct from the tombstoned-slot
/// `NotFound` case covered by the sibling test below. First fluid-kind
/// ABA lock-in on the wire.
#[test]
fn test_wire_remove_tank_rejects_reused_slot_with_mismatch() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::wire_ops::{
        MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
    };
    use factory_core::world::{FluidTankIdRef, Universe};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    let (node, _net) = universe.add_fluid_node(seg_id).unwrap();
    let tank_id = universe.add_tank(node, 1_000).unwrap();

    // Free the slot, reallocate — generation sidecar bumps 0 → 1 and the
    // slot index is reused (FluidTankArrays' free list is min-first).
    universe.remove_tank(seg_id, tank_id).unwrap();
    let tank_id_reused = universe.add_tank(node, 1_000).unwrap();
    assert_eq!(tank_id_reused, tank_id, "slot should be reused");

    // Stale ref: caller still claims generation 0 on the reused slot.
    let ops = vec![MutationOp::RemoveTank {
        tank: FluidTankIdRef::existing(tank_id, 0),
    }];

    let failures = universe.collect_wire_validation_failures(seg_id, &ops);
    assert_eq!(failures.len(), 1, "stale tank gen must be caught");
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0);
            assert_eq!(
                *kind,
                WireRefKind::FluidTank,
                "stale tank ref tags as FluidTank, not a fallback kind",
            );
            // Slot is alive (reallocated) with a bumped generation, so the
            // detail must be `Mismatch`, not `NotFound`. Pins the
            // reused-slot-vs-tombstoned distinction in the contract.
            assert_eq!(
                *error,
                WireStaleRefDetail::Mismatch {
                    claimed_generation: 0,
                    current_generation: 1,
                },
                "reused slot must surface Mismatch with the post-bump generation",
            );
        }
        other => panic!("expected StaleRef, got {:?}", other),
    }
}

/// Wire-ingress ABA, tombstoned-slot path: when a tank is removed and NOT
/// reallocated, its slot stays tombstoned and the ref surfaces as
/// `WireStaleRefDetail::NotFound { claimed_generation }`. Sibling to
/// `test_wire_remove_tank_rejects_reused_slot_with_mismatch`; together they
/// lock in both sub-variants of the ABA contract for fluid tanks.
#[test]
fn test_wire_remove_tank_rejects_tombstoned_slot_with_not_found() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::wire_ops::{
        MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
    };
    use factory_core::world::{FluidTankIdRef, Universe};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    let (node, _net) = universe.add_fluid_node(seg_id).unwrap();
    let tank_id = universe.add_tank(node, 1_000).unwrap();
    universe.remove_tank(seg_id, tank_id).unwrap();
    // Slot is tombstoned (not reallocated).

    let ops = vec![MutationOp::RemoveTank {
        tank: FluidTankIdRef::existing(tank_id, 0),
    }];

    let failures = universe.collect_wire_validation_failures(seg_id, &ops);
    assert_eq!(failures.len(), 1, "tombstoned tank ref must be caught");
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0);
            assert_eq!(*kind, WireRefKind::FluidTank);
            assert_eq!(
                *error,
                WireStaleRefDetail::NotFound {
                    claimed_generation: 0,
                },
                "tombstoned slot must surface NotFound, not Mismatch",
            );
        }
        other => panic!("expected StaleRef, got {:?}", other),
    }
}

/// Builder cascade: when an in-batch `AddTank` fails (e.g., points at a
/// non-existent fluid node), a downstream `RemoveTank { Pending(p) }`
/// referencing it surfaces as `FailureKind::DependencyFailed` with the
/// new `MutationError::FluidTankDependencyFailed { pending }` instead
/// of silently returning `Ok(())` from `apply_tank_removal`. Mirror of
/// the factory / belt cascade story for the fluid-tank kind.
///
/// Pre-fix: the AddTank failure was Direct (correct) but the downstream
/// RemoveTank silently skipped — clients saw no failure for the second
/// op even though it was meaningless.
#[test]
fn test_tank_remove_cascades_on_failed_add_in_same_batch() {
    use factory_core::world::mutation::{
        BuilderFluidNodeRef, BuilderFluidTankRef, MutationError, PendingFluidTankId,
    };
    use factory_types::FluidNodeId;

    let mut segment = empty_segment();
    let mut mutation = segment.begin_mutation();
    // Force the AddTank to fail: target a fluid-node id that doesn't
    // exist in the segment. `apply_tank_add` returns Err with
    // `FluidNodeOperationFailed { source: NodeNotFound(_) }`, marking
    // the pending tank as failed.
    let bogus_node = BuilderFluidNodeRef::Existing(FluidNodeId(999));
    let pending_tank = mutation.add_tank(bogus_node, 1_000);
    // Downstream removal references the failed pending tank — must
    // surface as DependencyFailed.
    mutation.remove_tank(BuilderFluidTankRef::Pending(pending_tank));
    let failures = mutation
        .commit_default()
        .expect_err("commit should fail with at least one entry");

    // Expect exactly two failures: AddTank (Direct) + RemoveTank
    // (DependencyFailed).
    assert_eq!(failures.failures.len(), 2, "{:?}", failures.failures);
    let add_failure = failures
        .failures
        .iter()
        .find(|(_, f)| f.kind == FailureKind::Direct)
        .expect("AddTank produces a Direct failure");
    assert!(
        matches!(
            &add_failure.1.error,
            MutationError::FluidNodeOperationFailed { .. }
        ),
        "AddTank's direct failure must surface the underlying NodeNotFound, got {:?}",
        add_failure.1.error,
    );
    let dep_failure = failures
        .failures
        .iter()
        .find(|(_, f)| f.kind == FailureKind::DependencyFailed)
        .expect("RemoveTank cascades as DependencyFailed");
    match &dep_failure.1.error {
        MutationError::FluidTankDependencyFailed { pending } => {
            assert_eq!(*pending, PendingFluidTankId::from_position_for_tests(0));
        }
        other => panic!("expected FluidTankDependencyFailed, got {:?}", other),
    }
}

/// Builder path: full passive-fluid-source lifecycle (add → attach → detach
/// → remove) in a single atomic batch. Exercises pending-ref resolution
/// for both the new fluid-source id map AND the attach/detach flow's
/// rate accounting.
#[test]
fn test_passive_fluid_source_lifecycle_in_one_batch() {
    use factory_core::world::mutation::{PendingFluidNodeId, PendingPassiveFluidSourceId};

    let mut segment = empty_segment();
    let mut mutation = segment.begin_mutation();
    let node = mutation.add_fluid_node();
    let source = mutation.add_passive_fluid_source(500);
    mutation.attach_passive_fluid_source(source, node);
    mutation.detach_passive_fluid_source(source);
    mutation.remove_passive_fluid_source(source);
    let commit = mutation.commit_default().expect("atomic commit");

    assert_eq!(node, PendingFluidNodeId::from_position_for_tests(0));
    assert_eq!(
        source,
        PendingPassiveFluidSourceId::from_position_for_tests(0)
    );
    let real_source = commit
        .fluid_source(source)
        .expect("add_passive_fluid_source populates added_fluid_sources");
    let (removed_id, removed_rate) = commit
        .removed_fluid_sources
        .first()
        .copied()
        .expect("remove_passive_fluid_source populates removed_fluid_sources");
    assert_eq!(removed_id, real_source);
    assert_eq!(removed_rate, 500);
    // Fresh allocation: generation starts at 0 (second fluid-kind with a
    // real sidecar captured in CommitResult).
    assert_eq!(
        commit
            .added_fluid_sources
            .get(source.position_for_tests() as usize)
            .and_then(|s| s.as_ref())
            .map(|(_, generation)| *generation),
        Some(0),
        "first add_passive_fluid_source on a fresh segment has generation 0",
    );
}

/// Wire path: full source lifecycle through `apply_ops_to_mutation` with
/// `FluidNodeIdRef::Pending` / `PassiveFluidSourceIdRef::Pending` refs
/// resolving end-to-end.
#[test]
fn test_wire_passive_fluid_source_lifecycle_with_pending_refs() {
    use factory_core::world::mutation::{PendingFluidNodeId, PendingPassiveFluidSourceId};
    use factory_core::world::wire_ops::{MutationOp, apply_ops_to_mutation};
    use factory_core::world::{FluidNodeIdRef, PassiveFluidSourceIdRef, Segment};

    let mut segment = Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );

    let pending_node = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0));
    let pending_source =
        PassiveFluidSourceIdRef::Pending(PendingPassiveFluidSourceId::from_position_for_tests(0));
    let ops = vec![
        MutationOp::AddFluidNode,
        MutationOp::AddPassiveFluidSource { rate: 750 },
        MutationOp::AttachPassiveFluidSource {
            source: pending_source,
            node: pending_node,
        },
        MutationOp::DetachPassiveFluidSource {
            source: pending_source,
        },
        MutationOp::RemovePassiveFluidSource {
            source: pending_source,
        },
    ];

    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &ops);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_source = commit
        .fluid_source(PendingPassiveFluidSourceId::from_position_for_tests(0))
        .expect("AddPassiveFluidSource populates added_fluid_sources");
    let (removed_id, removed_rate) = commit
        .removed_fluid_sources
        .first()
        .copied()
        .expect("RemovePassiveFluidSource populates removed_fluid_sources");
    assert_eq!(removed_id, real_source);
    assert_eq!(removed_rate, 750);
}

/// Wire-ingress ABA, reused-slot path: a stale
/// `PassiveFluidSourceIdRef::External { generation: 0 }` claim on a slot
/// that was freed and reallocated (gen 0 → 1) must surface as
/// `WireStaleRefDetail::Mismatch` with `WireRefKind::PassiveFluidSource`.
/// Second fluid-kind ABA lock-in on the wire (after tanks).
#[test]
fn test_wire_remove_passive_fluid_source_rejects_reused_slot_with_mismatch() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::wire_ops::{
        MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
    };
    use factory_core::world::{PassiveFluidSourceIdRef, Universe};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    let source_id = universe.add_passive_fluid_source(seg_id, 100).unwrap();
    // Free the slot, reallocate — generation bumps 0 → 1, same slot index.
    universe
        .remove_passive_fluid_source(seg_id, source_id)
        .unwrap();
    let source_id_reused = universe.add_passive_fluid_source(seg_id, 200).unwrap();
    assert_eq!(source_id_reused, source_id, "slot should be reused");

    let ops = vec![MutationOp::RemovePassiveFluidSource {
        source: PassiveFluidSourceIdRef::existing(source_id, 0),
    }];

    let failures = universe.collect_wire_validation_failures(seg_id, &ops);
    assert_eq!(failures.len(), 1, "stale source gen must be caught");
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0);
            assert_eq!(*kind, WireRefKind::PassiveFluidSource);
            assert_eq!(
                *error,
                WireStaleRefDetail::Mismatch {
                    claimed_generation: 0,
                    current_generation: 1,
                },
                "reused source slot must surface Mismatch with post-bump generation",
            );
        }
        other => panic!("expected StaleRef, got {:?}", other),
    }
}

/// Wire-ingress ABA, tombstoned-slot path, via the `Detach` validation arm
/// (not `Remove`) — exercises a distinct `validate_op_at_index` branch and
/// confirms tombstoned sources surface `WireStaleRefDetail::NotFound`.
/// Bundle 3 has three arms with real ABA validation (Remove/Attach/Detach);
/// this test routes through Detach to lock in the full coverage matrix.
#[test]
fn test_wire_detach_passive_fluid_source_rejects_tombstoned_slot_with_not_found() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::wire_ops::{
        MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
    };
    use factory_core::world::{PassiveFluidSourceIdRef, Universe};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    let source_id = universe.add_passive_fluid_source(seg_id, 100).unwrap();
    universe
        .remove_passive_fluid_source(seg_id, source_id)
        .unwrap();
    // Slot is tombstoned (not reallocated).

    let ops = vec![MutationOp::DetachPassiveFluidSource {
        source: PassiveFluidSourceIdRef::existing(source_id, 0),
    }];

    let failures = universe.collect_wire_validation_failures(seg_id, &ops);
    assert_eq!(failures.len(), 1, "tombstoned source ref must be caught");
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0);
            assert_eq!(*kind, WireRefKind::PassiveFluidSource);
            assert_eq!(
                *error,
                WireStaleRefDetail::NotFound {
                    claimed_generation: 0,
                },
                "tombstoned slot must surface NotFound via the Detach arm",
            );
        }
        other => panic!("expected StaleRef, got {:?}", other),
    }
}

// =============================================================================
// Bundle 4 — factory fluid ports lifecycle coverage
// =============================================================================

/// Builder path: add a factory with fluid ports + add a fluid node + connect
/// both input and output + disconnect both, all inside a single atomic
/// batch via pending refs. Validates intra-batch resolution for
/// `BuilderFactoryRef::Pending` + `BuilderFluidNodeRef::Pending` and that
/// the apply helpers populate `fluid_port_connections` /
/// `fluid_port_disconnections` in op order.
#[test]
fn test_factory_fluid_port_lifecycle_in_one_batch() {
    use factory_core::world::mutation::PendingFluidNodeId;
    use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let water: FluidType = 1;

    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];
    spec.fluid_outputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let mut segment = empty_segment();
    // Batch 1: add factory + node, connect both ports. Disconnects run
    // before connects in the commit loop (so same-batch "port move"
    // works), so this batch only queues the forward lifecycle.
    let mut mutation = segment.begin_mutation();
    let factory = mutation.add_factory(spec);
    let node = mutation.add_fluid_node();
    mutation.connect_fluid_input(factory, 0, node);
    mutation.connect_fluid_output(factory, 0, node);
    let commit = mutation.commit_default().expect("atomic commit");

    assert_eq!(node, PendingFluidNodeId::from_position_for_tests(0));
    let real_factory = commit
        .factory(factory)
        .expect("pending factory ref must resolve");
    assert_eq!(
        commit.fluid_port_connections.len(),
        2,
        "two connects should record two results (input + output)"
    );

    // Batch 2: disconnect both ports via concrete ref. Separate batch so
    // we don't trip the builder invariant (disconnects-before-connects
    // inside a single batch would fail if the ports weren't connected
    // first).
    let mut mutation = segment.begin_mutation();
    mutation.disconnect_fluid_input(real_factory, 0);
    mutation.disconnect_fluid_output(real_factory, 0);
    let commit = mutation.commit_default().expect("atomic commit");
    assert_eq!(
        commit.fluid_port_disconnections.len(),
        2,
        "two disconnects should record two results (input + output)"
    );
}

/// Wire path: same factory fluid port lifecycle as above, routed through
/// `apply_ops_to_mutation` with `FactoryIdRef::Pending` + `FluidNodeIdRef::Pending`.
#[test]
fn test_wire_factory_fluid_port_lifecycle_with_pending_refs() {
    use factory_core::world::mutation::{PendingFactoryId, PendingFluidNodeId};
    use factory_core::world::wire_ops::{MutationOp, apply_ops_to_mutation};
    use factory_core::world::{FactoryIdRef, FluidNodeIdRef, Segment};
    use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

    let (_, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let water: FluidType = 1;

    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];
    spec.fluid_outputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let mut segment = Segment::new(
        vec![],
        Default::default(),
        Default::default(),
        vec![],
        Default::default(),
        vec![],
    );

    let pending_factory = FactoryIdRef::Pending(PendingFactoryId::from_position_for_tests(0));
    let pending_node = FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0));

    // Batch 1: add + forward connect.
    let forward_ops = vec![
        MutationOp::AddFactory { spec: spec.clone() },
        MutationOp::AddFluidNode,
        MutationOp::ConnectFluidInput {
            factory: pending_factory,
            port: 0,
            node: pending_node,
        },
        MutationOp::ConnectFluidOutput {
            factory: pending_factory,
            port: 0,
            node: pending_node,
        },
    ];
    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &forward_ops);
    let commit = mutation.commit_default().expect("atomic commit");

    let real_factory = commit
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("AddFactory populates added_factories");
    assert_eq!(
        commit.fluid_port_connections.len(),
        2,
        "wire-path connects produce two results"
    );

    // Batch 2: disconnect via concrete refs. Separate batch so
    // disconnects-before-connects ordering doesn't fail on unconnected
    // ports queued in the same batch as their connect.
    let factory_ref = FactoryIdRef::existing(real_factory, 0);
    let disconnect_ops = vec![
        MutationOp::DisconnectFluidInput {
            factory: factory_ref,
            port: 0,
        },
        MutationOp::DisconnectFluidOutput {
            factory: factory_ref,
            port: 0,
        },
    ];
    let mut mutation = segment.begin_mutation();
    apply_ops_to_mutation(&mut mutation, &disconnect_ops);
    let commit = mutation.commit_default().expect("atomic commit");
    assert_eq!(
        commit.fluid_port_disconnections.len(),
        2,
        "wire-path disconnects produce two results"
    );
}

/// Shim-boundary port-index narrowing guard: the four
/// `Universe::{connect,disconnect}_fluid_{input,output}` shims accept
/// `input_index: usize` but the downstream builder/wire types use `u8`
/// (matching `FluidEntityId::Factory{Input,Output}`). An `input_index`
/// that doesn't fit in `u8` must surface as `PortIndexOutOfRange` —
/// silently truncating to `u8` (`300 as u8 == 44`) would mutate a
/// different port than the caller asked for.
#[test]
fn test_connect_fluid_port_rejects_out_of_range_usize_index() {
    use factory_core::fluid::FluidNodeError;
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];
    spec.fluid_outputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(factory_core::world::mutation::PendingFactoryId::from_position_for_tests(0))
        .map(|id| factory_types::FactoryRef::new(seg_id, id))
        .expect("factory was added");
    let (junction, _) = universe.add_fluid_node(seg_id).unwrap();

    // Any index > u8::MAX must be rejected before the builder narrows it.
    let out_of_range = u8::MAX as usize + 1;
    for result in [
        universe.connect_fluid_input(factory, out_of_range, junction),
        universe.connect_fluid_output(factory, out_of_range, junction),
    ] {
        assert!(
            matches!(result, Err(FluidNodeError::PortIndexOutOfRange)),
            "connect must reject out-of-range port index, got {:?}",
            result,
        );
    }
    for result in [
        universe.disconnect_fluid_input(factory, out_of_range),
        universe.disconnect_fluid_output(factory, out_of_range),
    ] {
        assert!(
            matches!(result, Err(FluidNodeError::PortIndexOutOfRange)),
            "disconnect must reject out-of-range port index, got {:?}",
            result,
        );
    }
}

/// Wire-ingress ABA, reused-slot path: a stale
/// `FactoryIdRef::External { generation: 0 }` claim on a slot that was
/// freed and reallocated (gen 0 → 1) must surface as
/// `WireStaleRefDetail::Mismatch` with `WireRefKind::Factory` via the
/// shared connect/disconnect validation arm. The `RemoveFactory` /
/// `SetFactoryRecipe` arm already covers the tombstoned-`NotFound` path,
/// so a single reused-slot test locks in the new-op coverage.
#[test]
fn test_wire_connect_fluid_input_rejects_reused_factory_slot_with_mismatch() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::mutation::PendingFluidNodeId;
    use factory_core::world::wire_ops::{
        MutationOp, WireRefKind, WireStaleRefDetail, WireValidationError,
    };
    use factory_core::world::{FactoryIdRef, FluidNodeIdRef, Universe};
    use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut fluid_spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    fluid_spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    // Add, remove, re-add the factory so the slot generation bumps 0 → 1.
    use factory_core::world::mutation::PendingFactoryId;
    let factory_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(fluid_spec.clone());
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("first add populated added_factories");
    universe
        .mutate_segment(seg_id, |m| {
            m.remove_factory(factory_id);
        })
        .unwrap()
        .unwrap();
    let reused_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(fluid_spec.clone());
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("reused slot populated added_factories");
    assert_eq!(reused_id, factory_id, "slot should be reused");

    let ops = vec![MutationOp::ConnectFluidInput {
        factory: FactoryIdRef::existing(factory_id, 0),
        port: 0,
        node: FluidNodeIdRef::Pending(PendingFluidNodeId::from_position_for_tests(0)),
    }];

    let failures = universe.collect_wire_validation_failures(seg_id, &ops);
    assert_eq!(failures.len(), 1, "stale factory gen must be caught");
    match &failures[0] {
        WireValidationError::StaleRef {
            op_index,
            kind,
            error,
        } => {
            assert_eq!(*op_index, 0);
            assert_eq!(*kind, WireRefKind::Factory);
            assert_eq!(
                *error,
                WireStaleRefDetail::Mismatch {
                    claimed_generation: 0,
                    current_generation: 1,
                },
                "reused factory slot must surface Mismatch with post-bump generation",
            );
        }
        other => panic!("expected StaleRef, got {:?}", other),
    }
}

// =============================================================================
// Post-Phase-3b sweep — fluid-node wire-ingress validation
// =============================================================================

/// Wire-ingress validation for fluid-node refs: a removed node's id
/// claimed on a subsequent wire op must surface `WireStaleRefDetail::NotFound`
/// with `WireRefKind::FluidNode`. Fluid nodes use a monotonic ID counter
/// (no slot reuse), so `Mismatch` is structurally impossible — only
/// `NotFound` fires. One test per op family that carries a
/// `FluidNodeIdRef::External` arg (RemoveFluidNode covers the
/// `validate_fluid_node_id_ref` helper shared by all seven arms).
#[test]
fn test_wire_remove_fluid_node_rejects_tombstoned_slot_with_not_found() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::wire_ops::{MutationOp, WireRefKind, WireStaleRefDetail};
    use factory_core::world::{FluidNodeIdRef, Universe};

    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();

    let (node_ref, _network_ref) = universe.add_fluid_node(seg_id).unwrap();
    universe.remove_fluid_node(node_ref).unwrap();

    let ops = vec![MutationOp::RemoveFluidNode {
        node: FluidNodeIdRef::existing(node_ref.local, 0),
    }];

    assert_single_stale_ref(
        &universe.collect_wire_validation_failures(seg_id, &ops),
        WireRefKind::FluidNode,
        WireStaleRefDetail::NotFound {
            claimed_generation: 0,
        },
        "removed fluid node",
    );
}

/// Wire-ingress validation for the `node` arg on `ConnectFluidInput`: a
/// removed node id referenced in a connect op must surface NotFound
/// with `WireRefKind::FluidNode`. Covers the shared
/// `validate_fluid_node_id_ref` path used by ConnectFluidInput /
/// ConnectFluidOutput / AddTank / AttachPassiveFluidSource.
#[test]
fn test_wire_connect_fluid_input_rejects_tombstoned_node_with_not_found() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::mutation::PendingFactoryId;
    use factory_core::world::wire_ops::{MutationOp, WireRefKind, WireStaleRefDetail};
    use factory_core::world::{FactoryIdRef, FluidNodeIdRef, Universe};
    use factory_types::{CompactFluidVolume, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("factory added");
    let (node_ref, _network_ref) = universe.add_fluid_node(seg_id).unwrap();
    universe.remove_fluid_node(node_ref).unwrap();

    let ops = vec![MutationOp::ConnectFluidInput {
        factory: FactoryIdRef::existing(factory_id, 0),
        port: 0,
        node: FluidNodeIdRef::existing(node_ref.local, 0),
    }];

    assert_single_stale_ref(
        &universe.collect_wire_validation_failures(seg_id, &ops),
        WireRefKind::FluidNode,
        WireStaleRefDetail::NotFound {
            claimed_generation: 0,
        },
        "removed node on connect",
    );
}

// =============================================================================
// Post-Phase-3b sweep — batch ordering + best-effort DepFailed cascade
// =============================================================================

/// Same-batch "port move": queue `disconnect_fluid_input(f, 0);
/// connect_fluid_input(f, 0, new_node);` in one atomic commit. The new
/// ordering (disconnects before connects) lets this succeed; previously
/// the batch would abort with `AlreadyAttached` because the connect ran
/// first.
#[test]
fn test_same_batch_fluid_port_move_succeeds() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_core::world::mutation::PendingFactoryId;
    use factory_types::{CompactFluidVolume, FactoryRef, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("factory added");
    let factory = FactoryRef::new(seg_id, factory_id);
    let (old_node, _) = universe.add_fluid_node(seg_id).unwrap();
    let (new_node, _) = universe.add_fluid_node(seg_id).unwrap();

    // Initial connection to old_node.
    universe.connect_fluid_input(factory, 0, old_node).unwrap();

    // Port move in one batch: disconnect then reconnect. With connects
    // ordered before disconnects this would fail AlreadyAttached.
    universe
        .mutate_segment(seg_id, |m| {
            m.disconnect_fluid_input(factory_id, 0);
            m.connect_fluid_input(factory_id, 0, new_node.local);
        })
        .unwrap()
        .expect("port move atomic commit should succeed");

    // Factory input now attached via new_node's network.
    let input_entity_node = universe.fluid_input_node(factory, 0);
    assert!(
        input_entity_node.is_some(),
        "factory input should be attached after port move",
    );
    let input_net = universe.network_for_fluid_node(input_entity_node.unwrap());
    let new_net = universe.network_for_fluid_node(new_node);
    assert_eq!(
        input_net, new_net,
        "factory input should share a network with the new junction node",
    );
}

/// Best-effort cascade: when an `AddFactory` fails, downstream fluid-port
/// ops (all four: connect/disconnect × input/output) referencing the
/// failed pending factory must emit `DependencyFailed`, not silent-skip.
/// Mirrors the same-shape check for `recipe_ops` / `edge_adds`.
#[test]
fn test_best_effort_fluid_port_dep_failed_cascades_from_failed_factory() {
    use factory_core::world::mutation::PendingFluidNodeId;

    let bad_cfg = SlotLimitConfigId(99); // unregistered → AddFactory fails
    let mut segment = empty_segment();

    let mut mutation = segment.begin_mutation();
    let node = mutation.add_fluid_node();
    let bad_factory = mutation.add_factory(FactorySpec::simple(vec![], vec![], 10, 0, 0, bad_cfg));
    // Exercise all four port-op loops. Each must emit DependencyFailed
    // because the factory pending-add failed upstream.
    mutation.connect_fluid_input(bad_factory, 0, node);
    mutation.connect_fluid_output(bad_factory, 0, node);
    mutation.disconnect_fluid_input(bad_factory, 0);
    mutation.disconnect_fluid_output(bad_factory, 0);
    let cf = mutation.commit_default().unwrap_err();

    assert_eq!(node, PendingFluidNodeId::from_position_for_tests(0));
    // Five failure entries: AddFactory (Direct) + 4 port ops (DepFailed).
    assert_eq!(cf.failures.len(), 5, "expected one Direct + four DepFailed");
    let direct_count = cf
        .failures
        .iter()
        .filter(|(_, f)| matches!(f.kind, FailureKind::Direct))
        .count();
    let dep_count = cf
        .failures
        .iter()
        .filter(|(_, f)| matches!(f.kind, FailureKind::DependencyFailed))
        .count();
    assert_eq!(direct_count, 1, "exactly one Direct failure (AddFactory)");
    assert_eq!(
        dep_count, 4,
        "all four port ops must cascade as DependencyFailed",
    );
}

/// Same-batch pair: `DisconnectFluidInput(f) + RemoveFactory(f)` must
/// succeed under atomic commit. `apply_removal::Factory` cascades a full
/// fluid-port detach, so if disconnect ran AFTER `removals` the cascade
/// would tombstone the factory first and the explicit disconnect would
/// abort with `FactoryNotFound` — aborting the whole commit. The ordering
/// constraint in `commit` (disconnects before `removals`) is the reason
/// this works; this test pins it.
#[test]
fn test_same_batch_disconnect_then_remove_factory_succeeds() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_core::world::mutation::PendingFactoryId;
    use factory_types::{CompactFluidVolume, FactoryRef, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("factory added");
    let factory = FactoryRef::new(seg_id, factory_id);
    let (node, _) = universe.add_fluid_node(seg_id).unwrap();
    universe.connect_fluid_input(factory, 0, node).unwrap();

    // Pair disconnect + remove in one atomic batch. Succeeds iff
    // disconnect runs before `removals` — the commit-ordering invariant.
    universe
        .mutate_segment(seg_id, |m| {
            m.disconnect_fluid_input(factory_id, 0);
            m.remove_factory(factory_id);
        })
        .unwrap()
        .expect("disconnect+remove same-batch must succeed");

    // Factory is gone.
    let segment = universe.segment(seg_id).unwrap();
    let segment = segment.lock().unwrap();
    assert!(
        !segment.factory_arrays().is_valid(factory_id),
        "factory removed atomically with its port disconnect",
    );
}

/// Disconnect-only batch (no corresponding connect): queuing just a
/// disconnect on a currently-connected port must succeed standalone. The
/// ordering reorder doesn't change this — disconnects without a paired
/// connect were already supported pre-reorder.
#[test]
fn test_disconnect_only_batch_succeeds() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_core::world::mutation::PendingFactoryId;
    use factory_types::{CompactFluidVolume, FactoryRef, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory_id = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .expect("factory added");
    let factory = FactoryRef::new(seg_id, factory_id);
    let (node, _) = universe.add_fluid_node(seg_id).unwrap();
    universe.connect_fluid_input(factory, 0, node).unwrap();

    let commit = universe
        .mutate_segment(seg_id, |m| {
            m.disconnect_fluid_input(factory_id, 0);
        })
        .unwrap()
        .expect("disconnect-only batch must succeed");
    assert_eq!(commit.fluid_port_disconnections.len(), 1);

    // Port is now disconnected.
    assert!(
        universe.fluid_input_node(factory, 0).is_none(),
        "disconnect-only batch cleared the input attachment",
    );
}

/// Mixed-factory batch: one factory gets a connect, another gets a
/// disconnect, in the same commit. The reorder (disconnects before
/// connects) must not confuse the per-op factory refs — each factory's
/// own ports are unaffected by the other's ops.
#[test]
fn test_mixed_factory_connect_disconnect_batch_succeeds() {
    use factory_core::utils::builders::SegmentBuilder;
    use factory_core::world::Universe;
    use factory_core::world::mutation::PendingFactoryId;
    use factory_types::{CompactFluidVolume, FactoryRef, FluidRequirement, FluidType};

    let water: FluidType = 1;
    let mut universe = Universe::new();
    let world = universe.add_world(factory_types::WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());
    let mut spec = FactorySpec::simple(vec![], vec![], 10, 0, 0, cfg);
    spec.fluid_inputs = vec![FluidRequirement {
        fluid_type: water,
        volume_per_cycle: 100 as CompactFluidVolume,
        buffer_capacity: 1000 as CompactFluidVolume,
    }];

    let seg_id = universe
        .add_segment(
            world,
            SegmentBuilder::new().build_for_world(&universe, world),
        )
        .unwrap();
    let factory_a = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec.clone());
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .map(|id| FactoryRef::new(seg_id, id))
        .expect("factory A added");
    let factory_b = universe
        .mutate_segment(seg_id, |m| {
            let _ = m.add_factory(spec);
        })
        .unwrap()
        .unwrap()
        .factory(PendingFactoryId::from_position_for_tests(0))
        .map(|id| FactoryRef::new(seg_id, id))
        .expect("factory B added");
    let (node, _) = universe.add_fluid_node(seg_id).unwrap();
    let (node_for_b, _) = universe.add_fluid_node(seg_id).unwrap();

    // Factory A starts connected; factory B starts disconnected.
    universe.connect_fluid_input(factory_a, 0, node).unwrap();

    // Batch: disconnect A + connect B. Both must succeed.
    universe
        .mutate_segment(seg_id, |m| {
            m.disconnect_fluid_input(factory_a.local, 0);
            m.connect_fluid_input(factory_b.local, 0, node_for_b.local);
        })
        .unwrap()
        .expect("mixed-factory batch must succeed");

    assert!(
        universe.fluid_input_node(factory_a, 0).is_none(),
        "factory A disconnected",
    );
    assert!(
        universe.fluid_input_node(factory_b, 0).is_some(),
        "factory B connected",
    );
}

// =============================================================================
// set_storage_slot_limit_config_id (queued) Tests
// =============================================================================

#[test]
fn set_storage_slot_limit_config_id_updates_field() {
    let mut segment = empty_segment();
    let mut registry = SlotLimitConfigRegistry::new();
    let initial = registry.add(SlotLimitConfig::unlimited());
    let upgraded = registry.add(SlotLimitConfig::new(50));

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_storage(StorageSpec::new(100, initial));
    mutation.set_storage_slot_limit_config_id(pending, upgraded);
    let result = mutation.commit(&registry).expect("commit succeeded");

    let storage_id = result.storage(pending).unwrap();
    assert_eq!(
        segment.storage_slot_limit_config_id(storage_id),
        Some(upgraded),
        "queued set_storage_slot_limit_config_id must update the field"
    );
}

#[test]
fn set_storage_slot_limit_config_id_invalid_id_fails() {
    let mut segment = empty_segment();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let bad = SlotLimitConfigId(99); // not registered

    // First commit: create the storage.
    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_storage(StorageSpec::new(100, cfg));
    let result = mutation.commit(&registry).expect("add succeeded");
    let storage_id = result.storage(pending).unwrap();

    // Second commit: try to swap to an unregistered id — must fail with
    // InvalidSlotLimitConfigId, leaving the original field intact.
    let mut mutation = segment.begin_mutation();
    mutation.set_storage_slot_limit_config_id(storage_id, bad);
    let cf = mutation.commit(&registry).unwrap_err();

    assert_eq!(cf.failures.len(), 1);
    let (idx, ref fail) = cf.failures[0];
    assert_eq!(idx, 0);
    assert_eq!(fail.kind, FailureKind::Direct);
    assert!(matches!(
        fail.error,
        MutationError::InvalidSlotLimitConfigId { config_id } if config_id == bad
    ));
    assert_eq!(
        segment.storage_slot_limit_config_id(storage_id),
        Some(cfg),
        "field must be unchanged after failed swap"
    );
}

#[test]
fn set_storage_slot_limit_config_id_tombstoned_storage_silent_skip() {
    let mut segment = empty_segment();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();

    let mut mutation = segment.begin_mutation();
    let pending = mutation.add_storage(StorageSpec::new(100, cfg));
    let result = mutation.commit(&registry).expect("add succeeded");
    let storage_id = result.storage(pending).unwrap();

    // Remove the storage in one batch, then attempt a reconfig in a later
    // batch — must silently skip (matches the recipe-op cascade pattern).
    let mut mutation = segment.begin_mutation();
    mutation.remove_storage(storage_id);
    mutation.commit(&registry).expect("remove succeeded");

    let mut mutation = segment.begin_mutation();
    mutation.set_storage_slot_limit_config_id(storage_id, cfg);
    let result = mutation.commit(&registry);
    assert!(
        result.is_ok(),
        "reconfig on tombstoned storage must silent-skip, got {:?}",
        result.err()
    );
}

#[test]
fn set_storage_slot_limit_config_id_failed_pending_dep_cascades() {
    let mut segment = empty_segment();
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let bad_cfg = SlotLimitConfigId(99); // not registered

    let mut mutation = segment.begin_mutation();
    // add_storage with bad_cfg fails inside the same batch
    let bad_pending = mutation.add_storage(StorageSpec::new(100, bad_cfg));
    // Reconfig op in the same batch refers to the failed pending storage
    // and must surface as DependencyFailed, not silently succeed.
    mutation.set_storage_slot_limit_config_id(bad_pending, cfg);
    let cf = mutation.commit(&registry).unwrap_err();

    // Two failures: the add and the dependent reconfig.
    assert_eq!(cf.failures.len(), 2);
    let (idx0, ref fail0) = cf.failures[0];
    assert_eq!(idx0, 0);
    assert_eq!(fail0.kind, FailureKind::Direct);
    let (idx1, ref fail1) = cf.failures[1];
    assert_eq!(idx1, 1);
    assert_eq!(fail1.kind, FailureKind::DependencyFailed);
}
