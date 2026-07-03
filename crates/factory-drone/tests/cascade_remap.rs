//! Station-slot wire-op round-trip + stale-ref tests that require a
//! drone network (the spatial-only slice of the cascade-remap
//! coverage).
//!
//! The bulk of the cascade-remap cases live in-`src` at
//! `factory-core/src/world/wire_ops.rs::cascade_remap_tests`: they
//! fabricate pending IDs via the deliberately-sealed `pub(crate)`
//! `PendingBeltId::from_position(..)` / `.position()` macro API
//! (`mutation.rs` — its doc explicitly forbids external
//! construction), so moving them out of the crate would force a
//! `pub` promotion that widens a genuinely-sealed invariant. Only
//! the two genuinely-spatial cases below (which need
//! `spatial.add_drone_network()` and do NOT touch `from_position`)
//! live here.

mod cascade_remap_drone_tests {
    use factory_core::world::mutation::SegmentMutationBatch;
    use factory_core::world::{SegmentOp, WireRefKind, WireValidationError, apply_ops_to_batch};
    use factory_drone::SpatialSim;

    /// Wire round-trip for `SlotAddItems` +
    /// `SlotRemoveItems` emit `OpResult::Port{Add,Remove}Items`
    /// slots. Combined into one test (mirroring
    /// `wire_factory_buffer_ops_round_trip_emit_op_results`) because the
    /// two ops naturally compose: add items, then remove them; both
    /// observe the post-add state in wire order within a single batch.
    #[test]
    fn wire_slot_item_ops_round_trip_emit_op_results() {
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::port::{SlotBankConfig, SlotConfig};
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::{OpResult, SlotBankSpec};
        use factory_core::world::{SlotBankIdRef, Universe};
        use factory_spatial::{DroneModeConfig, GlobalPosition};
        use factory_types::{ItemType, PowerNodeRef, SlotBankGeneration, SlotBankId, SlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let power_node =
            PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
        let _ = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let mut spatial = SpatialSim::new();
        let drone_net = spatial.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_X, SLOT_CAP, false)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: drone_net,
                    local_drones: DroneModeConfig::new(2),
                    global_drones: DroneModeConfig::default(),
                },
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = SlotBankId::new(0);
        let station_ref = SlotBankIdRef::existing(station_id, SlotBankGeneration::ZERO);

        // Add 25 items to slot 0 — predicted new count = 25.
        let add_ops = vec![SegmentOp::SlotAddItems {
            bank: station_ref,
            slot: SlotId(0),
            quantity: 25,
        }];
        let add_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &add_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match add_commit.op_results[0] {
            Some(OpResult::SlotAddItems(new_count)) => assert_eq!(new_count, 25),
            ref other => panic!("expected SlotAddItems(25), got {other:?}"),
        }

        // Remove 10 items — should return 10.
        let remove_ops = vec![SegmentOp::SlotRemoveItems {
            bank: station_ref,
            slot: SlotId(0),
            quantity: 10,
        }];
        let remove_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &remove_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match remove_commit.op_results[0] {
            Some(OpResult::SlotRemoveItems(removed)) => assert_eq!(removed, 10),
            ref other => panic!("expected SlotRemoveItems(10), got {other:?}"),
        }

        // Remove-too-many: clamp to current count.
        let drain_ops = vec![SegmentOp::SlotRemoveItems {
            bank: station_ref,
            slot: SlotId(0),
            quantity: 999,
        }];
        let drain_commit = {
            let mut batch = SegmentMutationBatch::new();
            apply_ops_to_batch(&mut batch, &drain_ops);
            universe.commit_segment_batch(seg_id, batch)
        }
        .unwrap()
        .unwrap();
        match drain_commit.op_results[0] {
            Some(OpResult::SlotRemoveItems(removed)) => assert_eq!(removed, 15),
            ref other => panic!("expected SlotRemoveItems(15), got {other:?}"),
        }
    }

    /// Stale `SlotBankIdRef::External` generation on
    /// `SlotAddItems` / `SlotRemoveItems` surfaces through
    /// `validate_op_at_index` (proves the variants are folded into
    /// the station-ref validation arm).
    #[test]
    fn wire_slot_item_ops_stale_ref_validates() {
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::port::{SlotBankConfig, SlotConfig};
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::SlotBankSpec;
        use factory_core::world::{SlotBankIdRef, Universe};
        use factory_spatial::{DroneModeConfig, GlobalPosition};
        use factory_types::{ItemType, PowerNodeRef, SlotBankGeneration, SlotBankId, SlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial::WorldCoords::default());
        let power_node =
            PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
        let _ = universe.network_for_node(power_node).unwrap();
        let pg = universe
            .world_mut(world)
            .unwrap()
            .add_passive_generator(10000);
        universe
            .world_mut(world)
            .unwrap()
            .attach_passive_generator(pg, power_node)
            .unwrap();
        let mut spatial = SpatialSim::new();
        let drone_net = spatial.add_drone_network();
        let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(SLOT_CAP));
        let segment = SegmentBuilder::new().build_for_world(&universe, world);
        let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_X, SLOT_CAP, false)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: drone_net,
                    local_drones: DroneModeConfig::new(2),
                    global_drones: DroneModeConfig::default(),
                },
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = SlotBankId::new(0);
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_slot_bank(station_id);
            // Remove and re-add the station to bump the generation.
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_slot_bank(SlotBankSpec {
                config: SlotBankConfig::new(vec![SlotConfig::supply(ITEM_X, SLOT_CAP, false)], cfg),
                seed: factory_spatial::TransportSeed {
                    coordinates: GlobalPosition::at_origin(0, 0),
                    network_id: drone_net,
                    local_drones: DroneModeConfig::new(2),
                    global_drones: DroneModeConfig::default(),
                },
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let stale = SlotBankIdRef::existing(station_id, SlotBankGeneration::ZERO);
        let cases: Vec<SegmentOp> = vec![
            SegmentOp::SlotAddItems {
                bank: stale,
                slot: SlotId(0),
                quantity: 1,
            },
            SegmentOp::SlotRemoveItems {
                bank: stale,
                slot: SlotId(0),
                quantity: 1,
            },
        ];
        for op in &cases {
            let failures =
                universe.collect_wire_validation_failures(seg_id, std::slice::from_ref(op));
            assert_eq!(
                failures.len(),
                1,
                "stale station gen on {op:?} must be caught",
            );
            match &failures[0] {
                WireValidationError::StaleRef { kind, .. } => {
                    assert_eq!(*kind, WireRefKind::SlotBank);
                }
                other => panic!("expected StaleRef, got {other:?}"),
            }
        }
    }
}
