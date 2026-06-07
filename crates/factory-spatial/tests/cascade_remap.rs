//! Station-slot wire-op round-trip + stale-ref tests that require a
//! drone network (the spatial-only slice of the ex-`wire_ops.rs::
//! cascade_remap_tests`).
//!
//! factory-spatial Step 5c-ii (Pass 3, section 3.2 -- DEVIATION, see
//! report): the task listed the WHOLE `wire_ops.rs::
//! cascade_remap_tests` for relocation, but ~40 of its cases
//! fabricate pending IDs via the deliberately-sealed `pub(crate)`
//! `PendingBeltId::from_position(..)` / `.position()` macro API
//! (`mutation.rs:123/131` -- its doc explicitly forbids external
//! construction). Relocating those would force a `pub` promotion
//! that widens a genuinely-sealed invariant (a STOP-report
//! condition). Those ~40 cases are PURE-CORE (no `SpatialSim`, no
//! tick -- `universe.add_segment` + wire-op remap), so they STAY
//! in-`src` `wire_ops.rs` verbatim `9dde7f1` (section 3.1-style; no
//! dev-dep cycle since zero `factory_spatial::`). ONLY the two
//! genuinely-spatial cases below (which call
//! `universe.add_drone_network()` -> `SpatialSim`, and do NOT touch
//! `from_position`) relocate here. Bodies/assertions are byte-exact
//! `9dde7f1`; the ONLY changes are: the crate `use` paths (`crate::`
//! -> `factory_core::`; the ex-`use super::*;` wire_ops prelude
//! spelled out via the public `factory_core::world` re-exports), and
//! `universe.add_drone_network()` -> `spatial.add_drone_network()`
//! (a paired `SpatialSim::new()` built in each test; every other
//! `universe.*` call STAYS core, byte-faithful to `9dde7f1`).

mod cascade_remap_drone_tests {
    use factory_core::world::mutation::SegmentMutationBatch;
    use factory_core::world::{SegmentOp, WireRefKind, WireValidationError, apply_ops_to_batch};
    use factory_spatial::SpatialSim;

    /// PR6 — wire round-trip for `StationSlotAddItems` +
    /// `StationSlotRemoveItems` emit `OpResult::StationSlot{Add,Remove}Items`
    /// slots. Combined into one test (mirroring PR5's
    /// `wire_factory_buffer_ops_round_trip_emit_op_results`) because the
    /// two ops naturally compose: add items, then remove them; both
    /// observe the post-add state in wire order within a single batch.
    #[test]
    fn wire_station_slot_item_ops_round_trip_emit_op_results() {
        use factory_core::drone::{StationConfig, StationSlotConfig};
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::{OpResult, StationSpec};
        use factory_core::world::{StationIdRef, Universe};
        use factory_spatial_types::{DroneModeConfig, GlobalPosition};
        use factory_types::{ItemType, PowerNodeRef, StationGeneration, StationId, StationSlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
        let power_net = universe.network_for_node(power_node).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = StationId::new(0);
        let station_ref = StationIdRef::existing(station_id, StationGeneration::ZERO);

        // Add 25 items to slot 0 — predicted new count = 25.
        let add_ops = vec![SegmentOp::StationSlotAddItems {
            station: station_ref,
            slot: StationSlotId(0),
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
            Some(OpResult::StationSlotAddItems(new_count)) => assert_eq!(new_count, 25),
            ref other => panic!("expected StationSlotAddItems(25), got {other:?}"),
        }

        // Remove 10 items — should return 10.
        let remove_ops = vec![SegmentOp::StationSlotRemoveItems {
            station: station_ref,
            slot: StationSlotId(0),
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
            Some(OpResult::StationSlotRemoveItems(removed)) => assert_eq!(removed, 10),
            ref other => panic!("expected StationSlotRemoveItems(10), got {other:?}"),
        }

        // Remove-too-many: clamp to current count.
        let drain_ops = vec![SegmentOp::StationSlotRemoveItems {
            station: station_ref,
            slot: StationSlotId(0),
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
            Some(OpResult::StationSlotRemoveItems(removed)) => assert_eq!(removed, 15),
            ref other => panic!("expected StationSlotRemoveItems(15), got {other:?}"),
        }
    }

    /// PR6 — stale `StationIdRef::External` generation on
    /// `StationSlotAddItems` / `StationSlotRemoveItems` surfaces through
    /// `validate_op_at_index` (proves the new variants are folded into
    /// the station-ref validation arm).
    #[test]
    fn wire_station_slot_item_ops_stale_ref_validates() {
        use factory_core::drone::{StationConfig, StationSlotConfig};
        use factory_core::logistics::SlotLimitConfig;
        use factory_core::utils::builders::SegmentBuilder;
        use factory_core::world::mutation::StationSpec;
        use factory_core::world::{StationIdRef, Universe};
        use factory_spatial_types::{DroneModeConfig, GlobalPosition};
        use factory_types::{ItemType, PowerNodeRef, StationGeneration, StationId, StationSlotId};
        const ITEM_X: ItemType = 7;
        const SLOT_CAP: u16 = 100;
        let mut universe = Universe::new();
        let world = universe.add_world(factory_spatial_types::WorldCoords::default());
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
        let power_net = universe.network_for_node(power_node).unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let station_id = StationId::new(0);
        {
            let mut batch = SegmentMutationBatch::new();
            batch.remove_station(station_id);
            // Remove and re-add the station to bump the generation.
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        {
            let mut batch = SegmentMutationBatch::new();
            batch.add_station(StationSpec {
                config: StationConfig::new(
                    vec![StationSlotConfig::supply(ITEM_X, SLOT_CAP, false)],
                    cfg,
                )
                .with_energy_buffer_capacity(1000),
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: drone_net,
                power_network_id: Some(power_net.local),
                local_drones: DroneModeConfig::new(2),
                global_drones: DroneModeConfig::default(),
            });
            spatial.commit_segment_batch_paired(&mut universe, seg_id, batch)
        }
        .unwrap()
        .unwrap();
        let stale = StationIdRef::existing(station_id, StationGeneration::ZERO);
        let cases: Vec<SegmentOp> = vec![
            SegmentOp::StationSlotAddItems {
                station: stale,
                slot: StationSlotId(0),
                quantity: 1,
            },
            SegmentOp::StationSlotRemoveItems {
                station: stale,
                slot: StationSlotId(0),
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
                    assert_eq!(*kind, WireRefKind::Station);
                }
                other => panic!("expected StaleRef, got {other:?}"),
            }
        }
    }
}
