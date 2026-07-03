//! Tests for station mutation API, query APIs, and incremental drone management.

use factory_core::logistics::SlotLimitConfig;
use factory_core::port::{SlotBankConfig, SlotConfig, SlotMode};
use factory_core::utils::TombstonedArrays;
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_core::world::mutation::{
    BeltEndpointRef, ConnectionTarget, MutationError, PendingEdgeSpec, SegmentMutationBatch,
    SlotBankSpec,
};
use factory_drone::mutation::{
    PowerSourceWireRef, SpatialSegmentOp, StationWireRef, apply_wire_spatial_segment_batch,
};
use factory_drone::{DroneCountChange, SpatialSim};
use factory_spatial::{DroneModeConfig, GlobalPosition};
use factory_types::{
    DroneNetworkId, FactoryId, ItemType, PowerNodeRef, SlotBankId, SlotBankRef, SlotId,
    SlotLimitConfigId, StorageId, StorageRef, TransportMode, WorldId,
};

const ITEM_A: ItemType = 1;
const ITEM_B: ItemType = 2;

/// Creates a universe with power and a drone network.
fn setup_world() -> (
    Universe,
    SpatialSim,
    WorldId,
    PowerNodeRef,
    SlotLimitConfigId,
) {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial::WorldCoords::default());
    let power_node = {
        let __w = world;
        factory_types::PowerNodeRef::new(__w, universe.world_mut(__w).unwrap().add_power_node())
    };
    let _network = universe.network_for_node(power_node).unwrap();
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(power_node.world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();
    spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());
    (universe, spatial, world, power_node, cfg)
}

/// Builds a minimal segment with one source factory.
fn build_source_segment(
    universe: &Universe,
    world: WorldId,
    power_node: PowerNodeRef,
    cfg: SlotLimitConfigId,
) -> factory_core::world::Segment {
    SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node, 100))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build_for_world(universe, world)
}

/// Helper to create a basic supply station spec.
fn supply_station_spec(item: ItemType) -> SlotBankSpec {
    SlotBankSpec {
        config: SlotBankConfig::new(
            vec![SlotConfig::supply(item, 100, true)],
            SlotLimitConfigId(0),
        ),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    }
}

/// Helper to create a demand station spec.
fn demand_station_spec(item: ItemType) -> SlotBankSpec {
    SlotBankSpec {
        config: SlotBankConfig::new(vec![SlotConfig::demand(item, 100)], SlotLimitConfigId(0)),
        seed: factory_spatial::TransportSeed {
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: DroneNetworkId(0),
            local_drones: DroneModeConfig::new(2),
            global_drones: DroneModeConfig::default(),
        },
    }
}

// =========================================================================
// Mutation: Add Station
// =========================================================================

#[test]
fn add_station_via_mutation() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // station_id_map should have one entry
    assert_eq!(
        result
            .added_slot_banks
            .iter()
            .filter(|s| s.is_some())
            .count(),
        1
    );

    // station count should be 1
    assert_eq!(universe.slot_bank_count(segment_id), Some(1));
}

#[test]
fn add_multiple_stations_in_one_batch() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        batch.add_slot_bank(demand_station_spec(ITEM_B));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert_eq!(
        result
            .added_slot_banks
            .iter()
            .filter(|s| s.is_some())
            .count(),
        2
    );
    assert_eq!(universe.slot_bank_count(segment_id), Some(2));
}

#[test]
fn add_station_with_belt_to_pending_slot() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_slot_bank(supply_station_spec(ITEM_A));

        // Connect factory output 0 → station slot 0 via belt
        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
            to: BeltEndpointRef::pending_port(station, SlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Both station and belt should be created
    assert_eq!(
        result
            .added_slot_banks
            .iter()
            .filter(|s| s.is_some())
            .count(),
        1
    );
    assert!(!result.added_belts.iter().all(|s| s.is_none()));
}

// =========================================================================
// Query: station_info
// =========================================================================

#[test]
fn station_info_returns_correct_data() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add station via mutation
    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![
                    SlotConfig::supply(ITEM_A, 50, true),
                    SlotConfig::demand(ITEM_B, 80),
                ],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(5, 10),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::new(3),
                global_drones: DroneModeConfig::default(),
            },
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef {
        segment: segment_id,
        local: local_id,
    };

    let info = spatial.station_info(&universe, station_ref).unwrap();

    // Config fields (#191: the station carries no energy fields — trip
    // energy lives on the linked segment power buffer)
    assert_eq!(info.config.slots.len(), 2);

    // Drone counts (3 local, 0 global, none in flight)
    assert_eq!(info.available_local_drones, 3);
    assert_eq!(info.in_flight_local_drones, 0);
    assert_eq!(info.available_global_drones, 0);
    assert_eq!(info.in_flight_global_drones, 0);

    // Slot info
    assert_eq!(info.slots.len(), 2);
    assert_eq!(info.slots[0].config.capacity, 50);
    assert_eq!(info.slots[0].item_count, 0);
    assert_eq!(info.slots[1].config.capacity, 80);
}

// =========================================================================
// Mutation: SetStationPowerSource — the #191 trip-energy link. A
// station holds no energy of its own; it links a co-segment power
// buffer, and an unlinked station advertises 0.
// =========================================================================

/// The `SetStationPowerSource` wire op end-to-end through
/// `apply_wire_spatial_segment_batch`: a fresh station starts UNLINKED
/// (advertises no trip energy); linking a co-segment buffer stores the
/// validated `(id, generation)` claim; a stale buffer-generation claim
/// is a per-op `StalePowerBufferRef` failure and a buffer from another
/// segment a per-op `PowerSourceNotCoSegment` failure — both leaving
/// the existing link untouched; `source: None` clears the link.
#[test]
fn set_station_power_source_link_clear_and_failures() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();
    let station = SlotBankId::new(0);
    let station_gen = universe
        .segment_arc(segment_id)
        .unwrap()
        .lock()
        .unwrap()
        .port_state()
        .slot_banks()
        .generation(station.idx())
        .unwrap()
        .raw();
    let read_link = |spatial: &SpatialSim| {
        spatial
            .with_segment_spatial(segment_id, |s| s.station_index().power_source(station))
            .unwrap()
    };

    // Fresh station: unlinked — advertises 0 trip energy.
    assert_eq!(read_link(&spatial), None, "fresh station starts unlinked");

    // A co-segment buffer to link (charge is irrelevant to the link op).
    let (buffer, generation) = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_power_buffer(1000, 0);
        let cr = spatial
            .commit_segment_batch_paired(&mut universe, segment_id, batch)
            .unwrap()
            .unwrap();
        cr.added_power_buffers[0].unwrap()
    };

    // Link: applies cleanly, stores the validated claim.
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationPowerSource {
            station: StationWireRef {
                id: station,
                generation: station_gen,
            },
            source: Some(PowerSourceWireRef {
                segment: segment_id,
                buffer,
                generation: generation.raw(),
            }),
        }],
    )
    .expect("segment present");
    assert!(
        outcome.operation_failures.is_empty(),
        "link must apply: {:?}",
        outcome.operation_failures
    );
    assert_eq!(
        read_link(&spatial),
        Some((buffer, generation)),
        "link stores the validated claim"
    );

    // Stale buffer-generation claim: per-op failure, link untouched.
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationPowerSource {
            station: StationWireRef {
                id: station,
                generation: station_gen,
            },
            source: Some(PowerSourceWireRef {
                segment: segment_id,
                buffer,
                generation: generation.raw().wrapping_add(1),
            }),
        }],
    )
    .expect("segment present");
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("StalePowerBufferRef"),
        "stale generation surfaces as StalePowerBufferRef, got {:?}",
        outcome.operation_failures[0].1.reason
    );
    assert_eq!(
        read_link(&spatial),
        Some((buffer, generation)),
        "failed op leaves the link untouched"
    );

    // Cross-segment buffer: per-op co-segment failure, link untouched.
    let other_segment = {
        let seg = SegmentBuilder::new()
            .storage(1000, cfg)
            .build_for_world(&universe, world);
        spatial.add_segment(&mut universe, world, seg).unwrap()
    };
    let (other_buffer, other_generation) = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_power_buffer(1000, 0);
        let cr = spatial
            .commit_segment_batch_paired(&mut universe, other_segment, batch)
            .unwrap()
            .unwrap();
        cr.added_power_buffers[0].unwrap()
    };
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationPowerSource {
            station: StationWireRef {
                id: station,
                generation: station_gen,
            },
            source: Some(PowerSourceWireRef {
                segment: other_segment,
                buffer: other_buffer,
                generation: other_generation.raw(),
            }),
        }],
    )
    .expect("segment present");
    assert_eq!(outcome.operation_failures.len(), 1);
    assert!(
        outcome.operation_failures[0]
            .1
            .reason
            .contains("PowerSourceNotCoSegment"),
        "cross-segment buffer surfaces as PowerSourceNotCoSegment, got {:?}",
        outcome.operation_failures[0].1.reason
    );
    assert_eq!(
        read_link(&spatial),
        Some((buffer, generation)),
        "failed co-segment op leaves the link untouched"
    );

    // Clear: `source: None` unlinks (back to advertising 0).
    let outcome = apply_wire_spatial_segment_batch(
        &universe,
        &mut spatial,
        segment_id,
        vec![SpatialSegmentOp::SetStationPowerSource {
            station: StationWireRef {
                id: station,
                generation: station_gen,
            },
            source: None,
        }],
    )
    .expect("segment present");
    assert!(
        outcome.operation_failures.is_empty(),
        "clear must apply: {:?}",
        outcome.operation_failures
    );
    assert_eq!(read_link(&spatial), None, "clear unlinks the station");
}

// =========================================================================
// Query: station_drone_counts
// =========================================================================

#[test]
fn station_drone_counts_matches_config() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    let (available, in_flight, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(available, 2);
    assert_eq!(in_flight, 0);
    assert_eq!(total, 2);
}

// =========================================================================
// Write: slot_add_items / slot_remove_items
// =========================================================================

#[test]
fn slot_add_and_remove_items() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    let slot = SlotId(0);

    // Add 10 items
    let new_count =
        super::super::common::slot_add_items_via_queue(&mut universe, station_ref, slot, 10)
            .unwrap();
    assert_eq!(new_count, 10);

    // Verify via station_info
    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert_eq!(info.slots[0].item_count, 10);

    // Remove 3
    let removed =
        super::super::common::slot_remove_items_via_queue(&mut universe, station_ref, slot, 3)
            .unwrap();
    assert_eq!(removed, 3);

    // Verify count is now 7
    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert_eq!(info.slots[0].item_count, 7);
}

#[test]
fn slot_add_items_saturates_at_u16_max() {
    // Regression for the unchecked-add path that diverged from the
    // overlay predictor's saturating semantics. Two adds whose sum
    // overflows u16 (debug panic / release wrap) must now saturate.
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    let slot = SlotId(0);

    let first =
        super::super::common::slot_add_items_via_queue(&mut universe, station_ref, slot, 60_000)
            .unwrap();
    assert_eq!(first, 60_000);

    let second =
        super::super::common::slot_add_items_via_queue(&mut universe, station_ref, slot, 60_000)
            .unwrap();
    assert_eq!(second, u16::MAX, "second add must saturate, not panic/wrap");

    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert_eq!(info.slots[0].item_count, u16::MAX);
}

#[test]
fn slot_remove_items_clamps_to_available() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    let slot = SlotId(0);

    // Add 5 items then try to remove 20
    super::super::common::slot_add_items_via_queue(&mut universe, station_ref, slot, 5).unwrap();
    let removed =
        super::super::common::slot_remove_items_via_queue(&mut universe, station_ref, slot, 20)
            .unwrap();
    assert_eq!(removed, 5);

    // Slot should be empty
    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert_eq!(info.slots[0].item_count, 0);
}

// =========================================================================
// Drone Management — these tests exercise the spatial-side apply API
// directly
// (`SpatialSim::apply_station_drone_count_change`, the same pub seam
// that `factory_drone::mutation::apply_wire_spatial_segment_batch`
// delegates into). Direct-seam tests cover the semantics
// (success/failure/composition/tombstone) without depending on the
// wire envelope.
// =========================================================================

#[test]
fn add_station_drones_increments_count() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    // Start with 2 local drones, add 3 more — total 5.
    spatial
        .apply_station_drone_count_change(
            &universe,
            segment_id,
            station_ref.local,
            TransportMode::Local,
            DroneCountChange::Add(3),
        )
        .expect("add_station_drone_count_change must succeed");

    let (available, _, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(available, 5);
    assert_eq!(total, 5);
}

#[test]
fn remove_station_drones_decrements_count() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    // Start with 2 local drones, remove 1 → total 1.
    spatial
        .apply_station_drone_count_change(
            &universe,
            segment_id,
            station_ref.local,
            TransportMode::Local,
            DroneCountChange::Remove(1),
        )
        .expect("remove must succeed");

    let (available, _, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(available, 1);
    assert_eq!(total, 1);
}

#[test]
fn remove_station_drones_returns_err_when_exceeding_available() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    // Try to remove 5 when only 2 available — must return DroneError
    // (the wire path wraps this in SpatialOperationFailureInfo; the
    // direct seam returns the typed DroneError).
    let err = spatial
        .apply_station_drone_count_change(
            &universe,
            segment_id,
            station_ref.local,
            TransportMode::Local,
            DroneCountChange::Remove(5),
        )
        .expect_err("over-remove must fail");
    assert!(matches!(
        err,
        factory_drone::DroneError::InsufficientAvailableDrones {
            available: 2,
            requested: 5,
        }
    ));
}

#[test]
fn drone_count_changes_compose_within_one_batch() {
    // Two sequential apply calls compose: add(3) then remove(1) on
    // a starting total of 2 → final total 4; the per-call apply
    // re-reads available+in_flight each time.
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    spatial
        .apply_station_drone_count_change(
            &universe,
            segment_id,
            station_ref.local,
            TransportMode::Local,
            DroneCountChange::Add(3),
        )
        .expect("add must succeed");
    spatial
        .apply_station_drone_count_change(
            &universe,
            segment_id,
            station_ref.local,
            TransportMode::Local,
            DroneCountChange::Remove(1),
        )
        .expect("remove must succeed");

    let (available, _, total) = spatial
        .station_drone_counts(&universe, station_ref, TransportMode::Local)
        .unwrap();
    assert_eq!(total, 4, "2 + 3 - 1");
    assert_eq!(available, 4);
}

#[test]
fn drone_count_change_on_failed_pending_station_cascades() {
    // A drone-count change targeting a tombstoned station must
    // silent-skip (the internal `is_valid` guard in
    // `apply_station_drone_count_change` — the same `is_valid`-gated
    // silent-skip convention core's mutation pipeline uses).
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank(SlotBankId::new(0));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Drone-count change on a tombstoned station: returns
    // `DroneError::StationNotFound` via the apply seam's internal
    // `is_valid` guard. A typed error (not a silent `Ok(())`) lets the
    // wire pipeline record the failure and keeps the client overlay from
    // diverging — the caller surfaces a per-op failure.
    use factory_drone::DroneError;
    let result = spatial.apply_station_drone_count_change(
        &universe,
        segment_id,
        SlotBankId::new(0),
        TransportMode::Local,
        DroneCountChange::Add(5),
    );
    assert_eq!(
        result,
        Err(DroneError::StationNotFound),
        "post-D1: tombstoned station returns typed StationNotFound, got {result:?}"
    );
}

// =========================================================================
// Invalid references
// =========================================================================

#[test]
fn station_info_returns_none_for_invalid_station() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(99),
    };
    assert!(spatial.station_info(&universe, station_ref).is_none());
}

/// `station_info` must return `None` for a tombstoned-but-in-bounds id.
/// Without the `is_alive` guard, `arrays.config(id)` falls through to a
/// `Vec::get` that returns `Some(&SlotBankConfig::default())` for the
/// tombstoned slot, producing a "ghost" `StationInfo` populated with
/// default zeros. The render-cache prune path keys off `is_none()`, so a
/// regression here silently re-syncs removed stations as default entries.
#[test]
fn station_info_returns_none_for_tombstoned_station() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let commit = {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();
    let station_local = commit
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef {
        segment: segment_id,
        local: station_local,
    };
    assert!(
        spatial.station_info(&universe, station_ref).is_some(),
        "live station must report info"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank_only(station_local);
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert!(
        spatial.station_info(&universe, station_ref).is_none(),
        "tombstoned station must not return ghost StationInfo"
    );
}

#[test]
fn slot_config_ops_return_none_for_invalid_slot() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    // Slot 5 doesn't exist (station has only slot 0)
    assert!(
        super::super::common::slot_add_items_via_queue(&mut universe, station_ref, SlotId(5), 1,)
            .is_none()
    );
    assert!(
        super::super::common::slot_remove_items_via_queue(
            &mut universe,
            station_ref,
            SlotId(5),
            1,
        )
        .is_none()
    );
}

// =========================================================================
// Belt ↔ Station Slot Item Transfer
// =========================================================================

#[test]
fn belt_to_slot_transfers_items() {
    let (mut universe, mut spatial, world, power_node, _cfg) = setup_world();

    // Build segment with just a factory (no storage connection sharing the output).
    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(ITEM_A, 1, 60).with_power_consumer(power_node, 100))
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add a demand station slot connected to the factory output via belt.
    // Factory 0 produces ITEM_A → belt → station slot (demand mode receives items).
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::demand(ITEM_A, 100)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::Connected(ConnectionTarget::factory(FactoryId::new(0), 0)),
            to: BeltEndpointRef::pending_port(station, SlotId(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef {
        segment: segment_id,
        local: local_id,
    };

    // Run enough ticks for factory to produce and belt to deliver items.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert!(
        info.slots[0].item_count > 0,
        "Items should have been transferred from belt into station slot"
    );
}

#[test]
fn slot_to_belt_to_storage_transfers_items() {
    let (mut universe, mut spatial, world, _power_node, cfg) = setup_world();

    // Build a segment with just a storage (no factories producing items).
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add a supply station slot connected to the storage via belt.
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM_A, 100, true)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_port(station, SlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef {
        segment: segment_id,
        local: local_id,
    };

    // Pre-fill station slot with items.
    super::super::common::slot_add_items_via_queue(&mut universe, station_ref, SlotId(0), 50);

    // Run enough ticks for the belt to carry items to storage.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));
    let storage_items = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        storage_items > 0,
        "Items should have flowed from station slot through belt into storage"
    );

    // Station slot should have fewer items than we started with.
    let info = spatial.station_info(&universe, station_ref).unwrap();
    assert!(
        info.slots[0].item_count < 50,
        "Station slot should have been drained by belt transfer"
    );
}

#[test]
fn manual_add_items_wakes_downstream_belt() {
    let (mut universe, mut spatial, world, _power_node, cfg) = setup_world();

    // Build segment with storage only.
    let segment = SegmentBuilder::new()
        .storage(1000, cfg)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add supply station slot → belt → storage.
    let result = {
        let mut batch = SegmentMutationBatch::new();
        let station = batch.add_slot_bank(SlotBankSpec {
            config: SlotBankConfig::new(
                vec![SlotConfig::supply(ITEM_A, 100, true)],
                SlotLimitConfigId(0),
            ),
            seed: factory_spatial::TransportSeed {
                coordinates: GlobalPosition::at_origin(0, 0),
                network_id: DroneNetworkId(0),
                local_drones: DroneModeConfig::default(),
                global_drones: DroneModeConfig::default(),
            },
        });

        batch.add_edge(PendingEdgeSpec {
            from: BeltEndpointRef::pending_port(station, SlotId(0)),
            to: BeltEndpointRef::storage(StorageId::new(0)),
            belt_length: 1280,
            belt_speed: 128,
        });
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let local_id = result
        .added_slot_banks
        .iter()
        .filter_map(|s| s.as_ref().map(|(id, _)| *id))
        .next()
        .unwrap();
    let station_ref = SlotBankRef {
        segment: segment_id,
        local: local_id,
    };

    // Run a few ticks to stabilize — belt should go to sleep (no items).
    for _ in 0..20 {
        spatial.tick(&mut universe);
    }

    let storage_ref = StorageRef::new(segment_id, StorageId::new(0));
    let items_before = universe.storage_item_count(storage_ref).unwrap();
    assert_eq!(items_before, 0, "No items should be in storage yet");

    // Manually add items — this should wake the downstream belt.
    super::super::common::slot_add_items_via_queue(&mut universe, station_ref, SlotId(0), 30);

    // Run enough ticks for belt to carry items to storage.
    for _ in 0..200 {
        spatial.tick(&mut universe);
    }

    let items_after = universe.storage_item_count(storage_ref).unwrap();
    assert!(
        items_after > 0,
        "Downstream belt should have been woken and delivered items to storage"
    );
}

// =========================================================================
// Slot reconfiguration
// =========================================================================

#[test]
fn set_slot_item_type_updates_config() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    assert_eq!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .item_type,
        Some(ITEM_A)
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_item_type(SlotBankId::new(0), SlotId(0), Some(ITEM_B));
        // Swap item_type from A to B. Retypes are scheduled-only.
        spatial.commit_segment_batch_paired_scheduled(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert_eq!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .item_type,
        Some(ITEM_B),
        "set_slot_item_type must update the slot's stored item_type"
    );

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_item_type(SlotBankId::new(0), SlotId(0), None);
        // Clear item_type entirely. Retypes are scheduled-only.
        spatial.commit_segment_batch_paired_scheduled(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert_eq!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .item_type,
        None
    );
}

#[test]
fn set_slot_mode_updates_config() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    // Initial mode is Supply { push_enabled: true }.
    assert!(matches!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .mode,
        SlotMode::Supply { push_enabled: true }
    ));

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_mode(SlotBankId::new(0), SlotId(0), SlotMode::Demand);
        // Flip to Demand. Retypes are scheduled-only.
        spatial.commit_segment_batch_paired_scheduled(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();
    assert!(matches!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .mode,
        SlotMode::Demand
    ));

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_mode(SlotBankId::new(0), SlotId(0), SlotMode::Disabled);
        // Disable the slot. Retypes are scheduled-only.
        spatial.commit_segment_batch_paired_scheduled(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();
    assert!(matches!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .mode,
        SlotMode::Disabled
    ));
}

/// The op-gate fires through the spatial paired commit too: a
/// `Direct` retype routed via `commit_segment_batch_paired` is rejected
/// (the gate lives in core's universal `commit_inner`, which the paired path
/// funnels through), and does not mutate the slot. The scheduled paired
/// entry accepts it — covered by `set_slot_item_type_updates_config`
/// and the supplier-cache invalidation tests.
#[test]
fn set_slot_retype_rejected_under_direct_paired_commit() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };

    // Direct paired retype: rejected by the op-gate (retypes must be scheduled).
    let failures = {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_item_type(SlotBankId::new(0), SlotId(0), Some(ITEM_B));
        spatial
            .commit_segment_batch_paired(&mut universe, segment_id, batch)
            .expect("segment present")
            .expect_err("direct paired retype must be rejected by the op-gate")
    }
    .failures;
    assert!(
        matches!(
            failures[0].1.error,
            MutationError::ReconfigRequiresScheduling { .. }
        ),
        "expected ReconfigRequiresScheduling, got {:?}",
        failures[0].1.error
    );

    // The slot's item_type is unchanged — the rejected retype did not apply.
    assert_eq!(
        spatial.station_info(&universe, station_ref).unwrap().slots[0]
            .config
            .item_type,
        Some(ITEM_A),
        "a rejected retype must not mutate the slot config",
    );
}

#[test]
fn set_slot_bank_limit_config_id_updates_station_config() {
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    // Register a second config to swap to.
    let new_cfg = universe.add_slot_limit_config(SlotLimitConfig::new(50));

    let station_ref = SlotBankRef {
        segment: segment_id,
        local: SlotBankId::new(0),
    };
    let initial_id = spatial
        .station_info(&universe, station_ref)
        .unwrap()
        .config
        .slot_limit_config_id;
    assert_ne!(initial_id, new_cfg);

    {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_bank_limit_config_id(SlotBankId::new(0), new_cfg);
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap()
    .unwrap();

    assert_eq!(
        spatial
            .station_info(&universe, station_ref)
            .unwrap()
            .config
            .slot_limit_config_id,
        new_cfg,
        "set_slot_bank_limit_config_id must update the SlotBankConfig field"
    );
}

#[test]
fn set_slot_item_type_unknown_station_silent_skip() {
    // When a station is removed earlier in the same batch, the reconfig
    // op silently skips (matching the recipe-op cascade pattern).
    let (mut universe, mut spatial, world, power_node, cfg) = setup_world();
    let segment = build_source_segment(&universe, world, power_node, cfg);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_slot_bank(supply_station_spec(ITEM_A));
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_slot_bank(SlotBankId::new(0));
        // Remove the station and immediately try to reconfigure it in a later
        // batch — the reconfig must not return an error (the station is gone
        // and silent-skip matches the existing recipe-op semantics).
        spatial.commit_segment_batch_paired(&mut universe, segment_id, batch)
    }
    .unwrap()
    .unwrap();

    let result = {
        let mut batch = SegmentMutationBatch::new();
        batch.set_slot_item_type(SlotBankId::new(0), SlotId(0), Some(ITEM_B));
        // Intentionally the DIRECT path: the op-gate sits *after* the
        // station `is_valid` check, so a retype on a tombstoned station
        // silent-skips before the gate can fire — no rejection, `is_ok()`.
        // This guards that gate placement (a gate moved before `is_valid`
        // would wrongly reject this and fail the test).
        universe.commit_segment_batch(segment_id, batch)
    }
    .unwrap();
    assert!(
        result.is_ok(),
        "reconfig on tombstoned station must silent-skip, got {:?}",
        result
    );
}
