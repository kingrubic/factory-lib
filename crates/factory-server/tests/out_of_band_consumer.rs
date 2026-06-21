//! #186 phase 3 — TEST-ONLY "out-of-band substrate consumer" mock.
//!
//! Proves the pattern a combat-turret-shaped subsystem would use: an
//! out-of-band consumer that runs *beside* the core loop (NOT inside
//! `CompositionDriver` / as a `factory_spatial::composition::Addon`),
//! reads a snapshot of factory state each tick, decides, and feeds
//! consumption back through the public mutation API as an `Immediate`-lane
//! server-origin `SegmentMutationBatch`.
//!
//! The "turret" is modelled as two pieces of ordinary substrate state:
//!   * a STORAGE container = the ammo magazine, and
//!   * a STATION energy buffer = the battery.
//!
//! Each shot debits one ammo item (`SegmentOp::StoragePull`) and
//! `SHOT_ENERGY` joules of unreserved energy (`SegmentOp::WithdrawEnergy`).
//! Both ops are `LatencyClass::Immediate`, so the batch rides the #186
//! `IMMEDIATE_APPLY_LATENCY` lane rather than the reconfiguration floor.
//!
//! NOT shipped code — there is no `ConstructionSubsystem` / production
//! out-of-band consumer in the library. This is a test that exercises the
//! seam from the outside, exactly as an upper-layer game rule would.

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::{
    SegmentMutationBatch, StationIdRef, StationSpec, StorageIdRef,
};
use factory_core::world::{SegmentOp, Universe};
use factory_server::{DedicatedServer, IMMEDIATE_APPLY_LATENCY, ServerOutput};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{
    CompactEnergy, DroneNetworkId, ItemType, SegmentId, SlotLimitConfigId, StationGeneration,
    StationId, StationRef, StorageGeneration, StorageId, StorageRef, Ticks, WorldId,
};

/// The ammo item type the magazine holds.
const AMMO_ITEM: ItemType = 7;
/// Energy drawn from the battery per shot.
const SHOT_ENERGY: CompactEnergy = 50;

/// An out-of-band combat consumer. Owns no factory-lib state — it only
/// reads a snapshot of the universe and decides whether to fire. The
/// caller wires its decision back through `schedule_server_mutation`.
struct MockTurret {
    /// Energy this turret debits per shot.
    shot_energy: CompactEnergy,
    /// The ammo magazine + battery this turret drives.
    storage: StorageRef,
    station: StationRef,
}

impl MockTurret {
    /// Reads ammo + energy from a *snapshot* of the universe and returns
    /// the 2-op `Immediate` batch to fire one shot, or `None` if the
    /// turret can't fire (out of ammo or out of charge). Pure read — no
    /// mutation happens here; the caller submits the returned ops.
    fn fire_batch(&self, universe: &Universe) -> Option<Vec<SegmentOp>> {
        let ammo = universe.storage_item_count(self.storage).unwrap_or(0);
        let energy = universe.station_energy_level(self.station).unwrap_or(0);
        if ammo >= 1 && energy >= self.shot_energy {
            Some(vec![
                // Pull exactly one ammo item: one stack of size one.
                SegmentOp::StoragePull {
                    storage: StorageIdRef::existing(self.storage.local, StorageGeneration::ZERO),
                    max_stacks: 1,
                    stack_size: 1,
                },
                // Debit one shot's worth of unreserved energy.
                SegmentOp::WithdrawEnergy {
                    station: StationIdRef::existing(self.station.local, StationGeneration::ZERO),
                    qty: self.shot_energy,
                },
            ])
        } else {
            None
        }
    }
}

/// A built turret world: the paired server + the refs the turret reads.
struct TurretWorld {
    server: DedicatedServer,
    world: WorldId,
    segment: SegmentId,
    storage: StorageRef,
    station: StationRef,
}

/// Builds a single-segment world holding a storage (the ammo magazine,
/// `StorageId(0)`) pre-seeded with `ammo` items and a station (the
/// battery, `StationId(0)`) whose energy buffer is charged to
/// `energy`. The universe is constructed via `make_universe` so the
/// caller picks sequential vs. parallel execution.
fn build_turret_world(
    make_universe: impl FnOnce() -> Universe,
    ammo: u16,
    energy: CompactEnergy,
) -> TurretWorld {
    let mut universe = make_universe();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg: SlotLimitConfigId = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    // Power: a passive generator on a power node so the segment/station
    // are well-formed. The battery is charged *directly* below (the
    // station has no `power_network_id`), so the generator only matters
    // for a valid topology, not for charging.
    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(10_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();

    // The turret needs a drone network to exist (network 0) so the
    // station's `network_id: DroneNetworkId(0)` resolves; the turret
    // never actually flies a drone.
    spatial.add_drone_network();

    // Segment: a storage seeded with `ammo` of AMMO_ITEM. `storage_with_items`
    // lands the storage at `StorageId(0)`.
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, AMMO_ITEM, ammo)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Add the battery station (lands at `StationId(0)`) with a large
    // energy buffer so the charge below isn't capacity-clamped.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(StationSpec {
            config: StationConfig::new(
                // A single supply slot just to make the station well-formed;
                // the turret only reads/writes the energy buffer.
                vec![StationSlotConfig::supply(AMMO_ITEM, 100, true)],
                SlotLimitConfigId(0),
            )
            .with_energy_buffer_capacity(1_000_000),
            coordinates: GlobalPosition::at_origin(0, 0),
            network_id: DroneNetworkId(0),
            power_network_id: None,
            local_drones: DroneModeConfig::new(0),
            global_drones: DroneModeConfig::default(),
        });
        spatial
            .commit_segment_batch_paired(&mut universe, segment_id, batch)
            .unwrap()
            .unwrap();
    }

    let storage = StorageRef::new(segment_id, StorageId::new(0));
    let station = StationRef::new(segment_id, StationId::new(0));

    // Charge the battery directly (the `power_network_id: None` station
    // never charges itself). Lock the segment, resolve the
    // `PowerConsumerId` from the station id, add energy.
    {
        let seg_arc = universe.segment(station.segment).unwrap();
        let mut seg = seg_arc.lock().unwrap();
        let consumer_id = seg
            .port_state()
            .station_arrays()
            .power_consumer_id(station.local);
        seg.power_buffers_mut().add_energy(consumer_id, energy);
    }
    assert_eq!(
        universe.station_energy_level(station).unwrap(),
        energy,
        "battery should be charged to the seeded amount before wrapping",
    );
    assert_eq!(
        universe.storage_item_count(storage).unwrap(),
        u32::from(ammo),
        "magazine should hold the seeded ammo before wrapping",
    );

    // Wrap into a paired DedicatedServer. The default min-apply-latency
    // floor (= drone_pipeline_delay + 2 = 3) is the Scheduled floor; the
    // Immediate lane is IMMEDIATE_APPLY_LATENCY (= 1), strictly below it.
    let server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        factory_server::DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );

    TurretWorld {
        server,
        world,
        segment: segment_id,
        storage,
        station,
    }
}

/// Runs the out-of-band turret loop for `ticks` ticks against `server`.
/// Each tick: read a snapshot, decide, submit the `Immediate` batch (if
/// any) via `schedule_server_mutation(.., delay=0)`, then `force_tick()`
/// (which drains the now-due batch and advances the sim). Returns the
/// number of shots actually submitted.
fn run_turret_loop(
    server: &mut DedicatedServer,
    world: WorldId,
    segment: SegmentId,
    turret: &MockTurret,
    ticks: usize,
) -> u32 {
    let mut shots = 0u32;
    for _ in 0..ticks {
        if let Some(ops) = turret.fire_batch(server.universe()) {
            server
                .schedule_server_mutation(world, segment, ops, 0)
                .unwrap();
            shots += 1;
        }
        server.force_tick();
    }
    shots
}

/// Test 1 — the loop. AMMO is the limiter: seed 20 ammo and enough energy
/// for far more than 20 shots, so the turret stops because it runs out of
/// ammo (NOT energy). Assert the deltas line up exactly and that firing
/// both happened (non-vacuity) and stopped at the magazine limit.
#[test]
fn out_of_band_turret_consumes_deterministically() {
    const AMMO: u16 = 20;
    // Enough energy for 50 shots — well past the 20-ammo limit, so ammo
    // is unambiguously the binding constraint.
    const ENERGY: CompactEnergy = SHOT_ENERGY * 50;

    let mut tw = build_turret_world(Universe::new_sequential, AMMO, ENERGY);
    let turret = MockTurret {
        shot_energy: SHOT_ENERGY,
        storage: tw.storage,
        station: tw.station,
    };

    let ammo_before = tw.server.universe().storage_item_count(tw.storage).unwrap();
    let energy_before = tw
        .server
        .universe()
        .station_energy_level(tw.station)
        .unwrap();
    assert_eq!(ammo_before, u32::from(AMMO));
    assert_eq!(energy_before, ENERGY);

    // Run more ticks than there is ammo, so the turret provably stops on
    // its own when the magazine empties.
    let shots = run_turret_loop(
        &mut tw.server,
        tw.world,
        tw.segment,
        &turret,
        AMMO as usize + 15,
    );

    let ammo_after = tw.server.universe().storage_item_count(tw.storage).unwrap();
    let energy_after = tw
        .server
        .universe()
        .station_energy_level(tw.station)
        .unwrap();

    // Non-vacuity: the turret actually fired.
    assert!(shots > 0, "turret must have fired at least one shot");
    // The limiter is ammo: every one of the 20 ammo is the cap on shots.
    assert_eq!(
        shots, AMMO as u32,
        "ammo is the limiter — exactly {AMMO} shots fired before the magazine emptied",
    );
    // Ammo dropped by exactly the number of shots.
    assert_eq!(
        ammo_after,
        ammo_before - shots,
        "magazine drops by exactly one ammo per shot",
    );
    assert_eq!(ammo_after, 0, "magazine fully emptied");
    // Energy dropped by exactly shots * shot_energy.
    assert_eq!(
        energy_after,
        energy_before - shots * SHOT_ENERGY,
        "battery drops by exactly SHOT_ENERGY per shot",
    );
    // The turret STOPPED at its limiter: leftover energy proves it wasn't
    // energy that stopped it, and ammo == 0 proves it can't fire again.
    assert!(
        energy_after >= SHOT_ENERGY,
        "energy was NOT the limiter — charge remains for more shots",
    );
    assert!(
        turret.fire_batch(tw.server.universe()).is_none(),
        "turret refuses to fire with an empty magazine",
    );
}

/// Test 2 — the two latency lanes end-to-end. Submit an `Immediate` batch
/// (the StoragePull + WithdrawEnergy combo) and assert it schedules at
/// `current + IMMEDIATE_APPLY_LATENCY`. Then submit a `Scheduled` batch
/// (a structural `SetStorageSlotLimitConfigId`) and assert it schedules at
/// `current + effective_floor`. The two floors must differ — that's the
/// whole point of the split.
#[test]
fn immediate_batch_applies_at_lockstep_floor_scheduled_at_drone_floor() {
    const AMMO: u16 = 5;
    const ENERGY: CompactEnergy = SHOT_ENERGY * 5;

    let mut tw = build_turret_world(Universe::new_sequential, AMMO, ENERGY);
    let effective_floor = tw.server.sidecar().effective_floor();

    // The two lanes must be a real split, not coincidentally equal.
    assert!(
        IMMEDIATE_APPLY_LATENCY < effective_floor,
        "the Immediate lane ({IMMEDIATE_APPLY_LATENCY}) must be strictly below the \
         Scheduled floor ({effective_floor}) for this test to prove a real split",
    );

    // --- Immediate lane ---
    let current = tw.server.current_tick();
    let immediate_ops = vec![
        SegmentOp::StoragePull {
            storage: StorageIdRef::existing(tw.storage.local, StorageGeneration::ZERO),
            max_stacks: 1,
            stack_size: 1,
        },
        SegmentOp::WithdrawEnergy {
            station: StationIdRef::existing(tw.station.local, StationGeneration::ZERO),
            qty: SHOT_ENERGY,
        },
    ];
    let (_handle, outputs) = tw
        .server
        .schedule_server_mutation(tw.world, tw.segment, immediate_ops, 0)
        .unwrap();
    let immediate_apply_at = scheduled_apply_at(&outputs);
    assert_eq!(
        immediate_apply_at,
        current + IMMEDIATE_APPLY_LATENCY,
        "all-Immediate batch applies at the lockstep floor (current + {IMMEDIATE_APPLY_LATENCY})",
    );

    // --- Scheduled lane ---
    // `SetStorageSlotLimitConfigId` is `LatencyClass::Scheduled`, so the
    // batch keeps the reconfiguration floor. `current` is unchanged: no
    // `force_tick` happened between the two schedules.
    let current2 = tw.server.current_tick();
    assert_eq!(
        current, current2,
        "no tick advanced between the two schedules"
    );
    let scheduled_ops = vec![SegmentOp::SetStorageSlotLimitConfigId {
        storage: StorageIdRef::existing(tw.storage.local, StorageGeneration::ZERO),
        config_id: SlotLimitConfigId(0),
    }];
    let (_handle2, outputs2) = tw
        .server
        .schedule_server_mutation(tw.world, tw.segment, scheduled_ops, 0)
        .unwrap();
    let scheduled_apply_at = scheduled_apply_at(&outputs2);
    assert_eq!(
        scheduled_apply_at,
        current2 + effective_floor,
        "Scheduled batch applies at the reconfiguration floor (current + effective_floor)",
    );

    // The two apply ticks genuinely differ — the split is real.
    assert!(
        immediate_apply_at < scheduled_apply_at,
        "Immediate batch ({immediate_apply_at}) applies strictly before the \
         Scheduled batch ({scheduled_apply_at})",
    );
}

/// Pulls `apply_at_tick` out of the single
/// `BroadcastSegmentMutationScheduled` in a `schedule_server_mutation`
/// output stream.
fn scheduled_apply_at(outputs: &[ServerOutput]) -> Ticks {
    let mut found = None;
    for o in outputs {
        if let ServerOutput::BroadcastSegmentMutationScheduled { scheduled, .. } = o {
            assert!(
                found.is_none(),
                "expected exactly one BroadcastSegmentMutationScheduled",
            );
            found = Some(scheduled.apply_at_tick);
        }
    }
    found.expect("schedule_server_mutation must emit a BroadcastSegmentMutationScheduled")
}

/// Test 3 — determinism across execution backends. Run the IDENTICAL
/// turret loop (same seed / setup / ops) on a sequential universe and on a
/// 4-thread parallel one. The combined determinism hashes — core
/// `state_hash` AND `spatial().state_hash(universe)` — must be
/// byte-identical. Non-vacuity: the turret fired in both.
#[test]
fn out_of_band_consumer_deterministic_sequential_vs_parallel() {
    const AMMO: u16 = 16;
    // Make ENERGY the limiter on purpose here (so both ammo and energy
    // paths are exercised across the two #186 tests): enough for 10 shots,
    // fewer than the 16 ammo.
    const SHOTS_BUDGET: u32 = 10;
    const ENERGY: CompactEnergy = SHOT_ENERGY * SHOTS_BUDGET;
    const TICKS: usize = 30;

    let run = |make_universe: fn() -> Universe| -> (u64, u64, u32) {
        let mut tw = build_turret_world(make_universe, AMMO, ENERGY);
        let turret = MockTurret {
            shot_energy: SHOT_ENERGY,
            storage: tw.storage,
            station: tw.station,
        };
        let shots = run_turret_loop(&mut tw.server, tw.world, tw.segment, &turret, TICKS);
        // No `Universe::state_hash` exists; the core-only determinism hash
        // is the per-world `World::state_hash` (reached via
        // `Universe::world_state_hash`). `spatial().state_hash(universe)`
        // is the COMBINED core+spatial hash (it folds the full
        // `core.snapshot()`), so the two together cover both halves.
        let core_hash = tw.server.universe().world_state_hash(tw.world).unwrap();
        let spatial_hash = tw.server.spatial().state_hash(tw.server.universe());
        (core_hash, spatial_hash, shots)
    };

    let (seq_core, seq_spatial, seq_shots) = run(Universe::new_sequential);
    let (par_core, par_spatial, par_shots) = run(|| Universe::new_with_threads(4));

    // Non-vacuity: the turret fired in both runs.
    assert!(seq_shots > 0, "sequential turret must have fired");
    assert!(par_shots > 0, "parallel turret must have fired");
    assert_eq!(
        seq_shots, par_shots,
        "both backends fire the same number of shots",
    );
    // Energy is the limiter here — confirm the budget was the cap.
    assert_eq!(
        seq_shots, SHOTS_BUDGET,
        "energy is the limiter — exactly {SHOTS_BUDGET} shots before the battery ran dry",
    );

    // The whole point: byte-identical determinism hashes across backends.
    assert_eq!(
        seq_core, par_core,
        "core state_hash must match between sequential and parallel runs",
    );
    assert_eq!(
        seq_spatial, par_spatial,
        "spatial state_hash must match between sequential and parallel runs",
    );

    // (c) covered by #119 station-slot ABA tests
}
