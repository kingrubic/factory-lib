//! Combat-seam "out-of-band substrate consumer" mock (test-only).
//!
//! Proves the pattern a combat-turret-shaped subsystem uses: an out-of-band
//! consumer that runs *beside* the core loop (NOT inside `CompositionDriver`
//! / as a `factory_drone::composition::Addon`), reads a snapshot of factory
//! state each tick, decides, and feeds consumption back through the public
//! mutation API.
//!
//! The "turret" is modelled as two pieces of ordinary substrate state — and,
//! crucially, **neither is a drone station**:
//!   * a STORAGE container = the ammo magazine, and
//!   * an ACTIVE POWER BUFFER = the battery. Active power buffers charge from
//!     network satisfaction at the **same priority as factories** and are
//!     drained by external code via the API — exactly a turret's local battery.
//!     (Accumulators / energy buffers, which only soak up *surplus*, are the
//!     backup-power primitive and are deliberately NOT what a turret uses.)
//!
//! Each shot debits one ammo item (segment `SegmentOp::StoragePull`,
//! `LatencyClass::Immediate`) and `SHOT_ENERGY` joules from the battery
//! (world `PowerTopologyOp::DrainActivePowerBuffer`, also `Immediate` via
//! `factory_server::world_batch_floor`). Both ride the `IMMEDIATE_APPLY_LATENCY`
//! lane rather than the reconfiguration floor.
//!
//! NOT shipped code — there is no `ConstructionSubsystem` / production
//! out-of-band consumer in the library. This is a test that exercises the
//! seam from the outside, exactly as an upper-layer game rule would.

use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::mutation::StorageIdRef;
use factory_core::world::{ActivePowerBufferIdRef, PowerTopologyOp, SegmentOp, Universe};
use factory_drone::SpatialSim;
use factory_server::{DedicatedServer, IMMEDIATE_APPLY_LATENCY, ServerOutput};
use factory_spatial::WorldCoords;
use factory_types::{
    ActivePowerBufferId, CompactEnergy, ItemType, PowerNodeRef, SegmentId, StorageGeneration,
    StorageId, StorageRef, Ticks, WorldId,
};

/// The ammo item type the magazine holds.
const AMMO_ITEM: ItemType = 7;
/// Energy drawn from the battery per shot.
const SHOT_ENERGY: CompactEnergy = 50;

/// An out-of-band combat consumer. Owns no factory-lib state — it only reads a
/// snapshot of the universe and decides whether to fire. The caller wires its
/// decision back through the mutation API.
struct MockTurret {
    /// Energy this turret debits per shot.
    shot_energy: CompactEnergy,
    /// The world the battery lives in (active power buffers are world-scoped).
    world: WorldId,
    /// The ammo magazine (segment-scoped storage).
    storage: StorageRef,
    /// The battery (a world-scoped active power buffer).
    battery: ActivePowerBufferId,
}

/// One shot's worth of consumption: a segment ammo pull + a world energy drain.
/// The two ops live on different tiers (the ammo is segment-local; the battery
/// is world-scoped), so they ride two batches — both on the `Immediate` lane.
struct FireBatch {
    ammo_pull: Vec<SegmentOp>,
    energy_drain: Vec<PowerTopologyOp>,
}

impl MockTurret {
    /// Reads ammo + battery charge from a *snapshot* of the universe and
    /// returns the two-op fire batch, or `None` if the turret can't fire (out
    /// of ammo or out of charge). Pure read — no mutation happens here; the
    /// caller submits the returned ops.
    fn fire_batch(&self, universe: &Universe) -> Option<FireBatch> {
        let ammo = universe.storage_item_count(self.storage).unwrap_or(0);
        let charge = universe
            .world(self.world)
            .and_then(|w| w.active_power_buffer_charge(self.battery))
            .unwrap_or(0);
        if ammo >= 1 && charge >= self.shot_energy {
            Some(FireBatch {
                // Pull exactly one ammo item: one stack of size one.
                ammo_pull: vec![SegmentOp::StoragePull {
                    storage: StorageIdRef::existing(self.storage.local, StorageGeneration::ZERO),
                    max_stacks: 1,
                    stack_size: 1,
                }],
                // Debit one shot's worth of energy from the battery. The buffer
                // is created once and never removed, so its generation is ZERO.
                energy_drain: vec![PowerTopologyOp::DrainActivePowerBuffer {
                    id: ActivePowerBufferIdRef::External {
                        id: self.battery,
                        generation: 0,
                    },
                    amount: self.shot_energy,
                }],
            })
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
    battery: ActivePowerBufferId,
}

/// Builds a single-segment world holding a storage (the ammo magazine,
/// `StorageId(0)`) pre-seeded with `ammo` items, and an **active power buffer**
/// (the battery) charged to exactly `energy`. The battery is created with
/// `capacity == charge_rate == energy` and attached to a fully-supplied power
/// node, so a few warm-up ticks fill it to `energy`; it is then **detached**,
/// freezing it as a fixed reservoir of exactly `energy` (so the per-shot deltas
/// are exact — a real turret battery stays attached and recharges, but the test
/// wants a controlled reservoir). The universe is constructed via
/// `make_universe` so the caller picks sequential vs. parallel execution.
fn build_turret_world(
    make_universe: impl FnOnce() -> Universe,
    ammo: u16,
    energy: CompactEnergy,
) -> TurretWorld {
    let mut universe = make_universe();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    // Power: a passive generator on a power node, sized far above the battery's
    // charge demand so the network sits at 100% satisfaction and the battery
    // fills in one tick.
    let power_node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let _network = universe.network_for_node(power_node).unwrap();
    let pg = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(pg, power_node)
        .unwrap();

    // The battery: an active power buffer charging at the same priority as
    // factories. capacity == charge_rate == energy ⇒ it tops out at exactly
    // `energy` after one satisfied tick.
    let battery = universe
        .world_mut(world)
        .unwrap()
        .add_active_power_buffer(energy, energy);
    universe
        .world_mut(world)
        .unwrap()
        .attach_active_power_buffer(battery, power_node)
        .unwrap();

    // The segment: a storage seeded with `ammo` of AMMO_ITEM (lands at
    // `StorageId(0)`). No station — the turret has nothing to do with drones.
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, AMMO_ITEM, ammo)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let storage = StorageRef::new(segment_id, StorageId::new(0));

    // Wrap into a paired DedicatedServer. The default min-apply-latency floor
    // (= drone_pipeline_delay + 2 = 3) is the Scheduled floor; the Immediate
    // lane is IMMEDIATE_APPLY_LATENCY (= 1), strictly below it.
    let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        factory_server::DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );

    // Warm-up ticks fill the battery to capacity (= energy); then detach so it
    // stops recharging and becomes a fixed reservoir of exactly `energy`.
    for _ in 0..3 {
        server.force_tick();
    }
    {
        let (universe, _spatial) = server.universe_and_spatial_both_mut();
        let charged = universe
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(battery))
            .unwrap();
        assert_eq!(
            charged, energy,
            "battery should charge to exactly `energy` before being frozen",
        );
        universe
            .world_mut(world)
            .unwrap()
            .detach_active_power_buffer(battery)
            .unwrap();
    }

    assert_eq!(
        server
            .universe()
            .world(world)
            .and_then(|w| w.active_power_buffer_charge(battery))
            .unwrap(),
        energy,
        "detached battery retains its full charge",
    );
    assert_eq!(
        server.universe().storage_item_count(storage).unwrap(),
        u32::from(ammo),
        "magazine should hold the seeded ammo before wrapping",
    );

    TurretWorld {
        server,
        world,
        segment: segment_id,
        storage,
        battery,
    }
}

/// Reads the battery's current charge from the server's universe.
fn battery_charge(
    server: &DedicatedServer,
    world: WorldId,
    battery: ActivePowerBufferId,
) -> CompactEnergy {
    server
        .universe()
        .world(world)
        .and_then(|w| w.active_power_buffer_charge(battery))
        .unwrap()
}

/// Runs the out-of-band turret loop for `ticks` ticks against `server`. Each
/// tick: read a snapshot, decide, submit the two `Immediate` batches (segment
/// ammo pull + world energy drain) at `delay=0`, then `force_tick()` (which
/// drains the now-due batches and advances the sim). Returns the number of
/// shots actually submitted.
fn run_turret_loop(
    server: &mut DedicatedServer,
    world: WorldId,
    segment: SegmentId,
    turret: &MockTurret,
    ticks: usize,
) -> u32 {
    let mut shots = 0u32;
    for _ in 0..ticks {
        if let Some(fire) = turret.fire_batch(server.universe()) {
            server
                .schedule_server_mutation(world, segment, fire.ammo_pull, 0)
                .unwrap();
            server
                .schedule_server_power_topology(world, fire.energy_drain, 0)
                .unwrap();
            shots += 1;
        }
        server.force_tick();
    }
    shots
}

/// Test 1 — the loop. AMMO is the limiter: seed 20 ammo and enough energy for
/// far more than 20 shots, so the turret stops because it runs out of ammo
/// (NOT energy). Assert the deltas line up exactly and that firing both
/// happened (non-vacuity) and stopped at the magazine limit.
#[test]
fn out_of_band_turret_consumes_deterministically() {
    const AMMO: u16 = 20;
    // Enough energy for 50 shots — well past the 20-ammo limit, so ammo is
    // unambiguously the binding constraint.
    const ENERGY: CompactEnergy = SHOT_ENERGY * 50;

    let mut tw = build_turret_world(Universe::new_sequential, AMMO, ENERGY);
    let turret = MockTurret {
        shot_energy: SHOT_ENERGY,
        world: tw.world,
        storage: tw.storage,
        battery: tw.battery,
    };

    let ammo_before = tw.server.universe().storage_item_count(tw.storage).unwrap();
    let energy_before = battery_charge(&tw.server, tw.world, tw.battery);
    assert_eq!(ammo_before, u32::from(AMMO));
    assert_eq!(energy_before, ENERGY);

    // Run more ticks than there is ammo, so the turret provably stops on its
    // own when the magazine empties.
    let shots = run_turret_loop(
        &mut tw.server,
        tw.world,
        tw.segment,
        &turret,
        AMMO as usize + 15,
    );

    let ammo_after = tw.server.universe().storage_item_count(tw.storage).unwrap();
    let energy_after = battery_charge(&tw.server, tw.world, tw.battery);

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
    // Energy dropped by exactly shots * shot_energy (fixed reservoir — no
    // recharge while detached).
    assert_eq!(
        energy_after,
        energy_before - shots * SHOT_ENERGY,
        "battery drops by exactly SHOT_ENERGY per shot",
    );
    // The turret STOPPED at its limiter: leftover charge proves it wasn't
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

/// Test 2 — the two latency lanes end-to-end, across both tiers. The combat
/// consumer's two ops both ride the `Immediate` lane: the segment ammo pull
/// applies at `current + IMMEDIATE_APPLY_LATENCY`, and so does the world
/// battery drain (the #186 world-tier lane). A structural world op
/// (`AddActivePowerBuffer`) keeps the reconfiguration floor. The fast and slow
/// floors must differ — that's the whole point of the split.
#[test]
fn immediate_batches_apply_at_lockstep_floor_scheduled_at_reconfig_floor() {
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

    let current = tw.server.current_tick();

    // --- Segment Immediate lane: the ammo pull. ---
    let (_h1, seg_outputs) = tw
        .server
        .schedule_server_mutation(
            tw.world,
            tw.segment,
            vec![SegmentOp::StoragePull {
                storage: StorageIdRef::existing(tw.storage.local, StorageGeneration::ZERO),
                max_stacks: 1,
                stack_size: 1,
            }],
            0,
        )
        .unwrap();
    assert_eq!(
        segment_scheduled_apply_at(&seg_outputs),
        current + IMMEDIATE_APPLY_LATENCY,
        "segment ammo pull applies at the lockstep floor (current + {IMMEDIATE_APPLY_LATENCY})",
    );

    // --- World Immediate lane: the battery drain. ---
    let (_h2, drain_outputs) = tw
        .server
        .schedule_server_power_topology(
            tw.world,
            vec![PowerTopologyOp::DrainActivePowerBuffer {
                id: ActivePowerBufferIdRef::External {
                    id: tw.battery,
                    generation: 0,
                },
                amount: SHOT_ENERGY,
            }],
            0,
        )
        .unwrap();
    let drain_apply_at = world_scheduled_apply_at(&drain_outputs);
    assert_eq!(
        drain_apply_at,
        current + IMMEDIATE_APPLY_LATENCY,
        "world battery drain applies at the lockstep floor (current + {IMMEDIATE_APPLY_LATENCY})",
    );

    // --- World Scheduled lane: a structural buffer add keeps the floor. ---
    let (_h3, add_outputs) = tw
        .server
        .schedule_server_power_topology(
            tw.world,
            vec![PowerTopologyOp::AddActivePowerBuffer {
                capacity: 1_000,
                charge_rate: 10,
            }],
            0,
        )
        .unwrap();
    let add_apply_at = world_scheduled_apply_at(&add_outputs);
    assert_eq!(
        add_apply_at,
        current + effective_floor,
        "structural AddActivePowerBuffer keeps the reconfiguration floor",
    );

    // The split is real: both Immediate ops apply strictly before the
    // structural one.
    assert!(
        drain_apply_at < add_apply_at,
        "Immediate drain ({drain_apply_at}) applies strictly before the structural \
         AddActivePowerBuffer ({add_apply_at})",
    );
}

/// Pulls `apply_at_tick` out of the single `BroadcastSegmentMutationScheduled`
/// in a `schedule_server_mutation` output stream.
fn segment_scheduled_apply_at(outputs: &[ServerOutput]) -> Ticks {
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

/// Pulls `apply_at_tick` out of the single `BroadcastWorldMutationScheduled`
/// in a `schedule_server_power_topology` output stream.
fn world_scheduled_apply_at(outputs: &[ServerOutput]) -> Ticks {
    let mut found = None;
    for o in outputs {
        if let ServerOutput::BroadcastWorldMutationScheduled { scheduled, .. } = o {
            assert!(
                found.is_none(),
                "expected exactly one BroadcastWorldMutationScheduled",
            );
            found = Some(scheduled.apply_at_tick);
        }
    }
    found.expect("schedule_server_power_topology must emit a BroadcastWorldMutationScheduled")
}

/// Test 3 — determinism across execution backends. Run the IDENTICAL turret
/// loop (same seed / setup / ops) on a sequential universe and on a 4-thread
/// parallel one. The combined determinism hashes — core `world_state_hash`
/// (which folds the world-scoped active-power-buffer charge the drain mutates)
/// AND `spatial().state_hash(universe)` — must be byte-identical. Non-vacuity:
/// the turret fired in both, and ENERGY is the limiter so the battery-drain
/// path is exercised to exhaustion.
#[test]
fn out_of_band_consumer_deterministic_sequential_vs_parallel() {
    const AMMO: u16 = 16;
    // Make ENERGY the limiter here (so both ammo and energy paths are
    // exercised across the #186 tests): enough for 10 shots, fewer than 16 ammo.
    const SHOTS_BUDGET: u32 = 10;
    const ENERGY: CompactEnergy = SHOT_ENERGY * SHOTS_BUDGET;
    const TICKS: usize = 30;

    let run = |make_universe: fn() -> Universe| -> (u64, u64, u32) {
        let mut tw = build_turret_world(make_universe, AMMO, ENERGY);
        let turret = MockTurret {
            shot_energy: SHOT_ENERGY,
            world: tw.world,
            storage: tw.storage,
            battery: tw.battery,
        };
        let shots = run_turret_loop(&mut tw.server, tw.world, tw.segment, &turret, TICKS);
        // The core-only determinism hash is the per-world `World::state_hash`
        // (reached via `Universe::world_state_hash`) — it folds the world's
        // active-power-buffer state. `spatial().state_hash(universe)` is the
        // COMBINED core+spatial hash, so the two together cover both halves.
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
}
