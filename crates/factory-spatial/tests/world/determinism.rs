//! Universe-level `state_hash` determinism regression tests.
//!
//! These tests cover the orchestrator's drone-merge phase
//! (`drone_coord::collect_pending_from_segments`, `SupplierCache::find_supplier*`,
//! `DroneNetwork::schedule_pull/push_trips`, network-side
//! `expire_old_demands`) and the multi-segment fluid path, both of which
//! are invisible to the single-segment determinism tests in
//! `tests/execution/determinism.rs`.
//!
//! Hashes are sampled every tick — matching the existing
//! `world_state_hash_determinism_*` pattern at
//! `tests/execution/determinism.rs:419-431` — to pinpoint divergence to
//! the exact offending tick.

use super::super::common::{TEST_CFG, build_drone_demander_segment, build_drone_supplier_segment};
use factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_core::world::Universe;
use factory_spatial::SpatialSim;
use factory_spatial_types::GlobalPosition;
use factory_types::{
    CompactPower, FactoryId, FactoryRef, FluidType, ItemType, Power, PowerNetworkRef, PowerNodeRef,
    SegmentId,
};

const ITEM: ItemType = 1;
const SUPPLIER_GEN_POWER: CompactPower = 500;
const DEMANDER_GEN_POWER: CompactPower = 500;
const SUPPLIER_INITIAL_ITEMS: u16 = 50;

const FLUID_TICK_COUNT: u32 = 500;
const DRONE_TICK_COUNT: u32 = 500;
const REPRO_TICK_COUNT: u32 = 300;

const WATER: FluidType = 1;
const FLUID_SEGMENT_COUNT: u8 = 3;
const FLUID_GEN_POWER: Power = 10_000;
const FLUID_VPC: u16 = 100;
const FLUID_TPC: u16 = 10;
const FLUID_FACTORY_POWER: Power = 100;

// =========================================================================
// Drone — multi-segment + drone-merge phase determinism
// =========================================================================

/// Builds a 1-supplier:2-demander Universe on a single drone network.
///
/// Topology mirrors `tests/world/complex_integration.rs` but adds a
/// second demander on the same network — the shape that stresses the
/// network-side `expire_old_demands` path (a demand that can never
/// match must expire instead of panicking a timeout assert).
/// Three independent power networks
/// ensure the orchestrator's power phase iterates more than one
/// `PowerNetwork` and
/// serializes them deterministically into the snapshot.
fn build_drone_universe(thread_count: usize) -> (Universe, SpatialSim) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());
    let cfg = TEST_CFG;
    // Ensure TEST_CFG slot at index 0 is registered.
    let _ = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    let (power_node_supplier, power_net_supplier) =
        add_power_network(&mut universe, world, SUPPLIER_GEN_POWER);
    let (_node_a, power_net_a) = add_power_network(&mut universe, world, DEMANDER_GEN_POWER);
    let (_node_b, power_net_b) = add_power_network(&mut universe, world, DEMANDER_GEN_POWER);

    let drone_net = spatial.add_drone_network();

    build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node_supplier,
        power_net_supplier,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(0, 0),
        SUPPLIER_INITIAL_ITEMS,
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net_a,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(30, 0),
        cfg,
    );

    build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(2, 0),
        power_net_b,
        drone_net,
        ITEM,
        GlobalPosition::at_origin(-30, 0),
        cfg,
    );

    (universe, spatial)
}

fn add_power_network(
    universe: &mut Universe,
    world_id: factory_types::WorldId,
    power: CompactPower,
) -> (PowerNodeRef, PowerNetworkRef) {
    let node_ref = factory_types::PowerNodeRef::new(
        world_id,
        universe.world_mut(world_id).unwrap().add_power_node(),
    );
    let net_ref = universe
        .network_for_node(node_ref)
        .expect("power node should have network");
    let mut world = universe.world_mut(world_id).unwrap();
    let generator = world.add_passive_generator(power);
    world
        .attach_passive_generator(generator, node_ref)
        .expect("node should exist");
    (node_ref, net_ref)
}

fn run_drone_state_hash_determinism(thread_count: usize) {
    let (mut a, mut a_s) = build_drone_universe(thread_count);
    let (mut b, mut b_s) = build_drone_universe(thread_count);

    assert_eq!(
        a_s.state_hash(&a),
        b_s.state_hash(&b),
        "initial state_hash differs (threads={thread_count})"
    );

    for tick in 0..DRONE_TICK_COUNT {
        a_s.tick(&mut a);
        b_s.tick(&mut b);
        let ha = a_s.state_hash(&a);
        let hb = b_s.state_hash(&b);
        assert_eq!(
            ha, hb,
            "state_hash diverged at tick {tick} (threads={thread_count}): {ha:016x} vs {hb:016x}",
        );
    }
}

/// Two identical Universes with multi-segment + drone-network traffic must
/// produce the same `state_hash` every tick under sequential execution.
#[test]
fn world_state_hash_drone_determinism_sequential() {
    run_drone_state_hash_determinism(1);
}

/// Parallel variant — verifies the orchestrator's drone-merge phases and the
/// per-worker segment partitioning don't introduce non-deterministic state
/// ordering visible in the canonical `UniverseSnapshot`.
#[test]
fn world_state_hash_drone_determinism_parallel() {
    run_drone_state_hash_determinism(4);
}

// =========================================================================
// post_core worker-broadcast equivalence (workers 1 vs 4)
// =========================================================================

/// Runs the drone scenario at `thread_count` and returns the per-tick
/// `(state_hash, wake_trace rolling hash)` trajectories. `wake_trace`
/// is process-global ambient state — sound here because nextest runs
/// each test in its own process and the two runs within a test are
/// strictly sequential, each behind its own `reset()`.
fn drone_trajectories(thread_count: usize) -> (Vec<u64>, Vec<u64>) {
    factory_core::utils::wake_trace::reset();
    let (mut universe, mut spatial) = build_drone_universe(thread_count);
    let mut state_traj = Vec::with_capacity(DRONE_TICK_COUNT as usize);
    let mut wake_traj = Vec::with_capacity(DRONE_TICK_COUNT as usize);
    for _ in 0..DRONE_TICK_COUNT {
        spatial.tick(&mut universe);
        state_traj.push(spatial.state_hash(&universe));
        wake_traj.push(factory_core::utils::wake_trace::rolling_hash());
    }
    (state_traj, wake_traj)
}

/// The addon's `post_core` (the per-segment
/// post-gen loop + the capacity-scatter half of
/// `sync_capacity_and_swap`) runs parallelized over the simulation
/// workers. The state AND
/// wake trajectories must be worker-count-INVARIANT: workers 1 vs 4,
/// cross-compared every tick. (The `*_determinism_*` siblings above
/// only compare same-config runs — they would miss a deterministic-but-
/// different parallel schedule.) The wake half is real teeth only under
/// `--all-features` / `wake-trace` (the rolling hash is 0 otherwise);
/// the state half always bites.
#[test]
fn drone_parallel_trajectory_matches_sequential() {
    let (state_seq, wake_seq) = drone_trajectories(1);
    let (state_par, wake_par) = drone_trajectories(4);

    if let Some(tick) = state_seq.iter().zip(&state_par).position(|(a, b)| a != b) {
        panic!(
            "state trajectory diverged between workers 1 and 4 at tick {tick}: \
             {:016x} vs {:016x}",
            state_seq[tick], state_par[tick]
        );
    }
    if let Some(tick) = wake_seq.iter().zip(&wake_par).position(|(a, b)| a != b) {
        panic!(
            "wake trajectory diverged between workers 1 and 4 at tick {tick}: \
             {:016x} vs {:016x}",
            wake_seq[tick], wake_par[tick]
        );
    }
}

/// Duplicate SAME-key `CapacityUpdate`s within one gather
/// batch resolve by position (`SupplierCache::apply_updates`
/// REPLACE-per-key — last wins), and the resolution is worker-count
/// invariant: the gather stays sequential in `all_segments_with_ids()`
/// order, and the parallel scatter hands every segment the same batch
/// in the same within-batch order.
#[test]
fn duplicate_same_key_capacity_updates_resolve_by_position_any_worker_count() {
    use factory_spatial_types::CapacityUpdate;
    use factory_types::{DroneNetworkId, StationId, StationRef, StationSlotId};

    let mut observed = Vec::new();
    for thread_count in [1usize, 4] {
        let (mut universe, mut spatial) = build_drone_universe(thread_count);
        for _ in 0..4 {
            spatial.tick(&mut universe);
        }
        let supplier_seg = SegmentId::new(0, 0);
        let demander_seg = SegmentId::new(1, 0);
        let key_station = StationRef::new(supplier_seg, StationId::new(0));
        let mk = |available: u16| CapacityUpdate {
            supplier: key_station,
            slot_id: StationSlotId(0),
            item_type: ITEM,
            available,
            network_id: DroneNetworkId(0),
            tick: universe.current_tick(),
            push_enabled: false,
            available_local_drones: 1,
            available_global_drones: 0,
            available_energy: 1000,
        };
        // Stage two same-key updates in DIFFERENT segments' outgoing
        // queues (between ticks the outgoing buffers are empty, so
        // these two are the whole batch): the gather concatenates
        // per-segment queues in `all_segments_with_ids()` order —
        // segment 0's update(7) before segment 1's update(3) — so what
        // last-wins resolution pins here is the CROSS-SEGMENT
        // concatenation order (the load-bearing sequential-gather
        // guarantee), not just within-queue order.
        {
            let arc = spatial
                .segment_spatial(supplier_seg)
                .expect("supplier spatial");
            let mut sp = arc.lock().expect("spatial lock poisoned");
            sp.drone_queues_mut().push_capacity_update(mk(7));
        }
        {
            let arc = spatial
                .segment_spatial(demander_seg)
                .expect("demander spatial");
            let mut sp = arc.lock().expect("spatial lock poisoned");
            sp.drone_queues_mut().push_capacity_update(mk(3));
        }
        spatial.sync_capacity_and_swap(&universe);

        // Read from segment 2 — a vantage that staged neither update.
        let arc = spatial
            .segment_spatial(SegmentId::new(2, 0))
            .expect("second demander spatial");
        let sp = arc.lock().expect("spatial lock poisoned");
        // GH #166: coords live in a per-network registry the scheduler joins
        // in at match time; build the equivalent from the staged update's
        // coords (at_origin(0, 0)) so the candidate resolves.
        let registry: std::collections::BTreeMap<StationRef, GlobalPosition> =
            std::iter::once((key_station, GlobalPosition::at_origin(0, 0))).collect();
        // GH #164: per-network sub-caches — segment 2 is a net-0 demander, so
        // its net-0 sub-cache holds the staged net-0 supplier.
        let found = sp
            .drone_queues()
            .supplier_cache(DroneNetworkId(0))
            .expect("segment 2's net-0 sub-cache exists (it has a net-0 demander)")
            .find_suppliers_sorted(ITEM, 1, GlobalPosition::at_origin(30, 0), &registry);
        let entry = found
            .iter()
            .find(|c| c.station == key_station && c.slot == StationSlotId(0))
            .expect("staged supplier entry must be present in the demander's cache");
        assert_eq!(
            entry.available, 3,
            "same-key duplicates in one gather must resolve by CROSS-SEGMENT gather \
             position — last wins (workers={thread_count})"
        );
        observed.push(entry.available);
    }
    assert_eq!(
        observed[0], observed[1],
        "resolution must be worker-count invariant"
    );
}

/// Repro shape: 1 supplier seeded with finite items,
/// 2 demanders pulling from it. Once the supplier slot drains, demander B's
/// request can never match; the network-side `expire_old_demands` path
/// must release the segment-side reservation cleanly so the simulation
/// keeps running for at least 300 ticks without panicking.
#[test]
fn gh68_repro_two_demanders_one_supplier() {
    let (mut universe, mut spatial) = build_drone_universe(1);
    for _ in 0..REPRO_TICK_COUNT {
        spatial.tick(&mut universe);
    }
    // No-op call — proves `state_hash` is reachable on the post-run universe.
    let _ = spatial.state_hash(&universe);
}

/// Sanity check: `state_hash` must observe drone-pipeline state, otherwise
/// the determinism tests above would silently pass on a regression that
/// only diverges in `pending_requests`, `supplier_cache`, or in-flight
/// trips. Mirrors `world_state_hash_detects_mutation` at
/// `tests/execution/determinism.rs:463-476`, but for the drone universe
/// where one tick exercises the drone-merge path.
#[test]
fn world_state_hash_detects_drone_mutation() {
    let (mut a, mut a_s) = build_drone_universe(1);
    let (b, b_s) = build_drone_universe(1);

    assert_eq!(a_s.state_hash(&a), b_s.state_hash(&b));
    a_s.tick(&mut a);
    assert_ne!(
        a_s.state_hash(&a),
        b_s.state_hash(&b),
        "state_hash failed to observe drone-state divergence after a single tick"
    );
}

/// Pins `DroneNetwork::current_tick` advancement: if the
/// orchestrator never advanced it, age
/// arithmetic would compare `request.tick > 0` against a frozen `0` and
/// either keep demands forever (`request.tick == 0`) or expire them
/// instantly (`request.tick > 0`). Both bug directions are observable as
/// a stuck `DroneNetwork::current_tick`.
///
/// The network's tick is set to the pipeline's ENQUEUE tick — under
/// the one-tick-deep scheduler pipeline that is `spawn_tick + 1`, the tick the
/// worker's outputs will be enqueued at (see
/// `run_drone_networks_with_pending`'s split-clock doc). A job handed
/// off during tick N runs with `enqueue_tick` N+1, and the trailing
/// `advance_tick` then brings `Universe::current_tick` to N+1 — so
/// between ticks the two clocks coincide. The assertion pins both
/// pieces — any drift to "always 0" is immediately visible as a large
/// gap.
#[test]
fn drone_network_current_tick_advances_with_universe() {
    let (mut universe, mut spatial) = build_drone_universe(1);
    let network_arc = spatial
        .drone_networks_iter()
        .next()
        .map(|(_id, arc)| arc.clone())
        .expect("drone universe should have at least one network");
    const TICKS: u32 = 10;
    for _ in 0..TICKS {
        spatial.tick(&mut universe);
    }
    let universe_tick = universe.current_tick();
    let network_tick = network_arc
        .lock()
        .expect("network lock poisoned")
        .current_tick();
    assert_eq!(universe_tick, TICKS, "universe ticked the expected count");
    assert_eq!(
        network_tick, universe_tick,
        "DroneNetwork::current_tick must track Universe::current_tick \
         (set to the pipeline enqueue_tick = spawn + 1, which the trailing \
         advance_tick catches up to between ticks) so age-based logic \
         (expire_old_demands, supplier_cache TTL) sees real time"
    );
}

// =========================================================================
// Fluid — multi-segment intra-segment fluid networks under parallel pool
// =========================================================================

/// Builds a Universe with `FLUID_SEGMENT_COUNT` independent fluid-consuming
/// factories, each on its own segment with its own (segment-local) fluid
/// network. Three segments give the 4-thread parallel pool real work to
/// interleave.
///
/// Modeled on `tests/world/fluid.rs:fluid_consumer_consumes_each_cycle_start`.
fn build_fluid_universe(thread_count: usize) -> (Universe, SpatialSim) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(factory_spatial_types::WorldCoords::default());

    let power_node = factory_types::PowerNodeRef::new(
        world,
        universe.world_mut(world).unwrap().add_power_node(),
    );
    let _gen = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(FLUID_GEN_POWER as CompactPower);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(_gen, power_node)
        .unwrap();

    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    for _ in 0..FLUID_SEGMENT_COUNT {
        let segment = SegmentBuilder::new()
            .factory(
                FactoryBuilder::source(ITEM, 1, FLUID_TPC)
                    .with_power_consumer(power_node, FLUID_FACTORY_POWER)
                    .with_fluid_input(WATER, FLUID_VPC, 500),
            )
            .storage(10_000, cfg)
            .connect_factory_to_storage(0, 0)
            .build_for_world(&universe, world);

        let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
        let fluid_net = universe.add_fluid_network(segment_id).unwrap();
        universe
            .add_passive_production_to_network(fluid_net, 500)
            .unwrap();
        universe.add_tank_capacity(fluid_net, 100_000).unwrap();
        universe.add_fluid_to_pool(fluid_net, 50_000).unwrap();
        universe
            .attach_fluid_input_to_network(
                FactoryRef::new(segment_id, FactoryId::new(0)),
                0,
                fluid_net,
            )
            .unwrap();
    }

    (universe, spatial)
}

fn run_fluid_state_hash_determinism(thread_count: usize) {
    let (mut a, mut a_s) = build_fluid_universe(thread_count);
    let (mut b, mut b_s) = build_fluid_universe(thread_count);

    assert_eq!(
        a_s.state_hash(&a),
        b_s.state_hash(&b),
        "initial state_hash differs (threads={thread_count})"
    );

    for tick in 0..FLUID_TICK_COUNT {
        a_s.tick(&mut a);
        b_s.tick(&mut b);
        let ha = a_s.state_hash(&a);
        let hb = b_s.state_hash(&b);
        assert_eq!(
            ha, hb,
            "state_hash diverged at tick {tick} (threads={thread_count}): {ha:016x} vs {hb:016x}",
        );
    }
}

/// Multi-segment fluid Universe under sequential execution.
#[test]
fn world_state_hash_fluid_determinism_sequential() {
    run_fluid_state_hash_determinism(1);
}

/// Multi-segment fluid Universe under the 4-worker parallel pool. Catches
/// any per-worker fluid-network ordering non-determinism that would slip
/// past the single-segment test.
#[test]
fn world_state_hash_fluid_determinism_parallel() {
    run_fluid_state_hash_determinism(4);
}
