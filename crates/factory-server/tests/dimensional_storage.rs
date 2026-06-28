//! Integration test for the #198 D2 dimensional-storage reconcile bridge.
//!
//! Builds a `DedicatedServer` with a registered **pusher** endpoint (a storage
//! seeded with items) and a **puller** endpoint (an empty capacity-1 storage),
//! then ticks. The server-only `run_dimensional_bridge` reconcile each tick:
//! pulls from pushers → credits the pool (deposit, settled **at apply** from the
//! `StoragePull` result), and pushes from the pool → pullers (withdraw, a
//! tentative reservation settled at apply from the `StoragePushStacks` leftover).
//!
//! Proves: (1) items flow pusher → pool → puller; (2) **conservation** — total
//! item count (endpoint storages + pool buckets) is invariant at every tick
//! boundary, including while ops are in-flight in the T→T+1 window; (3) soft-cap
//! admission overshoots but stays bounded and never fails a deposit; (4) the
//! reconcile is deterministic across sequential vs parallel universe execution.
//!
//! The settle-at-apply leftover/release arithmetic (under-application, orphan
//! release) is unit-tested in `factory-dimensional-storage` (`reconcile.rs`);
//! the full save-in-window orphan round-trip is GH #198 D3.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_dimensional_storage::EndpointRole;
use factory_drone::SpatialSim;
use factory_server::{DEFAULT_MIN_APPLY_LATENCY, DedicatedServer};
use factory_spatial::WorldCoords;
use factory_types::{ItemType, StorageId, StorageRef, WorldId};

const IRON: ItemType = 3;
/// Per-slot stack limit for the endpoint storages (the reconcile chunk).
const STACK_LIMIT: u16 = 50;

struct DimWorld {
    server: DedicatedServer,
    world: WorldId,
    pusher: StorageRef,
    puller: StorageRef,
}

/// Builds a one-segment world: a pusher storage seeded with `seed` IRON
/// (`StorageId(0)`) and an empty capacity-1 puller (`StorageId(1)`), both on a
/// `STACK_LIMIT` slot config. Registers both as IRON endpoints. `seed` must be
/// `<= STACK_LIMIT` (a single seeded stack).
fn build_dim_world(make_universe: impl FnOnce() -> Universe, seed: u16) -> DimWorld {
    let mut universe = make_universe();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(STACK_LIMIT));

    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, IRON, seed) // pusher = StorageId(0)
        .storage(1, cfg) // puller = StorageId(1), capacity-1, empty
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    let pusher = StorageRef::new(segment_id, StorageId::new(0));
    let puller = StorageRef::new(segment_id, StorageId::new(1));

    let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );
    server
        .dimensional_mut()
        .register_endpoint(pusher, IRON, EndpointRole::Push);
    server
        .dimensional_mut()
        .register_endpoint(puller, IRON, EndpointRole::Pull);

    DimWorld {
        server,
        world,
        pusher,
        puller,
    }
}

/// Total IRON across both endpoint storages + the pool bucket.
fn total_iron(dw: &DimWorld) -> u64 {
    let pusher = dw
        .server
        .universe()
        .storage_item_count(dw.pusher)
        .unwrap_or(0) as u64;
    let puller = dw
        .server
        .universe()
        .storage_item_count(dw.puller)
        .unwrap_or(0) as u64;
    pusher + puller + dw.server.dimensional().balance(IRON)
}

#[test]
fn pusher_to_puller_flow_conserves() {
    const SEED: u16 = 40;
    let mut dw = build_dim_world(Universe::new_sequential, SEED);

    assert_eq!(total_iron(&dw), SEED as u64);
    assert_eq!(
        dw.server.universe().storage_item_count(dw.puller).unwrap(),
        0,
        "puller starts empty",
    );

    // Run enough ticks for the 40 IRON to flow pusher → pool → puller.
    for _ in 0..8 {
        dw.server.force_tick();
        // Conservation holds at every tick boundary (in-flight ops included).
        assert_eq!(
            total_iron(&dw),
            SEED as u64,
            "total IRON (storages + pool) is invariant across the reconcile",
        );
    }

    // Steady state: everything has flowed into the puller.
    assert_eq!(
        dw.server.universe().storage_item_count(dw.pusher).unwrap(),
        0,
        "pusher drained into the pool",
    );
    assert_eq!(
        dw.server.dimensional().balance(IRON),
        0,
        "pool drained into the puller",
    );
    assert_eq!(
        dw.server.universe().storage_item_count(dw.puller).unwrap(),
        SEED as u32,
        "all IRON arrived in the puller (non-vacuity)",
    );
    // Every scheduled reconcile op settled — no leaked reservations / handles.
    assert_eq!(dw.server.dimensional().pending_count(), 0);
}

#[test]
fn soft_cap_admission_overshoots_but_stays_bounded() {
    // Two pushers feeding IRON, a cap below their combined contents. Both pass
    // the snapshot admission in the same tick (bucket < cap), so the pool
    // overshoots the cap — bounded — and *no deposit fails*. Conservation holds.
    const SEED_EACH: u16 = 40;
    const CAP: u64 = 30;

    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(STACK_LIMIT));
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, IRON, SEED_EACH) // pusher A = StorageId(0)
        .storage_with_items(cfg, IRON, SEED_EACH) // pusher B = StorageId(1)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let pusher_a = StorageRef::new(segment_id, StorageId::new(0));
    let pusher_b = StorageRef::new(segment_id, StorageId::new(1));

    let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );
    server.dimensional_mut().set_cap(IRON, CAP);
    server
        .dimensional_mut()
        .register_endpoint(pusher_a, IRON, EndpointRole::Push);
    server
        .dimensional_mut()
        .register_endpoint(pusher_b, IRON, EndpointRole::Push);

    let total_before = SEED_EACH as u64 * 2;
    for _ in 0..6 {
        server.force_tick();
        let in_storages = server.universe().storage_item_count(pusher_a).unwrap() as u64
            + server.universe().storage_item_count(pusher_b).unwrap() as u64;
        assert_eq!(
            in_storages + server.dimensional().balance(IRON),
            total_before,
            "conservation across the soft-capped deposit",
        );
    }

    let pool = server.dimensional().balance(IRON);
    // Overshoot happened (the soft cap did not block the second pusher)...
    assert!(pool > CAP, "soft cap overshot: pool {pool} > cap {CAP}");
    // ...but is bounded by what the two pushers held — no deposit failed, so all
    // 80 IRON ended up in the pool (the pushers emptied).
    assert_eq!(
        pool, total_before,
        "no deposit failed — every item entered the pool"
    );
    assert!(
        pool <= CAP + 2 * STACK_LIMIT as u64,
        "overshoot bounded by active pushers × chunk",
    );
}

#[test]
fn reconcile_deterministic_sequential_vs_parallel() {
    fn run(make: fn() -> Universe) -> u64 {
        let mut dw = build_dim_world(make, 40);
        for _ in 0..6 {
            dw.server.force_tick();
        }
        // The endpoint storages are core sim state folded into the per-world
        // `state_hash`; the advisory pool is not. Equal hashes ⇒ the reconcile's
        // broadcast deltas applied identically regardless of the sim's internal
        // parallelism.
        dw.server.universe().world_state_hash(dw.world).unwrap()
    }

    let seq = run(Universe::new_sequential);
    let par = run(Universe::new);
    assert_eq!(
        seq, par,
        "endpoint-storage state_hash is identical sequential vs parallel",
    );

    // Non-vacuity: the reconcile actually moved items into the puller.
    let mut dw = build_dim_world(Universe::new_sequential, 40);
    for _ in 0..6 {
        dw.server.force_tick();
    }
    assert_eq!(
        dw.server.universe().storage_item_count(dw.puller).unwrap(),
        40,
    );
}
