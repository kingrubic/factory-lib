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
//! release) is unit-tested in `factory-dimensional-storage` (`reconcile.rs`).
//! `save_in_window_drops_pending_op_and_conserves` (below, GH #198 D3a) is the
//! end-to-end **save-in-window** round-trip deferred from D2: a withdraw op
//! pending in the `T→T+1` window is dropped across a disk save, its reservation
//! orphan-released on restore, and the total item count conserved.

use factory_core::logistics::SlotLimitConfig;
use factory_core::utils::builders::SegmentBuilder;
use factory_core::world::Universe;
use factory_dimensional_storage::{DimensionalPoolMirror, EndpointRole};
use factory_drone::SpatialSim;
use factory_server::{
    ClientHandle, DEFAULT_MIN_APPLY_LATENCY, DedicatedServer, ServerInput, ServerOutput,
};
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
    let pusher_gen = server.universe().storage_generation(pusher).unwrap();
    let puller_gen = server.universe().storage_generation(puller).unwrap();
    server
        .dimensional_mut()
        .register_endpoint(pusher, IRON, EndpointRole::Push, pusher_gen);
    server
        .dimensional_mut()
        .register_endpoint(puller, IRON, EndpointRole::Pull, puller_gen);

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
    let gen_a = server.universe().storage_generation(pusher_a).unwrap();
    let gen_b = server.universe().storage_generation(pusher_b).unwrap();
    server
        .dimensional_mut()
        .register_endpoint(pusher_a, IRON, EndpointRole::Push, gen_a);
    server
        .dimensional_mut()
        .register_endpoint(pusher_b, IRON, EndpointRole::Push, gen_b);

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

/// The outstanding withdraw reservation against `item` (balance − available).
fn reserved(dw: &DimWorld, item: ItemType) -> u64 {
    dw.server.dimensional().balance(item) - dw.server.dimensional().available(item)
}

#[test]
fn save_in_window_drops_pending_op_and_conserves() {
    // GH #198 D3a — the full save-in-window orphan round-trip (§4.1 path b).
    //
    // Run until a puller `StoragePushStacks` is pending in the T→T+1 window
    // (an outstanding reservation, op not yet applied). Save BOTH artifacts —
    // the core⊕spatial blob and the parallel dimensional blob — then "restart"
    // into a fresh server. The pending op rides neither save (pending scheduled
    // mutations are not in the core `SaveBlob`), so it is dropped; the restore
    // orphan-releases its reservation, leaving the items in the pool. Total item
    // count (storages + pool) is conserved across the whole round-trip.
    const SEED: u16 = 40;
    let mut dw = build_dim_world(Universe::new_sequential, SEED);

    // Tick until we're mid-window: the pool holds a balance and a puller
    // withdraw is reserved + scheduled but not yet applied.
    let mut in_window = false;
    for _ in 0..8 {
        dw.server.force_tick();
        if reserved(&dw, IRON) > 0 && dw.server.dimensional().pending_count() > 0 {
            in_window = true;
            break;
        }
    }
    assert!(
        in_window,
        "expected an outstanding withdraw reservation with a pending op (save-in-window)",
    );

    let total_at_save = total_iron(&dw);
    let reserved_at_save = reserved(&dw, IRON);
    let pool_at_save = dw.server.dimensional().balance(IRON);
    assert_eq!(total_at_save, SEED as u64, "nothing lost before the save");
    assert!(reserved_at_save > 0, "a withdraw is in flight");

    // Persist both artifacts at the same between-tick instant.
    let core_bytes = dw
        .server
        .spatial()
        .to_save_bytes(dw.server.universe())
        .unwrap();
    let dim_bytes = dw.server.dimensional().to_save_bytes().unwrap();

    // "Restart": fresh process restores the core⊕spatial universe, then the
    // parallel dimensional artifact. The pending `StoragePushStacks` is dropped
    // (in neither blob).
    let (restored_universe, restored_spatial) = SpatialSim::from_save_bytes(&core_bytes).unwrap();
    let mut restored_server = DedicatedServer::with_min_apply_latency_and_spatial(
        restored_universe,
        DEFAULT_MIN_APPLY_LATENCY,
        restored_spatial,
    );
    restored_server.restore_dimensional(&dim_bytes).unwrap();

    let restored = DimWorld {
        server: restored_server,
        world: dw.world,
        pusher: dw.pusher,
        puller: dw.puller,
    };

    // The registry came back with the dimensional blob (server-only, persisted).
    assert_eq!(restored.server.dimensional().endpoint_count(), 2);
    // The orphan reservation was released — no pending settle survives a restart.
    assert_eq!(
        reserved(&restored, IRON),
        0,
        "the orphaned withdraw reservation was released on restore",
    );
    assert_eq!(restored.server.dimensional().pending_count(), 0);
    // The reserved items stayed in the pool (the puller never received them).
    assert_eq!(
        restored.server.dimensional().balance(IRON),
        pool_at_save,
        "items the dropped withdraw would have moved stay in the pool",
    );
    // Conservation across the entire save → drop → restore round-trip.
    assert_eq!(
        total_iron(&restored),
        total_at_save,
        "total IRON conserved across the save-in-window restart",
    );
}

#[test]
fn endpoint_removed_mid_withdraw_releases_orphan_reservation() {
    // GH #198 review fix — the RUNNING-server analog of the save-in-window
    // orphan release. A puller `StoragePushStacks` pending in the T→T+1 window
    // whose endpoint segment is removed before apply fails at apply
    // (SegmentMissing) and never settles via `applied`; the bridge's orphan
    // reconcile (`release_stale_pending`) releases its reservation, so
    // `available` recovers and `pending` does not leak.
    const SEED: u16 = 40;
    let mut dw = build_dim_world(Universe::new_sequential, SEED);

    // Tick until a withdraw is in flight (reserved + a pending op).
    let mut in_window = false;
    for _ in 0..8 {
        dw.server.force_tick();
        if reserved(&dw, IRON) > 0 && dw.server.dimensional().pending_count() > 0 {
            in_window = true;
            break;
        }
    }
    assert!(
        in_window,
        "expected an outstanding withdraw reservation with a pending op",
    );
    let pool_before = dw.server.dimensional().balance(IRON);
    assert!(reserved(&dw, IRON) > 0);

    // Remove the endpoint segment between schedule and apply — the in-flight
    // `StoragePushStacks` now fails at apply (the batch returns SegmentMissing,
    // producing no `AppliedSegmentMutation`, so the settle loop never sees it).
    {
        let (universe, spatial) = dw.server.universe_and_spatial_both_mut();
        assert!(spatial.remove_segment(universe, dw.puller.segment));
    }

    // Apply tick: the orphaned op fails; the bridge releases its reservation.
    dw.server.force_tick();

    assert_eq!(
        dw.server.dimensional().pending_count(),
        0,
        "no leaked pending handle after the orphaned op fails to apply",
    );
    assert_eq!(
        reserved(&dw, IRON),
        0,
        "the orphaned withdraw reservation was released (available recovers)",
    );
    assert_eq!(
        dw.server.dimensional().balance(IRON),
        pool_before,
        "items the dropped withdraw would have moved stay in the pool",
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

#[test]
fn stale_generation_registration_is_inert_and_pruned() {
    // GH #198 review — the registry generation-stamp ABA defense. An endpoint
    // whose stamped generation does not match the live storage (its StorageId
    // slot was reused, or the embedder passed a stale stamp without
    // unregistering) is never operated on: the reconcile skips it and prunes the
    // stale registration rather than pushing/pulling the reused slot's new
    // occupant.
    const SEED: u16 = 40;
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(STACK_LIMIT));
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, IRON, SEED)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let pusher = StorageRef::new(segment_id, StorageId::new(0));

    let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );
    // Register with a generation that does NOT match the live storage (a valid
    // registration would pull from this full pusher every tick).
    let live_gen = server.universe().storage_generation(pusher).unwrap();
    server.dimensional_mut().register_endpoint(
        pusher,
        IRON,
        EndpointRole::Push,
        live_gen.wrapping_add(1),
    );
    assert_eq!(server.dimensional().endpoint_count(), 1);

    for _ in 0..4 {
        server.force_tick();
    }

    assert_eq!(
        server.universe().storage_item_count(pusher).unwrap(),
        SEED as u32,
        "stale-generation pusher never had items pulled",
    );
    assert_eq!(server.dimensional().balance(IRON), 0, "pool untouched");
    assert_eq!(
        server.dimensional().endpoint_count(),
        0,
        "the stale registration was pruned",
    );
}

#[test]
fn advisory_broadcast_keeps_client_mirror_in_sync() {
    // GH #198 D3b — the periodic advisory broadcast converges a thin client
    // `DimensionalPoolMirror`. A pusher feeds the pool via the reconcile-credit
    // path; ongoing player deposits keep the ledger changing past the pusher's
    // one-shot drain so deltas keep flowing every interval. Both credit paths
    // mark the same dirty set. The mirror equals the authoritative pool at every
    // broadcast tick (and tracks the cap).
    const SEED: u16 = 40;
    const CAP: u64 = 100_000;
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::new(STACK_LIMIT));
    let segment = SegmentBuilder::new()
        .storage_with_items(cfg, IRON, SEED)
        .build_for_world(&universe, world);
    let segment_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    let pusher = StorageRef::new(segment_id, StorageId::new(0));

    let mut server = DedicatedServer::with_min_apply_latency_and_spatial(
        universe,
        DEFAULT_MIN_APPLY_LATENCY,
        spatial,
    );
    server.dimensional_mut().set_cap(IRON, CAP);
    let pusher_gen = server.universe().storage_generation(pusher).unwrap();
    server
        .dimensional_mut()
        .register_endpoint(pusher, IRON, EndpointRole::Push, pusher_gen);

    let mut mirror = DimensionalPoolMirror::new();
    let mut broadcasts = 0;
    for _ in 0..30 {
        server.dimensional_mut().deposit(IRON, 5);
        let outputs = server.force_tick();
        for out in &outputs {
            if let ServerOutput::BroadcastDimensional { payload, .. } = out {
                mirror.apply_advisory(payload).unwrap();
                broadcasts += 1;
                // The mirror equals the authority at each broadcast.
                assert_eq!(mirror.balance(IRON), server.dimensional().balance(IRON));
                assert_eq!(mirror.cap(IRON), server.dimensional().cap(IRON));
            }
        }
    }
    assert!(
        broadcasts >= 2,
        "multiple advisory broadcasts fired over 30 ticks (interval = 10)",
    );
    // Non-vacuity: the pusher drain (40) + ongoing deposits are all reflected.
    assert_eq!(mirror.balance(IRON), server.dimensional().balance(IRON));
    assert!(mirror.balance(IRON) >= SEED as u64);
    assert_eq!(mirror.cap(IRON), Some(CAP));
}

#[test]
fn welcome_snapshot_seeds_client_mirror() {
    // GH #198 D3b — the per-client welcome snapshot seeds a late-joiner's mirror
    // with the full authoritative `{buckets, caps}` (player-deposited balances +
    // caps that ride nowhere else).
    let universe = Universe::new_sequential();
    let mut server = DedicatedServer::new(universe);
    server.dimensional_mut().set_cap(IRON, 500);
    assert_eq!(server.dimensional_mut().deposit(IRON, 321), 321);

    let outputs = server.process(ServerInput::ClientConnected {
        client: ClientHandle(1),
    });
    let payload = outputs
        .iter()
        .find_map(|o| match o {
            ServerOutput::SendDimensional { client, payload } if *client == ClientHandle(1) => {
                Some(payload.clone())
            }
            _ => None,
        })
        .expect("welcome stream carries a SendDimensional snapshot");

    let mut mirror = DimensionalPoolMirror::new();
    mirror.apply_advisory(&payload).unwrap();
    assert_eq!(mirror.balance(IRON), 321);
    assert_eq!(mirror.cap(IRON), Some(500));
}
