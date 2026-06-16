//! Three-surface supplier-cache invalidation rule (GH #158).
//!
//! These tests pin the *pre-existing-bug* half of #158: every event that
//! permanently invalidates a supplier advertisement — a slot-config
//! change, a station removal, a segment/world removal — must scrub the
//! stale entry from the replicated per-segment demand-gen caches (and,
//! for the network caches + carriers, the unit-tested leaf helpers in
//! `cache.rs` / `queues.rs`). The per-segment cache is the surface
//! `has_potential_supplier` reads, so a stale entry here is the
//! ghost-supplier / cross-item-withdrawal hazard the rule closes.
//!
//! Inspection is via the public `SpatialSim::with_segment_spatial` →
//! `drone_queues().supplier_cache()` accessor; single-supplier fixtures
//! make "any item-X supplier cached" ≡ "the supplier is cached".

use factory_core::drone::SlotMode;
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::Universe;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_spatial::SpatialSim;
use factory_spatial_types::{GlobalPosition, WorldCoords};
use factory_types::{DroneNetworkId, ItemType, SegmentId, StationId, StationRef, StationSlotId};

use super::super::common::{
    ITEM_A, ITEM_B, add_power_network_in, build_drone_demander_segment,
    build_drone_supplier_segment, station_slot_add_items_via_queue,
};

/// An item type neither supplied nor relevant to matching — used for the
/// inert "observer" demander whose only job is to own a replicated
/// per-segment cache we can inspect, without ever generating a flight.
const ITEM_C: ItemType = 3;

const SUPPLIER_COORDS: GlobalPosition = GlobalPosition::at_origin(0, 0);

/// True if `seg`'s per-segment demand-gen cache currently holds any
/// supplier for `item`. With single-supplier fixtures this reads as "the
/// supplier is cached on this segment".
///
/// GH #166 moved construction-static coords out of the cache into a
/// per-network registry, so the existence check is now coord-free
/// (`has_supplier` — the exact boolean the demand-gen path itself reads,
/// see `segment_spatial_state.rs`).
fn cache_has_item_supplier(spatial: &SpatialSim, seg: SegmentId, item: ItemType) -> bool {
    spatial
        .with_segment_spatial(seg, |s| {
            // GH #164: per-network sub-caches; single-network fixture ⇒ net 0.
            s.drone_queues()
                .supplier_cache(DroneNetworkId(0))
                .is_some_and(|c| c.has_supplier(item, 1))
        })
        .unwrap_or(false)
}

/// Ticks until `seg`'s per-segment cache holds an `item` supplier, or
/// panics after `max_ticks`. The supplier advertises on the periodic
/// broadcast (`CAPACITY_BROADCAST_INTERVAL`), scattered into every
/// segment's cache at the sync barrier.
fn tick_until_cached(
    spatial: &mut SpatialSim,
    universe: &mut Universe,
    seg: SegmentId,
    item: ItemType,
    max_ticks: u32,
) {
    for _ in 0..max_ticks {
        spatial.tick(universe);
        if cache_has_item_supplier(spatial, seg, item) {
            return;
        }
    }
    panic!("supplier for item {item} not cached on segment {seg:?} after {max_ticks} ticks");
}

/// Re-typing a supply slot's item (`SetStationSlotItemType`) through
/// the paired commit scrubs the slot's stale advertisement from **every**
/// per-segment cache — the supplier's own and the replicated copy on an
/// unrelated segment — and the stale key never returns (the carrier scrub
/// prevents a parked update from re-seeding it). This is the
/// cross-item-withdrawal precondition being defused: the cache no
/// longer points an item-A demand at a now-item-B slot.
#[test]
fn config_change_scrubs_stale_supplier_from_per_segment_caches() {
    let (mut universe, world, power_node, power_net) =
        super::super::common::setup_powered_world_sequential(100_000);
    let mut spatial = SpatialSim::new();
    let drone_net = spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node,
        power_net,
        drone_net,
        ITEM_A,
        SUPPLIER_COORDS,
        100,
        cfg,
    );
    // An inert observer (demands ITEM_C, never matched) so we verify the
    // REPLICATED per-segment cache, not just the supplier's own.
    let observer_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net,
        drone_net,
        ITEM_C,
        GlobalPosition::at_origin(50, 0),
        cfg,
    );

    tick_until_cached(&mut spatial, &mut universe, observer_seg, ITEM_A, 30);
    assert!(
        cache_has_item_supplier(&spatial, supplier_seg, ITEM_A),
        "precondition: the supplier's own segment also caches ITEM_A",
    );

    // Re-type the supply slot A→B via the PAIRED commit (fires the config-change scrub).
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_item_type(StationId::new(0), StationSlotId(0), Some(ITEM_B));
    // (#172 P2) retypes are scheduled-only — use the scheduled paired commit.
    spatial
        .commit_segment_batch_paired_scheduled(&mut universe, supplier_seg, batch)
        .expect("supplier segment present")
        .expect("re-type commits");

    assert!(
        !cache_has_item_supplier(&spatial, observer_seg, ITEM_A),
        "the observer segment's replicated cache must drop the stale ITEM_A key",
    );
    assert!(
        !cache_has_item_supplier(&spatial, supplier_seg, ITEM_A),
        "the supplier segment's own cache must drop the stale ITEM_A key",
    );

    // Re-stock the now-ITEM_B slot so it re-advertises under its new config:
    // the slot's broadcasts are now ITEM_B, so the scatter re-populates the
    // per-segment caches with ITEM_B while the stale ITEM_A key must STAY
    // gone (the slot never re-advertises ITEM_A). (The carrier scrub — which
    // prevents a parked ITEM_A update re-entering the *network* cache one
    // tick post-commit — is pinned by the queues.rs carrier-scrub unit test;
    // this per-segment assertion does not observe the network cache.)
    let supplier_station = StationRef {
        segment: supplier_seg,
        local: StationId::new(0),
    };
    station_slot_add_items_via_queue(&mut universe, supplier_station, StationSlotId(0), 100);
    tick_until_cached(&mut spatial, &mut universe, observer_seg, ITEM_B, 30);
    assert!(
        !cache_has_item_supplier(&spatial, observer_seg, ITEM_A),
        "the stale ITEM_A key never returns after the slot re-advertises as ITEM_B",
    );
}

/// Station removal: tombstoning a supplier station whose segment
/// survives scrubs the ghost from every per-segment cache (the
/// `consume_structural` funnel) — the pre-existing gap that otherwise
/// leaves `has_potential_supplier` matching a non-existent supplier
/// forever.
#[test]
fn station_removal_scrubs_ghost_supplier_from_per_segment_caches() {
    let (mut universe, world, power_node, power_net) =
        super::super::common::setup_powered_world_sequential(100_000);
    let mut spatial = SpatialSim::new();
    let drone_net = spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node,
        power_net,
        drone_net,
        ITEM_A,
        SUPPLIER_COORDS,
        100,
        cfg,
    );
    let observer_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net,
        drone_net,
        ITEM_C,
        GlobalPosition::at_origin(50, 0),
        cfg,
    );

    tick_until_cached(&mut spatial, &mut universe, observer_seg, ITEM_A, 30);

    // Remove the supplier station (its segment survives) via the PAIRED
    // commit → `consume_structural`.
    let mut batch = SegmentMutationBatch::new();
    batch.remove_station(StationId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, supplier_seg, batch)
        .expect("supplier segment present")
        .expect("station removal commits");

    assert!(
        !cache_has_item_supplier(&spatial, observer_seg, ITEM_A),
        "the ghost supplier must be scrubbed from the observer's replicated cache",
    );
    assert!(
        !cache_has_item_supplier(&spatial, supplier_seg, ITEM_A),
        "the ghost supplier must be scrubbed from the surviving supplier segment's own cache",
    );
}

/// Segment/world removal: removing the supplier's world scrubs the
/// removed world's suppliers from **surviving** segments' replicated
/// caches (the new surviving-segment walk in `remove_world_cache`),
/// following the production `UniverseOp::RemoveWorld` order (cascade then
/// cache drop).
#[test]
fn world_removal_scrubs_surviving_segment_caches() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let world_a = universe.add_world(WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
    let (a_node, a_net) = add_power_network_in(&mut universe, world_a, 100_000);
    let (_b_node, b_net) = add_power_network_in(&mut universe, world_b, 100_000);
    let drone_net = spatial.add_drone_network();

    let _supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world_a,
        SegmentId::new(0, 0),
        a_node,
        a_net,
        drone_net,
        ITEM_A,
        SUPPLIER_COORDS,
        100,
        cfg,
    );
    // A surviving segment in world B — its replicated cache picks up the
    // world-A supplier via the universe-wide scatter.
    let surviving_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world_b,
        SegmentId::new(1, 0),
        b_net,
        drone_net,
        ITEM_C,
        GlobalPosition::at_origin(100, 0),
        cfg,
    );

    tick_until_cached(&mut spatial, &mut universe, surviving_seg, ITEM_A, 30);

    // Remove world A (production order: cascade clears the network caches,
    // then the cache drop runs the surviving-segment scrub).
    spatial.cascade_drone_state_for_removed_world(&universe, world_a);
    spatial.remove_world_cache(&mut universe, world_a);

    assert!(
        !cache_has_item_supplier(&spatial, surviving_seg, ITEM_A),
        "the surviving world-B cache must drop the removed world-A supplier",
    );
}

/// Via `SetStationSlotMode`: flipping a supply slot off Supply
/// (Supply→Demand) strands its advertisement (the slot stops
/// broadcasting), so the scrub must drop it from every per-segment cache
/// — and, with no re-advertise, it stays gone. Exercises the `SetMode`
/// arm of the `slot_config_changes` channel (vs the `SetItemType` arm).
#[test]
fn mode_change_off_supply_scrubs_stale_supplier_from_per_segment_caches() {
    let (mut universe, world, power_node, power_net) =
        super::super::common::setup_powered_world_sequential(100_000);
    let mut spatial = SpatialSim::new();
    let drone_net = spatial.add_drone_network();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        power_node,
        power_net,
        drone_net,
        ITEM_A,
        SUPPLIER_COORDS,
        100,
        cfg,
    );
    let observer_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        power_net,
        drone_net,
        ITEM_C,
        GlobalPosition::at_origin(50, 0),
        cfg,
    );

    tick_until_cached(&mut spatial, &mut universe, observer_seg, ITEM_A, 30);

    // Flip the supply slot to Demand via the PAIRED commit (fires the config-change scrub).
    let mut batch = SegmentMutationBatch::new();
    batch.set_station_slot_mode(StationId::new(0), StationSlotId(0), SlotMode::Demand);
    // (#172 P2) retypes are scheduled-only — use the scheduled paired commit.
    spatial
        .commit_segment_batch_paired_scheduled(&mut universe, supplier_seg, batch)
        .expect("supplier segment present")
        .expect("mode change commits");

    assert!(
        !cache_has_item_supplier(&spatial, observer_seg, ITEM_A),
        "the observer's replicated cache must drop the no-longer-supplying slot",
    );
    assert!(
        !cache_has_item_supplier(&spatial, supplier_seg, ITEM_A),
        "the supplier's own cache must drop the no-longer-supplying slot",
    );

    // A slot flipped off Supply never re-advertises ITEM_A; the key stays gone.
    for _ in 0..15 {
        spatial.tick(&mut universe);
    }
    assert!(
        !cache_has_item_supplier(&spatial, observer_seg, ITEM_A),
        "a slot flipped off Supply never re-advertises; the stale key stays scrubbed",
    );
}

/// On a CLIENT MIRROR: the surviving-segment scrub runs symmetrically
/// on a mirror. A mirror runs no scheduler and skips the server's station
/// cascade, so its `RemoveWorld` apply reaches the surviving-segment scrub
/// only through `remove_world_cache` — pinning the lockstep symmetry of
/// the per-segment cache invalidation (the demand-gen caches converge
/// per-key on both peers).
#[test]
fn mirror_world_removal_scrubs_surviving_segment_caches() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new_client_mirror();
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let world_a = universe.add_world(WorldCoords::default());
    let world_b = universe.add_world(WorldCoords::new(1, 0, 0));
    let (a_node, a_net) = add_power_network_in(&mut universe, world_a, 100_000);
    let (_b_node, b_net) = add_power_network_in(&mut universe, world_b, 100_000);
    let drone_net = spatial.add_drone_network();

    let _supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world_a,
        SegmentId::new(0, 0),
        a_node,
        a_net,
        drone_net,
        ITEM_A,
        SUPPLIER_COORDS,
        100,
        cfg,
    );
    let surviving_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world_b,
        SegmentId::new(1, 0),
        b_net,
        drone_net,
        ITEM_C,
        GlobalPosition::at_origin(100, 0),
        cfg,
    );

    tick_until_cached(&mut spatial, &mut universe, surviving_seg, ITEM_A, 30);

    // Mirror RemoveWorld: the server-authoritative cascade is skipped; only
    // the cache drop runs, which performs the surviving-segment scrub.
    spatial.remove_world_cache(&mut universe, world_a);

    assert!(
        !cache_has_item_supplier(&spatial, surviving_seg, ITEM_A),
        "a client mirror must scrub the removed world's supplier from surviving caches too",
    );
}

/// GH #166 (codex DIFF must-fix): a station removed BEFORE its drone
/// network is created must NOT be resurrected into the per-network coord
/// registry by the network-create backfill. Removal clears the station's
/// spatial network membership (`clear_network_membership`), so the
/// backfill's `network_id == N` filter skips the dead slot — no stale,
/// never-dropped registry entry.
#[test]
fn backfill_skips_station_removed_before_network() {
    use factory_core::drone::{StationConfig, StationSlotConfig};
    use factory_core::logistics::{ConnectionBufferArrays, RouterArrays, Storage};
    use factory_core::production::FactoryArrays;
    use factory_core::world::StationSpec;
    use factory_core::world::segment::Segment;
    use factory_spatial_types::DroneModeConfig;
    use factory_types::DroneNetworkId;

    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let seg_id = SegmentId::new(0, 0);
    spatial
        .add_segment(
            &mut universe,
            world,
            Segment::with_id(
                seg_id,
                vec![],
                FactoryArrays::new(),
                RouterArrays::new(),
                vec![Storage::new(100, cfg)],
                ConnectionBufferArrays::new(),
                vec![],
            ),
        )
        .unwrap();

    // `DroneNetworkId(0)` is the deterministic first-network id, named by
    // the station before the network exists (deferred reference).
    let net = DroneNetworkId(0);
    let mut add = SegmentMutationBatch::new();
    add.add_station(StationSpec {
        config: StationConfig::new(vec![StationSlotConfig::supply(ITEM_A, 100, false)], cfg),
        coordinates: GlobalPosition::at_origin(7, 0),
        network_id: net,
        power_network_id: None,
        local_drones: DroneModeConfig::new(1),
        global_drones: DroneModeConfig::default(),
    });
    spatial
        .commit_segment_batch_paired(&mut universe, seg_id, add)
        .unwrap()
        .unwrap();

    // Remove it — still before the network exists.
    let mut rm = SegmentMutationBatch::new();
    rm.remove_station(StationId::new(0));
    spatial
        .commit_segment_batch_paired(&mut universe, seg_id, rm)
        .unwrap()
        .unwrap();

    // Create the network: the backfill must NOT resurrect the dead station.
    let created = spatial.add_drone_network();
    assert_eq!(created, net, "deterministic first-network id");

    let (_id, net_arc) = spatial
        .drone_networks_iter()
        .next()
        .expect("the network was created");
    let n = net_arc.lock().expect("drone network lock");
    assert_eq!(
        n.station_coords(StationRef::new(seg_id, StationId::new(0))),
        None,
        "a station removed before its network is created is not backfilled",
    );
}
