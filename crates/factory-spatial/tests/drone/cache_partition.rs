//! GH #164 164-ii-a: the per-segment demand-gen supplier cache is
//! **partitioned by drone network** (`DroneQueues::supplier_caches:
//! BTreeMap<DroneNetworkId, SupplierCache>`).
//!
//! Two properties this pins:
//!
//! * **Network isolation** — a supplier on network B, cached on a segment that
//!   is a B-member, lives ONLY in that segment's network-B sub-cache. An
//!   A-network demander co-located on the same segment consults its OWN
//!   network's sub-cache (net A) and therefore never sees the net-B supplier.
//!   Under the old single shared cache the existence pre-check
//!   (`has_supplier`) would have matched it — a cross-network false positive
//!   that burned a demand request the (already network-scoped) scheduler
//!   could never fulfill.
//! * **Prune on last-member-leave** — when a segment's last live member
//!   station of a network is removed, the next capacity scatter drops that
//!   network's sub-cache (so it cannot linger in the per-world hash).

use factory_core::drone::{StationConfig, StationSlotConfig};
use factory_core::logistics::SlotLimitConfig;
use factory_core::world::mutation::SegmentMutationBatch;
use factory_core::world::{StationSpec, Universe};
use factory_spatial::SpatialSim;
use factory_spatial_types::{DroneModeConfig, GlobalPosition, WorldCoords};
use factory_types::{DroneNetworkId, ItemType, SegmentId, SlotLimitConfigId, StationId};

use super::super::common::{
    add_power_network_in, build_drone_demander_segment, build_drone_supplier_segment,
};

/// Supplied item (on network B).
const ITEM_X: ItemType = 1;
/// Item the co-located network-B demander wants — deliberately UNSUPPLIED, so
/// the B-demander never dispatches a flight; it exists only to make its
/// segment a live network-B member.
const ITEM_Y: ItemType = 2;

/// True iff `seg`'s `network`-sub-cache currently holds a supplier for `item`.
fn sub_cache_has(
    spatial: &SpatialSim,
    seg: SegmentId,
    network: DroneNetworkId,
    item: ItemType,
) -> bool {
    spatial
        .with_segment_spatial(seg, |s| {
            s.drone_queues()
                .supplier_cache(network)
                .is_some_and(|c| c.has_supplier(item, 1))
        })
        .unwrap_or(false)
}

#[test]
fn cross_network_supplier_is_isolated_from_other_network_demander() {
    let mut universe = Universe::new_sequential();
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(SlotLimitConfig::unlimited());

    let net_a = spatial.add_drone_network();
    let net_b = spatial.add_drone_network();
    assert_eq!(net_a, DroneNetworkId(0));
    assert_eq!(net_b, DroneNetworkId(1));

    // A network-B supplier of ITEM_X on its own segment.
    let (sup_node, sup_net) = add_power_network_in(&mut universe, world, 50_000);
    let supplier_seg = build_drone_supplier_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(0, 0),
        sup_node,
        sup_net,
        net_b,
        ITEM_X,
        GlobalPosition::at_origin(0, 0),
        200,
        cfg,
    );
    let _ = supplier_seg;

    // A demander segment whose slot-0 station is a network-A demander for
    // ITEM_X. `build_drone_demander_segment` gives it 2 local drones, but with
    // no net-A supplier it never matches.
    let (_dem_node, dem_net) = add_power_network_in(&mut universe, world, 50_000);
    let demander_seg = build_drone_demander_segment(
        &mut spatial,
        &mut universe,
        world,
        SegmentId::new(1, 0),
        dem_net,
        net_a,
        ITEM_X,
        GlobalPosition::at_origin(10, 0),
        cfg,
    );

    // Co-locate a network-B demander (StationId(1)) for the unsupplied ITEM_Y
    // on the SAME segment — this makes the segment a live net-B member, so the
    // scatter routes the net-B ITEM_X supplier into its net-B sub-cache.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.add_station(StationSpec {
            config: StationConfig::new(
                vec![StationSlotConfig::demand(ITEM_Y, 100)],
                SlotLimitConfigId(0),
            )
            .with_energy_buffer_capacity(1000),
            coordinates: GlobalPosition::at_origin(10, 0),
            network_id: net_b,
            power_network_id: Some(dem_net.local),
            local_drones: DroneModeConfig::default(),
            global_drones: DroneModeConfig::default(),
        });
        spatial
            .commit_segment_batch_paired(&mut universe, demander_seg, batch)
            .unwrap()
            .unwrap();
    }

    // Run past a capacity broadcast (every CAPACITY_BROADCAST_INTERVAL = 10).
    for _ in 0..15 {
        spatial.tick(&mut universe);
    }

    // The net-B ITEM_X supplier IS cached on the demander segment — in the
    // net-B sub-cache (the segment is a net-B member via the co-located
    // B-demander).
    assert!(
        sub_cache_has(&spatial, demander_seg, net_b, ITEM_X),
        "the net-B sub-cache holds the cross-segment net-B ITEM_X supplier",
    );

    // ...but the net-A sub-cache (the A-demander's OWN network) does NOT — no
    // ITEM_X supplier exists on network A, so the co-located net-B supplier is
    // invisible to the A-demander. This is the cross-network false positive
    // the partition eliminates (the old shared cache would have matched it).
    assert!(
        !sub_cache_has(&spatial, demander_seg, net_a, ITEM_X),
        "the net-A sub-cache must NOT see the net-B supplier (network isolation)",
    );

    // The behavioral consequence (emission path): with no visible net-A
    // supplier the A-demander emits NO demand request — the cross-network
    // false positive would have burned one for the (un-matchable) net-B
    // supplier. The co-located net-B demander wants the unsupplied ITEM_Y, so
    // it emits none either ⇒ the segment's pending ledger is empty.
    let pending_empty = spatial
        .with_segment_spatial(demander_seg, |s| s.pending_requests().is_empty())
        .unwrap_or(false);
    assert!(
        pending_empty,
        "the A-demander emits no demand request for the net-B-only supplier \
         (no burned cross-network demand request)",
    );

    // Prune: remove the co-located net-B demander (StationId(1)) — the
    // segment's last live net-B member. The next scatter drops the net-B
    // sub-cache so it cannot linger in the per-world hash.
    {
        let mut batch = SegmentMutationBatch::new();
        batch.remove_station(StationId::new(1));
        spatial
            .commit_segment_batch_paired(&mut universe, demander_seg, batch)
            .unwrap()
            .unwrap();
    }
    spatial.tick(&mut universe);

    let net_b_sub_cache_present = spatial
        .with_segment_spatial(demander_seg, |s| {
            s.drone_queues().supplier_cache(net_b).is_some()
        })
        .unwrap_or(false);
    assert!(
        !net_b_sub_cache_present,
        "the net-B sub-cache is pruned once its last member station leaves",
    );
}
