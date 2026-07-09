//! Apply-body tests for the spatial-tier universe-scoped op family
//! ([`SpatialSim::apply_spatial_universe_op`], GH #145).
//!
//! These exercise the shared apply body directly — the single function both
//! server and client run at `apply_at_tick` — so they cover the deterministic
//! verdicts (read-after-apply mints + the uniform no-op-warn arms) without a
//! wire harness. The lockstep-replication + resync coverage lives in the
//! `factory-server` / `factory-host` integration tests.

use factory_core::world::Universe;
use factory_drone::SpatialSim;
use factory_drone::TransportCostConfig;
use factory_drone::mutation::SpatialUniverseOp;
use factory_spatial::WorldCoords;
use factory_types::{DroneNetworkId, TransportCostConfigId};

/// A `SpatialSim` seeded with one default drone network (id 0) referencing a
/// default transport-cost config (id 0), paired with a one-world `Universe`.
fn seeded() -> (Universe, SpatialSim) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(factory_spatial::WorldCoords::default());
    let net = spatial.add_drone_network();
    assert_eq!(net, DroneNetworkId(0));
    assert_eq!(spatial.transport_cost_registry().len(), 1);
    (universe, spatial)
}

/// A distinct (non-default) config so replaces are observable.
fn distinct_config() -> TransportCostConfig {
    TransportCostConfig {
        local_static_ticks: 4242,
        ..Default::default()
    }
}

#[test]
fn add_transport_cost_config_op_mints_len_and_appends() {
    let (universe, mut spatial) = seeded();
    let cfg = distinct_config();
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddTransportCostConfig {
            config: cfg.clone(),
        },
    );
    // Minted `registry.len()` == id 1 (read-after-apply); readable + equal.
    assert_eq!(spatial.transport_cost_registry().len(), 2);
    assert_eq!(
        spatial
            .transport_cost_registry()
            .try_get(TransportCostConfigId(1)),
        Some(&cfg),
    );
}

#[test]
fn add_drone_network_op_mints_next_id_and_sets_config() {
    let (universe, mut spatial) = seeded();
    // Register config 1 first (the read-after-apply discipline: a network must
    // name an already-applied config).
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddTransportCostConfig {
            config: distinct_config(),
        },
    );
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(1),
        },
    );
    // Minted the next drone-network id (1), fresh generation 0, referencing
    // config 1.
    assert_eq!(spatial.drone_network_count(), 2);
    assert_eq!(spatial.drone_network_generations(), &[0, 0]);
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(1)),
    );
}

#[test]
fn set_transport_cost_config_op_replaces_in_place() {
    let (universe, mut spatial) = seeded();
    let cfg = distinct_config();
    // Valid twin: replacing the default config 0 changes it.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetTransportCostConfig {
            id: TransportCostConfigId(0),
            config: cfg.clone(),
        },
    );
    assert_eq!(
        spatial
            .transport_cost_registry()
            .try_get(TransportCostConfigId(0)),
        Some(&cfg),
    );
    // No new id minted (replace-only).
    assert_eq!(spatial.transport_cost_registry().len(), 1);
}

#[test]
fn set_drone_network_transport_cost_config_op_switches_config() {
    let (universe, mut spatial) = seeded();
    // Add config 1 so there is something to switch to.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddTransportCostConfig {
            config: distinct_config(),
        },
    );
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(0)),
        Some(TransportCostConfigId(0)),
    );
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
            network_id: DroneNetworkId(0),
            generation: 0,
            config_id: TransportCostConfigId(1),
        },
    );
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(0)),
        Some(TransportCostConfigId(1)),
    );
}

/// The uniform no-op-warn arms: an out-of-bounds config id (on `Set` and on
/// `AddDroneNetwork`) and a stale network generation each mutate nothing and
/// never panic. Bidirectional: the valid twins above prove the arms are not
/// vacuously no-oping everything.
#[test]
fn apply_noops_on_invalid_refs_without_panicking() {
    let (universe, mut spatial) = seeded();
    let regs_before = spatial.transport_cost_registry().len();
    let nets_before = spatial.drone_network_count();
    let cfg0_before = spatial
        .transport_cost_registry()
        .try_get(TransportCostConfigId(0))
        .cloned();

    // Out-of-bounds config id on Set → no-op (no panic, no change).
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetTransportCostConfig {
            id: TransportCostConfigId(99),
            config: distinct_config(),
        },
    );
    // Out-of-bounds config id on AddDroneNetwork → no-op (no new network).
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(99),
        },
    );
    // Stale generation on the network ref → no-op (network 0 is generation 0).
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
            network_id: DroneNetworkId(0),
            generation: 7,
            config_id: TransportCostConfigId(0),
        },
    );
    // Missing network id → no-op.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
            network_id: DroneNetworkId(5),
            generation: 0,
            config_id: TransportCostConfigId(0),
        },
    );

    assert_eq!(spatial.transport_cost_registry().len(), regs_before);
    assert_eq!(spatial.drone_network_count(), nets_before);
    assert_eq!(
        spatial
            .transport_cost_registry()
            .try_get(TransportCostConfigId(0))
            .cloned(),
        cfg0_before,
    );
    // The network's config link is untouched by the stale/missing refs.
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(0)),
        Some(TransportCostConfigId(0)),
    );
}

// =============================================================================
// RemoveDroneNetwork apply arm + free-list-faithful install mint-parity
// =============================================================================

/// Remove → re-add re-mints the SAME id with a BUMPED
/// generation via the shared apply body — the read-after-apply mint every peer
/// reproduces from universe-universal state (map occupancy + free set +
/// sidecar). Bidirectional:
/// the add before the remove proves the id space actually grew first.
#[test]
fn remove_then_readd_remints_same_id_with_bumped_generation() {
    let (universe, mut spatial) = seeded();
    // Grow the id space so the removed slot is an interior one: add network 1.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(0),
        },
    );
    assert_eq!(spatial.drone_network_count(), 2);
    assert_eq!(spatial.drone_network_generations(), &[0, 0]);

    // Remove network 1 (generation 0 — the fresh mint).
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(1),
            generation: 0,
        },
    );
    assert_eq!(spatial.drone_network_count(), 1);
    // The freed slot's generation is NOT bumped at remove — only on reuse.
    assert_eq!(spatial.drone_network_generations(), &[0, 0]);
    assert_eq!(spatial.drone_network_config_id(DroneNetworkId(1)), None);

    // Re-add: the DroneNetAlloc lowest-freed-index mint reuses slot 1 and bumps
    // its generation to 1 (the wire-ABA sidecar) — read-after-apply.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(0),
        },
    );
    assert_eq!(spatial.drone_network_count(), 2);
    assert_eq!(
        spatial.drone_network_generations(),
        &[0, 1],
        "the reused slot's generation bumps on re-add (the ABA gate)",
    );
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(0)),
    );
}

/// The wire-ABA generation gate: after a remove → re-add, a `RemoveDroneNetwork` /
/// `SetDroneNetworkTransportCostConfig` carrying the STALE (pre-remove)
/// generation is a no-op on both peers; the CURRENT generation applies.
/// Bidirectional (the current-gen op mutates observably).
#[test]
fn remove_aba_gate_rejects_stale_generation() {
    let (universe, mut spatial) = seeded();
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(0),
        },
    );
    // Remove + re-add slot 1 so its generation is now 1.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(1),
            generation: 0,
        },
    );
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddDroneNetwork {
            transport_cost_config_id: TransportCostConfigId(0),
        },
    );
    assert_eq!(spatial.drone_network_generations(), &[0, 1]);

    // A stale-generation Remove (claims gen 0, current is 1) → no-op.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(1),
            generation: 0,
        },
    );
    assert_eq!(
        spatial.drone_network_count(),
        2,
        "stale-generation Remove must be a no-op (the ABA gate)",
    );

    // A stale-generation Set (claims gen 0) → no-op; the config link is unchanged.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::AddTransportCostConfig {
            config: distinct_config(),
        },
    );
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
            network_id: DroneNetworkId(1),
            generation: 0, // stale
            config_id: TransportCostConfigId(1),
        },
    );
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(0)),
        "stale-generation Set must be a no-op",
    );

    // The CURRENT generation (1) applies — the valid twin.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::SetDroneNetworkTransportCostConfig {
            network_id: DroneNetworkId(1),
            generation: 1,
            config_id: TransportCostConfigId(1),
        },
    );
    assert_eq!(
        spatial.drone_network_config_id(DroneNetworkId(1)),
        Some(TransportCostConfigId(1)),
        "current-generation Set applies",
    );
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(1),
            generation: 1,
        },
    );
    assert_eq!(
        spatial.drone_network_count(),
        1,
        "current-generation Remove applies",
    );
}

/// Remove of an already-freed / never-existed id is a deterministic no-op-warn.
#[test]
fn remove_of_absent_network_is_noop() {
    let (universe, mut spatial) = seeded();
    // Slot 1 never existed.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(1),
            generation: 0,
        },
    );
    assert_eq!(spatial.drone_network_count(), 1);
    // Remove slot 0 (valid), then remove it again (now freed) → no-op.
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(0),
            generation: 0,
        },
    );
    assert_eq!(spatial.drone_network_count(), 0);
    spatial.apply_spatial_universe_op(
        &universe,
        SpatialUniverseOp::RemoveDroneNetwork {
            network_id: DroneNetworkId(0),
            generation: 0,
        },
    );
    assert_eq!(spatial.drone_network_count(), 0);
}

/// A server-mode `SpatialSim` seeded with `n` default drone networks (ids
/// 0..n) and a paired one-world `Universe`.
fn server_with_networks(n: usize) -> (Universe, SpatialSim) {
    let mut universe = Universe::new();
    let mut spatial = SpatialSim::new();
    let _world = universe.add_world(WorldCoords::default());
    for _ in 0..n {
        spatial.add_drone_network();
    }
    assert_eq!(spatial.drone_network_count(), n);
    (universe, spatial)
}

/// The free-list-faithful install regression (**non-vacuous**):
/// remove the MIDDLE network of {0,1,2} on the server, then Full-resync a
/// mirror that ALREADY holds {0,1,2} (pre-existing capacity — the load-bearing
/// condition). Both peers must mint the same next id with the same generation.
///
/// Neuter check: the OLD in-place `clear()` + `insert()` install leaves the
/// pre-capacity mirror with an empty free list (interior hole lost) so its next
/// mint would be id 3 while the server mints id 1 — this test fails under it.
#[test]
fn full_resync_install_preserves_interior_hole_mint_parity() {
    let (server_universe, mut server) = server_with_networks(3);
    // Remove the middle slot on the server → interior hole at id 1.
    server.remove_drone_network(&server_universe, DroneNetworkId(1));
    assert_eq!(server.drone_network_count(), 2);
    let ctx = server.spatial_universe_context(&server_universe);

    // The mirror starts Running with a full {0,1,2} — capacity 3 already, so
    // the in-place install path would NOT reconstruct the interior hole.
    let (_mirror_universe, mut mirror) = {
        let mut u = Universe::new_client();
        let mut s = SpatialSim::new_client_mirror();
        let _ = u.add_world(WorldCoords::default());
        for _ in 0..3 {
            s.add_drone_network();
        }
        (u, s)
    };
    mirror.apply_spatial_universe_context(ctx);
    assert_eq!(mirror.drone_network_count(), 2);

    // Both peers mint the reused interior slot 1 with a bumped generation.
    let server_id = server.add_drone_network_with_config(TransportCostConfigId(0));
    let mirror_id = mirror.add_drone_network_with_config(TransportCostConfigId(0));
    assert_eq!(
        server_id,
        DroneNetworkId(1),
        "server reuses the interior hole"
    );
    assert_eq!(
        mirror_id, server_id,
        "mirror must mint the SAME id after a free-list-faithful install",
    );
    assert_eq!(
        mirror.drone_network_generations(),
        server.drone_network_generations(),
        "generation sidecars match ⇒ the wire-ABA gate agrees on both peers",
    );
}

/// Trailing-hole variant of the install regression: remove the HIGHEST
/// network, resync a
/// pre-capacity mirror, re-add — same mint parity. Exercises the
/// `grow_capacity_to` normalization (a trailing hole has no occupied entry to
/// imply it; the sidecar length is authoritative).
///
/// TWO trailing holes are load-bearing for non-vacuity: with a single trailing
/// hole an un-normalized install still coincides with the server (its
/// growth-append mints the same id, bumps the same sidecar slot, and lands on
/// the same capacity). With two, the ids still coincide — but the
/// un-normalized mirror's first mint leaves `capacity < sidecar.len()`, so the
/// `DroneNetAlloc` sidecar==capacity debug-assert is the oracle that fails
/// under the neuter (delete the context-seam `grow_capacity_to` and this test
/// aborts; verified). The parity asserts below then pin the normalized
/// behavior across BOTH reuse mints.
#[test]
fn full_resync_install_preserves_trailing_hole_mint_parity() {
    let (server_universe, mut server) = server_with_networks(3);
    // Two trailing holes: occupied {0}, free {1, 2}, capacity 3.
    server.remove_drone_network(&server_universe, DroneNetworkId(2));
    server.remove_drone_network(&server_universe, DroneNetworkId(1));
    assert_eq!(server.drone_network_count(), 1);
    let ctx = server.spatial_universe_context(&server_universe);

    // Pre-capacity Running mirror, like the interior twin above.
    let (_mirror_universe, mut mirror) = {
        let mut u = Universe::new_client();
        let mut s = SpatialSim::new_client_mirror();
        let _ = u.add_world(WorldCoords::default());
        for _ in 0..3 {
            s.add_drone_network();
        }
        (u, s)
    };
    mirror.apply_spatial_universe_context(ctx);
    assert_eq!(mirror.drone_network_count(), 1);

    // Both trailing holes refill in lockstep — lowest first, then the next;
    // each mint bumps the reused slot's generation identically on both peers.
    for expected in [DroneNetworkId(1), DroneNetworkId(2)] {
        let server_id = server.add_drone_network_with_config(TransportCostConfigId(0));
        let mirror_id = mirror.add_drone_network_with_config(TransportCostConfigId(0));
        assert_eq!(server_id, expected, "server refills the lowest freed slot");
        assert_eq!(mirror_id, server_id, "mirror mints in lockstep");
    }
    assert_eq!(
        mirror.drone_network_generations(),
        server.drone_network_generations(),
    );
}

/// The sidecar==capacity invariant across save/restore: a remove that
/// leaves ≥2 trailing freed slots, saved and restored, must not trip the
/// `DroneNetAlloc` sidecar/capacity debug-assert on the first post-restore add,
/// and must mint with parity against a non-restored peer. Non-vacuous in every
/// debug/test build (the assert fires without `grow_capacity_to`).
#[test]
fn snapshot_restore_preserves_sidecar_capacity_invariant() {
    let (server_universe, mut server) = server_with_networks(3);
    // Remove 1 AND 2 → occupied {0}, two trailing freed slots, capacity 3.
    server.remove_drone_network(&server_universe, DroneNetworkId(1));
    server.remove_drone_network(&server_universe, DroneNetworkId(2));
    assert_eq!(server.drone_network_count(), 1);

    // Save + restore onto a fresh driver.
    let snapshot = server.spatial_snapshot(&server_universe);
    let mut restored = SpatialSim::new();
    restored.apply_spatial_snapshot(snapshot);
    assert_eq!(restored.drone_network_count(), 1);

    // First post-restore add — must not trip the sidecar==capacity assert
    // (would panic under sanity-check without the capacity normalization) and
    // must reuse the lowest freed slot (id 1), matching the non-restored peer.
    let restored_id = restored.add_drone_network_with_config(TransportCostConfigId(0));
    let server_id = server.add_drone_network_with_config(TransportCostConfigId(0));
    assert_eq!(server_id, DroneNetworkId(1));
    assert_eq!(
        restored_id, server_id,
        "restore preserves the mint sequence"
    );
    assert_eq!(
        restored.drone_network_generations(),
        server.drone_network_generations(),
    );
}
