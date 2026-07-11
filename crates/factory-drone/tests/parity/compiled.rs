//! Compiled-mode parity scenario.
//!
//! Locks the per-tick `state_hash` trajectory of a segment that is **compiled
//! via the wire op mid-scenario, saved/restored mid-scenario, then run on** —
//! so byte-identity of the whole compiled-mode feature is oracle-enforced.
//! With `compiled_state` now in the `Segment` rkyv archive (and therefore
//! in `state_hash`), a future change that perturbs the compiled-state layout or
//! its per-tick evolution — even one internally consistent enough to slip past
//! the live save/restore comparisons in `world::snapshot` — surfaces here as a
//! `state_traj` divergence. `wake_traj` stays the behavior oracle.
//!
//! Topology: the proven balanced deep chain from `compiled_mode.rs`'s T1
//! (`source(RAW) → procA(RAW→MID) → procB(MID→GOO) → procC(GOO→FIN) → storage`,
//! all cycles 5, unpowered so `run_compiled` skips the brownout gate).
//! `procA`/`procB` are genuine frozen intermediates; `source`/`procC` are
//! executed. A single drone-free segment in a bare world — `SpatialSim` drives
//! it with no flights.

use super::harness::{assert_or_record, record};

use factory_core::utils::{FactoryBuilder, SegmentBuilder};
use factory_core::world::{SegmentMutationBatch, Universe, UniverseSnapshot};
use factory_drone::SpatialSim;
use factory_spatial::WorldCoords;
use factory_types::{ItemType, SegmentId};

const RAW: ItemType = 20;
const MID: ItemType = 21;
const GOO: ItemType = 22;
const FIN: ItemType = 23;
const CYCLE: u16 = 5;

const TOTAL_TICKS: u32 = 100;
/// Prime long enough that the 4-deep chain has filled and is cleanly cycling,
/// with every executed factory strictly mid-cycle at `COMPILE_TICK`.
const COMPILE_TICK: u32 = 50;
/// Save/restore while compiled — the restored segment must stay compiled
/// (restore trusts the serialized `compiled_state` + recomputes the horizon).
const SAVE_TICK: u32 = 65;
/// Decompile back to interpreted; the frozen set wakes and execution resumes.
const DECOMPILE_TICK: u32 = 80;

/// Builds the unpowered balanced deep chain as the sole segment of a bare
/// world, driven by a drone-free `SpatialSim`.
fn build_compiled_deep_chain(thread_count: usize) -> (Universe, SpatialSim, SegmentId) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(RAW, 1, CYCLE))
        .factory(FactoryBuilder::processor(
            vec![(RAW, 1)],
            vec![(MID, 1)],
            CYCLE,
        ))
        .factory(FactoryBuilder::processor(
            vec![(MID, 1)],
            vec![(GOO, 1)],
            CYCLE,
        ))
        .factory(FactoryBuilder::processor(
            vec![(GOO, 1)],
            vec![(FIN, 1)],
            CYCLE,
        ))
        .storage(1000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factories(2, 0, 3, 0)
        .connect_factory_to_storage(3, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    (universe, spatial, seg_id)
}

/// Records the compile → compiled-run → save/restore → run-on → decompile
/// lifecycle against the `name` golden.
fn run_compiled_scenario(thread_count: usize, name: &str) {
    let (universe, spatial, seg_id) = build_compiled_deep_chain(thread_count);

    let traj = record(universe, spatial, TOTAL_TICKS, |u, s, tick| {
        if tick == COMPILE_TICK {
            // Compile via the wire op (real apply path: categorize →
            // trailing compile category → apply-last). The paired commit
            // applies it between ticks.
            let mut batch = SegmentMutationBatch::new();
            batch.compile_segment(false);
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("primed deep chain must compile");
            assert!(
                is_compiled(u, seg_id),
                "segment must be compiled after the CompileSegment op at tick {tick}"
            );
        }
        if tick == SAVE_TICK {
            assert!(
                is_compiled(u, seg_id),
                "segment must still be compiled at the save tick {tick}"
            );
            // Full rkyv save/restore round-trip: proves the compiled_state
            // bytes serialize + deserialize, and that restore trusts them
            // (recompute horizon, keep compiled — never silently decompile).
            let snapshot = u.snapshot();
            let spatial_snap = s.spatial_snapshot(u);
            let bytes =
                rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("snapshot rkyv serialize");
            let restored_snapshot =
                rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
                    .expect("snapshot rkyv deserialize");
            *u = Universe::from_snapshot(restored_snapshot);
            let mut restored_spatial = SpatialSim::new();
            restored_spatial.apply_spatial_snapshot(spatial_snap);
            *s = restored_spatial;
            assert!(
                is_compiled(u, seg_id),
                "restored segment must remain compiled at tick {tick}"
            );
        }
        if tick == DECOMPILE_TICK {
            let mut batch = SegmentMutationBatch::new();
            batch.decompile_segment();
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("decompile op never fails");
            assert!(
                !is_compiled(u, seg_id),
                "segment must be interpreted after the DecompileSegment op at tick {tick}"
            );
        }
    });

    assert_or_record(name, &traj);
}

fn is_compiled(universe: &Universe, seg_id: SegmentId) -> bool {
    universe
        .segment(seg_id)
        .expect("segment exists")
        .lock()
        .expect("segment lock")
        .is_compiled()
}

// ---------------------------------------------------------------------------
// Fluid-chain compiled scenario
// ---------------------------------------------------------------------------
//
// A boiler-style item chain with a WATER-coupled frozen intermediate
// (`source(RAW) → mid(RAW→MID, WATER in) → exit(MID→FIN) → storage`), funded by
// a passive WATER source at `S == C`. Locks the per-tick `state_hash`
// trajectory of the whole compiled-fluid lifecycle — compile via wire op →
// run compiled (fluid frozen) → save/restore while compiled → decompile (fluid
// delivery-counter rebase) → resume interpreted. Because `fluid_networks` and
// the fluid buffer SoA ride the `Segment` rkyv archive (and therefore
// `state_hash`), any perturbation of the compiled-fluid freeze, the rebase
// arithmetic, or the fluid archive layout surfaces here as a `state_traj`
// divergence. Additive golden — existing goldens are byte-identical.

const WATER: factory_types::FluidType = 70;

/// Builds the unpowered fluid boiler chain as the sole segment of a bare world.
fn build_compiled_fluid_chain(thread_count: usize) -> (Universe, SpatialSim, SegmentId) {
    use factory_types::{FactoryId, FactoryRef};

    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::source(RAW, 1, CYCLE))
        .factory(
            FactoryBuilder::processor(vec![(RAW, 1)], vec![(MID, 1)], CYCLE)
                .with_fluid_input(WATER, 100, 5000), // C = 20 mB/tick
        )
        .factory(FactoryBuilder::processor(
            vec![(MID, 1)],
            vec![(FIN, 1)],
            CYCLE,
        ))
        .storage(100_000, cfg)
        .connect_factories(0, 0, 1, 0)
        .connect_factories(1, 0, 2, 0)
        .connect_factory_to_storage(2, 0)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();

    // Source-funded WATER network on the middle (frozen) intermediate.
    let mid = FactoryRef::new(seg_id, FactoryId::new(1));
    let (node, net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(net, 100_000).unwrap();
    universe.add_fluid_to_pool(net, 50_000).unwrap();
    let src = universe.add_passive_fluid_source(seg_id, 20).unwrap(); // S == C
    universe
        .attach_passive_fluid_source(seg_id, src, node.local)
        .unwrap();
    universe.attach_fluid_input_to_network(mid, 0, net).unwrap();

    (universe, spatial, seg_id)
}

/// Records the compile → compiled-run → save/restore → run-on → decompile
/// lifecycle of the fluid chain against the `name` golden. Same lifecycle ticks
/// as `run_compiled_scenario`; the fluid boiler is depth-3 so it compiles at
/// the same `COMPILE_TICK`.
fn run_compiled_fluid_scenario(thread_count: usize, name: &str) {
    let (universe, spatial, seg_id) = build_compiled_fluid_chain(thread_count);

    let traj = record(universe, spatial, TOTAL_TICKS, |u, s, tick| {
        if tick == COMPILE_TICK {
            let mut batch = SegmentMutationBatch::new();
            batch.compile_segment(false);
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("primed fluid boiler must compile");
            assert!(
                is_compiled(u, seg_id),
                "fluid segment must be compiled after the CompileSegment op at tick {tick}"
            );
        }
        if tick == SAVE_TICK {
            assert!(
                is_compiled(u, seg_id),
                "fluid segment must still be compiled at the save tick {tick}"
            );
            let snapshot = u.snapshot();
            let spatial_snap = s.spatial_snapshot(u);
            let bytes =
                rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("snapshot rkyv serialize");
            let restored_snapshot =
                rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
                    .expect("snapshot rkyv deserialize");
            *u = Universe::from_snapshot(restored_snapshot);
            let mut restored_spatial = SpatialSim::new();
            restored_spatial.apply_spatial_snapshot(spatial_snap);
            *s = restored_spatial;
            assert!(
                is_compiled(u, seg_id),
                "restored fluid segment must remain compiled at tick {tick}"
            );
        }
        if tick == DECOMPILE_TICK {
            let mut batch = SegmentMutationBatch::new();
            batch.decompile_segment();
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("decompile op never fails");
            assert!(
                !is_compiled(u, seg_id),
                "fluid segment must be interpreted after the DecompileSegment op at tick {tick}"
            );
        }
    });

    assert_or_record(name, &traj);
}

// ---------------------------------------------------------------------------
// Sticky-intent compile scenario (deterministic auto-recompile)
// ---------------------------------------------------------------------------
//
// A storage-fed converter (`storage0(RAW) → proc0(RAW→FIN) → storage1`) is
// compiled STICKY, its reservoir is emptied to force a `SourceInputDepleted`
// decompile, saved/restored while decompiled, then replenished — and the sticky
// attempt pass recompiles it deterministically at the next cadence tick. Because
// the `compile_intent` field rides the `Segment` rkyv archive (and therefore
// `state_hash`), the whole self-heal lifecycle is byte-identity-enforced across
// seq/par4 AND the save/restore straddle. The parity harness drives `SpatialSim`
// directly (no embedder), so the callback calls `attempt_sticky_recompiles`
// itself every tick — the pinned pre-`CompositionDriver::run` position.

const STICKY_COMPILE_TICK: u32 = 40;
/// Empty the reservoir (exempt `StoragePull`) so the next completer aborts
/// `SourceInputDepleted` — a deterministic decompile a few ticks later.
const STICKY_DRAIN_TICK: u32 = 42;
/// Save/restore straddling the decompiled window; the restored segment inherits
/// `intent + !compiled + the universe cursor`, so it recompiles at the same tick.
const STICKY_SAVE_TICK: u32 = 55;
/// Replenish before the recompile cadence so the gate's input-availability
/// pre-check passes.
const STICKY_REPLENISH_TICK: u32 = 58;
/// The self-heal cadence tick for segment index 0 (`64 % 32 == 0`).
const STICKY_RECOMPILE_TICK: u32 = 64;

fn build_sticky_converter(thread_count: usize) -> (Universe, SpatialSim, SegmentId) {
    let mut universe = if thread_count == 1 {
        Universe::new_sequential()
    } else {
        Universe::new_with_threads(thread_count)
    };
    let mut spatial = SpatialSim::new();
    let world = universe.add_world(WorldCoords::default());
    let cfg = universe.add_slot_limit_config(factory_core::logistics::SlotLimitConfig::unlimited());

    let segment = SegmentBuilder::new()
        .factory(FactoryBuilder::processor(
            vec![(RAW, 1)],
            vec![(FIN, 1)],
            CYCLE,
        ))
        .storage_with_items(cfg, RAW, 200)
        .storage(1000, cfg)
        .connect_storage_to_factory(0, 0, 0)
        .connect_factory_to_storage(0, 1)
        .build_for_world(&universe, world);

    let seg_id = spatial.add_segment(&mut universe, world, segment).unwrap();
    assert_eq!(seg_id.index, 0, "cadence constants assume segment index 0");
    (universe, spatial, seg_id)
}

fn run_sticky_scenario(thread_count: usize, name: &str) {
    use factory_core::logistics::Stack;
    use factory_core::world::CompileIntent;
    use factory_types::StorageId;

    let (universe, spatial, seg_id) = build_sticky_converter(thread_count);

    let traj = record(universe, spatial, TOTAL_TICKS, |u, s, tick| {
        if tick == STICKY_COMPILE_TICK {
            let mut batch = SegmentMutationBatch::new();
            batch.compile_segment(true);
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("primed converter must compile");
            assert!(is_compiled(u, seg_id));
            assert_eq!(
                u.segment_compile_intent(seg_id),
                Some(CompileIntent::Sticky)
            );
        }
        if tick == STICKY_DRAIN_TICK {
            // Exempt pull: empties the reservoir WITHOUT decompiling.
            let mut batch = SegmentMutationBatch::new();
            batch.storage_pull(StorageId::new(0), 1000, 200);
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("exempt pull commits");
        }
        if tick == STICKY_SAVE_TICK {
            assert!(
                !is_compiled(u, seg_id),
                "the emptied reservoir must have decompiled the segment by the save tick"
            );
            let snapshot = u.snapshot();
            let spatial_snap = s.spatial_snapshot(u);
            let bytes =
                rkyv::to_bytes::<rkyv::rancor::Error>(&snapshot).expect("snapshot rkyv serialize");
            let restored_snapshot =
                rkyv::from_bytes::<UniverseSnapshot, rkyv::rancor::Error>(&bytes)
                    .expect("snapshot rkyv deserialize");
            *u = Universe::from_snapshot(restored_snapshot);
            let mut restored_spatial = SpatialSim::new();
            restored_spatial.apply_spatial_snapshot(spatial_snap);
            *s = restored_spatial;
            assert!(!is_compiled(u, seg_id));
            assert_eq!(
                u.segment_compile_intent(seg_id),
                Some(CompileIntent::Sticky),
                "the restored segment must inherit the sticky intent"
            );
        }
        if tick == STICKY_REPLENISH_TICK {
            let mut batch = SegmentMutationBatch::new();
            batch.storage_push_stacks(StorageId::new(0), vec![Stack::new(RAW, 1000)]);
            s.commit_segment_batch_paired(u, seg_id, batch)
                .expect("segment exists")
                .expect("exempt deposit commits");
        }
        // The sticky attempt pass, at its pinned pre-tick position.
        u.attempt_sticky_recompiles();
        if tick == STICKY_RECOMPILE_TICK {
            assert!(
                is_compiled(u, seg_id),
                "the sticky segment must self-heal at its cadence tick"
            );
        }
    });

    assert_or_record(name, &traj);
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_sticky_recompile_sequential() {
    run_sticky_scenario(1, "compiled_sticky_recompile_seq");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_sticky_recompile_parallel4() {
    run_sticky_scenario(4, "compiled_sticky_recompile_par4");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_fluid_chain_sequential() {
    run_compiled_fluid_scenario(1, "compiled_fluid_chain_seq");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_fluid_chain_parallel4() {
    run_compiled_fluid_scenario(4, "compiled_fluid_chain_par4");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_deep_chain_sequential() {
    run_compiled_scenario(1, "compiled_deep_chain_seq");
}

#[cfg_attr(
    not(feature = "wake-trace"),
    ignore = "parity wake_traj oracle requires --features wake-trace (run under --all-features)"
)]
#[test]
fn compiled_deep_chain_parallel4() {
    run_compiled_scenario(4, "compiled_deep_chain_par4");
}
