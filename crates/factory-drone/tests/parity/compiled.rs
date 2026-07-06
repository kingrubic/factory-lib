//! Compiled-mode parity scenario (#217 P4).
//!
//! Locks the per-tick `state_hash` trajectory of a segment that is **compiled
//! via the wire op mid-scenario, saved/restored mid-scenario, then run on** —
//! so byte-identity of the whole compiled-mode feature is oracle-enforced from
//! P4 on. With `compiled_state` now in the `Segment` rkyv archive (and therefore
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
            batch.compile_segment();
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
