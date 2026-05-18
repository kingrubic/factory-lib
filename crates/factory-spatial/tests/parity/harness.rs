//! Golden record/compare plumbing for the parity harness.
//!
//! A golden file (`tests/parity/goldens/<name>.txt`) holds:
//! ```text
//! wake <hex u64>           # wake_traj rolling hash (behavior oracle)
//! state_chain <hex u64>    # chained hash of the whole state_traj
//! <hex u64>                # per-tick state_hash, tick 0
//! <hex u64>                # per-tick state_hash, tick 1
//! ...
//! ```
//! `PARITY_RECORD=1` (re)writes goldens instead of asserting.

#![allow(dead_code)]

use std::fmt::Write as _;
use std::path::PathBuf;

use factory_core::utils::wake_trace;
use factory_core::world::Universe;
use factory_spatial::SpatialSim;

/// One recorded run: the wake-event rolling hash plus the per-tick
/// `state_hash` sequence.
pub struct Trajectory {
    pub wake_traj: u64,
    pub state_traj: Vec<u64>,
}

impl Trajectory {
    /// Chained xxh3 of the whole per-tick state sequence (compact summary;
    /// the per-tick vector is still stored for divergence pin-pointing).
    fn state_chain(&self) -> u64 {
        let mut acc: u64 = 0x9e37_79b9_7f4a_7c15;
        for h in &self.state_traj {
            let mut buf = [0u8; 16];
            buf[..8].copy_from_slice(&acc.to_le_bytes());
            buf[8..].copy_from_slice(&h.to_le_bytes());
            acc = xxhash_rust::xxh3::xxh3_64(&buf);
        }
        acc
    }
}

/// Runs `ticks` iterations of a freshly built universe paired with its
/// `SpatialSim`, invoking `between(universe, spatial, tick)` *before*
/// each `spatial.tick(&mut universe)` (for mid-run mutations), and
/// captures `(state_traj, wake_traj)`.
///
/// factory-spatial Step 5c-ii: `Universe::run`/`state_hash` moved to
/// `SpatialSim::tick`/`SpatialSim::state_hash`. The paired `SpatialSim`
/// is supplied by the caller (one per scenario, persistent across the
/// scenario's ticks) so drone state survives between ticks exactly as
/// the pre-move single-`Universe` oracle did — a pure call-path
/// retarget, byte-identical behavior.
///
/// The wake recorder is process-global (wakes fire on pool worker threads),
/// so `reset()` is called first and the scenario must run to completion
/// before another scenario starts (nextest runs each test in its own
/// process, so cross-test bleed is not a concern).
pub fn record(
    mut universe: Universe,
    mut spatial: SpatialSim,
    ticks: u32,
    mut between: impl FnMut(&mut Universe, &mut SpatialSim, u32),
) -> Trajectory {
    wake_trace::reset();
    let mut state_traj = Vec::with_capacity(ticks as usize);
    for tick in 0..ticks {
        // Stamp the recorder with the universe's real current tick so wakes
        // fired by mid-run mutations in `between` (e.g. station-removal
        // cascade) are attributed to the applying tick. `tick()` re-stamps
        // the same value at entry.
        wake_trace::set_current_tick(universe.current_tick());
        between(&mut universe, &mut spatial, tick);
        spatial.tick(&mut universe);
        state_traj.push(spatial.state_hash(&universe));
    }
    Trajectory {
        wake_traj: wake_trace::rolling_hash(),
        state_traj,
    }
}

fn golden_path(name: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("tests");
    p.push("parity");
    p.push("goldens");
    p.push(format!("{name}.txt"));
    p
}

fn serialize(traj: &Trajectory) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "wake {:016x}", traj.wake_traj);
    let _ = writeln!(s, "state_chain {:016x}", traj.state_chain());
    for h in &traj.state_traj {
        let _ = writeln!(s, "{h:016x}");
    }
    s
}

struct Golden {
    wake_traj: u64,
    state_chain: u64,
    state_traj: Vec<u64>,
}

fn parse(text: &str) -> Golden {
    let mut lines = text.lines();
    let wake_line = lines.next().expect("golden missing wake line");
    let wake_traj =
        u64::from_str_radix(wake_line.strip_prefix("wake ").expect("bad wake line"), 16)
            .expect("bad wake hex");
    let chain_line = lines.next().expect("golden missing state_chain line");
    let state_chain = u64::from_str_radix(
        chain_line
            .strip_prefix("state_chain ")
            .expect("bad state_chain line"),
        16,
    )
    .expect("bad state_chain hex");
    let state_traj = lines
        .filter(|l| !l.trim().is_empty())
        .map(|l| u64::from_str_radix(l.trim(), 16).expect("bad state hex"))
        .collect();
    Golden {
        wake_traj,
        state_chain,
        state_traj,
    }
}

/// Asserts `traj` against the committed golden for `name`, or (re)writes the
/// golden when `PARITY_RECORD=1` / the file is absent.
///
/// * `wake_traj` mismatch ⇒ hard failure: a byte-identical-**behavior**
///   divergence (missed/extra/mistimed wake). This is NEVER a valid
///   re-baseline through Step 5 — it means the refactor changed behavior.
/// * `state_traj` mismatch ⇒ failure pinned to the first divergent tick.
///   Re-baseline (re-run with `PARITY_RECORD=1`) is allowed ONLY when the
///   step *intentionally* changed the rkyv/snapshot layout, and that intent
///   must be stated in the step's commit message.
pub fn assert_or_record(name: &str, traj: &Trajectory) {
    let path = golden_path(name);
    let record = std::env::var("PARITY_RECORD").is_ok() || !path.exists();

    if record {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).expect("create goldens dir");
        }
        std::fs::write(&path, serialize(traj)).expect("write golden");
        eprintln!(
            "parity: RECORDED golden `{name}` (wake={:016x}, state_chain={:016x}, ticks={})",
            traj.wake_traj,
            traj.state_chain(),
            traj.state_traj.len()
        );
        return;
    }

    let golden = parse(&std::fs::read_to_string(&path).expect("read golden"));

    assert_eq!(
        traj.wake_traj, golden.wake_traj,
        "wake_traj DIVERGED for `{name}` (got {:016x}, golden {:016x}). \
         This is a byte-identical-BEHAVIOR break (missed/extra/mistimed wake) \
         — NOT a valid re-baseline. The refactor changed simulation behavior.",
        traj.wake_traj, golden.wake_traj
    );

    if traj.state_traj != golden.state_traj {
        let first = traj
            .state_traj
            .iter()
            .zip(golden.state_traj.iter())
            .position(|(a, b)| a != b);
        match first {
            Some(t) => panic!(
                "state_traj DIVERGED for `{name}` at tick {t}: got {:016x}, golden {:016x}. \
                 Re-baseline (PARITY_RECORD=1) ONLY if this step intentionally changed \
                 rkyv/snapshot layout (state it in the commit); otherwise it is a behavior bug.",
                traj.state_traj[t], golden.state_traj[t]
            ),
            None => panic!(
                "state_traj length differs for `{name}`: got {} ticks, golden {} ticks",
                traj.state_traj.len(),
                golden.state_traj.len()
            ),
        }
    }

    assert_eq!(
        traj.state_chain(),
        golden.state_chain,
        "state_chain mismatch for `{name}` despite equal per-tick vectors (golden corrupt?)"
    );
}
