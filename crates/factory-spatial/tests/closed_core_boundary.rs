//! Standing regression gate for the closed-core boundary (factory-spatial
//! Step 5e §3 / `step5-design §0` 5e row).
//!
//! The factory-spatial extraction's locked goal is that `factory-core`
//! depends on `factory-spatial` only as a **dev-dependency** (the 5c-ii
//! Option-A edge, used by the surviving non-drone `tests/**` to drive
//! ticks via `factory_spatial::SpatialSim`). On any NORMAL/build path,
//! `factory-core` must NOT reach the `factory-spatial` driver crate
//! (`factory-spatial-types` — the 4b leaf — and
//! `factory-spatial-protocol` are allowed; only the driver crate
//! `factory-spatial` is forbidden). This `#[test]` turns the one-off
//! `cargo tree` proof into an automated gate (the pre-commit hook runs
//! the suite, so it doubles as CI).

#[test]
fn factory_core_has_no_normal_factory_spatial_edge() {
    let out = std::process::Command::new(env!("CARGO"))
        .args([
            "tree",
            "-e",
            "normal",
            "-p",
            "factory-core",
            "--prefix",
            "none",
            "--no-dedupe",
        ])
        .output()
        .expect("cargo tree");
    assert!(
        out.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tree = String::from_utf8_lossy(&out.stdout);
    // `factory-spatial-types` (the 4b leaf) and `factory-spatial-protocol`
    // are allowed; the driver crate `factory-spatial` must NOT appear on
    // any NORMAL/build path. `--prefix none` makes each line start with
    // the crate name, so the exact-match `n == "factory-spatial"` cleanly
    // distinguishes the driver crate from
    // `factory-spatial-types`/`factory-spatial-protocol`.
    let offending: Vec<_> = tree
        .lines()
        .filter(|l| {
            let n = l.split_whitespace().next().unwrap_or("");
            n == "factory-spatial"
        })
        .collect();
    assert!(
        offending.is_empty(),
        "factory-core has a NORMAL-edge dependency on factory-spatial \
         (closed-core boundary broken):\n{}",
        tree
    );
}
