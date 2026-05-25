//! Standing regression gate for the closed-core boundary.
//!
//! Post-GH #112: `factory-core` has NO `factory-spatial` edge — NORMAL
//! or DEV. The 5c-ii Option-A dev-dep that previously qualified this
//! gate with `-e normal` was retired by #112 (the 7 drone-aware
//! `factory-core/tests/**` files relocated to `factory-spatial/tests/`,
//! the 29 drone-free files refactored to drive ticks via core's pub
//! closed-tick seams, and the 3 `factory-core/examples/` benchmarks
//! relocated to `factory-spatial/examples/`). `factory-spatial-types`
//! (the 4b leaf) and `factory-spatial-protocol` remain allowed; only
//! the driver crate `factory-spatial` is forbidden — on every edge
//! type, NORMAL or DEV. This `#[test]` turns the one-off `cargo tree`
//! proof into an automated gate (the pre-commit hook runs the suite,
//! so it doubles as CI).

#[test]
fn factory_core_has_no_factory_spatial_edge() {
    let out = std::process::Command::new(env!("CARGO"))
        .args([
            "tree",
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
    // any edge (NORMAL or DEV). `--prefix none` makes each line start
    // with the crate name, so the exact-match `n == "factory-spatial"`
    // cleanly distinguishes the driver crate from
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
        "factory-core has a dependency on factory-spatial (closed-core \
         boundary broken):\n{}",
        tree
    );
}
