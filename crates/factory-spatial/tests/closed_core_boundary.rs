//! Standing regression gate for the closed-core boundary.
//!
//! Asserts that `factory-core` has no dependency on the driver crate
//! `factory-spatial` on any edge type (NORMAL or DEV). The leaf
//! `factory-spatial-types` (shared geometry + message enums) and the
//! wire-envelope `factory-spatial-protocol` remain allowed; only the
//! driver crate is forbidden, because `factory-spatial → factory-core`
//! is the only NORMAL edge in the spatial extraction and any reverse
//! edge would cycle the lib graph and break the closed-core property
//! (factory-core is a closed deterministic simulation that the
//! embedder composes with the spatial driver — if core could name
//! spatial directly, the embedder could not swap drivers without
//! recompiling core). The pre-commit hook runs the test suite, so
//! this gate doubles as CI.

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
