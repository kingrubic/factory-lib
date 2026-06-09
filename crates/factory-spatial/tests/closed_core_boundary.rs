//! Standing regression gate for the closed-core boundary.
//!
//! Asserts that `factory-core` has no dependency on the driver crate
//! `factory-spatial` — nor on the orchestrator crate
//! `factory-composition` — on any edge type (NORMAL or DEV). The leaf
//! `factory-spatial-types` (shared geometry + message enums) and the
//! wire-envelope `factory-spatial-protocol` remain allowed; the driver
//! and orchestrator crates are forbidden because `{factory-spatial,
//! factory-composition} → factory-core` are the only allowed edge
//! directions and any reverse edge would cycle the lib graph and break
//! the closed-core property (factory-core is a closed deterministic
//! simulation that the embedder composes with the spatial driver under
//! the orchestrator — if core could name either directly, the embedder
//! could not swap drivers without recompiling core, and core would
//! gain Addon knowledge). The pre-commit hook runs the test suite, so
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
    // `factory-spatial-types` (the leaf) and `factory-spatial-protocol`
    // are allowed; the driver crate `factory-spatial` and the
    // orchestrator crate `factory-composition` must NOT appear on any
    // edge (NORMAL or DEV). `--prefix none` makes each line start with
    // the crate name, so the exact-match filter cleanly distinguishes
    // the forbidden crates from
    // `factory-spatial-types`/`factory-spatial-protocol`.
    let offending: Vec<_> = tree
        .lines()
        .filter(|l| {
            let n = l.split_whitespace().next().unwrap_or("");
            n == "factory-spatial" || n == "factory-composition"
        })
        .collect();
    assert!(
        offending.is_empty(),
        "factory-core has a dependency on factory-spatial or \
         factory-composition (closed-core boundary broken):\n{}",
        tree
    );
}
