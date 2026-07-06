//! Restore-time compiled-eligibility corruption tests (#217 §5.5, T8).
//!
//! These synthesize a **corrupt-but-compiled** segment — a state unreachable
//! through the public API, because that unreachability *is* the safety
//! invariant (every eligibility-invalidating change decompiles at its source:
//! the coarse mutation hook, `run_compiled`'s runtime pre-checks, the
//! power-topology hook). To model corrupt save/resync bytes we must reach in
//! and break an invariant directly, so this test lives inside the
//! `world::segment` module tree (private-field access) rather than in the
//! integration-test `tests/` tree. Gated on `sanity-check`: the restore
//! backstop only hard-fails under that feature (release trusts the bytes).

use super::Segment;
use crate::logistics::{SlotLimitConfigRegistry, StackSizeConfig};
use crate::utils::builders::{FactoryBuilder, SegmentBuilder};
use factory_types::{FactoryId, ItemType, SegmentId};

const PRODUCT: ItemType = 3;
const CYCLE: u16 = 5;

/// Build + prime + compile an unpowered `source → storage` segment (the source
/// is both a graph-source and storage-touching, hence an executed factory).
fn compiled_source_segment() -> (Segment, SlotLimitConfigRegistry) {
    let (registry, cfg) = SlotLimitConfigRegistry::with_unlimited();
    let mut segment = SegmentBuilder::new()
        .with_id(SegmentId::new(0, 0))
        .factory(FactoryBuilder::source(PRODUCT, 1, CYCLE))
        .storage(1000, cfg)
        .connect_factory_to_storage(0, 0)
        .build();
    let config = StackSizeConfig::default();
    // Prime to a clean mid-cycle steady state so the executed source is not at
    // `remaining == 0` (which the readiness contract rejects).
    for _ in 0..8 {
        segment.prepare_sync_bitmaps();
        segment.run(&[], &config, &registry);
    }
    segment
        .compile(&registry)
        .expect("primed source must compile");
    assert!(segment.is_compiled());
    (segment, registry)
}

/// A well-formed compiled segment passes the restore-eligibility backstop
/// (proves the check does not false-positive on a genuinely eligible segment).
#[test]
fn restored_eligible_compiled_segment_passes() {
    let (segment, registry) = compiled_source_segment();
    segment.debug_assert_restored_compiled_eligibility(&registry);
}

/// A compiled segment whose executed factory has been forced to `remaining == 0`
/// (a readiness violation compiled execution never produces — completers
/// restart to a full cycle — so it only arises from corrupt bytes) must
/// **hard-fail** the restore backstop rather than silently decompile one peer
/// (a late-joiner decompiling while the live server stays compiled is itself an
/// instant hash divergence; #217 §5.5).
#[test]
#[should_panic(expected = "ineligible")]
fn restored_ineligible_compiled_segment_hard_fails() {
    let (mut segment, registry) = compiled_source_segment();
    segment
        .factory_arrays
        .set_remaining_ticks_in_cycle(FactoryId::new(0), 0);
    // Re-validates and asserts eligibility → panics on the readiness violation
    // (`ExecutedFactoryNotSteadyState`).
    segment.debug_assert_restored_compiled_eligibility(&registry);
}
