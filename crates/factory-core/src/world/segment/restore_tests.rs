//! Restore-time compiled-eligibility corruption tests (#217).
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
use crate::world::Universe;
use factory_spatial::WorldCoords;
use factory_types::{FactoryId, FactoryRef, FluidType, ItemType, PowerNodeRef, SegmentId};

const PRODUCT: ItemType = 3;
const CYCLE: u16 = 5;
const WATER: FluidType = 70;
const STEAM: FluidType = 71;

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
/// instant hash divergence; #217).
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

/// Build + prime + compile a closed-loop fluid converter segment (#222): two
/// power-free pure-fluid converters (WATER → STEAM and STEAM → WATER; no item
/// I/O → both classify *intermediate*, D4) on two networks each balanced at
/// exactly `P == C` (D3). Both converters *cycle* (a fluid-out converter
/// drives its own cycle), so the demand the #233 effective-demand law counts
/// is real — the pre-#233 single inert-sink fixture no longer compiles. The
/// compiled `Segment` is cloned out of the universe so the corruption tests
/// own it, mirroring `compiled_source_segment`.
fn compiled_fluid_segment() -> (Segment, SlotLimitConfigRegistry) {
    let mut universe = Universe::new_sequential();
    let world = universe.add_world(WorldCoords::default());
    // The converters are power-free, but the tick's power phase must be
    // well-formed — a passive generator keeps it so (mirrors the P1 fluid
    // fixtures in `tests/execution/compiled_mode.rs`).
    let power_node = PowerNodeRef::new(world, universe.world_mut(world).unwrap().add_power_node());
    let generator = universe
        .world_mut(world)
        .unwrap()
        .add_passive_generator(1_000_000);
    universe
        .world_mut(world)
        .unwrap()
        .attach_passive_generator(generator, power_node)
        .unwrap();

    // 100 mB / 5 ticks = 20 mB/tick on both networks (`P == C`).
    let seg = SegmentBuilder::new()
        .factory(
            FactoryBuilder::processor(vec![], vec![], 5)
                .with_fluid_input(WATER, 100, 5000)
                .with_fluid_output(STEAM, 100, 5000),
        )
        .factory(
            FactoryBuilder::processor(vec![], vec![], 5)
                .with_fluid_input(STEAM, 100, 5000)
                .with_fluid_output(WATER, 100, 5000),
        )
        .build_for_world(&universe, world);
    let seg_id = universe.add_segment(world, seg).unwrap();

    let (_water_node, water_net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(water_net, 10_000).unwrap();
    universe.add_fluid_to_pool(water_net, 5_000).unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, water_net)
        .unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, water_net)
        .unwrap();

    let (_steam_node, steam_net) = universe.add_fluid_node(seg_id).unwrap();
    universe.add_tank_capacity(steam_net, 10_000).unwrap();
    universe.add_fluid_to_pool(steam_net, 5_000).unwrap();
    universe
        .attach_fluid_input_to_network(FactoryRef::new(seg_id, FactoryId::new(1)), 0, steam_net)
        .unwrap();
    universe
        .attach_fluid_output_to_network(FactoryRef::new(seg_id, FactoryId::new(0)), 0, steam_net)
        .unwrap();

    // Prime the interpreted fluid network to a steady satisfaction ≥ FLUID_SCALE.
    // Mirrors the closed-core tick sequence in `tests/common::tick_core` (the
    // per-tick drain-counter resets are load-bearing — the segment port-state
    // drain is once-per-tick).
    for _ in 0..40 {
        universe.reset_per_tick_drain_counters();
        universe.reset_per_tick_segment_drain_counters();
        universe.prepare_sync_bitmaps_all();
        universe.run_closed_tick_core_pre();
        universe.run_closed_tick_core_wave();
        universe.advance_tick();
    }

    let seg_arc = universe.segment(seg_id).unwrap();
    let mut guard = seg_arc.lock().unwrap();
    guard
        .compile(universe.slot_limit_registry())
        .expect("primed source-funded fluid converter must compile");
    assert!(guard.is_compiled());
    let segment = guard.clone();
    drop(guard);
    (segment, universe.slot_limit_registry().clone())
}

/// A well-formed compiled *fluid* segment passes the restore-eligibility
/// backstop — proves the now-fluid-aware validator (#222) does not
/// false-positive on a genuinely eligible fluid segment (the exoneration twin
/// for the detached-port corruption below).
#[test]
fn restored_eligible_fluid_compiled_segment_passes() {
    let (segment, registry) = compiled_fluid_segment();
    segment.debug_assert_restored_compiled_eligibility(&registry);
}

/// A compiled fluid segment whose intermediate consumer's fluid buffer row has
/// been forced *detached* (`network_id = NONE`) — a D5 `FluidPortDetached`
/// violation that every sanctioned mutation decompiles at its source (coarse
/// hook / the #222 D8 direct-mutator debug-asserts), so it only arises from
/// corrupt save/resync bytes — must **hard-fail** the restore backstop rather
/// than silently decompile one peer (#217/#222).
#[test]
#[should_panic(expected = "FluidPortDetached")]
fn restored_fluid_detached_port_compiled_segment_hard_fails() {
    let (mut segment, registry) = compiled_fluid_segment();
    let cid = segment
        .factory_arrays()
        .fluid_consumer_ids(FactoryId::new(0))[0];
    segment
        .fluid_buffers_mut()
        .set_consumer_network_id(cid, None);
    // Re-validates and asserts eligibility → panics naming the D5 detached-port
    // violation (`FluidPortDetached`) in the restore-assert error list. The
    // `restored_eligible_fluid_compiled_segment_passes` twin proves the fixture
    // is eligible *before* the corruption, so this panic is caused by it.
    segment.debug_assert_restored_compiled_eligibility(&registry);
}
