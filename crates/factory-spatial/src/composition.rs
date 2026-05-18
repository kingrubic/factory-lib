//! The multi-addon composition orchestrator (factory-spatial Step 6a-i).
//!
//! `factory-core` is a **closed deterministic sim**. Subsystems that
//! layer *on top* of it (the drone subsystem [`SpatialSim`](crate::SpatialSim), and any
//! external embedder's own spatial/topology sim) observe core outputs
//! through `factory-core`'s public API, run their own deterministic
//! sim, and push effects back through the public mutation/ingest API —
//! they are **never** injected into the core run loop as hooks or
//! generics (`feedback_closed_core_layer_on_top`).
//!
//! [`CompositionDriver`] owns the closed-core *seam skeleton* — the
//! four `pub` `Universe` phase seams + the **single trailing
//! [`Universe::advance_tick`]** after **all** addons — and sequences
//! each [`Addon`] at the four named phase boundaries those seams
//! create. This is the generalization of the former single-addon
//! [`SpatialSim::tick`](crate::SpatialSim::tick): that method is now
//! `CompositionDriver::run(core, &mut [self]); self.take_outputs()`
//! (byte-identical — a verbatim partition of its old body across the
//! four hooks, zero statement reordering; see
//! `~/.claude/plans/step6-design-woolly-zebra.md` §3.2/§3.3).
//!
//! ## Extending
//!
//! An external embedder implements [`Addon`] for its own subsystem and
//! composes it alongside (or instead of) the drone addon:
//!
//! ```ignore
//! use factory_spatial::{CompositionDriver, SpatialSim};
//!
//! CompositionDriver::run(core, &mut [&mut spatial, &mut my_addon]);
//! let drone_outputs = spatial.take_outputs(); // SpatialSim's typed result
//! // `my_addon` exposes its own result via its own typed accessor
//! ```
//!
//! `factory-core` gains **no** knowledge of [`Addon`] /
//! [`CompositionDriver`] and **no** new public API (the orchestrator
//! consumes the pre-existing `pub` seams cross-crate); the closed-core
//! boundary (`cargo tree -e normal -p factory-core ⊅ factory-spatial`,
//! `tests/closed_core_boundary.rs`) is untouched.
//!
//! ## Channel-ownership contract (scoped boundary)
//!
//! Each core→addon output channel
//! ([`Universe::drain_structural_log`], the per-segment effect queue
//! drained via `drain_effects_at`, …) has **exactly one** consuming
//! addon; an addon that does not own a channel must not drain it (a
//! second drain yields empty). Today the sole production consumer is
//! the drone addon ([`SpatialSim`](crate::SpatialSim)); a generic orchestrator-level
//! fan-out to multiple consumers is deliberately out of scope until a
//! second channel-consuming addon is actually designed
//! (`feedback_validate_problem_statement_before_design`).

use factory_core::world::Universe;
use tracing::info_span;

/// One subsystem layered on top of the closed `factory-core` sim.
///
/// The orchestrator advances core tick `N → N+1` by calling, in order,
/// every addon's [`pre_core_structural`](Addon::pre_core_structural),
/// then [`Universe::prepare_sync_bitmaps_all`]; every addon's
/// [`decide`](Addon::decide), then [`Universe::run_closed_tick_core_pre`];
/// every addon's [`core_effect_phase`](Addon::core_effect_phase), then
/// [`Universe::run_closed_tick_core_wave`]; every addon's
/// [`post_core`](Addon::post_core), then the single trailing
/// [`Universe::advance_tick`]. `core.current_tick()` is therefore
/// **constant `N`** across every hook of one [`CompositionDriver::run`]
/// (only `advance_tick` advances it, and it is last) — addons may
/// re-read it freely within a tick.
///
/// Hooks take `&mut self` so an addon owns its per-tick state, and
/// `&mut Universe` so it can drive core through core's public seams /
/// mutation API. An addon must **not** advance the tick or call the
/// closed-tick seams itself — that is the orchestrator's job, so that
/// multiple addons compose with exactly one clock advance per tick.
pub trait Addon {
    /// Before [`Universe::prepare_sync_bitmaps_all`]. Reconcile
    /// addon-side per-segment state with core's live segment set and
    /// consume any core→addon structural-event log for this tick.
    fn pre_core_structural(&mut self, core: &mut Universe);

    /// After `prepare_sync_bitmaps_all`, before
    /// [`Universe::run_closed_tick_core_pre`]. Observe a frozen core
    /// snapshot, run the addon's own deterministic decision/scheduler
    /// step, and enqueue this tick's scheduled effects onto core
    /// (future-stamped) — the single ordered addon→core handoff point.
    fn decide(&mut self, core: &mut Universe);

    /// After `run_closed_tick_core_pre`, before
    /// [`Universe::run_closed_tick_core_wave`]. Apply due
    /// cancellations/effects and run the addon's pre-segment-wave core
    /// interaction (e.g. per-segment effect drain).
    fn core_effect_phase(&mut self, core: &mut Universe);

    /// After `run_closed_tick_core_wave`, before the trailing
    /// [`Universe::advance_tick`]. Generate next-tick demand/outputs
    /// from the just-completed segment wave and publish the addon's
    /// per-tick bookkeeping.
    fn post_core(&mut self, core: &mut Universe);
}

/// The generic, addon-agnostic composition orchestrator. Stateless —
/// it owns only the per-tick *sequencing* of the closed-core seams and
/// the registered addons.
pub struct CompositionDriver;

impl CompositionDriver {
    /// Advance core tick `N → N+1`, sequencing every addon at each
    /// named phase boundary with a **single trailing
    /// [`Universe::advance_tick`] after all addons** (the multi-addon
    /// end-state `step5d-design §4.2` reserved). Addons run in slice
    /// order at every phase (deterministic registration order).
    ///
    /// For the single-addon case this is byte-identical to the former
    /// `SpatialSim::tick` body (a verbatim statement partition across
    /// the four hooks; the `world_tick` span + the four core seams keep
    /// their exact positions). Drone `NetworkOutputs` are recovered via
    /// [`SpatialSim::take_outputs`](crate::SpatialSim::take_outputs)
    /// after `run` (or use [`SpatialSim::tick`](crate::SpatialSim::tick),
    /// which wraps run+take).
    pub fn run(core: &mut Universe, addons: &mut [&mut dyn Addon]) {
        // Multi-world is supported. Power networks are world-local;
        // drone networks span worlds and live on the drone addon. The
        // per-tick tracing span (RAII, behaviorally inert) is owned by
        // the orchestrator — one span per driver tick, ambient for
        // every addon — relocated verbatim from the ex-`SpatialSim::tick`
        // head (factory-spatial Step 6a-i).
        let _tick_span = info_span!("world_tick", tick = core.current_tick()).entered();

        for addon in &mut *addons {
            addon.pre_core_structural(core);
        }

        // Prepare per-tick sync bitmaps on all segments (clear +
        // resize). Must happen before the power phase, which sets
        // satisfaction_changed bits. CORE SEAM.
        core.prepare_sync_bitmaps_all();

        for addon in &mut *addons {
            addon.decide(core);
        }

        // Closed deterministic core front half (power + fill active
        // buffers), drone-free. CORE SEAM.
        core.run_closed_tick_core_pre();

        for addon in &mut *addons {
            addon.core_effect_phase(core);
        }

        // Closed deterministic core back half (|segment wave| +
        // research merge), drone-free. CORE SEAM.
        core.run_closed_tick_core_wave();

        for addon in &mut *addons {
            addon.post_core(core);
        }

        // Tick clock advance — the SINGLE trailing seam, strictly after
        // every addon's post_core. The whole composition design exists
        // so two addons cannot both own the loop or both advance the
        // clock. CORE SEAM (last).
        core.advance_tick();
    }
}
