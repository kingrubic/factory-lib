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
//! ## Channel-ownership contract
//!
//! Each core→addon output channel has **exactly one** consuming addon;
//! an addon that does not own a channel must not drain it (a second
//! drain yields empty or panics). The contract is enforced as follows:
//!
//! - [`Universe::drain_structural_log`] — **runtime debug-asserted**:
//!   second drain in the same tick fires
//!   `debug_assert!` (post-Phase-7 review D3). Reset by
//!   [`CompositionDriver::run`] at tick start via the new
//!   [`Universe::reset_per_tick_drain_counters`].
//! - Per-segment [`factory_core::drone::SegmentPortState::drain_effects_at`] +
//!   [`factory_core::world::Segment::take_port_observables`] —
//!   **runtime debug-asserted** (post-#118 review #121 footgun-2):
//!   second tick-time call fires `debug_assert!` instead of silently
//!   returning an empty `Vec` (`BTreeMap::remove` / `mem::take`
//!   semantics, respectively). Reset per-segment by
//!   [`CompositionDriver::run`] via the new
//!   [`Universe::reset_per_tick_segment_drain_counters`] (iterates
//!   every segment, debug-only).
//! - Per-segment [`crate::SegmentSpatialState::drain_scheduler_events_at`] —
//!   **runtime debug-asserted** (post-#118 review #121 footgun-2):
//!   same shape as the two core-resident drains. Reset inside the
//!   addon's first hook ([`crate::SpatialSim::reconcile`]) via
//!   [`crate::SpatialSim::reset_segment_spatial_drain_counters`] —
//!   addon-resident state, addon-owned reset, since `factory-core`
//!   doesn't see [`crate::SegmentSpatialState`].
//!
//! All three new debug-asserts compile to empty bodies outside
//! `debug_assertions` builds (zero release cost), excluded from
//! save / `state_hash` via `#[rkyv(with = Skip)]` (transient runtime
//! invariant, not part of canonical state).
//!
//! Today the sole production consumer is the drone addon
//! ([`SpatialSim`](crate::SpatialSim)); a generic orchestrator-level
//! fan-out to multiple consumers is deliberately out of scope until a
//! second channel-consuming addon is designed.
//!
//! ## Correlation namespace contract (RESOLVED post-#118 review #121 footgun-1)
//!
//! [`factory_core::drone::effect::CoreCorrelationId`] is a drone
//! `RequestId` namespace in production. Pre-#121 footgun-1 a colliding
//! second-addon `PortDeposit` would silently destroy the drone's
//! `pending_requests` entry via the inline cleanup in
//! `apply_core_effect`'s `PortDeposit` arm.
//!
//! **Post-#121 footgun-1**: that cleanup relocated to a drone-private
//! [`SchedulerEventKind::DeliveryCleanup`](crate::segment_spatial_state::SchedulerEventKind::DeliveryCleanup)
//! variant on `SegmentSpatialState.scheduler_apply_queue`, enqueued by
//! the drone at flight commit (paired with the substrate `PortDeposit`
//! via the `compose_delivery_cleanup` helper). The substrate seam is
//! now namespace-agnostic by composition discipline — the enum and
//! its enqueue site both live in this crate, so by ownership
//! convention only the drone subsystem enqueues this variant. (The
//! type itself is `pub` — Rust visibility doesn't enforce the
//! contract; composition discipline does. A future second addon may
//! ship its own scheduler-event-equivalent without colliding here.)
//! A future second consumer plugs into the substrate seam with any
//! `correlation` value without disturbing drone state; each consumer
//! owns its own correlation lookup. See
//! [`closed-core-boundary.md`](../../../../docs/claude/closed-core-boundary.md)
//! §5.2.
//!
//! ## Ambient tick contract
//!
//! `factory_core::utils::wake_trace::current_tick` is per-thread
//! ambient state that the parity oracle hashes per-tick. It MUST be
//! set exactly once per orchestrator tick, by the orchestrator itself.
//! [`CompositionDriver::run`] owns this setter call (post-Phase-7
//! review D5); addons must not call
//! [`factory_core::utils::wake_trace::set_current_tick`] from any
//! hook — doing so corrupts the byte-identity bucket the parity oracle
//! asserts.

use factory_core::world::Universe;
use tracing::info_span;

/// One subsystem layered on top of the closed `factory-core` sim.
///
/// The orchestrator advances core tick `N → N+1` by calling, in order,
/// every addon's [`reconcile`](Addon::reconcile), then
/// [`Universe::prepare_sync_bitmaps_all`]; every addon's
/// [`plan`](Addon::plan), then [`Universe::run_closed_tick_core_pre`];
/// every addon's [`apply_due_effects`](Addon::apply_due_effects), then
/// [`Universe::run_closed_tick_core_wave`]; every addon's
/// [`observe`](Addon::observe), then the single trailing
/// [`Universe::advance_tick`]. `core.current_tick()` is therefore
/// **constant `N`** across every hook of one [`CompositionDriver::run`]
/// (only `advance_tick` advances it, and it is last) — addons may
/// re-read it freely within a tick.
///
/// **Mutability split (post-Phase-7 review):** only [`reconcile`](Addon::reconcile)
/// takes `&mut Universe` — that hook is the addon's chance to drain
/// the prior-tick `structural_log`, which lives directly on
/// `Universe`. The other three hooks take `&Universe` — addons access
/// per-segment state via `Arc<Mutex<Segment>>` (interior mutability),
/// so they don't need exclusive access to `Universe` itself. This
/// narrows the API surface so contributors can SEE in the trait
/// signature what state each hook is allowed to touch at the Universe
/// level. Addons must **not** advance the tick or call the closed-tick
/// seams themselves — that is the orchestrator's job, so that multiple
/// addons compose with exactly one clock advance per tick.
pub trait Addon {
    /// Before [`Universe::prepare_sync_bitmaps_all`]. Reconcile
    /// addon-side per-segment state with core's live segment set and
    /// consume any core→addon structural-event log for this tick (via
    /// [`Universe::drain_structural_log`]). Takes `&mut Universe`
    /// because the structural-log drain mutates Universe-level state.
    ///
    /// **Renamed from `pre_core_structural` post-Phase-7 review** for
    /// clarity — the hook's role is reconciliation, not just
    /// positioning.
    fn reconcile(&mut self, core: &mut Universe);

    /// After `prepare_sync_bitmaps_all`, before
    /// [`Universe::run_closed_tick_core_pre`]. Observe a frozen core
    /// snapshot, run the addon's own deterministic decision/scheduler
    /// step, and enqueue this tick's scheduled effects onto core
    /// (future-stamped) — the single ordered addon→core handoff point.
    ///
    /// Takes `&Universe` — per-segment mutation flows through
    /// `Arc<Mutex<Segment>>` interior mutability. Renamed from
    /// `decide` post-Phase-7 review for trait-surface verb-noun
    /// consistency.
    fn plan(&mut self, core: &Universe);

    /// After `run_closed_tick_core_pre`, before
    /// [`Universe::run_closed_tick_core_wave`]. Apply due
    /// cancellations/effects and run the addon's pre-segment-wave
    /// core interaction (e.g. per-segment effect drain).
    ///
    /// Takes `&Universe` — same interior-mutability story as
    /// [`plan`](Self::plan). Renamed from `core_effect_phase`
    /// post-Phase-7 review.
    fn apply_due_effects(&mut self, core: &Universe);

    /// After `run_closed_tick_core_wave`, before the trailing
    /// [`Universe::advance_tick`]. Drain observation channels
    /// (e.g. `Segment::take_port_observables`), generate next-tick
    /// demand/outputs from the just-completed segment wave, and
    /// publish the addon's per-tick bookkeeping.
    ///
    /// Takes `&Universe` — same interior-mutability story as
    /// [`plan`](Self::plan). Renamed from `post_core` post-Phase-7
    /// review for active-verb clarity.
    fn observe(&mut self, core: &Universe);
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

        // **D5 post-Phase-7 review** — wake-trace ambient-tick
        // ownership hoisted into the orchestrator. Pre-fix
        // `SpatialSim::pre_core_structural` set this; a hypothetical
        // second addon calling `set_current_tick` mid-tick would
        // corrupt the parity-oracle byte-identity bucket. The
        // orchestrator owns it — runs immediately after the span
        // enter, before any addon hook. Single-addon byte-identity
        // is preserved: pre-fix the call ran inside
        // `pre_core_structural` AFTER `reconcile_segment_spatial`
        // (which doesn't trip wake-trace); post-fix it runs BEFORE
        // any addon hook, so any wake recorded by any hook lands in
        // the same tick-N bucket either way.
        factory_core::utils::wake_trace::set_current_tick(core.current_tick());

        // **D3 post-Phase-7 review** — reset per-tick drain counters
        // so the channel-ownership debug-assert is fresh each tick.
        // Per-tick: at most one addon may drain each shared
        // core→addon channel (e.g. `structural_log`).
        core.reset_per_tick_drain_counters();

        // **Post-#118 review #121 footgun-2** — reset the per-segment
        // counters that back `Segment::take_port_observables` +
        // `SegmentPortState::drain_effects_at`'s channel-ownership
        // debug-asserts. Symmetric to the Universe-level reset above,
        // but iterates every segment (debug-only). Addon-resident
        // channels reset themselves inside the addon's first hook —
        // the drone addon resets `SegmentSpatialState::drain_scheduler_events_at`
        // via `SpatialSim::reset_segment_spatial_drain_counters` inside
        // `reconcile`, since `factory-core` doesn't see the spatial
        // state type.
        core.reset_per_tick_segment_drain_counters();

        for addon in &mut *addons {
            addon.reconcile(core);
        }

        // Prepare per-tick sync bitmaps on all segments (clear +
        // resize). Must happen before the power phase, which sets
        // satisfaction_changed bits. CORE SEAM.
        core.prepare_sync_bitmaps_all();

        for addon in &mut *addons {
            addon.plan(core);
        }

        // Closed deterministic core front half (power + fill active
        // buffers), drone-free. CORE SEAM.
        core.run_closed_tick_core_pre();

        for addon in &mut *addons {
            addon.apply_due_effects(core);
        }

        // Closed deterministic core back half (|segment wave| +
        // research merge), drone-free. CORE SEAM.
        core.run_closed_tick_core_wave();

        for addon in &mut *addons {
            addon.observe(core);
        }

        // Tick clock advance — the SINGLE trailing seam, strictly after
        // every addon's observe. The whole composition design exists
        // so two addons cannot both own the loop or both advance the
        // clock. CORE SEAM (last).
        core.advance_tick();
    }
}
