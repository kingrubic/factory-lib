//! The multi-addon composition orchestrator.
//!
//! `factory-core` is a **closed deterministic sim**. Subsystems that
//! layer *on top* of it (the drone subsystem `SpatialSim`, and any
//! external embedder's own spatial/topology sim) observe core outputs
//! through `factory-core`'s public API, run their own deterministic
//! sim, and push effects back through the public mutation/ingest API —
//! they are **never** injected into the core run loop as hooks or
//! generics.
//!
//! [`CompositionDriver`] owns the closed-core *seam skeleton* — the
//! four `pub` `Universe` phase seams ([`Universe::prepare_sync_bitmaps_all`],
//! [`Universe::run_closed_tick_core_pre`],
//! [`Universe::run_closed_tick_core_wave`], and the **single trailing
//! [`Universe::advance_tick`]** after **all** addons) — and sequences
//! each [`Addon`] at the **two** phase boundaries those seams create:
//! [`pre_core`](Addon::pre_core) just before the closed-core phases and
//! [`post_core`](Addon::post_core) just after the segment wave.
//! `SpatialSim` (the drone subsystem) is the production [`Addon`];
//! `SpatialSim::tick` is exactly
//! `CompositionDriver::run(core, &mut [self]); self.take_outputs()`.
//!
//! ## Drain placement & the `core_pre` inertness contract
//!
//! The drone addon applies this tick's **due** effects (the per-segment
//! effect/cancellation drain) at the tail of its
//! [`pre_core`](Addon::pre_core) — i.e. *before*
//! [`Universe::run_closed_tick_core_pre`], not between the two core
//! seams. This placement is sound only while `core_pre` stays **inert**
//! w.r.t. every piece of state the drain touches (station item slots,
//! the drone reservoir, station energy buffers + `reserved_energy`,
//! spatial queues, `active_flights`, the station-dirty bitmap):
//! `core_pre` only updates power networks + per-world **active** power
//! buffers, and its sole read of the per-segment `StationPowerBuffers`
//! is `is_charging_online` (via `sanity_check_power`,
//! `--features sanity-check` only), which the drain's `consume_amount`
//! debit does not mutate. The wave-side `StationPowerBuffers::sanity_check`
//! that *does* read `energy_buffers`/`reserved_energy` runs in
//! `run_closed_tick_core_wave`, after the drain, and asserts only the
//! debit-preserved invariant `reserved_energy <= energy_buffers`.
//! **A `core_pre` change that starts reading or writing drain-touched
//! state re-times every addon's drain — re-derive this contract before
//! landing one.**
//!
//! [`Universe::prepare_sync_bitmaps_all`] runs *before* any addon hook:
//! it must precede `core_pre` (which sets `satisfaction_changed` bits),
//! and it only *resizes* the per-segment sync bitmaps — set bits
//! survive (it is NOT a clear), so dirty-marks an addon lands in
//! `pre_core` (e.g. the drain's `mark_stations_dirty_batch`) persist to
//! end-of-tick. `core_pre` never touches the station-dirty bitmap.
//!
//! ## Extending
//!
//! An external embedder implements [`Addon`] for its own subsystem and
//! composes it alongside (or instead of) the drone addon:
//!
//! ```ignore
//! use factory_composition::CompositionDriver;
//! use factory_spatial::SpatialSim; // re-exports this crate as `factory_spatial::composition`
//!
//! // `my_addon` BEFORE `spatial` — required if `my_addon` enqueues any
//! // *same-tick* (`dispatch_tick == current_tick`) core effect onto the
//! // shared per-segment effect queue (see "Same-tick producer ordering"
//! // below). Safe in either order for a purely observational /
//! // future-stamped addon.
//! CompositionDriver::run(core, &mut [&mut my_addon, &mut spatial]);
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
//! ### Same-tick producer ordering
//!
//! The drone addon (`SpatialSim`) **drains** the shared per-segment
//! effect queue (`drain_effects_at(current_tick)`) inside its own
//! [`pre_core`](Addon::pre_core). So any other addon that **enqueues a
//! same-tick effect** (`dispatch_tick == current_tick`) onto that queue
//! must run **before** `SpatialSim` in the slice, or its effect lands
//! *after* the sole drain and is never applied (not this tick — the
//! drain already ran; not a later tick — it is stamped for a tick whose
//! drain has passed). Future-stamped effects
//! (`dispatch_tick > current_tick`) are order-independent; they drain
//! on their own tick. The drone addon's own enqueue paths — the server
//! `enqueue_outputs` and the client wire-ingest — both precede its
//! drain, and everything they enqueue is stamped `≥ current_tick + 1`
//! (`drone_apply_delay` is floored to ≥ 1). The test-only
//! `CollidingDepositAddon` (factory-spatial's `tests/composition.rs`)
//! is composed `[collider, SpatialSim]` for exactly this reason. **Runtime backstop
//! (#152):** the tick-keyed drains (`drain_effects_at` /
//! `drain_scheduler_events_at` / `apply_due_demand_expirations`)
//! debug-assert that no key below the drained tick remains, so a
//! mis-ordered same-tick producer panics on the next tick's drain in
//! debug builds instead of leaking a never-applied entry silently.
//!
//! ## Channel-ownership contract
//!
//! Each core→addon channel has **at most one** consuming caller per
//! orchestrator tick; a caller that does not own a channel must not
//! drain it (a second drain yields empty or panics). Enforcement:
//!
//! - [`Universe::drain_structural_log`] — **runtime debug-asserted**: a
//!   second drain in the same tick fires `debug_assert!`. Reset by
//!   [`CompositionDriver::run`] at tick start via
//!   [`Universe::reset_per_tick_drain_counters`]. This tick-level
//!   channel is **not addon-drainable** — both [`Addon`] hooks take
//!   `&Universe` and `drain_structural_log` needs `&mut self` —
//!   production drains the structural log **per-commit** in
//!   `SpatialSim::commit_segment_batch_paired` (the
//!   `drain_structural_log_per_commit` bypass variant, which doesn't
//!   touch the counter); the counted tick-level variant + its
//!   debug-assert guard a direct `&mut Universe` caller (e.g. an
//!   embedder).
//! - Per-segment [`factory_core::drone::SegmentPortState::drain_effects_at`] +
//!   [`factory_core::world::Segment::take_port_observables`] —
//!   **runtime debug-asserted** (#121): a second tick-time call fires
//!   `debug_assert!` instead of silently returning an empty `Vec`
//!   (`BTreeMap::remove` / `mem::take` semantics, respectively). Reset
//!   per-segment by [`CompositionDriver::run`] via
//!   [`Universe::reset_per_tick_segment_drain_counters`] (iterates
//!   every segment, debug-only). Drained by the drone addon in
//!   `pre_core` (`drain_effects_at`) and `post_core`
//!   (`take_port_observables`).
//! - Per-segment `SegmentSpatialState::drain_scheduler_events_at`
//!   (addon-resident, factory-spatial) — **runtime debug-asserted**
//!   (#121), same shape as the two core-resident drains. Reset inside
//!   the addon's first hook (`SpatialSim::pre_core` →
//!   `SpatialSim::reset_segment_spatial_drain_counters`) — addon owns
//!   the channel, addon owns the reset, since `factory-core` doesn't
//!   see the spatial state type.
//!
//! The counters compile to empty bodies outside `debug_assertions`
//! builds (zero release cost) and are excluded from save / `state_hash`
//! via `#[rkyv(with = Skip)]` (transient runtime invariant, not part of
//! canonical state).
//!
//! Today the sole production consumer is the drone addon (`SpatialSim`);
//! a generic orchestrator-level fan-out to multiple consumers is
//! deliberately out of scope until a second channel-consuming addon is
//! designed (see `docs/claude/closed-core-boundary.md` §5).
//!
//! ## Correlation namespace contract
//!
//! `factory_core::drone::effect::CoreCorrelationId` is a drone
//! `RequestId` namespace in production, but the substrate seam is
//! **namespace-agnostic**: `apply_core_effect`'s substrate arms perform
//! no correlation lookups, and the drone's demander-side delivery
//! cleanup rides the drone-private
//! `SchedulerEventKind::DeliveryCleanup` variant on the addon-resident
//! `scheduler_apply_queue`, enqueued only by the drone subsystem at
//! flight commit (#121 — the enum and its enqueue sites live in
//! factory-spatial; Rust visibility doesn't enforce the contract,
//! composition discipline does). A second consumer can therefore plug
//! into the substrate seam with any `correlation` value without
//! disturbing drone state; each consumer owns its own correlation
//! lookup. **Residual hazard:** the cancel-lane sweeps
//! (`sweep_effects` / `sweep_scheduler_events`) match on the raw
//! `correlation` field, so a second producer's colliding `RequestId`
//! could be swept by a drone cancel — typed-namespace hardening is
//! deferred until a real second producer states its identifier
//! requirements (GH #117; `docs/claude/closed-core-boundary.md` §5).
//!
//! ## Ambient tick contract
//!
//! `factory_core::utils::wake_trace::current_tick` is process-global
//! ambient state (a `static Mutex<WakeTraceState>`) that the parity
//! oracle hashes per-tick. It MUST be set exactly once per orchestrator
//! tick, by the orchestrator itself: [`CompositionDriver::run`] owns
//! the setter call; addons must not call
//! [`factory_core::utils::wake_trace::set_current_tick`] from any
//! hook — doing so corrupts the byte-identity bucket the parity oracle
//! asserts. This is a **doc-only** contract: compile-time enforcement
//! was investigated in GH #117 and deferred until a second
//! channel-consuming addon is concrete (see
//! `docs/claude/closed-core-boundary.md` §5, "Deferred
//! contract-hardening").

#![forbid(unsafe_code)]

use factory_core::world::Universe;
use tracing::info_span;

/// One subsystem layered on top of the closed `factory-core` sim.
///
/// The orchestrator advances core tick `N → N+1` by calling, in order,
/// [`Universe::prepare_sync_bitmaps_all`]; every addon's
/// [`pre_core`](Addon::pre_core); [`Universe::run_closed_tick_core_pre`];
/// [`Universe::run_closed_tick_core_wave`]; every addon's
/// [`post_core`](Addon::post_core); then the single trailing
/// [`Universe::advance_tick`]. `core.current_tick()` is therefore
/// **constant `N`** across both hooks of one [`CompositionDriver::run`]
/// (only `advance_tick` advances it, and it is last) — addons may
/// re-read it freely within a tick.
///
/// Both hooks take `&Universe`: addons access per-segment state via
/// `Arc<Mutex<Segment>>` interior mutability, so they don't need
/// exclusive access to `Universe` itself — and consequently no addon
/// can drain the tick-level `structural_log` in-hook (it needs
/// `&mut Universe`; compile-time enforced). Addons must **not** advance
/// the tick or call the closed-tick seams themselves — that is the
/// orchestrator's job, so that multiple addons compose with exactly one
/// clock advance per tick.
pub trait Addon {
    /// **Before** the closed-core phases — after
    /// [`Universe::prepare_sync_bitmaps_all`], before
    /// [`Universe::run_closed_tick_core_pre`].
    ///
    /// The addon's single ordered handoff *into* the tick. In order:
    /// reconcile addon-side per-segment state with core's live segment
    /// set; observe the frozen core snapshot and run the addon's own
    /// deterministic decision/scheduler step, enqueueing this tick's
    /// scheduled effects onto core (future-stamped); then apply this
    /// tick's **due** effects — the per-segment effect/cancellation
    /// drain — so the closed-core phases observe a fully-applied
    /// substrate. The drain crosses only the inert `core_pre` (module
    /// doc, "Drain placement & the `core_pre` inertness contract").
    ///
    /// Takes `&Universe` — per-segment mutation flows through
    /// `Arc<Mutex<Segment>>` interior mutability. The prior-tick
    /// core→addon `structural_log` is **not** consumed here (it
    /// requires `&mut Universe`): production drains it per-commit in
    /// `SpatialSim::commit_segment_batch_paired`, and this hook only
    /// `debug_assert!`s it is empty at tick start.
    ///
    /// **Same-tick producer ordering.** The drone addon both enqueues
    /// *and* drains the shared per-segment effect queue inside this one
    /// hook: an addon that enqueues a *same-tick* effect
    /// (`dispatch_tick == current_tick`) must be ordered **before** the
    /// draining addon (`SpatialSim`) in the slice, or its effect is
    /// never applied (module doc; debug-asserted per #152).
    /// Future-stamped enqueues are order-independent.
    fn pre_core(&mut self, core: &Universe);

    /// **After** the closed-core segment wave
    /// ([`Universe::run_closed_tick_core_wave`]), before the single
    /// trailing [`Universe::advance_tick`].
    ///
    /// React to the just-completed wave: drain observation channels
    /// (e.g. `Segment::take_port_observables`), generate next-tick
    /// demand/outputs from the wave, broadcast capacity, swap buffers,
    /// and publish the addon's per-tick bookkeeping.
    ///
    /// Takes `&Universe` — same interior-mutability story as
    /// [`pre_core`](Self::pre_core).
    fn post_core(&mut self, core: &Universe);
}

/// The generic, addon-agnostic composition orchestrator. Stateless —
/// it owns only the per-tick *sequencing* of the closed-core seams and
/// the registered addons.
pub struct CompositionDriver;

impl CompositionDriver {
    /// Advance core tick `N → N+1`, sequencing every addon at each
    /// phase boundary with a **single trailing
    /// [`Universe::advance_tick`] after all addons**. Addons run in
    /// slice order at every phase (deterministic registration order).
    ///
    /// Drone `NetworkOutputs` are recovered via
    /// `SpatialSim::take_outputs` after `run` (or use
    /// `SpatialSim::tick`, which wraps run+take); other addons expose
    /// their own typed accessors.
    pub fn run(core: &mut Universe, addons: &mut [&mut dyn Addon]) {
        // Multi-world is supported. Power networks are world-local;
        // drone networks span worlds and live on the drone addon. The
        // per-tick tracing span (RAII, behaviorally inert) is owned by
        // the orchestrator — one span per driver tick, ambient for
        // every addon.
        let _tick_span = info_span!("world_tick", tick = core.current_tick()).entered();

        // Wake-trace ambient-tick ownership: the orchestrator owns this
        // setter; addons must not call it (module doc, "Ambient tick
        // contract"). Runs immediately after the span enter, before any
        // addon hook, so any wake recorded by any hook lands in the
        // same tick-N bucket.
        factory_core::utils::wake_trace::set_current_tick(core.current_tick());

        // Reset per-tick drain counters so the channel-ownership
        // debug-asserts are fresh each tick (module doc,
        // "Channel-ownership contract"): at most one tick-time caller
        // may drain each shared core→addon channel (e.g.
        // `structural_log` — drained per-commit by production, not by
        // any addon hook, since the hooks are `&Universe`; the counter
        // guards direct `&mut Universe` callers).
        core.reset_per_tick_drain_counters();

        // Per-segment counterpart: backs `Segment::take_port_observables`
        // + `SegmentPortState::drain_effects_at`'s channel-ownership
        // debug-asserts (iterates every segment, debug-only).
        // Addon-resident channels reset themselves inside the addon's
        // first hook — the drone addon resets
        // `SegmentSpatialState::drain_scheduler_events_at` via
        // `SpatialSim::reset_segment_spatial_drain_counters` inside
        // `pre_core`, since `factory-core` doesn't see the spatial
        // state type.
        core.reset_per_tick_segment_drain_counters();

        // Prepare per-tick sync bitmaps on all segments. Must precede
        // the power phase (which sets satisfaction_changed bits); a
        // resize that preserves set bits — NOT a clear — so addon
        // dirty-marks landed in `pre_core` survive (module doc, "Drain
        // placement"). CORE SEAM.
        core.prepare_sync_bitmaps_all();

        // Before-core hook: reconcile addon state, run the addon's
        // decision/scheduler step + enqueue this tick's effects, then
        // apply this tick's DUE effects (the drain) — all before the
        // closed-core phases observe them.
        for addon in &mut *addons {
            addon.pre_core(core);
        }

        // Closed deterministic core front half (power + fill active
        // buffers), drone-free. Inert w.r.t. addon-drain-touched state
        // (module doc, "Drain placement & the `core_pre` inertness
        // contract"). CORE SEAM.
        core.run_closed_tick_core_pre();

        // Closed deterministic core back half (research-blocked
        // broadcast + |segment wave| + research merge), drone-free.
        // Back-to-back with `core_pre` (no addon hook sits between the
        // two core seams). CORE SEAM.
        core.run_closed_tick_core_wave();

        // After-core hook: drain observation channels, generate
        // next-tick demand/outputs from the just-completed wave, and
        // publish the addon's per-tick bookkeeping.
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
