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
//! ## The in-wave apply contract
//!
//! Core drains its own per-segment substrate mailbox
//! (`SegmentPortState.effect_apply_queue`) at the **wave head**:
//! `Segment::apply_due_port_effects(current_tick)` is the first
//! statement of `Universe::prepare_and_run_segment`, executed per
//! segment on its pinned wave worker under the same lock hold as
//! `segment.run()`. Consequences, uniform across any addon
//! composition:
//!
//! * **No addon's `pre_core` observes same-tick applied substrate
//!   effects** — they become visible from the wave onward (an addon's
//!   `post_core` sees them), regardless of slice order. Slice order no
//!   longer changes what `pre_core` hooks see of the substrate lane.
//! * **`pre_core` may enqueue same-tick effects freely** — *any*
//!   addon's `pre_core` enqueue (`dispatch_tick == current_tick`
//!   included) lands before the wave drain, slice-order-independent.
//! * **`post_core` producers must future-stamp** (`dispatch_tick >=
//!   current_tick + 1`): the wave drain for this tick has already run;
//!   a same-tick `post_core` enqueue is caught by the stale-key
//!   `debug_assert` at the next wave drain.
//! * **Cancel sweeps are `pre_core` work, ordered before the spatial
//!   drain** (the drone addon runs `apply_due_demand_expirations`
//!   immediately before its scheduler-event drain, both inside
//!   `pre_core`): a `CancelOp` due at exactly tick N fully applies —
//!   queued-effect sweeps and reservation releases complete — before
//!   the spatial drain at N and before the wave drains tick-N
//!   substrate effects. An addon must not queue a current-tick cancel
//!   after its `pre_core` returns.
//!
//! The remaining `pre_core` work that still *precedes* the core seams
//! (the drone addon's cancel sweeps + agent-domain scheduler-event
//! drain) is sound only while `core_pre` stays **inert** w.r.t. the
//! state it touches (station slot reservations, the drone reservoir,
//! spatial queues, `active_flights`, the station-dirty bitmap):
//! `core_pre` only updates power networks (generation/satisfaction).
//! Since #191 it neither fills power buffers (charging moved to the
//! per-segment wave head, `prepare_and_run_segment`) nor holds any
//! reservation state, and its sole read of the per-segment
//! `PowerBufferArrays` is `is_charging_online` (via `sanity_check_power`,
//! `--features sanity-check` only). **A
//! `core_pre` change that starts reading or writing that state
//! re-times every addon's `pre_core` work — re-derive this contract
//! before landing one.** The substrate apply itself no longer depends
//! on this inertness: nothing executes between an addon's `pre_core`
//! and the wave-head apply that reads or writes substrate state.
//!
//! [`Universe::prepare_sync_bitmaps_all`] runs *before* any addon hook:
//! it must precede `core_pre` (which sets `satisfaction_changed` bits),
//! and it only *resizes* the per-segment sync bitmaps — set bits
//! survive (it is NOT a clear), so dirty-marks an addon lands in
//! `pre_core` (e.g. the scheduler-event drain's
//! `mark_stations_dirty_batch`) persist to end-of-tick. `core_pre`
//! never touches the station-dirty bitmap.
//!
//! ## Extending
//!
//! An external embedder implements [`Addon`] for its own subsystem and
//! composes it alongside (or instead of) the drone addon:
//!
//! ```ignore
//! use factory_composition::CompositionDriver;
//! use factory_drone::SpatialSim; // re-exports this crate as `factory_drone::composition`
//!
//! // Slice order fixes hook order (deterministic), but the substrate
//! // effect lane is slice-order-independent: core drains it at the
//! // wave head, after every addon's `pre_core` (see "The in-wave
//! // apply contract" above).
//! CompositionDriver::run(core, &mut [&mut my_addon, &mut spatial]);
//! let drone_outputs = spatial.take_outputs(); // SpatialSim's typed result
//! // `my_addon` exposes its own result via its own typed accessor
//! ```
//!
//! `factory-core` gains **no** knowledge of [`Addon`] /
//! [`CompositionDriver`] (the orchestrator consumes core's `pub` seams
//! cross-crate, never the reverse); the closed-core
//! boundary (`cargo tree -p factory-core` names neither
//! `factory-drone` nor `factory-composition` on any edge type;
//! `tests/closed_core_boundary.rs`) is untouched. Core's seam surface
//! is addon-agnostic: the wave-head apply
//! (`Segment::apply_due_port_effects`) and the observation-channel
//! accessors (`take_port_observables` /
//! `take_applied_port_withdraws`) name no composition types.
//!
//! ### Same-tick producer ordering — DISSOLVED for the substrate queue
//!
//! With the substrate drain at the wave head, *any* addon's
//! `pre_core` enqueue — same-tick included — lands before the drain
//! regardless of slice order; there is NO producer-ordering constraint
//! on `effect_apply_queue`. What remains:
//!
//! * A **`post_core`** producer must future-stamp (`dispatch_tick >=
//!   current_tick + 1`) — the wave drain for this tick already ran.
//! * `scheduler_apply_queue` keeps its existing single-owner story:
//!   it is drone-private by construction (the enum + every enqueue
//!   site live in factory-drone), drained by the drone addon's own
//!   `pre_core`.
//! * The drone addon's own enqueue paths — the server
//!   `enqueue_outputs` and the client wire-ingest — stamp everything
//!   `≥ current_tick + 1` (`drone_pipeline_delay` is floored to ≥ 1).
//!
//! **Runtime backstop:** the tick-keyed drains
//! (`drain_effects_at` / `drain_scheduler_events_at` /
//! `apply_due_demand_expirations`) debug-assert that no key below the
//! drained tick remains, so a stale producer (e.g. a same-tick
//! `post_core` enqueue) panics on the next tick's drain in debug
//! builds instead of leaking a never-applied entry silently.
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
//! - Per-segment [`factory_core::port::SegmentPortState::drain_effects_at`] —
//!   **core-owned**: the sole tick-time drainer is the
//!   wave-head `Segment::apply_due_port_effects`. Addons are pure
//!   *producers* on this channel; an addon's tick-time drain is the
//!   second call and fires the channel-ownership `debug_assert!`.
//! - Per-segment [`factory_core::world::Segment::take_port_observables`] +
//!   [`factory_core::world::Segment::take_applied_port_withdraws`] —
//!   **runtime debug-asserted**: a second tick-time call fires
//!   `debug_assert!` instead of silently returning an empty `Vec`
//!   (`mem::take` semantics). Reset
//!   per-segment by [`CompositionDriver::run`] via
//!   [`Universe::reset_per_tick_segment_drain_counters`] (iterates
//!   every segment, debug-only). Both drained by the drone addon in
//!   `post_core` (the applied-withdraw log feeds
//!   `rebuild_pickup_broadcasts`; the observables feed the spatial
//!   `is_awake` wakes).
//! - Per-segment `SegmentSpatialState::drain_scheduler_events_at`
//!   (addon-resident, factory-drone) — **runtime debug-asserted**,
//!   same shape as the two core-resident drains. Reset inside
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
//! `factory_core::port::effect::CoreCorrelationId` is a drone
//! `RequestId` namespace in production, but the substrate seam is
//! **namespace-agnostic**: the wave-head apply's substrate arms
//! (`Segment::apply_due_port_effects`) perform
//! no correlation lookups, and the drone's demander-side delivery
//! cleanup rides the drone-private
//! `SchedulerEventKind::DeliveryCleanup` variant on the addon-resident
//! `scheduler_apply_queue`, enqueued only by the drone subsystem at
//! flight commit (the enum and its enqueue sites live in
//! factory-drone; Rust visibility doesn't enforce the contract,
//! composition discipline does). A second consumer can therefore plug
//! into the substrate seam with any `correlation` value without
//! disturbing drone state; each consumer owns its own correlation
//! lookup. **Residual hazard:** the cancel-lane sweeps
//! (`sweep_effects` / `sweep_scheduler_events`) match on the raw
//! `correlation` field, so a second producer's colliding `RequestId`
//! could be swept by a drone cancel — typed-namespace hardening is
//! deferred until a real second producer states its identifier
//! requirements (`docs/claude/closed-core-boundary.md` §5).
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
//! is deferred until a second channel-consuming addon is concrete (see
//! `docs/claude/closed-core-boundary.md` §5, "Deferred
//! contract-hardening").

#![forbid(unsafe_code)]

use factory_core::world::Universe;
use tracing::info_span;

mod save;
pub use save::{AddonSave, SaveBlob, from_save_bytes, state_hash, to_save_bytes};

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
    /// scheduled effects onto core; then apply this tick's **due**
    /// addon-domain work — cancel sweeps followed by the addon's own
    /// queue drains (e.g. the drone scheduler-event drain). The
    /// substrate `effect_apply_queue` is **not** drained here: core
    /// applies it at the wave head (module doc, "The in-wave
    /// apply contract"), so no addon's `pre_core` observes same-tick
    /// applied substrate effects, and a `pre_core` enqueue may be
    /// same-tick-stamped regardless of slice order.
    ///
    /// Takes `&Universe` — per-segment mutation flows through
    /// `Arc<Mutex<Segment>>` interior mutability. The prior-tick
    /// core→addon `structural_log` is **not** consumed here (it
    /// requires `&mut Universe`): production drains it per-commit in
    /// `SpatialSim::commit_segment_batch_paired`, and this hook only
    /// `debug_assert!`s it is empty at tick start.
    fn pre_core(&mut self, core: &Universe);

    /// **After** the closed-core segment wave
    /// ([`Universe::run_closed_tick_core_wave`]), before the single
    /// trailing [`Universe::advance_tick`].
    ///
    /// React to the just-completed wave: drain observation channels
    /// (e.g. `Segment::take_port_observables`,
    /// `Segment::take_applied_port_withdraws` — the wave-applied
    /// substrate state is visible here), generate next-tick
    /// demand/outputs from the wave, broadcast capacity, swap buffers,
    /// and publish the addon's per-tick bookkeeping. An effect enqueued
    /// from this hook must be future-stamped (`>= current_tick + 1`) —
    /// the wave drain for this tick has already run (module doc, "The
    /// in-wave apply contract").
    ///
    /// Takes `&Universe` — same interior-mutability story as
    /// [`pre_core`](Self::pre_core).
    fn post_core(&mut self, core: &Universe);
}

/// The caller-supplied inbound-apply hook the **shared scheduled-apply
/// executor** (`factory_protocol::mutation::apply_wire_segment_batch` /
/// `apply_universe_op`) drives at the three points where it must reach the
/// paired addon. Object-safe and **named in terms of
/// `factory-core` types only**, so `factory-protocol` can depend on
/// `factory-composition` (core-only) instead of on a concrete addon crate —
/// dropping the `factory-protocol → factory-drone` edge, so
/// `commit_segment_batch_paired_scheduled` is not a `#[doc(hidden)] pub`
/// forgeable surface.
///
/// At N=1 the only implementor is `factory_drone::SpatialSim`; its method
/// bodies are the *existing* `commit_segment_batch_paired_scheduled` /
/// `cascade_drone_state_for_removed_world` + `remove_world_cache` logic,
/// reached through the trait at the *same* points with the *same*
/// `ApplyContext::Scheduled` and the *same* server-side
/// cascade-before-core-drop ordering — so committed state is byte-identical.
/// The addon's mode (`is_client_mirror`) stays addon-internal, exposed
/// *through* the hook rather than removed.
pub trait ScheduledApplyHook {
    /// Whether the paired addon is a client-mirror (trust-mode apply) vs the
    /// authoritative server. Gates the server-only research-bitmap
    /// revalidation and the server-only world-removal drone cascade.
    fn is_client_mirror(&self) -> bool;

    /// Commit a wire segment batch under `ApplyContext::Scheduled`, keeping
    /// the addon's per-segment state in lockstep with core's commit. `None`
    /// if the target segment is gone (tombstoned between schedule and apply).
    fn commit_segment_batch_scheduled(
        &mut self,
        core: &mut Universe,
        segment: factory_core::factory_types::SegmentId,
        batch: factory_core::world::SegmentMutationBatch,
    ) -> Option<Result<factory_core::world::CommitResult, factory_core::world::CommitFailures>>;

    /// Apply a world removal: the addon owns the
    /// cascade-(server-only)-then-core-drop ordering and any addon-side
    /// cache scrub, returning core's [`RemovedWorldCache`] so the caller can
    /// drive the rest of the world-removal outcome.
    ///
    /// [`RemovedWorldCache`]: factory_core::world::RemovedWorldCache
    fn on_world_removed(
        &mut self,
        core: &mut Universe,
        world: factory_core::factory_types::WorldId,
    ) -> Option<factory_core::world::RemovedWorldCache>;

    /// A segment was just added to `core` by the `AddWorldSegment` apply
    /// arm (#144, the payload-free topology op in `factory-protocol`), with
    /// its post-registration `SegmentId`. The addon seeds its paired
    /// per-segment state here — the owner-boundary seed every other
    /// segment-creation path already performs (the `on_world_removed`
    /// precedent, same trait, same apply-time seam).
    ///
    /// Default no-op: an addon with no per-segment state need not
    /// implement it. Called **after** the core insert succeeds, so
    /// `core` reflects the new segment and the id is final (the
    /// placeholder-id collision hazard the eager-seed convention avoids).
    fn on_segment_added(
        &mut self,
        _core: &Universe,
        _segment_id: factory_core::factory_types::SegmentId,
    ) {
    }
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
        // dirty-marks landed in `pre_core` survive (module doc, "The
        // in-wave apply contract"). CORE SEAM.
        core.prepare_sync_bitmaps_all();

        // Before-core hook: reconcile addon state, run the addon's
        // decision/scheduler step + enqueue this tick's effects
        // (same-tick stamps are fine — the wave drain runs after every
        // pre_core), then apply this tick's DUE addon-domain work
        // (cancel sweeps + the addon's own queue drains). The substrate
        // effect drain is NOT here — core owns it at the wave head.
        for addon in &mut *addons {
            addon.pre_core(core);
        }

        // Closed deterministic core front half (power generation +
        // satisfaction), drone-free. Inert w.r.t. addon-drain-touched state
        // (module doc, "The in-wave apply contract"). CORE SEAM.
        core.run_closed_tick_core_pre();

        // Closed deterministic core back half (research-blocked
        // broadcast + |segment wave| + research merge), drone-free.
        // Each segment's wave slot opens with the wave-head
        // substrate apply (`Segment::apply_due_port_effects`) — this is
        // where every addon's enqueued due effects land, after all
        // pre_core hooks. Back-to-back with `core_pre` (no addon hook
        // sits between the two core seams). CORE SEAM.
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
