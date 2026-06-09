//! The multi-addon composition orchestrator (factory-spatial Step 6a-i;
//! the addon seam was collapsed 4 hooks → 2 at #128).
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
//! four `pub` `Universe` phase seams ([`Universe::prepare_sync_bitmaps_all`],
//! [`Universe::run_closed_tick_core_pre`],
//! [`Universe::run_closed_tick_core_wave`], and the **single trailing
//! [`Universe::advance_tick`]** after **all** addons) — and sequences
//! each [`Addon`] at the **two** named phase boundaries those seams
//! create: [`pre_core`](Addon::pre_core) just before the closed-core
//! phases and [`post_core`](Addon::post_core) just after the segment
//! wave. This is the generalization of the former single-addon
//! [`SpatialSim::tick`](crate::SpatialSim::tick): that method is now
//! `CompositionDriver::run(core, &mut [self]); self.take_outputs()`
//! (byte-identical — a verbatim partition of its old body across the
//! two hooks, zero statement reordering; see
//! `~/.claude/plans/step6-design-woolly-zebra.md` §3.2/§3.3 and the
//! #128 co-design `.tmp/issue122-128-codesign.md` §2).
//!
//! ## The 4→2 seam collapse (#128, byte-identical plan-fold)
//!
//! The seam originally exposed **four** addon hooks — `reconcile`,
//! `decide` (later `plan`), `core_effect_phase` (later
//! `apply_due_effects`), `post_core` (later `observe`) — one per
//! core-seam boundary. The dedicated middle hook existed only because
//! the drone energy debit was once cache-based + silently fallible and
//! had to run *after* the power phase; #118's infallible substrate
//! `reserved_energy` reservation removed that timing pin. #128 then
//! folds the drone-effect **drain** (apply due cancellations + the
//! per-segment `Withdraw`/`Deposit`/`PortEnergyWithdraw` +
//! `Dispatch`/`Return` drain & apply) from its dedicated hook into the
//! **tail of [`pre_core`](Addon::pre_core)** — so the drain now runs
//! *before* [`Universe::run_closed_tick_core_pre`] instead of after it.
//!
//! This is **byte-identical** because `run_closed_tick_core_pre` is
//! **inert** w.r.t. every piece of state the drain touches (station
//! item slots, the drone reservoir, station energy buffers +
//! `reserved_energy`, spatial queues, `active_flights`, the
//! station-dirty bitmap): `core_pre` only updates power networks +
//! per-world **active** power buffers, and its *sole* read of the
//! drone-debited per-segment `StationPowerBuffers` is
//! `is_charging_online` (via `sanity_check_power`'s
//! `online_charging_demand`, `--features sanity-check` only), which the
//! debit (`consume_amount`) does **not** mutate. The drain therefore
//! produces identical state whether sequenced just before or just after
//! `core_pre`. The wave-side `StationPowerBuffers::sanity_check` that
//! *does* read `energy_buffers`/`reserved_energy` runs in
//! `run_closed_tick_core_wave` (post-drain in both layouts) and asserts
//! only the debit-preserved invariant `reserved_energy <= energy_buffers`.
//! No save/protocol/spatial-protocol version bump.
//!
//! [`Universe::prepare_sync_bitmaps_all`] is sequenced *before*
//! `pre_core` (it sat between the old `reconcile` and `decide` hooks);
//! that move is byte-neutral — it only resizes the per-segment core
//! sync bitmaps (disjoint from any addon's reconcile-work), must precede
//! `core_pre` (which sets `satisfaction_changed`), and the drain's
//! `mark_stations_dirty_batch` still lands after `prepare_sync_bitmaps_all`
//! (a resize that preserves set bits — NOT a clear of the station-dirty
//! bitmap) in both layouts, and `core_pre` never touches the
//! station-dirty bitmap, so the end-of-tick dirty set is identical.
//!
//! ## Extending
//!
//! An external embedder implements [`Addon`] for its own subsystem and
//! composes it alongside (or instead of) the drone addon:
//!
//! ```ignore
//! use factory_spatial::{CompositionDriver, SpatialSim};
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
//! ### Same-tick producer ordering (a #128 consequence)
//!
//! The drone addon ([`SpatialSim`](crate::SpatialSim)) **drains** the
//! shared per-segment effect queue (`drain_effects_at(current_tick)`)
//! inside its own [`pre_core`](Addon::pre_core) — the folded ex-
//! `apply_due_effects` drain. So any other addon that **enqueues a
//! same-tick effect** (`dispatch_tick == current_tick`) onto that queue
//! must run **before** `SpatialSim` in the slice, or its effect lands
//! *after* the sole drain and is never applied (not this tick — the drain
//! already ran; not next tick — it is stamped for the prior tick). Future-
//! stamped effects (`dispatch_tick > current_tick`) are unaffected; they
//! drain on their own tick. **Pre-#128 this was order-independent** —
//! every addon's ex-`plan` (enqueue) hook ran before every addon's
//! ex-`apply_due_effects` (drain) hook, so a same-tick enqueue was visible
//! to the drain regardless of slice position. The 4→2 collapse traded that
//! property for the simpler two-hook shape; it is harmless today (the
//! drone addon is the sole production addon, and both its own enqueue
//! paths — server `enqueue_outputs` and the client wire-ingest — precede
//! its drain), but a future same-tick-producing second addon must be
//! ordered ahead of the drainer. The test-only `CollidingDepositAddon`
//! (`tests/composition.rs`) is composed `[collider, SpatialSim]` for
//! exactly this reason. **Runtime backstop (#152):** the tick-keyed
//! drains (`drain_effects_at` / `drain_scheduler_events_at` /
//! `apply_due_demand_expirations`) debug-assert that no key below the
//! drained tick remains, so a mis-ordered same-tick producer panics on
//! the next tick's drain in debug builds instead of leaking a
//! never-applied entry silently.
//!
//! ## Channel-ownership contract
//!
//! Each core→addon channel has **at most one** consuming caller per
//! orchestrator tick; a caller that does not own a channel must not
//! drain it (a second drain yields empty or panics). The contract is
//! enforced as follows:
//!
//! - [`Universe::drain_structural_log`] — **runtime debug-asserted**:
//!   second drain in the same tick fires
//!   `debug_assert!` (post-Phase-7 review D3). Reset by
//!   [`CompositionDriver::run`] at tick start via the new
//!   [`Universe::reset_per_tick_drain_counters`]. **Post-#128 this
//!   tick-level channel is NOT addon-drainable** — both [`Addon`] hooks
//!   take `&Universe` and `drain_structural_log` needs `&mut self`, so
//!   production drains the structural log **per-commit** in
//!   [`crate::SpatialSim::commit_segment_batch_paired`] (the
//!   `drain_structural_log_per_commit` bypass variant, which doesn't
//!   touch the counter); the counted tick-level variant + its
//!   debug-assert guard a direct `&mut Universe` caller (e.g. an
//!   embedder).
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
//!   addon's first hook ([`crate::SpatialSim::pre_core`]) via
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
//! `factory_core::utils::wake_trace::current_tick` is process-global
//! ambient state (a `static Mutex<WakeTraceState>`) that the parity
//! oracle hashes per-tick. It MUST be set exactly once per orchestrator
//! tick, by the orchestrator itself.
//! [`CompositionDriver::run`] owns this setter call (post-Phase-7
//! review D5); addons must not call
//! [`factory_core::utils::wake_trace::set_current_tick`] from any
//! hook — doing so corrupts the byte-identity bucket the parity oracle
//! asserts. This is a **doc-only** contract: compile-time enforcement
//! was investigated in GH #117 and deferred until a second
//! channel-consuming addon is concrete (see
//! [`closed-core-boundary.md`](../../../../docs/claude/closed-core-boundary.md)
//! §5, "Deferred contract-hardening").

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
/// **Two position-named hooks (#128 4→2 collapse).** Both take
/// `&Universe`: addons access per-segment state via
/// `Arc<Mutex<Segment>>` interior mutability, so they don't need
/// exclusive access to `Universe` itself. (The pre-#128 four-hook trait
/// gave `reconcile` a `&mut Universe` for the prior-tick
/// `structural_log` drain; that drain moved per-commit at #107, so the
/// `&mut` was already vestigial.) Addons must **not** advance the tick
/// or call the closed-tick seams themselves — that is the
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
    /// substrate.
    ///
    /// Takes `&Universe` — per-segment mutation flows through
    /// `Arc<Mutex<Segment>>` interior mutability. (The prior-tick
    /// core→addon `structural_log` is **not** consumed here: it requires
    /// `&mut Universe`; production drains it per-commit in
    /// `SpatialSim::commit_segment_batch_paired`, and this hook only
    /// `debug_assert!`s it is empty at tick start.)
    ///
    /// **#128 plan-fold:** the due-effect drain folded here from the
    /// former dedicated middle hook. It now runs *before* `core_pre`
    /// (the front-half power phase) rather than after it — byte-identical
    /// because `core_pre` is inert w.r.t. everything the drain touches
    /// (module doc, "The 4→2 seam collapse").
    ///
    /// **Same-tick producer ordering (#128 consequence).** Because the
    /// drone addon both enqueues *and* drains the shared per-segment
    /// effect queue inside this one hook, an addon that enqueues a
    /// *same-tick* effect (`dispatch_tick == current_tick`) must be
    /// ordered **before** the draining addon (`SpatialSim`) in the slice,
    /// or its effect is never applied. See the module doc, "Same-tick
    /// producer ordering". Future-stamped enqueues are order-independent.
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
    /// named phase boundary with a **single trailing
    /// [`Universe::advance_tick`] after all addons** (the multi-addon
    /// end-state `step5d-design §4.2` reserved). Addons run in slice
    /// order at every phase (deterministic registration order).
    ///
    /// For the single-addon case this is byte-identical to the former
    /// `SpatialSim::tick` body (a verbatim statement partition across
    /// the two hooks; the `world_tick` span + the four core seams keep
    /// their exact relative positions). Drone `NetworkOutputs` are
    /// recovered via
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
        // ownership hoisted into the orchestrator. A hypothetical
        // second addon calling `set_current_tick` mid-tick would
        // corrupt the parity-oracle byte-identity bucket. The
        // orchestrator owns it — runs immediately after the span
        // enter, before any addon hook, so any wake recorded by any
        // hook lands in the same tick-N bucket.
        factory_core::utils::wake_trace::set_current_tick(core.current_tick());

        // **D3 post-Phase-7 review** — reset per-tick drain counters
        // so the channel-ownership debug-assert is fresh each tick.
        // Per-tick: at most one tick-time caller may drain each shared
        // core→addon channel (e.g. `structural_log` — post-#128 drained
        // per-commit by production, not by any addon hook, since the
        // hooks are `&Universe`; the counter guards direct
        // `&mut Universe` callers).
        core.reset_per_tick_drain_counters();

        // **Post-#118 review #121 footgun-2** — reset the per-segment
        // counters that back `Segment::take_port_observables` +
        // `SegmentPortState::drain_effects_at`'s channel-ownership
        // debug-asserts. Symmetric to the Universe-level reset above,
        // but iterates every segment (debug-only). Addon-resident
        // channels reset themselves inside the addon's first hook —
        // the drone addon resets `SegmentSpatialState::drain_scheduler_events_at`
        // via `SpatialSim::reset_segment_spatial_drain_counters` inside
        // `pre_core`, since `factory-core` doesn't see the spatial
        // state type.
        core.reset_per_tick_segment_drain_counters();

        // Prepare per-tick sync bitmaps on all segments (clear +
        // resize). Must happen before the power phase, which sets
        // satisfaction_changed bits. CORE SEAM.
        //
        // **#128** — hoisted ahead of `pre_core` (pre-collapse it sat
        // between the old `reconcile` and `decide` hooks). Byte-neutral:
        // it only resizes the per-segment core sync bitmaps (disjoint
        // from any addon's reconcile-work), still precedes `core_pre`,
        // and the pre_core drain's `mark_stations_dirty_batch` still
        // lands after `prepare_sync_bitmaps_all` (a resize that preserves
        // set bits, not a clear) in both layouts; `core_pre` never
        // touches the station-dirty bitmap, so the end-of-tick dirty set
        // is identical.
        core.prepare_sync_bitmaps_all();

        // Before-core hook: reconcile addon state, run the addon's
        // decision/scheduler step + enqueue this tick's effects, then
        // apply this tick's DUE effects (the drain) — all before the
        // closed-core phases observe them. **#128 plan-fold:** the drain
        // (formerly its own middle hook between the two core seams below)
        // now folds into `pre_core`'s tail; it crosses only the inert
        // `core_pre`, so this is byte-identical (module doc).
        for addon in &mut *addons {
            addon.pre_core(core);
        }

        // Closed deterministic core front half (power + fill active
        // buffers), drone-free. CORE SEAM.
        core.run_closed_tick_core_pre();

        // Closed deterministic core back half (|segment wave| +
        // research merge), drone-free. Back-to-back with `core_pre`
        // post-#128 (no addon hook sits between the two core seams).
        // CORE SEAM.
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
