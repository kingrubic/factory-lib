# Addon architecture — the composition framework

**Authoritative for** the generic **addon framework** that lets a subsystem
compose on top of the closed `factory-core` sim: the in-band / out-of-band
**taxonomy** (§1), the two-hook `Addon` trait + `CompositionDriver` tick
skeleton (§2–§3), the shared `factory-addon-types` leaf — `AddonTag` /
`BuildCompat` / `AddonError` / wire framing (§4), the `AddonSave` composite
save+hash surface (§5), the `ScheduledApplyHook` inbound-apply seam (§6), the
generic addon wire envelope (§7), the **deferred #188** multi-addon
machinery (§8), and the **client-addon render half** (§9). Landed as the
decoupling deliverable (P0–P3) under the #150 umbrella.

This doc owns the **framework**; the concrete addons have their own homes:
- [spatial-boundary.md](spatial-boundary.md) — `SpatialSim`, the sole
  *production* in-band `Addon` (drone scheduler / flights / segment-spatial),
  and the `factory-core ⊥ factory-drone` crate cut.
- [out-of-band-consumers.md](out-of-band-consumers.md) — the out-of-band seam
  (the mutation-API write path) + the per-op apply-latency tiers.
- [dimensional-storage.md](dimensional-storage.md) — the first *lib-resident*
  out-of-band addon. [construction-subsystem.md](construction-subsystem.md) —
  the construction depots that ride the same mutation ingress.

The **implementation-plan** for the deferred #188 framework machinery lives in
[`docs/plans/addon-decouple-182.md`](../plans/addon-decouple-182.md) (rots by
design; distilled *here* as it lands).

## Crate layout

Three crates carry the framework; none of them is `factory-core` (the closed
core gains no addon knowledge — the closed-core proof holds, see
[spatial-boundary.md](spatial-boundary.md)):

| Crate | Role | Deps |
|---|---|---|
| `factory-addon-types` | leaf: `AddonTag`, `BuildCompat`, `AddonError`, `encode_addon_frame`/`decode_addon_frame`, re-exports `AlignedVec` | `rkyv` only |
| `factory-composition` | the `Addon`/`CompositionDriver` orchestrator + the `AddonSave` composite-save assembly + `ScheduledApplyHook` | `factory-core` + `factory-addon-types` + rkyv/tracing/xxhash-rust/flate2 |
| `factory-drone` | ships the sole production `Addon` (`SpatialSim`); re-exports `factory-composition` as `factory_drone::composition` | (see spatial-boundary.md) |

`factory-addon-types` is the **bottom** of the addon layering: it names no
addon and no orchestrator, so every concrete addon can tag its own save/wire
sections without pulling in the heavier `factory-composition` surface.

## 1. The in-band / out-of-band taxonomy

A subsystem composes on top of `factory-core` in one of two ways. The axis is
**how it touches the sim**, not its cadence:

- **In-band addon** — a sub-tick `factory_drone::composition::Addon` (e.g.
  `SpatialSim`, the drone subsystem) the `CompositionDriver` runs *inside* each
  core tick (`pre_core` → core wave → `post_core`). Core-tick-paced; writes via
  the core effect seam (`CoreEffect::Port*`, addon-internal); its wire rides
  factory-lib's per-tick fan-out.
- **Out-of-band addon** — a subsystem that runs **beside** the core loop at its
  *own* cadence. It is **not** an `Addon` and is never inside
  `CompositionDriver`. Each core tick it reads a post-tick snapshot, decides,
  and feeds effects back through the **public mutation API** (server-origin
  `Immediate`-lane ops), not the addon-internal effect seam.

| | **In-band addon** | **Out-of-band addon** |
|---|---|---|
| Example | `SpatialSim` (drones) | dimensional storage (lib-resident); combat (embedder-side) |
| Integration | sequenced *inside* the tick by `CompositionDriver` over core's `pub` sub-tick seams | runs *beside* the tick; reads a snapshot; writes via the mutation API |
| Write primitive | core effect seam (`CoreEffect::Port*`) | server-origin `Immediate`-lane mutation ops |
| Framework cost | the full deferred #188 fold (§8) | **none** — not a tick participant |
| Cadence | locked to the tick | its own (combat 64 TPS; dimensional every-tick) |

**Out-of-band has two flavours**, by who owns the subsystem's state + wire:
- **Lib-resident** — factory-lib owns the subsystem in its own crate and emits
  (advisory, off-lockstep) wire for it. **Dimensional storage** is the first
  ([dimensional-storage.md](dimensional-storage.md)).
- **Embedder-side** — the subsystem lives entirely in the embedder; factory-lib
  emits nothing for it. **Combat** (a downstream, closed-source layer) is the
  motivating example ([out-of-band-consumers.md](out-of-band-consumers.md)).

The out-of-band seam + apply-latency tiers are documented in
[out-of-band-consumers.md](out-of-band-consumers.md). The rest of *this* doc is
the **in-band** framework.

## 2. The `Addon` trait — a two-hook contract

`factory_composition::Addon` (`crates/factory-composition/src/lib.rs`) is a
**two-hook** trait; both hooks take `&Universe` (per-segment mutation flows
through `Arc<Mutex<Segment>>` interior mutability, so no hook needs `&mut
Universe`):

```rust
pub trait Addon {
    fn pre_core(&mut self, core: &Universe);   // before the closed-core phases
    fn post_core(&mut self, core: &Universe);  // after the segment wave
}
```

- **`pre_core`** — the addon's single ordered handoff *into* the tick:
  reconcile addon-side per-segment state with core's live segment set; observe
  the frozen core snapshot and run the addon's own deterministic
  decision/scheduler step, enqueueing this tick's scheduled effects onto core;
  then apply this tick's **due** addon-domain work (cancel sweeps + the addon's
  own queue drains). The substrate `effect_apply_queue` is **not** drained here
  — core applies it at the wave head (the "in-wave apply contract"),
  so no `pre_core` observes same-tick applied substrate effects.
- **`post_core`** — react to the just-completed wave: drain observation
  channels (`Segment::take_port_observables` /
  `take_applied_port_withdraws` — the wave-applied substrate state is visible
  here), generate next-tick demand/outputs, broadcast capacity, swap buffers,
  publish per-tick bookkeeping. An effect enqueued from `post_core` must be
  **future-stamped** (`>= current_tick + 1`) — this tick's wave drain already ran.

Because both hooks take `&Universe`, **no addon can drain the tick-level
`structural_log` in-hook** (it needs `&mut Universe`; compile-time enforced) —
production drains it per-commit. `core.current_tick()` is **constant `N`**
across both hooks of one tick (only the trailing `advance_tick` advances it),
so addons may re-read it freely within a tick.

**History — the 4→2 hook collapse.** The trait previously had *four* hooks
(`reconcile / plan / apply_due_effects / observe`), one per core-seam boundary.
The dedicated middle hook existed only because the drone energy debit was once
cache-based + silently fallible and had to run *after* the power phase; an
infallible substrate reservation removed that pin, and the drain was folded
into the tail of `pre_core` (byte-identical — `run_closed_tick_core_pre` is
inert w.r.t. everything the drain touches). Docs that name the four old hooks
are labelled historical; the current trait is the two above. (The drone-side
detail of that fold lives in [spatial-boundary.md](spatial-boundary.md).)

## 3. `CompositionDriver` — the tick seam skeleton

`factory_composition::CompositionDriver` is the generic, **addon-agnostic**
orchestrator. It is **stateless** — it owns only the per-tick *sequencing* of
core's `pub` closed-tick seams and the registered addons:

```
CompositionDriver::run(core, &mut [&mut dyn Addon]):
    core.prepare_sync_bitmaps_all()
    for addon in addons: addon.pre_core(core)      ← slice (registration) order
    core.run_closed_tick_core_pre()
    core.run_closed_tick_core_wave()
    for addon in addons: addon.post_core(core)     ← slice order
    core.advance_tick()                            ← SINGLE trailing advance, after ALL addons
```

- Addons run in **slice order at every phase** (deterministic registration
  order) — the invariant that makes multi-addon composition well-defined.
- The **single trailing `advance_tick` after all addons** is the whole point:
  N addons compose with exactly one clock advance per tick. Addons must **not**
  advance the tick or call the closed-tick seams themselves.
- The per-tick `world_tick` tracing span (RAII, behaviorally inert) is owned by
  the orchestrator — one span per driver tick, ambient for every addon.

Core exposes the five `pub` sub-tick seams the driver sequences
(`prepare_sync_bitmaps_all` / `run_closed_tick_core_pre` /
`run_closed_tick_core_wave` / `advance_tick` / `drain_structural_log`); they
stay `pub` because the cross-crate orchestrator consumes them. Re-encapsulating
them behind a core-side trait is deferred (no second *spatial* sim to justify
the API). `factory-core` gains **no** `Addon`/`CompositionDriver` knowledge.

At N=1 the sole production `Addon` is `factory_drone::SpatialSim`;
`SpatialSim::tick(core)` is exactly `CompositionDriver::run(core, &mut [self]);
self.take_outputs()` — the `run + take` convenience wrapper (drone
`NetworkOutputs` are recovered via `SpatialSim::take_outputs`). Other addons
expose their own typed output accessors.

## 4. `factory-addon-types` — the shared leaf

The leaf crate carries the addon-agnostic primitives the save + wire + connect
paths need. Depends on `rkyv` only.

- **`AddonTag(pub u16)`** — the compile-time wire/save tag for one addon,
  agreed by matched server+client builds (Regime 1). It rides each section of
  the composite save blob and each frame of the addon wire envelope, so load /
  decode can route a section/frame back to the addon that produced it. At N=1
  the drone addon is `SPATIAL_ADDON_TAG = AddonTag(0)`
  (`factory-drone/src/sim.rs`).
- **`BuildCompat { core_version: u32, addons: Vec<(AddonTag, u32)> }`** — the
  connect-time **build-compatibility descriptor**. A version-skewed addon set
  silently desyncs lockstep, so connect must gate on build agreement. Both ends
  carry this in the handshake (`factory_protocol::{ClientHello, ServerWelcome}`
  each has a `build_compat` field), and the **embedder** compares them via
  `BuildCompat::check_against`, refusing on mismatch — the library performs no
  transport or refuse action itself. Equality is structural and
  **order-sensitive**: registration order is part of the identity (matched
  builds agree by construction, so a differing order is itself a build skew).
  The descriptor carries the full **vector** (not a fingerprint) so a mismatch
  is *diagnosable* (`BuildCompatMismatch::{CoreVersion, AddonSet}`).
  - `factory_protocol::local_build_compat(addons)` builds the local descriptor
    as `BuildCompat::new(PROTOCOL_VERSION, addons)` — binding `core_version` to
    `PROTOCOL_VERSION` so the core token can't be mis-supplied. At N=1 the
    embedder passes `vec![factory_drone_protocol::SPATIAL_BUILD_COMPAT_ENTRY]`
    (`= (SPATIAL_ADDON_TAG, SPATIAL_PROTOCOL_VERSION)`) — the `-protocol` crate
    is the one place that can name both halves, so neither is re-derived.
    (This replaced the dead `ClientHello.protocol_version`.)
- **`AddonError::Load(String)`** — an addon-side failure surfaced through the
  typed save facet (`AddonSave::load`); the composition layer maps it into a
  `SaveError` when assembling the composite blob.
- **`encode_addon_frame` / `decode_addon_frame`** — the **only** serde the
  generic wire envelope touches (§7). They convert between a **typed** addon
  wire message and the opaque `AlignedVec` payload; the server/client *cores*
  never see `&[u8]`. `decode_addon_frame` re-aligns into a 16-byte `AlignedVec`
  before the checked decode (a payload rebuilt from a socket read carries no
  rkyv alignment guarantee) and returns the validation error on malformed
  input rather than panicking.

## 5. `AddonSave` — the composite save + hash

`factory_composition::save` is the **thin layer** all save-path serde is
confined to. An addon that participates in the composite save implements
`AddonSave: Addon`:

```rust
pub trait AddonSave: Addon {
    const TAG: AddonTag;                                     // section tag
    type SaveState: Archive + RkyvSerialize<…>;              // typed, archivable
    fn save(&self, core: &Universe) -> Self::SaveState;
    fn load(&mut self, core: &Universe, state: Self::SaveState) -> Result<(), AddonError>;
    fn state_hash(&self, core: &Universe) -> u64;
}
```

- **`SaveBlob { universe: UniverseSnapshot, addons: Vec<(AddonTag, Vec<u8>)> }`**
  — core's snapshot plus one **typed** section per addon. Bytes appear **only**
  at the section boundary; `save`/`load` are pure `state ↔ SaveState`
  conversions on typed values.
- **`to_save_bytes` / `from_save_bytes`** — frame the blob with core's
  `SAVE_MAGIC` + little-endian `SAVE_VERSION`, gzip the rkyv-encoded `SaveBlob`.
  The only `factory-core` touch the whole save phase needs is the
  `SAVE_VERSION` bump (the blob layout changed) — the assembly deliberately
  lives in `factory-composition`, not core (no core→addon edge) and not
  `factory-drone` (not welded to one addon).
- **`state_hash`** — hashes the core snapshot bytes, then mixes each addon's
  own `state_hash` keyed by its `AddonTag`; deterministic and
  registration-order-stable, for parity tests / lockstep desync detection.
- **No save compat** (plan §13): load hard-fails on any tag-set / version
  mismatch — the section set must be **exactly** the registered addon's tag
  (missing / foreign / extra section rejects). There is no migration path
  across addon sets.

This is a **single-addon fold** — the section vector has length one
(`SpatialSim`). The generic **multi-addon** fold (and the `compose_addons!`
macro that would generate it) is the deferred #188 work (§8): `AddonSave` is
**not object-safe** (`const TAG` + associated `SaveState`), so a second in-band
addon forces the fold. At N=1, `impl AddonSave for SpatialSim` carries
`TAG = SPATIAL_ADDON_TAG`.

## 6. `ScheduledApplyHook` — the inbound scheduled-apply seam

The shared scheduled-apply executor
(`factory_protocol::mutation::apply_wire_segment_batch` / `apply_universe_op`)
must reach the paired addon at three points without `factory-protocol`
depending on a concrete addon crate. `factory_composition::ScheduledApplyHook`
is that object-safe seam, **named in `factory-core` types only**, so
`factory-protocol` depends on `factory-composition` (core-only) instead of
`factory-drone` — dropping the `factory-protocol → factory-drone` edge:

```rust
pub trait ScheduledApplyHook {
    fn is_client_mirror(&self) -> bool;
    fn commit_segment_batch_scheduled(&mut self, core: &mut Universe, …) -> Option<…>;
    fn on_world_removed(&mut self, core: &mut Universe, world: WorldId) -> Option<RemovedWorldCache>;
}
```

`is_client_mirror` gates the server-only research-bitmap revalidation and the
server-only world-removal drone cascade — the addon's mode stays addon-internal,
exposed *through* the hook rather than removed from it. At N=1 the sole
implementor is `SpatialSim`; its method bodies are the existing
`commit_segment_batch_paired_scheduled` / world-removal-cascade logic, reached
through the trait at the same points with byte-identical committed state.

## 7. The generic addon wire envelope

Each addon owns its own **typed** wire messages; the transport carries them
inside a generic, addon-agnostic envelope:

- `factory-server`'s `ServerOutput::SendAddon*` family (`SendAddonTick`,
  `SendAddonUniverseCtx`, `SendAddonWorldSnapshot`) and `factory-client`'s
  `ClientInput::ReceiveAddon*` family (`ReceiveAddonTick`,
  `ReceiveAddonUniverseContext`, `ReceiveAddonScheduled`,
  `ReceiveAddonMutationRejected`, `ReceiveAddonWorldSnapshot`) each carry
  `(AddonTag, payload: AlignedVec)` — one variant per delivery point (per-tick
  fan-out, universe context, resync snapshot, and the client-inbound
  scheduled-apply / mutation-rejected notifications).
- `ServerAddons` / `ClientAddons` are thin **borrowing views** (on the server /
  client respectively) that own the per-addon wire fan-out: they call
  `encode_addon_frame` on a typed message to build the payload and
  `decode_addon_frame` to recover the typed value on the far side. The cores
  never see `&[u8]` — the same Regime-1 confinement the composite save path
  applies. The tag (matched builds) routes a frame back to the addon that
  produced it.

This envelope is what lets a second addon add its own wire **without editing
`factory-server` / `factory-client` / the protocol enums**.

## 8. The deferred #188 multi-addon framework

Landed (P0–P3): the `Addon`/`CompositionDriver` sequencing (§2–§3), the
`ScheduledApplyHook` seam (§6), the generic wire envelope (§7), the
single-addon `AddonSave` fold (§5), and the `BuildCompat` handshake (§4). This
is enough for **one** in-band addon (`SpatialSim`) driven generically.

**Deferred under #188** — the full *multi-addon* framework machinery: the
`compose_addons!` macro, a generic `DedicatedServer<A: AddonSet>`, the typed
`AddonWire`/`AddonSet`, `AddonCtx`, per-op `validate`, and the **multi-addon
save / state-hash / resync folds** (the object-safe generalization of §5). It
is **blocked on a concrete in-band 2nd addon** — abstracting the fold from
N=1 is the mistake #188 cautions against. Combat does **not** qualify: it is
**out-of-band** (§1, [out-of-band-consumers.md](out-of-band-consumers.md)) and
needs none of this. Dimensional storage is out-of-band too. So no in-band 2nd
addon exists yet, and the framework stays deferred with its design-of-record
in [`docs/plans/addon-decouple-182.md`](../plans/addon-decouple-182.md).

The out-of-band side has its own deferred abstraction: a shared out-of-band
trait/harness stays deferred until a *second lib-resident* out-of-band addon
exists (the category + naming in §1 are the durable part now).

## 9. The client-addon render half

The framework so far describes an addon's **sim half** — the mirror state that
participates in `CompositionDriver::run` and ingests tag-routed wire frames on
the client's sim slot. A client addon has a second half: a **render half** that
lets a rendering thread read the addon's drawable state **without touching the
sim** — the same three-phase (advance → sync → read) split the core caches use,
so `render_view()` reads never take the sim lock and never race `tick_sim`.

A client addon is therefore a **sim half** ⊕ a **render half**: a
services-resident *render projection* (a copy of the render-relevant state on
`ClientServices`, under the concurrent wrapper's services `RwLock`), published
in Phase 2 and read through `RenderView`. Five laws govern it:

- **placement** — everything a renderer reads lives on `ClientServices`; render
  reads never reach into the sim half. A `RenderView` borrows only
  `&ClientServices` and has no path to the addon's sim state (a compile-fail
  doctest pins that it cannot name the sim).
- **publish** — a dirty-gated copy/join from the sim half during Phase 2, under
  the existing services-write window; no new lock structure. Publish is
  **event-paced** (gated on a monotonic per-source generation counter), not
  tick-paced — an idle tick republishes nothing, and interpolation carries
  motion between events.
- **read** — typed `RenderView` accessors; poll-only registries (edges stay on
  the `ClientOutput` stream). Sub-tick interpolation helpers live client-side
  (the render clock is a client type; the addon stays render-agnostic).
- **lifecycle parity** — projections republish from source on a generation
  change; source scrubs stay the sim half's job. The projection has no
  lifecycle logic of its own, so it cannot diverge from the sim half beyond one
  publish (a verbatim copy converges within a single publish).
- **determinism firewall** — projections are never hashed, saved, or fed back
  to the sim; any registry-id fold uses `try_get` (the overlay's second-ingress
  discipline, [overlay.md](overlay.md)).

**Publish placement is load-bearing.** The networked tick syncs the render
caches *before* a post-sync phase that can still mutate the sim half (a
born-config `Add` tears down the ghost it replaces, and that same-tick
coincidence with the real entity's cache appearance is a no-flicker contract).
So the publish runs **twice**: once at the Phase-2 sync tail, then a
generation-gated late-publish after the post-sync phase — **inside the same
services-write critical section** as the cache sync (the concurrent `ReceiveTick`
arm holds one guard across sim → sync → post-sync). The gate makes the second
call free on ticks that touched no addon registry; a release-and-reacquire shape
would open a reader window for a double-draw, so the late-publish must stay in
that one critical section. The publish is **mode-agnostic** — a listen-host's
authoritative addon publishes through the identical seam (never gate on
`is_client_mirror`).

**N=1 concreteness.** At one client addon (`SpatialSim`) this is a concrete
field (`ClientServices::spatial_render`) with named `RenderView` accessors, not
a generic registry — exactly as `ClientServices::dimensional` is a concrete
field. The generic shape (a per-tag render-slot registry, a `publish_render`
facet on the addon trait family, decode-site routing) is the **#188 rider**:
recorded, not built, until a second in-band addon forces it (§8). The concrete
render half is documented per-addon — [spatial-boundary.md](spatial-boundary.md)
for the drone / ghost / construction projection, and the client walkthrough in
[client-integration.md](client-integration.md).

## Maintenance clause

This doc is the design-of-record for the **generic addon framework**. Keep it
current when:
- the `Addon` hook set changes (today: 2 hooks — `pre_core` / `post_core`), or
  the `CompositionDriver::run` seam order changes;
- `AddonTag` / `BuildCompat` / `AddonError` / the wire-framing helpers change
  in `factory-addon-types`, or the handshake carrier moves;
- the `AddonSave` surface or `SaveBlob` layout changes (with the `SAVE_VERSION`
  bump), or the single-addon fold generalizes (the #188 multi-addon landing —
  distill it here and prune the plan);
- `ScheduledApplyHook` or the addon wire envelope grows/shrinks a method/variant;
- the **client-addon render half** (§9) grows a law, the publish cadence
  changes, or the N=1 concrete projection generalizes toward the #188 rider;
- a **second in-band addon** lands (forces #188) or a **second lib-resident
  out-of-band addon** lands (forces the out-of-band harness).

Concrete-addon specifics stay in their own docs (spatial-boundary.md,
out-of-band-consumers.md, dimensional-storage.md, construction-subsystem.md);
this doc stays addon-agnostic.
