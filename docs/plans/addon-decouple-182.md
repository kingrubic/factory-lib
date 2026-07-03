# Addon / Mod decouple (#182) — implementation plan

**This is an implementation/workstream plan (`docs/plans/`), not architecture (`docs/claude/`).** It rots by design — file:line refs (§4), phasing (§10), the issue map (§17), the review (§19). The **as-built** framework (P0–P3) is already distilled in [`docs/claude/addon-architecture.md`](../claude/addon-architecture.md) (the durable design-of-record). **On #188 completion: fold the deferred multi-addon machinery** (the 3-trait model, Regime 1/2, `compose_addons`/generic server, multi-addon save/hash/resync folds, the topology axis) **into that doc and delete this plan.** See `docs/plans/README.md`.

**Status (2026-06-22):** #182 **closed** — the decoupling deliverable **P0–P3 landed** (save-delegation #183 `2486883`; collection-driven tick + generic wire envelope + `ScheduledApplyHook` #184 `1c4124f`…`b81fbf8`; `BuildCompat` handshake #185 `ba27344`). The remaining **in-band typed-addon framework machinery (P4 + P5)** — `compose_addons!`, generic `DedicatedServer<A>`, `AddonWire`/`AddonSet`, `AddonCtx`, per-op `validate`, multi-addon save/resync folds, trait facets, seam re-encapsulation, #159's `SegmentAddonView`, the P5 docs distill — is **deferred under #188, blocked on a concrete in-band 2nd addon** (combat is out-of-band per #186 and does not qualify). **This doc is the design-of-record for #188** and stays until that framework lands. (Caveat: §15's *combat-as-in-band-addon* shape is the **rejected** path — combat is out-of-band; see `docs/claude/out-of-band-consumers.md`. The §15 design is kept for the record / in case the in-band decision is ever revisited.)
**Last revised:** 2026-06-22.
**Decisions locked (AskUserQuestion):**
- **Loading model = compile-time addons.** Addons are Rust crates that `impl Addon`, registered by the embedder at startup. Out-of-tree crates (the closed-source combat mode) are first-class. Version-gated at connect. Runtime binary plugins (cdylib/WASM) are **out of scope** (see §11).
- **Typed, not erased (Regime 1).** Vendors compile their own matched server+client from our source + their addon(s); the set is compile-time-fixed, so we use the **type system** — typed `AddonWire`/`AddonSave`, serde in one thin layer, three traits (object-safe `Addon` + typed wire/save), `compose_addons!` macro, generic `DedicatedServer<A: AddonSet>`. §5, §18.
- **Opaque bytes / `dyn` / reverse-DNS `AddonId` = Regime 2 (dynamic loading), deferred.** §6, §18.
- **Wire is optional + two-mode:** in-band typed frames (spatial) or **out-of-band own channel** (combat, forced by 2× cadence). §15.3–15.5.
- **Save = in-band composite; spatial fully migrates** onto the typed generic path. §13.
- **Two facets the coupling sweep forced into the trait:** an addon **lead-time constraint** (§5 `min_lead_time`) and the **`AddonCtx` hub handle** (§15.6).
- **Forward-looking second axis (§20):** "spatial" is a **pluggable topology substrate** (grid | hex | graph | …), eventually swappable at build time; drones reclassify to a topology-consumer addon. First cut: combat on the narrow seam, drones stay in `factory-drone`; migrate + promote to a swappable `SpatialTopology` trait once a 2nd consumer/impl proves the seam. Narrow-seam-now, don't ossify.

---

## 1. Goal

Let the **embedder** decide which addons are installed, and make `factory-server` / `factory-client` stop hard-coding the spatial (drone) addon. Concretely:

1. Server & client drive a **caller-supplied set of addons** through the existing `CompositionDriver`, instead of owning a concrete `SpatialSim` field.
2. Each addon owns its **own wire messages** (typed `AddonWire`; serde confined to one thin layer — opaque bytes only in the deferred Regime 2, §18).
3. Each addon owns its **own save/load + state-hash section**; the orchestrator assembles the composite blob (the user's explicit ask).
4. A second addon (the closed-source combat mode, and later third-party mods) can be added **without editing `factory-server`/`factory-client`/protocol enums**.

Non-goal: changing what the sim *does*. This is a boundary/wiring refactor.

---

## 2. Premise corrections (from the code audit)

Two things the initial framing got subtly wrong; the design must start from the real state.

### 2.1 Core does **not** absorb spatial save state

`factory-core`'s `Universe` (`crates/factory-core/src/world/orchestrator.rs:366`) and `UniverseSnapshot` (`crates/factory-core/src/world/snapshot.rs:137`) have **zero** drone/spatial fields. The spatial runtime (`segment_spatial: BTreeMap<SegmentId, Mutex<SegmentSpatialState>>`, `drone_networks`, …) lives on `SpatialSim` (`crates/factory-drone/src/sim.rs:544`). `SegmentSpatialState` is defined in `factory-drone` (`segment_spatial_state.rs:170`). The state extraction already happened (Steps 0–6).

**What is actually welded** (the real target of the "delegate save to the orchestrator" ask):
- `SaveBlob` is a fixed 2-field struct — `struct SaveBlob { universe: UniverseSnapshot, spatial: SpatialSnapshot }` (`crates/factory-drone/src/spatial_snapshot.rs:274`). It hard-codes "core + the one addon."
- `to_save_bytes` / `state_hash` / `from_save_bytes` are **inherent methods on `SpatialSim`** (`sim.rs:4274/4192/4307`) that hand-assemble `SaveBlob { core.snapshot(), self.spatial_snapshot(core) }`. The orchestrator owns none of it.
- `SAVE_MAGIC` / `SAVE_VERSION` (=23, `snapshot.rs:588`) / `SaveError` live in `factory-core`. PROTOCOL=35 (`factory-protocol/src/lib.rs:542`), SPATIAL_PROTOCOL=19 (`factory-drone-protocol/src/lib.rs:409`). *(verified 2026-06-19; the `to_save_bytes`/`state_hash`/`from_save_bytes` methods are at `sim.rs:4404/4322/4437` — the `:4274/4192/4307` above drifted ~+115.)*

Implication: generalizing save **requires no `factory-core` change**. It's a `factory-composition` + `factory-drone` refactor. Cheapest axis.

### 2.2 Tick orchestration is already generic — just unused in production

`CompositionDriver::run(core: &mut Universe, addons: &mut [&mut dyn Addon])` (`crates/factory-composition/src/lib.rs:302`) already:
- takes a **slice** of `dyn Addon`,
- iterates **in registration (slice) order** at both hook boundaries,
- emits a **single trailing `advance_tick`** after all addons.

The `Addon` trait (`lib.rs:242`) has two hooks: `pre_core(&mut self, &Universe)` and `post_core(&mut self, &Universe)`. Both clean of spatial types.

Production doesn't use it: `factory-server` calls `spatial.tick(universe)` (`factory-server/src/lib.rs:3971`), which is `run([self]); take_outputs()` internally. So the multi-addon tick path *exists and is tested* (the `ProbeAddon` tests) — it's just not wired into the server/client.

**Residue in the "generic" layer:** the driver's doc-comments still describe drone specifics, and it calls `wake_trace::set_current_tick` (`lib.rs:315`, a parity-oracle concern). Minor; clean up during the work.

---

## 3. Hard constraint: determinism / lockstep

This is a lockstep sim. Client **and** server both *run* every addon and must stay byte-identical. Therefore "installable mods" here means **deterministic addons compiled into both the client and server builds, version-gated at connect** — not hot-loaded binaries. The closed-source combat crate fits perfectly: the **vendor compiles their own matched server+client** from our source + their addon (Regime 1, §18), so the build names combat's types directly — no erasure needed (combat is additionally out-of-band on the wire, §15). Dynamic loading into a *vanilla* server — the only place opaque bytes would be forced — is the deferred Regime 2.

Every addon must therefore guarantee: deterministic across server/client given identical inputs; identical version on both ends (handshake, §8); stable iteration order; no wall-clock/FP nondeterminism. These are addon-author obligations the trait doc must state.

---

## 4. Current coupling inventory (what must change)

### Tick path
- `DedicatedServer { …, spatial: SpatialSim }` concrete field (`factory-server/src/lib.rs:903`); ditto `ServerView<'a>.spatial: &'a mut SpatialSim` (`:851`) and client `SimState.spatial: SpatialSim`.
- Tick call `spatial.tick(universe)` (`:3971`).

### Wire enums (the bulk)
Server `factory-server/src/lib.rs`:
1. `ServerInput::ClientSpatialMutation` (`:123`)
2. `ServerOutput::SendSpatialTick` (`:232`)
3. `ServerOutput::BroadcastSpatialSegmentMutationScheduled` (`:264`)
4. `ServerOutput::SendSpatialUniverseContext` (`:340`)
5. `ServerOutput::SendSpatialWorldSnapshot` (`:367`)
6. `ServerOutput::RejectSpatialMutation` (`:409`)
7. Per-tick fan-out building `SpatialTick` + `bucket_drone_outputs_by_world` (`:4525`) + `filter_drone_outputs_for_client` (`:4584`) + `BucketedDroneOutputs` (`:4517`)
8. `handle_client_spatial_mutation_impl` (`:3287`) + `HandleFamily::SpatialSegment`

Client `factory-client/src/lib.rs`:
9. `ClientInput::{ReceiveSpatialTick, ReceiveSpatialSegmentMutationScheduled, ReceiveSpatialMutationRejected, ReceiveSpatialUniverseContext, ReceiveSpatialWorldSnapshot}` (`:259`–`:343`)
10. The closed dispatch `match` + handlers (`:1244`–`:1296`), `apply_drone_outputs` (`:1965`), `apply_world_snapshot_bundle_immediate_inner` (`:2763`, core-then-spatial apply)

### Protocol payloads
`SpatialTick` / `DroneSegmentOutputs` / `SpatialUniverseContext` / `SpatialWorldBundle` — typed rkyv structs (`factory-drone-protocol`, `factory-drone/src/spatial_snapshot.rs`). **Not opaque bytes.** rkyv has no `dyn` archive ⇒ can't add typed out-of-tree variants.

### Wire-apply executor — `factory-protocol → factory-drone` (the deeper muddle; verified via `cargo tree`)
The shared scheduled-apply executor `factory_protocol::apply_wire_segment_batch` (`crates/factory-protocol/src/mutation.rs` ~:279) — used by **both** server scheduled-apply and the client mutation pump (lockstep) — ends in a hardcoded `spatial.commit_segment_batch_paired_scheduled(universe, segment_id, batch)` so the spatial-owned `SegmentStationSpatialIndex` mirrors station add/remove in lockstep with core. So the "core" protocol crate **depends on `factory-drone`** (a real `cargo tree -p factory-protocol -e normal` edge, since Step 5c-ii) and its apply path is welded to the concrete `SpatialSim`. This is **surface 2 (commit)** in the five-surface model (§15.2). `ApplyContext` is `pub(crate)` in core (`mutation.rs:1341`); the forgeable surface is the `#[doc(hidden)] pub` `*_scheduled` commit methods. **This is the same coupling as the server one, one layer down** — see §15.10 for how generalizing surface 2 removes the edge and subsumes #177.

### Wire-ingress ABA validation — preserve the seam through the generalization
The existing wire-ingress ABA layer — `validate_wire_ops` / `External { id, generation }` / `WireValidationError::StaleRef`, and the per-ref `validate_*_ref` family (`orchestrator.rs:1167+`) — **must survive** the wire/apply generalization. The generic `validate` + apply path (§5) keeps a **clean per-ref generation-validation hook** so the deferred wire-ABA gates (#140 world / #142 drone-network) and the not-yet-built universe-mutation ops (#143/#144/#145) drop into the post-#182 structure cleanly rather than being re-threaded. ABA risk tracks the **container**: DenseMap-backed ids reuse slots and need a generation gate (worlds = `DenseMap`, #140 real-but-deferred; drone-networks gated via `drone_network_generations`, #142); the **`SegmentId` (BTreeMap + monotonic `next_segment`) is reuse-free and needs no gate** — #139 audited safe (2026-06-20: `orchestrator.rs:189/:379`, resolver compares the full id at `resolver.rs:373`; invariant: if segment reuse is ever introduced, bump the vestigial `generation` field — the resolver already gates).

### Save
- `SaveBlob` 2-field (`spatial_snapshot.rs:274`); assembly methods on `SpatialSim` (§2.1).

### Handshake
- `ClientHello.protocol_version` exists but is **dead** — written, never compared at connect (`factory-protocol/src/lib.rs:356`, only asserted in a round-trip test). `ServerWelcome` has no version field. No negotiation hook exists today.

---

### Exhaustive weld inventory — full four-crate sweep (2026-06-16)
A sweep of `factory-protocol`/`-server`/`-client`/`-host` for every concrete `SpatialSim` / `factory_drone::` reference confirms the five-surface model **covers every weld** and surfaces ~30 sites beyond the headline five. **No consumer crate is clean.** By surface (S0–S7), with the non-obvious welds called out:

- **S0 deps (verified `cargo tree`):** all four → `factory-drone` (normal). Target: becomes `factory-addon-types` + `factory-composition`; the concrete `factory-drone` edge **drops** (the surface-2 litmus, §15.10).
- **S1 tick + ownership (heaviest):** owned `SpatialSim` on `DedicatedServer` (`server:923`), `NetworkedClient` (`client:720`), `ListenHost` (`host:51`), both `Concurrent*` wrappers; `universe_and_spatial_mut` splits ×3 crates; `spatial.tick()` (`server:3971`, `client:1943`). → `Vec<Box<dyn Addon>>` + `CompositionDriver` (P1).
- **S2 commit/apply — TWO executors:** core-segment `apply_wire_segment_batch` → `commit_segment_batch_paired_scheduled` (`protocol:284`) **+** a second direct `commit_segment_batch_paired` (`client world.rs:370`); spatial-segment `apply_wire_spatial_segment_batch` (`server:4488`, `client mutation_pump.rs:278`). → surface-2 commit hook + surface-4 addon-mutation family.
- **S3 save/hash/resync — bigger than the SaveBlob:** `world_state_hash` (`server:4071`, `client:2269/2292`), `state_hash` (`client:2170`); resync **build** `active_flights()` (`server:2515`) + `segment_spatial_touching_world` (`server:2537`); resync **apply** `apply_spatial_world_bundle` (`client:2923`) + `apply_spatial_universe_context` (`client:3139`) + host `restore_spatial_*` (`host:453+`). → surface-3 hash hook + surface-4 resync build/apply hooks.
- **S4 wire + fan-out + ingest:** the known enum variants; `bucket_drone_outputs_by_world`/`filter_drone_outputs_for_client` (`server:4130/4139`); drone ingest `enqueue_flight_events`/`queue_cancel` (`client:2073/2082/2936`); checksum loop (`client:2241-2292`). → opaque envelope + addon-owned bucket/filter/ingest (P2; combat out-of-band, §15).
- **S5 segment + world lifecycle (scattered):** `seed_segment_spatial`/`drop_segment_spatial` (`host:813/833/855`); world-removal `cascade_drone_state_for_removed_world` + `remove_world_cache` (`protocol:856/858`, `client:3260/3262`); read accessor `with_segment_spatial` (`client services.rs ×4`). → surface-5 generic lifecycle slot (W6).
- **S6 mutation routing:** `handle_client_spatial_mutation_impl` + `HandleFamily::SpatialSegment` (`server:2281/3468+`). → generic `ClientAddonMutation` routing (P2).
- **S7 — TWO newly-surfaced cross-cutting welds:**
  - **Lead-time floor:** the server invariant `min_apply_latency ≥ drone_pipeline_delay + 2` is welded to a spatial policy constant — `min_apply_latency_floor(factory_drone::policy::DEFAULT_DRONE_PIPELINE_DELAY)` (`server:888`), `clamp_drone_pipeline_delay` (`server:1091/1108`, `host:456/477`), `drone_pipeline_delay()` (`host:310`). This is exactly what #179 hardened. → **NEW facet: an addon declares its own minimum lead-time constraint; the server asserts the max over installed addons.**
  - **Mode discrimination:** `is_client_mirror()` branched in `protocol:790/855`, `server:4003`, `client:3259`. → mode stays addon-internal (§5); branch sites fold into the addon's own hooks.

**Headline:** five surfaces cover every weld, but the trait must additionally expose (a) an addon **lead-time/scheduling constraint** (S7), and (b) **per-surface resync build+apply + hash** — S3 is materially bigger than §7's SaveBlob-only framing implied. And `factory-protocol`'s coupling is **broader than #177**: it also threads `&mut SpatialSim` through world-removal (`apply_universe_op`, `mutation.rs:751/856/858`) and branches on mode — so dropping the protocol→spatial edge (§15.10) requires generalizing those too, not just the segment-commit.

## 5. Target: the `Addon` trait, extended

**Regime note (the key reframe — see §18).** Each vendor compiles their *own* matched server+client from our source plus their addon(s); the addon set is **fixed at compile time**, so the build can name every addon type. We therefore lean on the **type system**, not type-erasure: typed wire/save messages, with serde confined to one thin generic layer. The opaque-byte / `dyn` / string-`AddonId` machinery (§6) is **Regime 2 — dynamic loading into a vanilla server** — and is deferred.

The surface splits into **three traits**, by what each needs and whether it can be object-safe. Shared leaf types (`AddonTag`, `AddonError`, `Subscription`) live in **`factory-addon-types`**:
- **`Addon` — object-safe** (tick + lifecycle + scheduling): no associated types ⇒ usable as `&mut dyn Addon`, which is how the orchestrator runs the heterogeneous per-tick sweep.
- **`AddonWire` — typed** (associated message types): NOT object-safe; the thin wire layer uses it at concrete types (Regime 1 knows them all). **Optional** — an out-of-band addon (combat) doesn't implement it (§15.3).
- **`AddonSave` — typed** (associated save-state type): optional; in-band composite save.

```rust
// ---- factory-addon-types (leaf): shared, addon-agnostic primitives ----
/// Compile-time wire/save tag agreed by the matched server+client builds
/// (Regime 1). Regime 2 promotes this to a reverse-DNS string — see §18.
pub struct AddonTag(pub u16);
/// Per-addon wire message KIND — the closed, framework-defined set (one per
/// `AddonWire` assoc type). Carried on the frame so dispatch picks the right
/// associated type at runtime. [review-A High] `AddonTag` alone can't route
/// bytes to Delta-vs-Snapshot-vs-Ack.
pub enum MsgKind { Delta, UniverseSnapshot, WorldSnapshot, Command, CommandAck }
/// Where an addon's mutation family applies relative to the core families —
/// generalizes the *hardcoded* `Universe→Segment→SpatialSegment→PowerTopology`
/// order (`server:3934`). [review-B C1] Intra-phase tiebreak = registration
/// order, folded into the build-compat hash (§8) so a reordered set refuses
/// to connect (#175).
pub enum ApplyPhase { PreUniverse, PostUniverse, PostSegment, PostPower }
pub enum AddonError { /* save/load + version-mismatch */ }
pub struct Subscription<'a> { pub worlds: &'a [WorldId] /* later: aoi/faction (§16) */ }

// ---- factory-composition: object-safe core (the dyn-sweep trait) ----
pub trait Addon {
    fn tag(&self) -> AddonTag;
    fn apply_phase(&self) -> ApplyPhase;          // cross-family ordering slot [C1]

    // tick — AddonCtx = &core + &dyn SubstrateQueries + lock_view(seg)  (§15.6)
    // INVARIANT [review-A Low]: AddonCtx borrows only core/hub, NEVER the
    // calling addon — else `&mut self` + `ctx` alias and won't compile.
    fn pre_core(&mut self, ctx: &AddonCtx);
    fn post_core(&mut self, ctx: &AddonCtx);

    /// Min lead (ticks) between a mutation being *accepted* and *applied*, so
    /// in-flight effects settle before a retype/removal lands. Server asserts
    /// `min_apply_latency >= max(addon.min_lead_time()) + margin` at every
    /// ServerView/construction (today hardwired to the spatial floor — §4 S7, #179).
    /// Default 0 (combat = 0 — cancels nothing, handoff D5). [C8 RESOLVED §21:
    /// floor = max(min_lead_time) + mechanics-min (drain at current+1 ⇒ ≥1),
    /// drone-INDEPENDENT — P1 covers single-tick straddles in a no-drone build.]
    fn min_lead_time(&self) -> Ticks { 0 }

    // lifecycle (§4 S5 / W6) — paired seed/drop + lazy reconcile. BOTH segment-
    // AND world-level: world-removal drives a real spatial cascade today
    // (`cascade_drone_state_for_removed_world` + `remove_world_cache`,
    // protocol:856/858) — [review-B coverage gap] world hook was missing.
    fn on_segment_added(&mut self, ctx: &AddonCtx, seg: SegmentId);
    fn on_segment_removed(&mut self, ctx: &AddonCtx, seg: SegmentId);
    fn on_world_removed(&mut self, ctx: &AddonCtx, world: WorldId);
}

// ---- factory-composition: TYPED wire facet (NOT object-safe; optional) ----
// Serde lives ONLY in the thin layer below — never inside the addon.
pub trait AddonWire: Addon {
    type Delta:            Archive;   // per-tick incremental
    type UniverseSnapshot: Archive;   // cold-start, cross-world scope
    type WorldSnapshot:    Archive;   // cold-start, per-world scope
    type Command:          Archive;   // client → server intent
    type CommandAck:       Archive;   // server → peers: scheduled / rejected

    // PRODUCE (server) — Subscription = the client's interest scope.
    // INVARIANT [review-B C2]: universe_snapshot/world_snapshot MUST capture at
    // the SAME tick the orchestrator stamps the core bundle — the resync gate
    // keys on ONE `at_tick` for core + every in-band addon (§6).
    fn delta_for(&self, scope: &Subscription) -> Option<Self::Delta>;
    fn universe_snapshot(&self, scope: &Subscription) -> Self::UniverseSnapshot;
    fn world_snapshot(&self, world: WorldId) -> Self::WorldSnapshot;

    // CONSUME (client mirror) — the types make apply_universe_snapshot(world_snap)
    // a COMPILE error (point 3)
    fn apply_delta(&mut self, core: &mut Universe, d: Self::Delta);
    fn apply_universe_snapshot(&mut self, core: &mut Universe, s: Self::UniverseSnapshot);
    fn apply_world_snapshot(&mut self, core: &mut Universe, world: WorldId, s: Self::WorldSnapshot);

    // COMMAND (server validates + schedules) — addon returns a verdict; the
    // orchestrator does the generic broadcast (addon never names a wire enum).
    // [C3/Q5 RESOLVED §21]: returns a PER-OP verdict (CommandAck carries the
    // accept / reject-with-retry set), consulting P2 `ctx.substrate.scheduled_change`
    // — the generic form of #174's conflict gate; not a drone hook.
    fn validate(&mut self, ctx: &AddonCtx, scope: &Subscription,
                cmd: Self::Command, at: Ticks) -> Outcome<Self::CommandAck>;
}

// ---- factory-composition: TYPED save facet (optional) ----
pub trait AddonSave: Addon {
    type SaveState: Archive;                                    // typed, not bytes
    // [review-B C5]: SaveState must record the addon's lazy-consume CURSOR
    // (§15.8 journal) so a reload re-derives any deltas straddling the save
    // boundary — else combat is reconstructed one tick behind a core that
    // already absorbed them (an off-by-one that survives state_hash).
    fn save(&self, core: &Universe) -> Self::SaveState;
    fn load(&mut self, core: &Universe, s: Self::SaveState) -> Result<(), AddonError>;
    fn state_hash(&self, core: &Universe) -> u64;
}

// ---- the ONLY serde site: a thin generic wire/save layer ----
// WireFrame { tag: AddonTag, kind: MsgKind, bytes: AlignedVec }  (kind: [review-A];
// AlignedVec because rkyv needs 16-byte alignment).
fn encode<T: Archive>(tag: AddonTag, kind: MsgKind, msg: &T) -> WireFrame;  // rkyv::to_bytes
fn decode<T: Archive>(frame: &WireFrame) -> Result<T, AddonError>;          // rkyv::from_bytes (OWNED)
//   ^ [review-A High] OWNED, not `&T::Archived` — the apply hooks take owned
//     values anyway, and `&T::Archived` needs a CheckBytes bound + borrow the
//     repo's production path (`from_bytes`) never uses.
```

**Naming (point 2):** produce = `*_for`/`*_snapshot` (returns a value), consume = `apply_*` (takes one); `delta` vs `*_snapshot`, and `universe_` vs `world_` scope, are explicit — and the *types* make the distinctions unforgeable, not merely named.

**Dedup dropped from the API (point 1):** it was an artifact of *bucket-then-union* assembly (a cross-world entity is in two world-buckets; a both-worlds client sees it twice), not a correctness requirement. A `delta_for` that iterates entities and tests scope membership emits each once with no dedup. How an addon computes `delta_for` is its business; the trait says nothing about dedup.

### Mode (authoritative vs mirror)
Today `is_client_mirror` is a private `SpatialSim` bool (`sim.rs:563`); the trait/driver know nothing. Keep it **addon-internal** — each addon is constructed in server-mode or mirror-mode by the embedder (server builds authoritative addons, client builds mirror addons). The trait does not need a mode method; the `apply_*` (inbound) hooks are simply the only ones a mirror addon acts on, and `validate_and_schedule` / scheduler work is the authoritative side. This keeps the driver mode-agnostic, as it is now.

### Output recovery — typed, not erased
`delta_for(scope) -> Option<Self::Delta>` *is* the output-recovery seam (replacing the bespoke `SpatialSim::take_outputs()`), returning a **typed** value. No `Box<dyn Any>`, no opaque bytes inside the addon — bytes appear only at the `WireFrame` boundary, in the thin layer. This keeps spatial's existing typed methods intact (the opaque-byte version was a regression for the deferred Regime 2).

---

## 6. Wire transport: typed frames (Regime 1) + the deferred opaque envelope (Regime 2)

In-band addons (spatial) ride factory-lib's transport; out-of-band ones (combat) don't (§15.3–§15.5).

**Regime 1 (near-term).** Each in-band addon's typed `AddonWire` messages are serialized **once** by the thin layer (§5 `encode`/`decode`) into a tagged `WireFrame`, multiplexed onto the connection alongside core's frames. The tag is the compile-time `AddonTag`; the matched server+client builds agree on it, and dispatch is a generated match over the **known** addon set (no `dyn Any`, no per-message type-erasure). Typed end to end; bytes live only inside `WireFrame`.

**Regime 2 (deferred — dynamic loading into a vanilla server).** A host not compiled with the addon *can't* name its types, so it falls back to an opaque, string-`AddonId`-tagged envelope + `dyn` dispatch. This is the **only** place opaque bytes are forced:

```rust
// server -> client
enum ServerOutput {
    SendTick { client, tick: ServerTick },                                 // core (unchanged)
    SendAddonTick { client, addon: AddonId, payload: AlignedVec },          // per-client filtered
    SendAddonContext { client, addon: AddonId, payload: Box<AlignedVec> },  // resync (boxed: large)
    SendAddonWorldSnapshot { client, addon: AddonId, world: WorldId, payload: Box<AlignedVec> },
    BroadcastAddonScheduled { recipients, addon: AddonId, payload: AlignedVec },
    RejectAddonMutation { client, addon: AddonId, payload: AlignedVec },
    // ... core variants unchanged ...
}
// client -> server
enum ServerInput {
    ClientMutation { /* core */ },
    ClientAddonMutation { client, addon: AddonId, payload: AlignedVec },
}
```
Client mirror enums (`ClientInput`) get the symmetric `ReceiveAddon*` variants.

### Cost / tradeoff
**Regime 1 has no extra hop** — the addon's typed message is serialized once by the thin layer, exactly as core serializes its own messages; full type safety, no zero-copy loss. The extra serialize/deserialize hop + loss of cross-boundary zero-copy is a **Regime-2-only** cost (the opaque envelope), incurred only if/when dynamic loading is built.

### Per-client filtering
Per-client interest lives in the addon, not the server: `delta_for(scope)` / `*_snapshot(scope)` take the client's `Subscription` (today its world set, reused from `ClientState.assigned_worlds`, `factory-server/src/lib.rs:451`). The addon projects its typed state to that scope and returns a typed message; **no dedup in the contract** (point 1 — that was a bucket-then-union artifact, addon-internal at most). A future non-world subscription axis (fog-of-war, AoI) extends `Subscription` without changing the trait (§16).

### Emit ordering + multi-addon resync (load-bearing — must preserve)
Today: `SendSpatialTick` is emitted **immediately before** `SendTick` (`:3989`/`:3998`); for resync the client **stashes** the `SpatialWorldBundle` and the paired core `ReceiveWorldSnapshot` is the **trigger** that pops+applies it (`:2763`). Generalized rule the orchestrator must enforce:

> **Every addon's wire message precedes its paired core message, in registration order; the core message is the commit/trigger point.** On resync, all addon bundles stash; the core snapshot triggers the joint apply.

**Multi-addon resync completeness [review-B C2].** The current trigger pops *exactly one* bundle and gates on the core `at_tick`; with N in-band addons the orchestrator must:
1. **buffer every in-band addon's bundle** for a `(world_id, at_tick)` and trigger the joint apply **only when core + every registered in-band addon bundle are present** — else defer the whole set / await full resync (applying a partial set is a lockstep hole: server applied N, client N−1 at the same tick);
2. apply **core-then-all-addons in deterministic addon order** (the §5 `apply_phase` order, then registration tiebreak);
3. rely on the §5 same-`at_tick` capture invariant (every addon's snapshot is taken at the tick the core bundle is stamped) — the single-`at_tick` gate depends on it.

All of this must be guaranteed by construction in the fan-out / stash-and-trigger loop, not by per-addon discipline.

---

## 7. Target: composite save/load (orchestrator-owned)

The user's explicit ask. Move assembly off `SpatialSim` onto the composition layer; generalize the blob — but **typed** (each addon `save()`s a typed `AddonSave::SaveState`; bytes appear only at the section boundary, in the thin layer).

```rust
// bytes only at the section boundary; each section is the thin layer's
// serialization of an addon's TYPED `AddonSave::SaveState`.
struct SaveBlob {
    universe: UniverseSnapshot,          // core (factory-core type)
    addons: Vec<(AddonTag, Vec<u8>)>,    // serialize(A::SaveState) per addon, independently versioned
}
// assembled by the composition layer over the STATIC addon set — the
// `compose_addons!` macro (§18) generates the typed fold (save/load/hash);
// core-owned SAVE_MAGIC/SAVE_VERSION framing.
```
- Each addon `save()`s a **typed** `SaveState`; the thin layer serializes it into its section, and load deserializes back to `A::SaveState` and calls `A::load` — no `&[u8]` ever appears in addon code. **DECIDED (Q2): no compat** — load hard-fails on any tag-set / version mismatch (no section, no addon, or version skew).
- `SAVE_MAGIC` / `SAVE_VERSION` / `SaveError` stay core-owned (framing). `AddonTag` / `AddonError` from `factory-addon-types`. The composite `SaveBlob` + assembly live in `factory-composition` — **not** `factory-core` (no core→addon edge), **not** `factory-drone` (not welded to one addon).
- No `factory-core` change. `Universe::snapshot()` is already drone-free.

This directly delivers "each addon owns its save/load handling, orchestrator assembles" — now type-safe.

---

## 8. Target: handshake / version negotiation (greenfield)

Currently absent (`ClientHello.protocol_version` is dead). A version-skewed addon silently desyncs lockstep, so connect must gate on it.

**Regime 1.** The matched server+client builds share the same addon set by construction, so the handshake collapses to a single **build-compat hash** equality check: `hash(core_version, [(AddonTag, wire_version) for the compiled set in order])`. Mismatch ⇒ refuse connect. No per-addon negotiation needed — there's nothing to negotiate between two builds of the same source.

**Regime 2.** Independent parties' addons coexisting is where per-addon **reverse-DNS-string** identity + version negotiation returns (you can't hash-compare sets you didn't both compile).

**DECIDED (Q1): identical sets** either regime — both ends run the same addons at the same versions; no subset/superset tolerance (lockstep determinism). The embedder's networking layer performs the check (it already routes `ClientHello`; `factory-server/src/lib.rs:20`).

---

## 9. Migration strategy

Two routes; recommend a **phased A via a transitional B-free path**:

- **(A) Full generalization (destination).** Migrate spatial itself onto the generic envelope; `factory-server`/`factory-client` lose all `Spatial*` variants and the concrete `spatial` field — they hold `Vec<Box<dyn Addon>>`. Server genuinely stops knowing drones exist. This is the user's stated goal. Bulk of the work is the wire layer (§6).
- **(B) Generic channel *alongside* concrete spatial.** Add the registry + generic `SendAddonTick` path next to the existing spatial variants; unblock combat fast; migrate spatial later. Faster to a running 2nd addon, but keeps the muddle for spatial.

**Recommendation:** go for A, but sequence it so spatial is migrated **last** and acts as the proof. Build the generic seams (trait v2, registry, envelope, composite save, handshake) and validate them with a **trivial test addon first** (the spike the user wanted, deferred to after this doc), *then* port spatial onto the generic path and delete the concrete variants. That converges on A without ever shipping the B "two parallel systems" state long-term.

---

## 10. Phased plan + effort

| Phase | Scope | Core change? | Wire break? | Effort |
|---|---|---|---|---|
| **P0** | Create `factory-addon-types` leaf (`AddonId`/`AddonError`). Composite save/load: move assembly off `SpatialSim` → `CompositionDriver`; generalize `SaveBlob` to `{core, Vec<(AddonId,bytes)>}`; add `name/wire_version/snapshot/apply_snapshot/state_hash` to the trait. Spatial is the only addon, so behavior-identical. | No | Save-version bump only | **M** |
| **P1** | Registry + drive server/client tick via `CompositionDriver` over `Vec<Box<dyn Addon>>` instead of concrete `spatial.tick()`. Output recovery via `begin_tick_outputs`/`tick_payload_for_client`. Still one addon. | No | No | **M** |
| **P2** | Generic wire envelope (§6) + per-client filter hooks + emit-ordering rule + inbound routing. Port spatial's 6+5 variants onto it. | No | **Yes (protocol bump)** | **L–XL** |
| **P3** | Handshake/version negotiation (§8). | No | Protocol bump | **S–M** |
| **P4** | Stand up the closed-source combat crate as a 2nd registered addon end-to-end; prove server/client don't reference it by type. | No | No | **M** (mostly in combat crate) |
| **P5** | Cleanup: strip drone specifics from `composition` doc-comments + the `wake_trace::set_current_tick` residue; promote this doc → `docs/claude/`. | No | No | **S** |

Notably **every phase is zero `factory-core` change** — the closed-core boundary already did the hard part.

---

## 11. Out of scope / explicitly rejected

- **Runtime binary plugins (cdylib / dlopen).** Unstable Rust ABI + determinism-hostile across builds. Incompatible with lockstep.
- **WASM sandboxed mod tier.** Interesting for *untrusted* third-party mods later, but a separate determinism-engineering project (deterministic WASM runtime, FP control). Not now.
- **Non-world subscription axes** for per-client filtering. The `assigned_worlds` model is reused as-is; a richer subscription model is a future extension.
- **Mods on old saves / save migration.** No forward/backward compat (Q2). Loading a save requires the exact same addon set+versions that wrote it. Cross-set migration is a long-term non-priority.
- **Changing what the sim computes.** Pure boundary/wiring refactor.

---

## 12. Determinism & parity strategy

The spatial subsystem has a parity oracle (wake_traj + state_traj goldens). Generalizing means: each addon should be able to register its state into the combined `state_hash` (via `Addon::state_hash`, §5), and the parity harness folds them. The per-addon `state_hash` + composite fold (§7) is the mechanism. New addons (combat) bring their own goldens. The driver's `wake_trace::set_current_tick` (currently a spatial-oracle concern welded into the generic layer) should become either a no-op-by-default ambient that any addon's oracle can read, or move behind a feature — decided in P5.

---

## 13. Resolved decisions

1. **Regime split (§5/§6/§18) → typed Regime 1 now; erased Regime 2 deferred.** Vendors compile their own matched server+client from our source + their addon(s); the addon set is compile-time-fixed, so use the **type system** (typed `AddonWire`/`AddonSave`, serde in one thin layer). Opaque bytes / `dyn` / string-`AddonId` are Regime 2 (dynamic loading into a vanilla server) — deferred.
2. **Trait split (§5) → object-safe `Addon` + typed `AddonWire` + typed `AddonSave`.** `Addon` (tick/lifecycle/lead) is `dyn`-swept; the typed facets are used at concrete types by the thin layer. Wire/save are optional (out-of-band combat implements neither wire nor — its choice — save).
3. **Composition (§18) → `compose_addons!` macro + generic `factory-server`.** The macro generates the static `AddonSet` (the `dyn Addon` slice for the tick sweep + the typed encode/decode/dispatch fold for wire+save). `DedicatedServer<A: AddonSet>` is generic over the set — the actual decoupling, via generics not `dyn`. Spatial-only = `DedicatedServer<compose_addons!{ Spatial }>`.
4. **Identity (§5/§8) → compile-time `AddonTag` now; reverse-DNS string is Regime 2.** Matched builds agree on a `u16` tag; the handshake is a single build-compat hash. Reverse-DNS string identity returns only when independent parties' addons coexist (Regime 2).
5. **Handshake strictness (§8) → identical sets** (lockstep). **Save compat (§7) → none** — load hard-fails on tag-set/version mismatch; mod-on-old-save is a long-term non-priority (§11).
6. **Crate homes → `factory-addon-types` leaf** (`AddonTag`/`AddonError`/`Subscription`); the three traits + composite `SaveBlob` + `compose_addons!` in `factory-composition`; no protocol crate names an addon type.
7. **Spatial (§9) → fully migrate** onto the typed generic path — "just another addon," removing the `factory-{protocol,server,client}` → `factory-drone` welds (§4). The proof of the design.

No open questions remain on the framework shape. Combat-side open items live in §16 (Q4 replication model, Q5 reconfig-lock). Ready to translate into a scoped GH issue under the open umbrella **#150** when the user is ready.

---

## 14. Next action (after this doc)

Per the locked decision, this doc comes first. The natural follow-on is the **P0 save-delegation refactor** (smallest, no wire break, no core change, directly addresses the save/load bother) as the first concrete step, and/or the **trivial-2nd-addon spike** to validate P1–P2 seams before the big wire break. Await user direction on sequencing + the §13/§16 open questions.

---

## 15. Combat integration & out-of-band addon channels

Integrates `.tmp/combat-addon-design-handoff.md` (a design session with the combat agent; baseline `f67ca8a9`). `factory-combat` lives in a separate downstream repo (`factory-lib-private`, factory-lib as a submodule) — every item here is a **factory-lib-side seam**, combat is modified downstream. Combat is the concrete second addon that forces generalizing the surfaces §6 hand-waved, **plus** a new requirement: **combat's live network traffic is a completely separate channel from factory-lib.**

### 15.1 Principle: star topology (breaks design ties)
Addons are **mutually oblivious** — each talks only to the shared hub (core + substrate); none holds a handle to another. `SpatialSim` stops being *the* addon and becomes the **reference** addon — one spoke among N, demonstrating the pattern a third-party modder follows. Any cross-addon interaction is **substrate-mediated** through a typed hub surface, never a direct addon→addon dependency (that path is addon load-order / optional-dep / version-mesh hell). The orchestrator enforces it by construction: it hands addons the hub, never each other.

**Caveat [review-B C4]: the star is the destination, not the as-built cheap path.** Coords today live *inside* `SpatialSim`'s station index (consumer-domain per the closed-core litmus), not a shared substrate. So the §15.6 cheap path is, concretely, a **sanctioned read-only `combat → factory-drone` crate edge** behind an allowlist — *not* yet substrate-mediated. Full star-obliviousness arrives only after the spatial-substrate split lands `AddonCtx.substrate`. Until then "mutually oblivious" is aspirational; the interim is a documented one-way edge.

### 15.2 The five composition surfaces (only #1 is generic today)
`Addon` covers only surface 1; 2–5 are hard-wired to `SpatialSim`. Combat forces generalizing them:

| # | Surface | Today | Combat needs |
|---|---------|-------|--------------|
| 1 | Tick | **Generic** (`pre_core`/`post_core`) | yes (First-phase core I/O in hooks) |
| 2 | Commit (structural-log drain) | Hard-wired (`commit_segment_batch_paired`) | **no** — lazy `pre_core` consume, generation-stamped self-defending writes (D6) |
| 3 | Save / hash | Hard-wired (`SaveBlob{universe,spatial}`) | yes — own-state blob + checksum (W4) |
| 4 | Wire / resync | Hard-wired (`Spatial*` envelopes) | **out-of-band** (own channel; see 15.3–15.5) |
| 5 | Segment lifecycle | Convention (paired add/remove + lazy reconcile) | yes — generic slot (W6) |

### 15.3 Surfaces are orthogonal & independently opt-in
An addon is **not** monolithic; it composes per-surface:
- **Tick (1)** — mandatory for any sub-tick addon; always in-band & deterministic.
- **Save/hash (3)** — optional opaque section in the composite blob (§7). **DECIDED in-band even for combat (§16 Q2)** (single consistent restore point at a tick boundary; the opaque section keeps combat's types downstream). `combat.save()` is pure state serialization — independent of how combat syncs live, so in-band save + out-of-band wire is not contradictory.
- **Wire (4)** — optional, **two modes**:
  - **In-band** (spatial): factory-lib's per-tick fan-out produces the addon's opaque envelope; the embedder's single transport carries it (§6).
  - **Out-of-band** (combat): the addon registers **no** wire facet; factory-lib emits nothing for it. The addon owns its channel, serialization, cadence, and message pump end-to-end.

**The orchestrator "handles the separate channel" by combat simply not registering a wire facet** — the server/client fan-out iterates only wire-registered addons; combat is absent. No special case.

### 15.4 Why combat's wire MUST be out-of-band (forced, not preference)
Combat ticks at **2× the core rate** (64 vs 32 TPS). factory-lib's in-band wire is **core-tick-paced** (one fan-out per `CompositionDriver::run`). Combat's intermediate-sub-tick messages have **no factory-lib tick to ride on** — the cadence mismatch alone forces a self-pumped channel. (Plus: combat owns its message types downstream, may want different QoS — unreliable/unordered projectiles vs reliable/ordered factory lockstep.)

**Positive consequence:** moving sub-tick addons out-of-band means the **in-band path never needs sub-cadence** — it stays one-fan-out-per-core-tick. The handoff's W5 "must support an addon's own sub-cadence" requirement *dissolves* for in-band wire. The separate-channel decision *simplifies* surface 4.

### 15.5 What a separate channel STILL requires from factory-lib
"Separate" ≠ "uninvolved." Three couplings the orchestrator must provide:

1. **Substrate-mediated feedback stays in-band & deterministic.** Combat's *effect on the factory* — ammo/energy draw (effect seam `PortWithdraw`/`PortEnergyWithdraw`) + structure placement/removal (mutation API) — flows through factory-lib's normal deterministic ingress and is replicated to factory clients by factory-lib's **own** wire. Only combat's *private* state (entities/projectiles/AI) rides combat's channel. Boundary: **combat↔factory = in-band substrate; combat↔combat-clients = out-of-band.** Factory clients stay consistent on ammo/power with zero knowledge of combat's channel.
2. **Tick correlation + consistent snapshot barrier** (save & join). Combat is lockstep/server-authoritative; a joining client needs core@N *and* combat@N at the **same N**. factory-lib exposes: the clean post-`run()` boundary (everything consistent at N), the resync target tick, and the "don't advance past N until resync applied" gate (subscribe-driven deferred bundle apply). The embedder aligns combat's separate-channel resync to that same N — factory-lib exposes the barrier, doesn't manage combat's resync. Snapshots are taken at the **factory-aligned boundary** (between `run()` and `tick_intermediate()`), capturing combat at its First-phase = factory-aligned sub-tick.
3. **Bounded-skew determinism.** Combat consumes core structural deltas **lazily at next `pre_core`** (D6), not at commit — its core writes are generation-stamped & self-defending, so no commit-bracket (surface 2). The "one tick late" window (~15 ms @ 64 Hz) is cosmetic and deterministic (every combat instance derives identical deltas from identical committed factory mutations).

### 15.6 The hub handle: `AddonCtx` (mediates combat ↔ spatial without star violation)
"Combat needs to know about spatial" must be **substrate-mediated**, not combat→drone-addon. The hook passes only `&Universe` (core) today, but the spatial-substrate queries combat needs (coords/region/occupancy — W3) live in `factory-drone`, not core. Generalize the hook argument to an orchestrator-assembled hub handle:

```rust
fn pre_core(&mut self, ctx: &AddonCtx);   // was: core: &Universe
// AddonCtx {
//   core: &Universe,                          // resource reads, journal cursor, current_tick
//   substrate: &dyn SubstrateQueries,         // spatial-substrate: coords/region/occupancy (HUB, not the drone addon)
//   fn lock_view(&self, seg) -> SegmentAddonView,   // #159 narrowed write seam (15.7)
// }
```
- Drone and combat both read `ctx.substrate`; neither reaches into the other ⇒ star preserved.
- **Honest prerequisite tension:** coords currently live *inside* `SpatialSim`'s station index (consumer-side per closed-core litmus), not a shared substrate. Clean star eventually needs a **spatial-substrate split** (coords/geometry out of the drone addon into a hub layer both read). Handoff **D1 defers** this ("cheap path": combat reads `factory-drone`'s query API, disciplined to substrate-only columns via a documented allowlist; on the later drone-split `factory-drone` *becomes* the substrate layer). `AddonCtx.substrate` is the long-term home; cheap-path wires it to today's query API.
- **DECIDED (§16 Q1): static queries only.** Combat needs only read-only coords/region/occupancy — **no live drone state crosses to combat**. (No hub-published live-drone channel; that was the expensive branch, off the table.) Per handoff Q3 the queries are even deferrable — the initial spike can be `factory-core` + `factory-composition` only.
- **EXTENDED by §20 (2026-06-19).** The substrate is now framed as a **pluggable spatial-topology state-holder** combat queries directly via a borrowable interface (one copy, borrow-speed — not a passive hub copy). The spatial-substrate split is **reframed from "later cleanliness" to the topology foundation**: first cut puts **combat** on the narrow consumer seam while **drones stay in `factory-drone`**; drones migrate after the seam is proven. Combat→substrate is hub-ward (the substrate *layer*, not the drone *addon*), so the star holds.

### 15.7 Substrate write-seam narrowing — `SegmentAddonView` (#159 / W1)
Today addons lock `Arc<Mutex<Segment>>` → full `&mut Segment`. Replace with a `SegmentAddonView` exposing only: effect-seam producers (`enqueue_effect`, `mark_stations_dirty`), optional decide-time reserves (`reserve_port`/`reserve_energy` — must encapsulate the disjoint port+power borrow internally, never hand out `&mut StationPowerBuffers`), and this-segment reads (`port_available`/`node_energy`/`station_alive`). **Excludes** (the #159 win, combat-confirmed forbiddable, F4): `station_arrays_mut`, all belt/factory/router/fluid mutators, `Segment::run`, `sweep_effects` + cancel-lane, `add_station`, observation drains. Two obtain-paths: reshaped `for_each_segment_parallel` (sweep) **and** ad-hoc `lock_view(seg)` (combat's per-turret access is random, not a sweep).

### 15.8 Multi-cursor lifecycle journal (W2) — generalizes surface 2's data
`Universe::structural_log` is single-owner (`mem::take` + debug-assert). For N lazy consumers, convert to an **append-only log with per-consumer cursors** (`register_event_cursor` / `events_since(&mut cursor)`; GC below the min cursor). Events must carry **self-contained snapshots** (resolved attrs) so a lazy consumer never re-resolves against a reused slot. Dissolves the single-owner constraint; retires SpatialSim's per-commit-drain timing as a bonus (not a prerequisite).

### 15.9 Revised work-item / phase mapping
The handoff's W1–W7 fold onto the §10 phases:
- **W1 `SegmentAddonView`** (15.7) + **W2 journal** (15.8) → land in/around **P1** (registry + tick drive); both **factory-core**, no wire break. W1 is the handoff's "start here" (unblocks a combat spike alone).
- **`AddonCtx`** (15.6) → **P1** (the hook-arg generalization).
- **W4 save** → **P0** (already the composite-save phase; combat registers an opaque section).
- **W5 wire** → **P2**, but now *split*: in-band registration (spatial) **+** the out-of-band no-op path (combat self-channels). Out-of-band is mostly *removing* the assumption that every addon emits in-band, plus exposing the tick/snapshot barrier (15.5.2).
- **W3 spatial queries** → behind `AddonCtx.substrate`; cheap-path keeps them in `factory-drone` (Q3: deferrable — a core+composition-only spike needs neither).
- **W6 lifecycle** → **P1/P5**. **W7 docs** → each phase's same-commit doc clause.

### 15.10 #177 — generalizing surface 2 subsumes the `ApplyContext::Scheduled` seal
#177 ("Harden the scheduled-apply op-gate") closed **CLOSED/COMPLETED 2026-06-16** as *feasible-part-landed + full-seal wontfix*. Landed (`fc63872`): removed `Universe::commit_segment_batch_scheduled` (no production caller). Wontfix rationale, **verbatim**: "`factory-protocol` depends on `factory-drone` … any token a downstream crate can mint needs a `pub` (forgeable) constructor … True sealing would require relocating `apply_wire_segment_batch` … **into** `factory-drone`."

Our surface-2 generalization **inverts** that premise rather than relocating into spatial:
- The wire executor calls an **orchestrator-bracketed commit** (core applies the batch under `ApplyContext::Scheduled`; each registered addon mirrors via a **commit hook** — spatial mirrors its `SegmentStationSpatialIndex`; combat does nothing, it consumes lazily, D6).
- `factory-protocol` then depends on `factory-composition` (core-only), **not** `factory-drone` ⇒ the dependency edge that made sealing infeasible is **removed**.
- `commit_segment_batch_paired_scheduled` stops being a `#[doc(hidden)] pub` forgeable surface — it becomes an orchestrator-invoked hook, so `ApplyContext::Scheduled` is reachable only through the orchestrator's scheduled-commit path.

Net: the #177 seal becomes **feasible or moot** as a *consequence* of surface 2, so #177 is a motivating **acceptance criterion** for the commit-surface work, not a separate item. (It's CLOSED, so we don't reopen it — we note in the surface-2 work that it lands the seal #177 judged out-of-proportion at the old layering.)

---

## 16. New open questions (combat integration)

1. **RESOLVED — static queries only.** Combat needs read-only coords/region/occupancy; no live drone state crosses to combat. Small read-only `SubstrateQueries` hub; cheap-path allowlist suffices; spatial-substrate split stays a later cleanliness item, not a combat blocker; queries deferrable for the spike (handoff Q3). See 15.6.
2. **RESOLVED — in-band composite save.** Combat registers an opaque save section; the orchestrator assembles one consistent core+spatial+combat blob at a tick boundary. Live wire stays out-of-band; save (a discrete at-rest op) is in-band. See 15.3 / §7.
3. **`AddonCtx` now, or keep `&Universe` + a separate substrate handle?** Generalizing the hook arg is a clean consolidation (carries core + substrate + `lock_view`) but is a trait-signature change touching every addon. Recommend doing it in P1 while the trait is already churning.
4. **Combat replication model** (handoff Q4): shared-input replay vs server-authoritative broadcast — affects whether combat clients re-derive structural deltas locally or receive combat mutations over combat's channel. Both consistent; sizes the out-of-band resync work.
5. **Reconfig-lock placement — RESOLVED (§21).** Not the addon-private-vs-substrate binary it looked like. Correctness is **P1** (the existing `station_generation` apply-gate; combat self-defends, needs no lock); the "lock" is an optional **P2** substrate scheduled-change forecast — substrate *regardless* of combat (already multi-consumer: drones + players). Combat reads P2 only as a cheap optimization (a wasted single-tick shot is cheap). Collapses #172/#173/#174 into one substrate primitive. See §21.

---

## 17. Related issues #173–#180 (reconfig-lockout / #164 fallout) — relevance + pending updates

States `gh`-verified 2026-06-16. These are #172 reconfiguration-lockout + #164 carrier fallout. **Do NOT edit the issues yet** — assess now, update after the design is locked.

| # | State | Relevance | Post-redesign action |
|---|-------|-----------|----------------------|
| **173** | OPEN | **Med** — intra-world drone routing → clients + **hashed reconfig-lock** promoted onto `SegmentSpatialState`, carried in resync / `world_state_hash`. A surface-4 (resync) + lock-placement example. | Annotate: the hashed lock rides the spatial addon's **generic** surface-4 resync once the framework lands; cross-ref. Stays drone-internal otherwise. |
| **174** | CLOSED | **Med (conceptual)** — accept-gate reads server-only `reconfig_locks`; "drones are like players." Combat turrets = a **third concurrent actor**. | None (closed). Motivates the reconfig-lock-as-substrate question (§17.1). |
| **175** | OPEN | **High** — deterministic same-tick ordering across the **four** mutation families via `ScheduledMutationHandle`. Addon mutations add an Nth family. | **Update:** generalize "four families" → core families + per-addon families; the tiebreak must order addon mutations deterministically. Directly in scope of surface-6 / P2. |
| **176** | OPEN | Low — pure client overlay UX for reconfig lead-time. | None (orthogonal; combat's own eager-visual is out-of-band). |
| **177** | CLOSED | **High** — `ApplyContext::Scheduled` seal, wontfix-at-old-layering. **Subsumed** by surface-2 generalization (§15.10). | None (closed). Surface-2 work notes it lands the seal #177 judged out-of-proportion. |
| **178** | CLOSED | None — drone-scheduler-internal PULL fallback (`network.rs`). | None. |
| **179** | CLOSED | **Med** — the **lead-time floor** server↔spatial config coupling (S7 in §4 sweep). Concrete instance of the "addon declares lead-time constraint" facet. | None (closed). Informs the S7 facet (§4 / §5). |
| **180** | OPEN | Low — deferred **test coverage** for the #164 capacity carrier (spatial resync). | Annotate: tests relocate under the spatial addon; the coverage gap is framework-independent. |

**Net:** only **#175** needs a substantive content update (generalize the family count for the tiebreak); **#173** and **#180** want a one-line annotation pointing at the framework; the four CLOSED issues (#174/#177/#178/#179) inform the design (S2 seal, S7 floor, cross-actor lock) but are not reopened.

### 17.1 Design consideration: the reconfig-lock as a cross-actor primitive (→ §16 Q5)
#172/#174 establish a reconfiguration lock gating **concurrent actors** (drone scheduler + player accept-gate) during a retool; #173 wants it replicated (hashed). Under the star model, if **combat turrets** (a third actor) must also respect reconfig locks (e.g. a turret mid-retool shouldn't draw ammo), the lock becomes **multi-consumer** → a **substrate** candidate by the closed-core litmus, promoting it out of `SegmentSpatialState` (spatial-addon-private) into the hub. **Open Q5 (combat-side):** does combat interact with reconfig locks at all? If yes → substrate-promote the lock (and #173's "hashed lock" rides the hub, not the drone addon); if no → it stays drone-private and #173 keeps it there. Sizes whether the #172 lock family is addon-private or hub state.

---

## 18. Regime 1 (static/typed) vs Regime 2 (dynamic/erased) + composition

The reframe that shapes §5–§8. **Two deployment regimes**, only the first is built now.

### 18.1 The two regimes
| | **Regime 1 — static (now)** | **Regime 2 — dynamic (deferred)** |
|---|---|---|
| Model | vendor compiles their own matched server+client from our source + their addon(s) | a pre-built "vanilla" server loads addons it wasn't compiled with |
| Addon set | fixed at **compile time** | discovered at **runtime** |
| Dispatch | generated match over the known set; **typed** (assoc types) | `dyn Addon` + downcast |
| Wire/save | typed messages, serde in one thin layer; **no erasure** | opaque `AlignedVec` envelope, string `AddonId` tag |
| Identity | compile-time `AddonTag` (`u16`) | reverse-DNS string (collision-free across vendors) |
| Handshake | one build-compat hash | per-addon name+version negotiation |
| Cost | zero-cost, fully type-checked | +1 serde hop, lost cross-boundary zero-copy, runtime checks |

Closed-source combat is a **Regime-1** consumer: the vendor's own build names `CombatSim`'s types, so nothing is erased. Dynamic loading (Regime 2) is a real future project (it also pulls in Rust ABI / determinism-of-untrusted-code concerns, §11) — not blocking.

### 18.2 Composition — the `compose_addons\!` macro
The static set needs machinery to iterate the heterogeneous set for the wire/save dispatch. A factory-lib macro keeps the vendor's "server main" tiny and the dispatch type-safe + generated:
```rust
// vendor's server crate
type MyAddons = compose_addons!{ Spatial, Combat };    // tag = index: 0=Spatial, 1=Combat
// generates the AddonSet impl:
//   - tick_slice(&mut self) -> &mut [&mut dyn Addon]   // built per-set in the generated body from
//                                                       //   disjoint fields (NLL); an INHERENT method,
//                                                       //   NOT a blanket trait default [review-A Med]
//   - encode_for(&self, tag, kind, scope) -> WireFrame // typed produce → bytes (thin layer)
//   - apply_frame(&mut self, core, frame)              // match (tag, kind) → from_bytes::<A::Msg> → A::apply_*
//   - save_sections(&self) / load_sections(...)        // typed save fold
//   - const BUILD_COMPAT_HASH                          // §8 — hashes the ORDERED
//                                                       //   [(tag, wire_version, apply_phase)] (C1/C7)
```
**Recommend a proc-macro [review-A Med]**, not `macro_rules!`. The hard part isn't `tick_slice` — it's the typed `(tag, kind)`→concrete-`A::Msg` apply-fold + the const-folded `BUILD_COMPAT_HASH` + decent diagnostics (duplicate addon, tag out of range), all of which a declarative macro does poorly. (HList/`frunk` was considered: the per-message assoc-type routing still needs per-element code, so it buys little at small N and costs legibility.)

### 18.3 `factory-server` becomes generic
`DedicatedServer<A: AddonSet>` (and the client/host equivalents) replace the concrete `spatial: SpatialSim` field with `addons: A`. The tick loop drives `CompositionDriver::run(core, addons.tick_slice())`; the wire/save fan-out calls the generated `AddonSet` methods. factory-lib never names a concrete addon — **decoupling via parametric polymorphism**, a stronger "doesn't know which addons are installed" than `dyn`. Spatial-only deployments are `DedicatedServer<compose_addons!{ Spatial }>`.

**Confine the generic to the wire/save boundary [review-A Med / B C6].** Don't viralize `<A: AddonSet>` through `ServerView<'a>`, the `Concurrent*` `Mutex`/`RwLock` wrappers, and every helper — the **tick path is already `&mut dyn Addon`** (zero new bloat; tick is the hot path and already dynamic). Store `addons: A`, drive tick via `addons.tick_slice()`, and parameterize **only** the thin wire/save methods over the concrete assoc types. The borrow interaction to prove out in the spike: the `dyn`-slice tick view coexisting with the typed wire/save views of the *same* `&mut A` (the `ServerView<'a>` disjoint split `universe + server + addons`). If awkward, the macro generates the whole `ServerView` rather than parameterizing it.

### 18.4 What this changes vs. the pre-reframe sketch
- §5 wire/save methods: `AlignedVec`/`&[u8]` → **typed associated types**; serde confined to the thin layer (your point 3).
- §6 opaque enum envelope: demoted to the **Regime-2** illustration; Regime 1 uses tagged typed `WireFrame`s.
- §8 handshake: per-addon string negotiation → **build-compat hash** (Regime 1).
- Identity: reverse-DNS `AddonId` string → compile-time `AddonTag` (string returns in Regime 2).
- Dedup: removed from the API entirely (your point 1) — an addon-internal projection detail, not a contract.

---

## 19. Design review (2026-06-19) — three adversarial sub-agents

Three parallel reviewers: **A** (Rust type-system / idioms), **B** (architecture soundness), **C** (claims verification). **All three verdict: sound-with-fixes** — the architecture and the typed Regime-1 shape are right; the items below are completeness/correctness, not rework.

**Applied to this doc (high-confidence):**
- [A-High] `decode` returns an **owned** value via `from_bytes`, not `&T::Archived` (the `&T::Archived` path needs a `CheckBytes` bound + `AlignedVec` lifetime the repo's production path never uses, and the apply hooks take owned values anyway). §5.
- [A-High] The wire frame carries **`(AddonTag, MsgKind)`** — an `AddonTag` alone cannot route bytes to the correct associated type (Delta vs Snapshot vs Ack). New framework-defined `MsgKind`. §5/§6/§18.
- [B-C1] New **`apply_phase()`** facet generalizing the hardcoded `Universe→Segment→SpatialSegment→PowerTopology` family order, folded into the build-compat hash (closes the #175 generalization). §5/§18.
- [B-C2] **Multi-addon resync completeness**: buffer every in-band bundle, trigger the joint apply only when core + all addon bundles are present, same-`at_tick` capture invariant. §5/§6.
- [B coverage gap] **`on_world_removed`** world-level lifecycle hook (was absent; world removal drives a real spatial cascade today). §5.
- [A-Med] **`compose_addons\!` as a proc-macro**, not `macro_rules\!`; `tick_slice` a generated inherent method. §18.2.
- [A-Med / B-C6] **Confine `<A: AddonSet>` to the wire/save boundary**; the tick path stays `&mut dyn Addon`. §18.3.
- [B-C4] **Star topology downgraded** to "destination, not as-built" — the cheap path is a sanctioned `combat → factory-drone` read edge. §15.1.
- Smaller: AddonCtx must borrow only core/hub (else `&mut self`+ctx aliasing); BUILD_COMPAT_HASH order-sensitive + checked before deserialize; save records the lazy-consume cursor [B-C5]. §5/§18.
- [C] Factual corrections: version constants → **SAVE 23 / PROTOCOL 35 / SPATIAL_PROTOCOL 19**; `spatial.tick` → `:3971`; save-method lines drifted ~+115. Everything else C checked (protocol→spatial edge, the two apply executors, SaveBlob shape, #177 CLOSED, ~35 §4 weld anchors) verified accurate — line-drift only.

**RESOLVED (§21, P1/P2/P3 reconfig model):**
- **[B-C3 ⇄ §16 Q5] `validate`** → returns a **per-op verdict** (the `CommandAck` carries the accept/reject-with-retry set), consulting **P2** `ctx.substrate.scheduled_change` — the generic form of #174's gate, not a drone hook.
- **[B-C8] `min_lead_time` floor** → `D = max(min_lead_time) + mechanics-min`, drone-independent; a no-drone build collapses to the actors' real horizons + mechanics, and **P1** covers single-tick straddles. No under-provisioning.

Framing nit from C (corrected in-text): `apply_spatial_world_bundle` takes the bundle's *deconstructed* typed components, not a `SpatialWorldBundle` value — the "typed, not bytes" point stands.

---

## 20. Spatial as a pluggable topology axis (forward-looking target)

Framing decision (2026-06-19). "Spatial" is **not** the drone subsystem — it is a **pluggable spatial-topology substrate** that position-aware addons consume. The long-term aim is to make it **swappable** (grid | hex | graph | 3D | wrapping | …) by selecting the implementation crate at build time, exactly like the addon set (Regime 1: compile-time-fixed, monomorphized, both ends of the matched build agree on it). This is a *forward-looking* design — the seam is shaped now so we don't paint into a corner; the full system is deferred.

### 20.1 Two orthogonal pluggable axes
```
factory-core             topology-AGNOSTIC connection sim (belts / power / logistics)
SpatialTopology (seam)   impl chosen at build: grid | hex | graph | …   (one per build)
      ▲          ▲
  drone addon   combat addon   …    position-aware addons — ALL consume the topology
      └──────────┴── composed via the Addon framework (§5–§18, unchanged)
```
- Two compile-time axes: **topology** (one impl/build) × **addon set**. Same vendor-builds-their-own-server pattern, second seam.
- **Drones reclassify** from "the spatial crate" to **a topology-consumer addon** — the *reference* consumer; combat is the second; equal footing.
- The addon framework is **unchanged** — this is a parallel axis. `AddonCtx.substrate` becomes "the selected topology's read interface."

### 20.2 Why it's clean (core already cooperates)
`factory-core`'s sim is already topology-agnostic — it operates on *connections*, not physical space, which is exactly why coordinates failed the closed-core litmus and live consumer-side. So the topology sits **beside** core, consumed by position-aware addons; it doesn't wedge underneath it. The occupancy/passability state-holder (§15.6 / the combat discussion) is simply the **first slice** of this topology substrate: one copy, borrow-speed reads, no addon→addon edge (it's hub-ward — combat depends on the *substrate layer*, not the drone *addon*).

### 20.3 Sequencing — DECIDED: prove the seam, then migrate drones
- **First cut:** leave drones in `factory-drone` as-is. Stand up the spatial-substrate state-holder + a **narrow** consumer interface, and put **combat** on it. This proves the crate-dependency structure (consumer → substrate interface, embedder-wired handle, single-copy state-holder) with one real consumer, cheaply.
- **After it's proven:** migrate drones onto the same consumer seam — drones become a consumer like combat (the reference consumer that validates the seam against a second, very different workload).
- **Do NOT ossify the boundary** until the drone migration validates it — the interface stays narrow + evolvable.

### 20.4 Discipline — narrow seam now, promote on the 2nd impl
Do **not** design a universal `SpatialTopology` trait from the grid alone — you'd bake grid assumptions (cell indices, Euclidean metric, rectangular regions) into a "general" interface a hex/graph impl can't satisfy. Same lesson as Step 6's "no speculative 2nd subsystem":
- **Now:** a narrow *concrete* read interface (positions, metric/distance, neighbors, region/occupancy), with position types **kept behind the seam** (no `GlobalPosition` leaking into combat's or the journal's public surface).
- **Promote to a swappable `SpatialTopology` trait only** when a second topology impl exists (or a trivial proof stand-in, à la `ProbeAddon`) tells you which operations the abstraction genuinely needs.

This keeps it forward-looking without over-building: separation (spatial ⊥ drone) + a single state-holder land now; swappability is a cheap *promotion* later, not a guessed-at universal interface today.

### 20.5 Deferred (explicitly not now)
A full pluggable-topology system — every position type, the journal geometry payload, drones, combat, and placement all routed through the abstraction — is a large eventual undertaking. The near-term commitment is small and contained: the split, a narrow consumer interface, and positions behind it. That containment is the anti-corner-painting part; the rest waits for a real second topology.

---

## 21. Reconfiguration coordination — P1/P2/P3 (resolves §16-Q5, §19-C3, §19-C8)

The first-principles resolution of the reconfig-lock question (USER-confirmed). General problem: a shared resource undergoes a *scheduled* state transition while multiple mutually-oblivious actors (drones, players, combat turrets) make commitments against it. Two **separable** concerns — conflating them is what produced the fragmented "lock":

- **Correctness (mandatory, coordination-free) — P1: versioned resources + stamped commitments + apply-time validation.** Every commitment carries the resource's generation; a stale one is skipped at apply. This is the **existing** substrate `station_generation` gate (#118/#119). All actors use it; combat already self-defends (handoff D6). **Correctness needs no lock.**
- **Efficiency/policy (optional, per-actor) — P2: a substrate scheduled-change query.** `ctx.substrate.scheduled_change(res, horizon) -> Option<(Ticks, ChangeKind)>` — read-only, resource-keyed, derived from the already-replicated scheduled-mutation queue. An actor consults it to *avoid* a doomed commitment (drone skips dispatch; player op rejected; turret holds fire). Replaces the fragmented #172 drone-copy + #174 server-copy with ONE hub primitive.
- **Drain sizing — P3: `min_lead_time`.** Each addon declares its commitment horizon; the server sets reconfig lead `D = max(min_lead_time) + mechanics-min`. P1 backstops anything that still straddles.

| | Primitive | Status |
|---|---|---|
| **P1** | versioned resource + stamped commit + apply-validation | ✅ **exists** (`station_generation`, substrate effect seam) |
| **P2** | resource-keyed scheduled-change query on `AddonCtx.substrate` | ⚠️ **the one addition** — unifies two fragmented lock copies |
| **P3** | `min_lead_time` horizon declaration | ✅ designed (§5) |

**Resolutions:**
- **§16-Q5 → RESOLVED.** The forecast is substrate **regardless of combat** — already multi-consumer (drones + players). Combat reads P2 only as optional optimization (a wasted single-tick shot is cheap; correctness is P1). The "addon-private vs substrate" binary was a false fork: P2 is substrate.
- **§19-C3 (`validate` signature) → RESOLVED.** The per-op conflict gate (#174) *is* the player-side read of P2. So `validate` returns a **per-op verdict vector** and consults `ctx.substrate.scheduled_change(...)` — generic, not a drone hook. Combat's turret-placement mutations flow the same path.
- **§19-C8 (lead floor) → RESOLVED.** `D = max(min_lead_time) + mechanics-min` (drain runs at `current+1` ⇒ ≥1). In a no-drone build `D` collapses to the actors' real horizons (combat = 0) + mechanics, **not** a drone-sized constant — correct because P1 covers single-tick straddles.

**Issue collapse:** P2-as-replicated-substrate-query **is** #173's "hashed lock" (replicated so client-side actors read the same forecast), read by #174's gate, derived from #172's schedule. One primitive, three issues.

**Reframe:** *versioning for correctness, forecast for efficiency* — there is no "lock" for correctness; the forecast is pure optimization.
