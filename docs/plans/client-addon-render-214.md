# Client-addon render projections (#214) — implementation plan

**Status: S1 + S2 + S3 LANDED (S3 2026-07-05) — WORKSTREAM COMPLETE.** Design
LOCKED (user, 2026-07-04); codex constrained design-review GO (4 rounds) +
internal Claude constrained pass GO (§8). All three sessions landed
byte-identical on the unchanged PROTOCOL 46 / SAVE 40 / SPATIAL 40 baseline. The
enduring architecture is distilled into `docs/claude/` (per D11 / the README
prune convention): `addon-architecture.md` §9 (the client-addon render half),
`client-facades.md` + `client-integration.md` (render tables + walkthrough + the
as-built services-write cadence), `drone-subsystem.md` + `spatial-boundary.md`
(the `active_flights` render-read re-point). **Retained at the user's request
(2026-07-05) as the workstream record** — the architecture is fully distilled
into `docs/claude/`, so this file may be pruned at any time without losing
anything.

## S1 landed (2026-07-04)

The seam + logistics flights, end-to-end, byte-identical, on baseline PROTOCOL
46 / SAVE 40 / SPATIAL 40 (all unchanged, D9 held). Delivered:
- **factory-drone (`sim.rs`):** `SpatialSim.flights_render_generation: u64`
  (render-only, plain-omitted from `spatial_snapshot` per pitfall 2) +
  `bump_flights_render_generation()` at **all six** `active_flights` mutation
  sites (upsert / status-flip / remove / margin-sweep / universe-context
  REPLACE / world-bundle REPLACE), each conditional on an actual change; +
  the `flights_render_generation()` accessor.
- **factory-client (`spatial_render.rs`, new):** `SpatialRenderState` (the
  render half) + generation-gated `publish_from` + `flight_position_at`
  (`Option<GlobalPosition>` f64 lerp, rounded to the integer world grid, incl.
  the `ConvertedReturning` turn-around). `ClientServices::spatial_render` field
  + `publish_spatial_render`; primary publish at the `post_tick_sync` tail +
  the generation-gated **late-publish** wired into bare `handle_tick` and the
  concurrent `ReceiveTick` arm (inside the held services-write guard, r2);
  `RenderView::{active_flights, active_flight}`. Rustdoc steering on the three
  `spatial()` escape hatches (client / `SimGuard` / host).
- **Decision — entry type is verbatim `Vec<ActiveFlight>`, no `FlightRenderEntry`
  wrapper.** The §4 S1 sketch line still named `FlightRenderEntry`; that label
  predates the **r3 fold** (D4), which replaced the derived-field wrapper with a
  verbatim `ActiveFlight` clone to keep publish infallible and copy-fidelity.
  D4 (locked) is authoritative; building the wrapper would reintroduce the r3
  BLOCKING. No user divergence — this follows the locked design over stale prose.
- **D4 VERIFY discharged:** `turn_tick = new_return_tick − (dst_arrival_tick −
  dispatch_tick)` confirmed against `FlightArrays::cleanup_for_removed_station`
  (flight.rs:571/586: `new_return_tick = convert_tick + travel_ticks`) +
  leg-symmetry (network.rs:859–868). The unit test uses a non-midpoint convert
  so the correct formula and the *wrong* construction-retrace formula diverge
  — it fails on the wrong one.
- **Tests:** 13 unit (`spatial_render.rs`: interpolation boundaries / mid-leg /
  sub-tick / turn-around VERIFY / continuity / None-states; publish gating —
  dispatch, status flips, cleanup, generation-gated idle no-op, synthetic
  late-publish; lookup); 5 drone sweep-discipline (`flight_render_generation.rs`:
  each registry method bumps-on-change / no-bump-on-noop + the world-bundle
  REPLACE bump) + the universe-context REPLACE bump folded into
  `universe_context_round_trip`; 3 client integration (`tests/spatial_render.rs`:
  publish-on-tick + read-via-`RenderView`, idle stability, status-flip
  republish) + a concurrent smoke (`concurrent_process.rs`: render thread
  iterates `active_flights()` via services-read while the sim thread ticks).
- **Gate:** `fmt`; `clippy --all-targets --all-features -D warnings`; full
  `nextest --features sanity-check` (2684 pass); doctests; **parity binary 25/25
  byte-identical** (no re-records — render state is out of the oracle); full
  `cargo doc --all-features`.
**Re-anchored post-#211 (2026-07-04) against HEAD `161be6b`**: #211 S1–S4 + the `7fc2266` post-landing fix touched factory-core /
factory-protocol / factory-types only — zero commits touched `factory-client/src`,
`factory-drone/src`, or `factory-host/src`, so every code anchor below is verified
unshifted; the version baseline moved to PROTOCOL 46 (§7). Cite anchors are function
names first, line numbers second — if lines drift under parallel work, re-anchor by the
named functions. Ruling (user, 2026-07-03): design the **client-addon architecture** — the
client layer exists so renderers interpolate/read data **without acquiring locks or
`&mut` on the sim**; the library provides the render data, the embedder draws it. This
plan adds the missing **render half** of a client addon; the sim half (mirror + tick +
tag-routed wire ingest) landed with #182/#184 and is untouched.

## S2 landed (2026-07-05)

Construction flights (#208) + observation-gated ghost projection, end-to-end,
byte-identical, on the unchanged PROTOCOL 46 / SAVE 40 / SPATIAL 40 baseline
(parity binary 25/25 byte-identical — the new registries are out of the
determinism oracle; full gate green, 2704 nextest pass). Delivered:
- **factory-drone (`sim.rs`):** the render-only `ConstructionFlightRenderEntry
  { ghost_id, origin, dest, dispatch/arrival/return_tick, status:
  ConstructionFlightRenderStatus{Outbound|Returning|Terminated} }` type +
  `active_construction_flights: BTreeMap<(WorldId,FlightId), _>` registry +
  `construction_render_generation` (plain-omitted from `spatial_snapshot`,
  exactly like `flights_render_generation`). Populated at each peer's own seam
  via one shared `ConstructionFlightRenderEntry::outbound` builder: the server
  decider (disjoint-field insert — `depot` borrows `self.construction` across
  the scan) + `mirror_apply_ghost_dispatched` (`&mut self`
  `open_construction_flight_render`; reads the **replicated depot coords** for
  `origin`, so no new wire field is needed vs the dropped `GhostDispatched.origin`);
  the shared `apply_dispatch_aborted` + `recall_ghost_flight` flip `Returning`
  (`set_construction_flight_render_returning`); `teardown_depot` marks
  `Terminated`; a new `cleanup_construction_flight_render` sweep in `pre_core`
  (the `ACTIVE_FLIGHT_RENDER_MARGIN` local const **promoted** to a shared
  `SpatialSim::ACTIVE_FLIGHT_RENDER_MARGIN`); `remove_world_cache` drops the
  world's entries; both resync installs handle it (`apply_spatial_universe_context`
  clears + bumps — no per-segment ghost coords there; `apply_spatial_world_bundle`
  runs `rebuild_construction_flight_render_for_world` — best-effort, skips a
  return-leg flight whose ghost row is torn down).
- **factory-drone ghost render generation — DIVERGENCE FROM D6 (user-approved
  2026-07-05):** per-segment ghost render cursors live in a **`SpatialSim`-level
  `ghost_render_generations: BTreeMap<SegmentId,u64>`** (plain-omitted), **not**
  as a `#[rkyv(with=Skip)]` field on `SegmentSpatialState` as D6/the internal
  pass specified. Reason: `SegmentSpatialState` is wholesale-replaced on a resync
  install, so a `Skip` field deserializes back to its `0` default and can collide
  with the client's last-published cursor (observe-an-empty-segment → resync-adds-ghosts
  → `0==0` → no rebuild → silently stale). Keeping the cursors on the persistent
  `SpatialSim` makes them monotonic across a resync (the install-seam bump is always
  `>` any prior published value) **and** avoids all rkyv/`world_state_hash`/manual-`PartialEq`
  risk. Bumped at all 11 `GhostArrays` mutation sites (via `bump_ghost_render_generation`,
  or the disjoint-field `bump_ghost_render_generation_in` at the decider) + the
  world-bundle install (per live segment) + dropped at world removal. Added a
  lock-free `has_segment_spatial(seg)` liveness probe for the client's per-pass prune.
- **Decision — S2 ships `construction_flight_position_at` (user-approved
  2026-07-05).** §3's construction row stops at the `construction_flights()`
  accessor, but D4 fully specifies the construction retrace, and the S1 precedent
  is "library interpolates, embedder draws". So factory-client gains the helper:
  `Outbound` → `two_leg_position(origin,dest,dispatch,arrival,return)`; `Returning`
  → a **symmetric** retrace at `turn=(dispatch+return)/2` (distinct from the
  logistics one-full-leg-home convert — for a resync-rebuilt normally-arrived
  flight the unchanged `return` makes `turn==arrival`, degenerating to the same
  there-and-back); `Terminated` → `None`. The construction registry is a
  **`BTreeMap`** (not the D5 `HashMap`) for a stable render iteration order.
- **factory-client (`spatial_render.rs`):** `SpatialRenderState` extended with
  `construction_flights: Vec<_>` (+ `published_construction_generation`) and
  `ghosts: BTreeMap<SegmentId, GhostSegmentRender{entries, published_generation}>`;
  `publish_from` split into three generation-gated halves (`publish_ghosts_from`
  prunes dead-segment buckets unconditionally via `has_segment_spatial`, then
  rebuilds gen-moved observed buckets under one `with_segment_spatial` lock);
  `GhostRenderEntry{ghost_id, state, coords, target_segment, spec}`;
  `observe_segment_ghosts`/`unobserve_segment_ghosts` (eager rebuild on observe).
  `ClientServices` gains `observe/unobserve_segment_ghosts` + the extended
  `publish_spatial_render` (all three halves at the **same three S1 sites** — no
  new publish wiring); `ObservationMut::{observe,unobserve}_segment_ghosts`
  (mirrors `observe_segment_belts`, `contains_segment`-guarded);
  `RenderView::{construction_flights, ghost_render(seg)}` (borrow unchanged).
- **Tests:** 8 construction-interpolation + ghost-publish unit
  (`spatial_render.rs`: Outbound/Returning-symmetric/normal-arrival-equiv/Terminated;
  observe/unobserve/gen-gate/per-segment-isolation); 9 drone render
  (`construction.rs`: both-peer identity, dispatch→Outbound, recall/abort→Returning,
  teardown→Terminated+margin-sweep, world-removal drop, world-bundle rebuild
  skips torn-down ghost, ghost-gen sweep on each mutation kind, dispatch bumps
  ghost gen); 3 client integration (`tests/spatial_render.rs`: ghost observe→publish→read
  via facade + RenderView, wrong-world reject, construction publish→read + interp).
- **Gate:** `fmt`; `clippy --all-targets --all-features` + `--no-default-features`
  (`-D warnings`); full `nextest --features sanity-check` (2704 pass); doctests;
  **parity binary 25/25 byte-identical** (no re-records); full `cargo doc --all-features`.

## S3 landed (2026-07-05)

Lifecycle matrix + compile-fail guard extension + client-composition distill,
end-to-end on the unchanged PROTOCOL 46 / SAVE 40 / SPATIAL 40 baseline (parity
binary **25/25 byte-identical** — no re-records; full gate green, **2707**
nextest pass, +3 over S2). Delivered:
- **factory-client — lifecycle matrix (3 tests):** `resync_universe_context_replace_wholesale_rebuilds`
  (`spatial_render.rs` unit: two `apply_spatial_universe_context` REPLACEs +
  `publish_from` → the projection wholesale-rebuilds `{A}`→`{B}`, prior-session
  entry gone not merged — the D3/D7 "late-join projection rides the sim-half
  resync" contract); `world_unsubscribe_self_heals_render_projection`
  (`tests/spatial_render.rs`: `ReceiveWorldUnsubscribed` → next tick's publish
  drops the construction projection at the scrub site, prunes the observed ghost
  bucket for the removed segment, and keeps the flight projection a verbatim copy
  of the sim-half registry via `assert_flight_projection_matches_sim`);
  `disconnect_preserves_render_projection` (`tests/spatial_render.rs`:
  `ClientInput::Disconnected` is sim_state-only — the projection is intact, it
  self-heals on resync not on disconnect).
- **factory-client — compile-fail guard extension (D8/pitfall 1):** a second
  `compile_fail` doctest on `render_view()` pinning that a `RenderView` **cannot
  name or reach `SpatialSim`** (`view.spatial()` does not exist) — the *placement*
  law made mechanically enforceable; widening the view to hand out the sim half
  breaks the build.
- **Decision — no new no-flicker test (follows the plan).** §4's S3 line scopes
  the remaining §6 rows to "world removal self-heal, full-resync wholesale,
  disconnect"; the no-flicker *mechanism* is covered by S1's synthetic
  `late_publish_catches_post_primary_mutation` + exercised by every wired
  integration tick, and the *entity* no-flicker contract by
  `construction_ghost_places_builds_and_converges_two_clients` (factory-server).
  No new test added — consistent with the plan omitting no-flicker from S3's
  remaining rows.
- **Docs distill (D11):** `addon-architecture.md` §9 "The client-addon render
  half" (D1's five laws + the load-bearing publish-placement rule + the N=1
  concreteness note + the #188 rider; intro + maintenance clause updated);
  `client-facades.md` concurrent table gains the addon-render-reads row + the
  services-write window corrected to the as-built sync+post-sync span (the D3
  doc-staleness note discharged); `client-integration.md` render table gains
  flight/construction/ghost rows + a "Rendering drones, construction, and ghosts"
  walkthrough + 4 troubleshooting entries + the same services-write correction;
  `drone-subsystem.md` re-points its "renderer iterates `active_flights`" claim
  at the `RenderView` projection; `spatial-boundary.md` adds a render-half pointer
  on the `spatial()` accessors.
- **Gate:** `fmt`; `clippy --all-targets --all-features` + `--no-default-features`
  (`-D warnings`); full `nextest --features sanity-check` (2707 pass); doctests
  (both `render_view` compile-fail guards verified); **parity binary 25/25
  byte-identical** (no re-records); full `cargo doc --no-deps --all-features`.

## Post-landing design review (2026-07-05)

High-level design pass over S1–S3 (the full `/factory-lib-review` line-level pass
is separate) + an independent invariant-sweep agent over the 8 contract families
(firewall / bump exhaustiveness / publish discipline / read isolation /
observation gating / S2-ruling conformance / scope / lifecycle). Verdict:
**conformant** — all sweeps CONFIRMED with one gap. Findings, all addressed:

- **F1 (doc, fixed `80e0357`):** the S3 services-write correction overshot —
  facades/integration claimed the guard is acquired at the sync and "the long
  sim tick does not hold services-write"; the code acquires it **before the sim
  phase** (`ConcurrentNetworkedClient::tick_sim` + the `ReceiveTick` arm — the
  `RemoveWorld` scrub) and holds it through sync → post-sync → late-publish.
  Both docs corrected; the wrapper table rows split by mode (listen-host tick =
  sim-only; networked = blocked for the phase). *Lesson: verify a staleness fix
  against the code, not against the plan's prose.*
- **F2 (doc + forward-coupling, fixed `80e0357` + noted on #206):**
  `GhostDispatched.origin` rides the wire unconsumed since S2 (every peer
  populates the render entry from replicated depot coords); comment corrected —
  the field's remaining purpose is the #206 mobile origin, which must switch
  the populate to consume it.
- **F3 (code, render-only, found by the sweep agent):** the **in-place
  material-step abort** (`abort_dispatch_at_material_step` — the belt-race
  degrade, wire-event-free) turned the sim flight around and bumped the ghost
  generation but did **not** flip the construction render entry — a phantom
  `Outbound` drone flew the full there-and-back until the margin sweep at the
  ORIGINAL return. Peer-consistent, never hashed, but a real visual bug and an
  asymmetry vs the pickup-bounce `DispatchAborted` flip. Fixed by mirroring the
  zero-elapsed flip (`Returning`, `return == dispatch`) inside the shared
  helper; regression test `material_step_abort_flips_construction_render_returning`
  (depot_materials.rs, mirror-seat drive) validated bidirectionally (fails
  without the fix). Also corrected here: the S2 header's test count (9 drone
  render tests, not 10 — the margin sweep is folded into the teardown test).

Sweep corroborations worth recording: the D3/S2 generation-bump site sets are
**exhaustive at HEAD** (6 flight sites; 11 `ghosts_mut()` sites + bundle install
+ world-removal drop; all construction-registry mutations *except* the F3 gap);
`SegmentSpatialState` untouched (the S2 ruling held); `apply_spatial_snapshot`
correctly restores no render state (organic repopulation); the new public
surface beyond the D-list is the cross-crate publish plumbing
(`SpatialSim::{flights_render_generation, construction_render_generation,
ghost_render_generation, active_construction_flights, has_segment_spatial}` +
`ClientServices`/`SpatialRenderState` accessors) — load-bearing, absorbed by
#216's render facet if that activates.

## 1. Problem

Core entities have a complete render architecture: observation-gated caches on
`ClientServices`, synced in Phase 2 (`sync_render_caches_inner` → `post_tick_sync`,
`factory-client/src/lib.rs:3173`) under the brief services-write window, read in Phase 3
via `RenderView { services: &ClientServices }` (`render_view.rs:37`) with `RenderTick`
sub-tick interpolation. The concurrent wrappers are built on that split:
`Mutex<SimSlot>` + `RwLock<ClientServices>`; render threads hold services-read guards and
`tick_sim` never blocks them.

Addon state has exactly one conformant surface: the per-station join
(`SyncFromSegmentAndSpatial`, `entity_cache.rs:102`; driven via
`spatial.with_segment_spatial(...)` at `services.rs:865`) plus the services-resident
dimensional mirror (`services.rs:128`). **Everything else is read directly off the sim
half**: `NetworkedClient::spatial()` (`lib.rs:1281`), `ListenHost::spatial()`
(`factory-host/src/lib.rs:453`), and on the concurrent wrappers `SimGuard::spatial()`
(`concurrent.rs:749`) — which holds the **sim mutex**. `RenderView` exposes zero
flight/ghost/construction data (`active_flights(` has no caller in factory-client or
factory-host). A renderer iterating drone flights under `ConcurrentNetworkedClient`
contends with `tick_sim` — exactly the coupling the three-phase split exists to prevent.

Secondary gaps: no interpolation contract for addon data (belts interpolate in-library
via `BeltCacheEntry::distances_into(RenderTick)`, `belt_cache.rs:308`; flights are raw
tick stamps the embedder lerps, including the `ConvertedReturning` turn-around); every
new render-facing addon feature re-answers "where does render state live" (`active_flights`
is a sim-side registry, sim.rs:1401; ghost reads are ad-hoc accessors, sim.rs:2931–2999;
#208 wants a third ad-hoc registry); #199's audit question ("is the mirror shape sane?")
is answered by this design — the mirror is sane, its render-read story is the gap.

## 2. Locked design decisions

- **D1 — the client-addon decomposition (the architecture).** A client addon = a **sim
  half** (mirror state, `ClientAddons`/`CompositionDriver` tick participation, tag-routed
  wire ingest — landed #182/#184) ⊕ a **render half** (this plan): a services-resident
  **render projection** published in Phase 2 and read via `RenderView`. Five laws:
  **placement** (anything a renderer reads lives on `ClientServices`, under the RwLock —
  render reads never take the sim lock), **publish** (dirty-gated copy/join from the sim
  half during Phase 2, under the existing services-write window — no new lock structure),
  **read** (typed `RenderView` accessors; poll-only registries, edges stay on the
  `ClientOutput` stream; `RenderTick` interpolation helpers live in factory-client),
  **lifecycle parity** (projections republish from source on generation change; source
  scrubs remain the sim half's job — the projection has no lifecycle logic of its own),
  **determinism firewall** (projections are never hashed, saved, or fed back to the sim;
  any registry-id fold uses `try_get` — the overlay's second-ingress discipline).
- **D2 — placement + type ownership.** New concrete field
  `ClientServices::spatial_render: SpatialRenderState` (module
  `factory-client/src/spatial_render.rs`). Entry types reuse `factory-drone` data types
  (`ActiveFlight`, `GhostState`, `GlobalPosition`, tick stamps); the projection struct +
  interpolation helpers are **factory-client-owned** because `RenderTick` is a
  factory-client type and `factory-drone` stays render-agnostic. At N=1 this is a
  concrete field exactly like `services.dimensional` — the per-tag generic render-slot
  registry is #188's blocker and is **not** built (D10).
- **D3 — publish seam + dirty gating.** `SpatialSim` gains two render-generation
  counters (plain `u64`, monotonically bumped, **excluded from snapshot/hash** per D9):
  `flights_render_generation` — bumped at every `active_flights` mutation site
  (upsert `sim.rs:3081`, status mutate `:3099`, remove `:3116`, cleanup-retain `:3126`
  when it removes, universe-context REPLACE `:6854`, world-bundle REPLACE `:6953`), and
  `construction_render_generation` (S2 — construction-registry + ghost mutation sites).
  The Phase-2 publish step runs at the tail of `post_tick_sync` (`lib.rs:3193`): compare
  each counter against the projection's `published_*` cursor; on change, **rebuild that
  projection wholesale** from the sim half (v1 is copy-on-change, not per-entry delta —
  the sets are bounded: flights ≈ in-flight drones + a 4-tick margin; ghosts are
  observation-gated per D6). Between events nothing republishes — interpolation carries
  motion, so publish is event-paced, not tick-paced.
  **Networked late-publish (review r1+r2):** the networked `handle_tick` runs
  `sync_render_caches_inner` *before* `handle_tick_post_sync_phase_inner`
  (`lib.rs:2109` / `:2116`), and the post-sync phase mutates the sim half in exactly one
  place — the born-config `Add` handle-match ghost teardown (`spatial.remove_ghost`,
  `lib.rs:2881`), whose same-tick coincidence with the real entity's cache appearance is
  a load-bearing no-flicker contract (`lib.rs:2869–2880`). So `handle_tick` (and the
  concurrent `ReceiveTick` arm) runs a **generation-gated second publish after the
  post-sync phase, inside the SAME services-write critical section that covered the
  cache sync**. This is already how the concurrent arm is shaped: it acquires ONE
  services-write guard up front and holds it across sim phase → sync → post-sync
  (`concurrent.rs:224`, comment `:216–223` — the `RemoveWorld` scrub and the overlay
  reconcile need it), so the late-publish adds no acquisition and — critically — **no
  reader window can interleave between the cache sync and the late-publish** (r2: a
  release-and-reacquire shape would let a render thread observe
  real-entity-in-cache + ghost-still-projected, the same double-draw through a narrower
  window). On the bare type `&mut self` excludes readers trivially. The generation check
  is O(1); idle ticks skip the rebuild. Do **not** instead reorder post-sync before sync
  — the overlay's drop-after-cache-sync timing is load-bearing the other way. Sim-half
  mutations in sim-lock-only handlers outside any tick (e.g. a `ReceiveCancelled`
  scheduled-ghost teardown) republish at the next tick's Phase 2 — never lost (the bump
  persists), only ≤1-tick delayed, acceptable where no same-tick coincidence contract
  exists. *(Doc-staleness note for the S3 distill: `client-facades.md` /
  `client-integration.md` describe the services-write window as "just the brief sync" —
  the as-built code holds it across the full `ReceiveTick` chain
  (`concurrent.rs:216–223`); correct both docs to the as-built cadence.)*
- **D4 — flight projection + interpolation helpers (S1).**
  `SpatialRenderState::active_flights: Vec<ActiveFlight>` — **verbatim clones of the
  sim-half registry, no derived fields** (review r3: an earlier draft stamped
  `src_world`/`dst_world` via `universe.world_for_segment` at publish, but registry
  entries *deliberately outlive their endpoints and worlds* — a mirror's flight state is
  "deliberately untouched" on world removal, converging through the per-flight cancel
  wire (`sim.rs:8094–8096`; cancel-disposition cascade `:5215+`; margin sweep
  `:3124–3132`) — so a wholesale republish would re-derive worlds for segments that no
  longer exist. Verbatim copy makes publish infallible and the projection
  fidelity-correct by construction. World filtering is not the library's job here: the
  per-tick wire fan-out already buckets flights by world and filters to the client's
  `assigned_worlds` (`ServerAddons::encode_per_client_tick_frames`), and embedders
  filter further by endpoint segment/position if they need to). `RenderView` accessors:
  `active_flights() -> impl Iterator<Item = &ActiveFlight>` +
  `active_flight(network_id, flight_id)`. Interpolation helper in factory-client (free
  fn or extension trait — `ActiveFlight` is a factory-drone type and stays
  render-agnostic): `flight_position_at(&ActiveFlight, rt: RenderTick) ->
  Option<GlobalPosition>` — `Active`: `None` before `dispatch_tick`; lerp
  `src_pos → dst_pos` over `[dispatch_tick, dst_arrival_tick]`; lerp back over
  `[dst_arrival_tick, return_tick]`; `None` past `return_tick`. `ConvertedReturning
  { new_return_tick }`: the drone flies home from the turn-around point, and the
  as-built logistics convert stamps `new_return_tick = convert_tick + travel_ticks` —
  **one full one-way leg home from wherever the drone was**
  (`FlightArrays::cleanup_for_removed_station`, flight.rs:571/:586; legs are
  distance-symmetric, network.rs:859–868) — so `turn_tick = new_return_tick −
  (dst_arrival_tick − dispatch_tick)` and the home leg lerps turn-point → src over a
  full leg duration (slower ground speed than a mirror-image retrace; the *construction*
  Option-C `now + (now − dispatch_tick)` retrace is the different, symmetric shape — do
  not conflate them). **Executor VERIFIES against
  `FlightArrays::cleanup_for_removed_station`** — NOT the sim.rs:4014/:4191/:4299
  region, which is ActiveFlight *read* sites where a wrong formula would falsely
  confirm (internal pass). `Cancelled` / `DeliveryComplete`: `None` — the honest-`Option`
  contract; fade/collapse visuals are embedder presentation from their own last-drawn
  state (`FlightStatus` docs, sim.rs:622–652, already specify the render semantics).
  Position math is render-only f32/Fixed lerp — never sim state.
- **D5 — construction-flight render registry (S2; absorbs #208).** A sim-half registry
  on `SpatialSim`: `active_construction_flights: HashMap<(WorldId, FlightId),
  ConstructionFlightRenderEntry>` with `ConstructionFlightRenderEntry { ghost_id, origin:
  GlobalPosition, dest: GlobalPosition, dispatch_tick, arrival_tick, return_tick, status:
  ConstructionFlightRenderStatus { Outbound, Returning, Terminated } }`. Populated at
  **each rendering peer's own event-application seam** — the recall/teardown seams are
  literally shared functions, while `GhostDispatched` population splits across the
  server decider (`dispatch_ghost`, construction/mod.rs:1524), the mirror apply
  (`mirror_apply_ghost_dispatched`, sim.rs:2161), and the listen-host (whose shared
  authoritative `SpatialSim` runs the server side; its translate layer already decodes
  the `SpatialTick` frame carrying `construction_events`) — so every peer populates
  identically with **zero new wire data** (`GhostDispatched` already carries `origin` +
  the three absolute ticks + `flight`; `construction/mod.rs:502`; the §3 site list is
  the complete worklist and the S2 both-peer identity test pins equivalence): `GhostDispatched`
  opens the entry (dest = the ghost row's coords at apply time); `DispatchAborted`
  re-stamps `return_tick` + flips `Returning`; the shared recall apply (Option C
  turn-around — cancel is wire-event-free) flips `Returning` with the adjusted return;
  the arrival flip is schedule-derived (no event needed — the entry's ticks encode it);
  **depot teardown** marks `Terminated` (the #208 "vanish" disposition — a purely-visual
  fly-home is **declined**: no schedule data backs it; embedder presentation). Entries
  auto-clean past `return_tick + ACTIVE_FLIGHT_RENDER_MARGIN` (reuse the existing
  constant, sim.rs:8568 — no new magic number). **World removal (review r3):** the
  registry drops the removed world's entries at the same site the sim half scrubs
  construction state for that world (the `on_world_removed` cascade / the #162-style
  mirror scrub), bumping `construction_render_generation`; the margin sweep is the
  backstop — unlike logistics flights there is no per-flight cancel wire to converge
  through, so the scrub-site drop is the primary path. **Late-join**: the registry is not
  wired; at world-bundle apply, rebuild **best-effort** from the resynced
  `construction_flights` rows + ghost rows (dest from the ghost row, origin from the
  bundle's depot coords); a return-leg flight whose ghost row is already torn down has no
  dest → **skip the entry** (the #208-documented degrade; do not invent dests). The same
  organic-repopulation shape covers an authoritative **save-restore**: the registry is
  excluded from `SpatialSnapshot` by design, `ConstructionFlightArrays` rows restore
  without re-firing events, and entries reappear as new trips land — the logistics
  `active_flights` restore contract (sim.rs:602–603); the bundle-rebuild helper above is
  reusable at restore if fidelity is ever wanted (internal pass, recorded not folded).
- **D6 — ghost render projection (S2), observation-gated.** Per-segment blanket
  observation (`ObservationMut::observe_segment_ghosts(seg)` + unobserve/`set_*`
  variants — per-id gating is wrong here: the ghost set mutates server-side without any
  local submit). Projection entry `GhostRenderEntry { ghost_id, state: GhostState,
  coords: GlobalPosition, target_segment: SegmentId, spec: GhostSpec }` built from the
  replicated `GhostArrays` rows (`construction/mod.rs:290`+). **Republish granularity is
  per-segment**: `GhostArrays` mutations bump a per-segment ghost render generation on
  `SegmentSpatialState` — **behind `#[rkyv(with = Skip)]` + the manual-`PartialEq`
  exclusion** (the `scheduler_events_drain_count` pattern in the same struct,
  `segment_spatial_state.rs:234/:246–256`), because `SegmentSpatialState` is archived
  wholesale into `SpatialSnapshot.segment_spatial` / `SpatialWorldBundle.
  segment_spatial_touching_world` and hashed by `world_state_hash` — a plain field would
  be a wire-layout change plus a guaranteed per-world spatial-checksum desync (internal
  pass; the D3 counters on `SpatialSim` itself use plain omission instead, since the
  spatial snapshot is hand-written). So a blueprint-paste segment republishes
  alone and a 1000-ghost segment doesn't re-clone on unrelated segments' changes. Spec is
  cloned into the entry at publish (v1; event-paced per segment — do not add
  `Arc`-sharing until a test proves need).
- **D7 — lifecycle parity (all sessions).** Projections self-heal by republish-from-
  source, and (r3) the flight projection is a **verbatim copy** — so "projection state"
  and "sim-half registry state" cannot diverge beyond one publish: entries that
  *legitimately outlive* removed endpoints/worlds (the disposition-animation contract,
  D4) appear in the projection exactly as long as the sim half keeps them, and every
  eventual convergence mutation (cancel-status flip `:3099`, removal `:3116`, margin
  sweep `:3126`) is a D3 generation site. World removal therefore needs **no
  projection-specific scrub for flights**; the new construction registry gets its
  scrub-site drop per D5 (it has no cancel-wire convergence path); if a sim-half
  registry leaks removed-world entries past its own contract, that is a pre-existing
  sim-half bug in #147/#162 territory, not this layer's. Publish prunes ghost
  projection buckets for segments no longer observed or no longer live (the cache
  walkers' removed-bit discipline); the prune is **unconditional per publish pass**
  (O(buckets), cheap) while rebuilds stay generation-gated — a segment that vanishes
  without a generation bump is still pruned.
  Coverage rule for *when* sim-half mutations land (review r1): in-tick (phase-1)
  mutations are caught by the Phase-2 publish; post-sync mutations by the D3
  late-publish; out-of-tick sim-lock-only handlers by the next tick's publish (≤1-tick
  lag, acceptable only where no same-tick coincidence contract exists).
  Listen-host: `ListenHost::sync_render_caches` already calls
  `sync_render_caches_inner` with its four split pieces — the publish is **mode-agnostic**
  (reads only; never gate on `is_client_mirror`), so the host's authoritative `SpatialSim`
  publishes through the identical seam.
- **D8 — read surface + escape hatches.** Flat `RenderView` accessors (house style):
  `active_flights()`, `active_flight(net, id)`, `construction_flights()`,
  `ghost_render(seg)`. `NetworkedClient::spatial()` / `SimGuard::spatial()` **stay** (the
  `universe()`-style escape hatch for non-render uses: tests, tooling, mutation-side
  passthroughs); their rustdoc gains "renderers should prefer `render_view()`" (the same
  note `services()` carries, `client-integration.md:124`).
- **D9 — determinism/versions.** Zero wire-type changes; zero save changes; **no
  PROTOCOL/SAVE/SPATIAL bumps** (currently 46/40/40). The new SpatialSim-side registries
  + generation counters are **excluded from `SpatialSnapshot` / `state_hash` /
  `world_state_hash`** exactly like `active_flights` already is (sim.rs:600–603 documents
  the precedent). Sim behavior is byte-identical: wake_traj/state_traj goldens
  unmodified, parity binary run explicitly per session (the pre-commit gate skips it).
- **D10 — genericity boundary.** Everything here is concrete (one addon, named fields,
  named accessors). The generic shape — a per-tag render-slot registry on
  `ClientServices`, a `publish_render` facet on the addon trait family, decode-site
  routing tables — is **recorded in the S3 distill as the #188 rider** and not built.
  Also explicitly not built: overlay/value-prediction for addon state (no consumer),
  event-log registries (poll-only stands, overlay.md rationale), drone-network topology
  render reads (no named consumer), client apply-pump `ScheduledApplyHook` adoption
  (recorded observation, #188 family), and a constructor-time master switch gating the
  flight publish (declined at lock 2026-07-04 — the saving is trivial next to the sim
  half's unconditional registry maintenance, and the switch is additive at any later
  point without touching a reviewed invariant).
- **D11 — docs distill (S3).** Distilled text follows the post-`161be6b` convention:
  architecture docs are **self-contained** — describe how the code works, no
  closed-issue provenance markers (open-issue forward-pointers like #188 are fine).
  `addon-architecture.md` gains the client-composition
  section (D1's laws + the N=1 concreteness note + the #188 rider);
  `client-facades.md` concurrent table gains the "drone/ghost render reads =
  services-read" row; `client-integration.md` render table gains flight/construction/
  ghost rows + a "Rendering drones" walkthrough + troubleshooting entries;
  `drone-subsystem.md` / `spatial-boundary.md` re-point their `active_flights` render
  claims at the projection. #199 closes with the audit answer; #208 closes at S2.

## 3. Surface inventory (current → target; this table is the S1/S2 worklist)

| Surface | Today | After |
|---|---|---|
| Logistics flight iterate/lookup | `SpatialSim::active_flights()` sim.rs:1401 / `flight()` sim.rs:3070, via `client.spatial()` lib.rs:1281 / `SimGuard::spatial()` concurrent.rs:749 (sim lock) | `RenderView::active_flights()` / `active_flight()` off `services.spatial_render` (services-read) |
| Flight position | embedder hand-lerps `FlightInfo` ticks (messages.rs:105–164) | `flight_position_at(&ActiveFlight, RenderTick)` (factory-client helper) |
| Construction drone in motion | **none** (sim `ConstructionFlightArrays` rows only — #208's gap) | D5 registry → `RenderView::construction_flights()` |
| Ghost rows for drawing | ad-hoc accessors `ghost_row_status`/`ghost_materials`/`ghost_flight_is_outbound` sim.rs:2931–2999 (sim lock; no enumeration) | observation-gated `RenderView::ghost_render(seg)` entries (D6) |
| Station drone counts/coords | `SyncFromSegmentAndSpatial` join, entity_cache.rs:102 + services.rs:865 | **unchanged** (already conformant; named as the precedent) |
| Dimensional pool | `services.dimensional`, services.rs:128 | **unchanged** (already conformant) |
| Publish insertion point | — | tail of `post_tick_sync`, lib.rs:3193 (signature already threads `&SpatialSim`) |
| Dirty/generation sites (S1) | — | sim.rs:3081, :3099, :3116, :3126, :6854, :6953 |
| Resync/lifecycle hooks | `apply_spatial_universe_context` sim.rs:6814; `apply_spatial_world_bundle` sim.rs:6898; `ConstructionEvent` applies lib.rs:2344–2462 (+ the concurrent twin, concurrent.rs:263–552); host translate factory-host/src/lib.rs:1433–1447 | same sites bump generations / populate the D5 registry |
| Escape hatches | `spatial()` accessors | stay; rustdoc steers renderers to `render_view()` (D8) |

## 4. Session breakdown (one Opus session ≈ one commit, each green through the full pre-commit gate)

**S1 — the seam + logistics flights end-to-end. ✅ LANDED 2026-07-04 (see the
"S1 landed" block at the top for the as-built delta + decisions).**
`factory-client`: `spatial_render.rs` (`SpatialRenderState` — entry type is
verbatim `Vec<ActiveFlight>`, **not** the `FlightRenderEntry` this sketch named
pre-r3; `flight_position_at` + lerp internals), `ClientServices::spatial_render`
field, publish step at the `post_tick_sync` tail,
`RenderView::{active_flights, active_flight}`.
`factory-drone`: `flights_render_generation` + bumps at the six D3 sites (verify the
sweep with `grep -n "active_flights" sim.rs` — every mutation site bumps or is
read-only). The **late-publish hook** (D3, review r1): the generic generation-check +
gated republish helper, wired into `handle_tick` after the post-sync phase and into the
concurrent `ReceiveTick` arm (S1 builds the mechanism even though its first real
trigger — ghost teardown — lands in S2; cover it with a synthetic-bump test now).
Rustdoc steering on the escape hatches (D8). Tests: publish-on-transition
(dispatch → entry; convert/cancel/complete → status; cleanup past margin → gone);
idle-tick publish no-op (generation-gated — assert the projection `Vec` pointer/len is
untouched); interpolation unit tests (boundary ticks, mid-leg, turn-around, `None`
states); concurrent smoke (render thread iterates flights via services-read while sim
thread ticks — extend the existing concurrent test pattern); resync REPLACE republish
(late-join sees the projection). VERIFY item: the D4 turn-tick derivation vs the
convert-apply math. Acceptance: parity binary byte-identical (run explicitly); no golden
movement; `state_hash` tests unaffected.
Commit: `feat(#214): S1 — spatial render projection seam + flight projection/interpolation`.

**S2 — construction flights (#208) + ghost projection. ✅ LANDED 2026-07-05
(see the "S2 landed" block at the top for the as-built delta + the two
user-approved divergences: ghost render generation moved to a `SpatialSim`-level
per-segment map, and S2 ships `construction_flight_position_at`).**
`factory-drone`: the D5 registry + `construction_render_generation`, populated in the
shared `ConstructionEvent` apply paths + the recall hook + depot-teardown site;
per-segment ghost render generation next to `GhostArrays`; world-bundle best-effort
rebuild. `factory-client`: `ObservationMut::observe_segment_ghosts` family; publish
halves for both; `RenderView::{construction_flights, ghost_render}`; entry types.
Tests: both-peer population (listen-host + networked mirror see identical entries after
the same event stream); `DispatchAborted` re-stamp; recall flip; depot teardown →
`Terminated` + margin cleanup; late-join rebuild (derivable entries present,
return-leg-after-ghost-teardown skipped); ghost observation gate (observe → entries,
unobserve → pruned, per-segment generation isolates republish, segment removal prunes);
spec fidelity (a pasted blueprint's ghost entries carry the full born-config spec).
Acceptance: parity byte-identical; construction/ghost `state_hash` untouched by
projections. Closes #208 at commit.
Commit: `feat(#214): S2 — construction-flight + ghost render projections (closes #208)`.

**S3 — lifecycle matrix + distill + close-out.**
Remaining §6 rows (world removal self-heal, full-resync wholesale, disconnect); the
compile-fail guard extension (`RenderView` cannot reach `SpatialSim`); docs distill per
D11; post the #199 audit answer + close; update the #150 umbrella lines; **prune this
plan** (README convention); close #214.
Commit: `feat(#214): S3 — lifecycle matrix + client-composition distill; prune plan`.

## 5. Executor pitfalls (read before any session)

1. **Never widen `RenderView`'s borrow** — it stays `{ services: &ClientServices }`
   only. The compile-fail doctest (lib.rs:1050–1056) pins the disjointness; extend it,
   don't weaken it.
2. **The new registries/counters are render-only state**: excluded from
   `SpatialSnapshot`, `state_hash`, `world_state_hash`, and every save/wire path. The
   exclusion mechanism differs by surface (internal pass): state on `SpatialSim` itself
   = plain omission from the hand-written snapshot (the `active_flights` precedent,
   sim.rs:600–603); state on an **archived struct** (the D6 per-segment ghost
   generation on `SegmentSpatialState`) = `#[rkyv(with = Skip)]` + manual-`PartialEq`
   exclusion (the `scheduler_events_drain_count` pattern). A parity/golden/spatial-
   checksum movement means you leaked one into hashed state.
3. **Bump the generation at every mutation site.** A missed bump = a silently stale
   projection (the render analog of a missed wake). Sweep `active_flights` /
   construction-registry / `GhostArrays` mutation sites exhaustively; test each
   transition kind (the wake-correctness discipline applied to render).
4. **Publish in Phase 2 + the gated late-publish — nowhere else.** The concurrent
   `ReceiveAddonTick` arm is sim-lock-only (except the ghost-applied branch) — do not
   publish there; the addon-before-core wire pairing guarantees ingest lands before the
   paired `ReceiveTick`'s Phase-2 window in the same delivery. The post-sync phase
   mutates the sim half (`remove_ghost`, lib.rs:2881) — that is what the late-publish
   exists for. Do **not** "fix" it by reordering post-sync before sync: the overlay's
   drop-after-cache-sync timing is load-bearing in the other direction. **The no-flicker
   atomicity REQUIRES the late-publish to run inside the same services-write critical
   section as the cache sync + post-sync** (the concurrent arm already holds one guard
   across the chain, concurrent.rs:224); if that window is ever narrowed, the
   late-publish must stay in the teardown's critical section — a release-and-reacquire
   shape reintroduces the double-draw through a reader window (review r2).
5. **v1 publish is wholesale copy-on-change** — no per-entry delta plumbing, no
   `Arc`-sharing of specs. The sets are bounded (flights + margin; per-segment observed
   ghosts). Optimize only against a failing test or a measured regression.
6. **Do not gate publish on `is_client_mirror`** — the listen-host publishes from an
   authoritative `SpatialSim` through the same seam (D7).
7. **Late-join construction rebuild derives only what's derivable** — skip entries whose
   dest is gone; never fabricate coordinates (D5).
8. **Verify the `ConvertedReturning` turn-tick derivation** against the convert-apply
   sites before shipping `position_at` (D4's VERIFY item).
9. **The pre-commit gate skips the parity binary** — run
   `cargo nextest run --all-features -E 'binary(parity)'` every session; byte-identical,
   NO re-records expected.
10. **The tree may carry parallel work** (#211 landed mid-design and was re-anchored
    around; the next workstream may do the same) — rebase first, re-anchor by function
    name, never trust the plan's line numbers.
11. **No `#214` stamps in new code comments** — comments describe structure or open
    issues, not this workstream (house rule); point rustdoc at the architecture doc.
12. **f32 stays render-side.** `RenderTick`/lerp math never crosses into sim state; the
    deterministic sim's spatial math remains `Fixed`.

## 6. Test matrix

| Family | Cases |
|---|---|
| Publish gating | idle tick → no republish (generation cursor unchanged); each flight transition (dispatch / convert / cancel / delivery-complete / cleanup) → projection reflects it after Phase 2 |
| Interpolation | position at `dispatch_tick` == src, `dst_arrival_tick` == dst, `return_tick` == src; mid-leg lerp; `ConvertedReturning` retrace; pre-dispatch + post-return + `Cancelled` + `DeliveryComplete` → `None` |
| Concurrency | render thread iterates `active_flights()` under services-read while sim thread runs `tick_sim` (no sim-lock acquisition on the read path); compile-fail: `RenderView` cannot name `SpatialSim` |
| Resync | universe-context REPLACE → wholesale republish; world-bundle apply → world's entries replaced; late-join client sees pre-join flights (projection rode the existing resync of the sim half) |
| Construction (#208) | both peers (networked mirror + listen-host) hold identical entries after `GhostDispatched`; `DispatchAborted` re-stamps return + `Returning`; recall flips `Returning`; depot teardown → `Terminated`, swept past margin; late-join: derivable entries rebuilt, torn-down-ghost return legs skipped |
| Ghosts | observe segment → entries with full spec; unobserve → pruned; per-segment generation: mutating segment A doesn't republish segment B; segment removal prunes A's bucket |
| No-flicker (r1+r2) | born-config `Add` apply tick: the same `render_view()` shows the real entity in caches AND no ghost entry (late-publish caught the post-sync teardown — no one-tick double-draw); under `ConcurrentNetworkedClient`, a spinning render thread across the apply tick never observes entity+ghost together (the single held services-write guard spans sync → post-sync → late-publish); `ReceiveCancelled` ghost teardown gone by the next tick's publish |
| Determinism | `state_hash` / `world_state_hash` / parity binary unaffected with projections active (per-domain determinism test pattern); save round-trip contains no projection state |
| Lifecycle | `RemoveWorld`: flight projection stays a faithful copy across the removal (entries persist per the disposition contract, then converge via the cancel wire / margin sweep — assert projection == sim-half registry at each publish); construction entries dropped at the scrub site (r3); ghost buckets pruned; disconnect/full-resync → wholesale clear + rebuild |

## 7. Versions / parity / gates

`PROTOCOL_VERSION` **46 unchanged** (46 = post-#211 S2), core `SAVE_VERSION` **40
unchanged**, `SPATIAL_PROTOCOL_VERSION` **40 unchanged** — zero wire/save-type changes
anywhere in scope (S2 verifies `GhostDispatched`'s carried fields suffice; if a wire change ever
proves necessary it is SPATIAL-tier, defensive, and gets noted here). Parity:
byte-identical every session, no golden re-records, parity binary run explicitly
(pitfall 9). Perf: publish is event-paced and bounded; Phase-2's services-write window
grows by a bounded copy only on change ticks; the sim hot loop is untouched.

## 8. Coordination / review

- **Relationships:** #214 (this plan's tracker, under the #150 umbrella), #199 (audit —
  answered + closed at S3), #208 (absorbed as S2), #188 (genericity rider: per-tag render
  slots, publish facet, decode-site routing — all deferred with the multi-addon
  machinery), #147 (adjacent client worklist, untouched), #215 (addon ordering — sim-side
  rider, independent of this plan).
- **Sequencing: RESOLVED.** #211 (entity-cap) landed S1–S4 + the `7fc2266` post-landing
  fix and its plan was pruned (2026-07-04, PROTOCOL 45→46). Independence confirmed at
  re-anchor: it touched factory-core / factory-protocol / factory-types only — none of
  this plan's anchor files — so the review verdicts stand; no re-review needed for the
  re-anchor itself.
- **Review history:** codex constrained design-review (per `docs/claude/design-review.md`),
  gpt-5.5 high effort, fresh pass per round. **Round 1 (2026-07-03): NO-GO, 1 BLOCKING**
  — verified real vs HEAD and folded: the Phase-2 publish (tail of `post_tick_sync`)
  runs *before* the networked post-sync phase, which tears down born-config ghosts
  (`spatial.remove_ghost`, lib.rs:2881) under a load-bearing same-tick no-flicker
  contract → one-tick ghost+entity double-draw. Fix: the D3 generation-gated
  late-publish after post-sync. **Round 2 (2026-07-03): NO-GO, 1 BLOCKING** — verified
  real and folded: the r1 fix's "briefly re-acquire services-write" would open a reader
  window between cache sync and late-publish under `ConcurrentNetworkedClient`
  (double-draw through a narrower window). Fix: the late-publish runs **inside the same
  services-write critical section** — the concurrent `ReceiveTick` arm already holds one
  guard across sim → sync → post-sync (concurrent.rs:224); invariant + doc-staleness
  note (facades/integration docs describe a narrower window than the code) recorded.
  **Round 3 (2026-07-03): NO-GO, 1 BLOCKING** (r2 fix confirmed closed) — verified real
  and folded: `FlightRenderEntry`'s `src_world`/`dst_world` stamps re-derived
  `world_for_segment` at every wholesale republish, but registry entries deliberately
  outlive endpoints/worlds (mirror flight state converges via the per-flight cancel
  wire, sim.rs:8094–8096) → derivation on dead segments. Fix: the flight projection is
  **verbatim `ActiveFlight` clones, no derived fields** (publish infallible,
  copy-fidelity); world filtering stays at the wire fan-out + embedder; the construction
  registry (no cancel-wire convergence) gains a world-removal scrub-site drop (D5);
  ghost bucket prune made unconditional-per-pass (D7). **Round 4 (2026-07-03): VERDICT
  GO** — r3 fold confirmed closed as designed, no new fatal flaw, no other fatal
  soundness gap in D1–D11. Total: 3 BLOCKINGs found and folded across rounds 1–3; the
  D3 late-publish, the same-critical-section invariant, and D4's verbatim-copy rule are
  review-derived and verified against HEAD.
  **Internal Claude constrained pass (2026-07-04, per the paired-review process added in
  `6c0c7c4`; run post-re-anchor at `161be6b`): VERDICT GO, 0 BLOCKING.** Corroborated
  the r1–r3 folds against source (the single held services-write guard; the D3 flight
  mutation-site sweep confirmed **exhaustive** at HEAD; the margin sweep + cancel flips
  run in `pre_core` → Phase-2-covered; listen-host runs all spatial mutations before
  sync → needs no late-publish; the late-join construction rebuild is fully derivable).
  2 SHOULDs folded: (i) the per-segment ghost render generation must use
  `#[rkyv(with = Skip)]` + manual-`PartialEq` (the `scheduler_events_drain_count`
  pattern) — `SegmentSpatialState` is archived wholesale, so a plain field = wire-layout
  change + per-world spatial-checksum desync (D6 + pitfall 2 corrected: the
  `active_flights` omission precedent applies only to `SpatialSim`-resident state); (ii)
  D4's turn-tick candidate `(dispatch+new_return)/2` matched the *construction* retrace,
  not the as-built *logistics* convert (`new_return_tick = convert_tick + travel_ticks`
  — one full leg home, `FlightArrays::cleanup_for_removed_station`) — derivation
  corrected to `turn_tick = new_return_tick − (dst_arrival_tick − dispatch_tick)` and
  the VERIFY re-aimed (the previous target lines were read sites that would falsely
  confirm). 2 NITs fixed (stale `45/40/40` residue in D9; D5's "shared apply paths"
  prose overstated dispatch shared-ness). 2 FUTUREs recorded, not folded: the
  construction projection restores empty and repopulates organically (D5 note — the
  logistics restore shape, no regression); a pre-existing one-message
  originator-placeholder→replicated-ghost reader gap under the concurrent wrapper (not
  introduced by this design; no contract claimed today).

*Prune on completion: distill per D11/S3, then delete this file (README convention).*
