# Client-event parity + multiplayer hygiene (#223 + #147 residual + late-arrival diagnostic) — implementation plan

**Status: S1 LANDED (2026-07-06); S2 LANDED (2026-07-06), Wave 1.** Small-surface
hygiene bundle; no design-review round (each item follows a landed precedent; §8
locked defaults are challengeable at the landing review). Two Opus sessions (S1
parity — **done**, S2 hygiene — **done**). **No version bumps anywhere** —
`LocalClientEvent` is in-process API, not wire; the other two items are
client-local. S1 shipped exactly to the D1/D5 design (three `LocalClientEvent`
arms + the `SendAddonTick` frame drain + docstring/table docs); parity goldens
byte-identical (`--all-features` wake-trace oracle green). S2 shipped D3 (#147
thread-and-insert) + D4 (late-arrival diagnostic) exactly to design, with **one
minor doc divergence** flagged for review (§5 S2 notes: the curated
`ClientInput`/`ClientOutput` ASCII subset in `networking.md` was left untouched;
the ambient family is documented via the synced `LocalClientEvent` listing + a
new parity note instead). **Close-out (prune this plan; close #223; tick the
#147 residual; note the diagnostic on #138) remains for Fable.**

Issues: [#223](https://github.com/richkcho/factory-lib/issues/223) (the whole
of S1), [#147](https://github.com/richkcho/factory-lib/issues/147) (its one
residual item, in S2), plus the late-arrival diagnostic from the 2026-07-06
multiplayer-story review (S2; no standalone issue — this plan is its record).

Grounded in code as of `9240057` (PROTOCOL 49 / SAVE 41 / SPATIAL 40).
File:line refs rot — re-verify anchors at session start with the greps in §7.

## 1. Problem

Three small gaps, one theme: the multiplayer surface behaves differently
across deployment modes / failure causes in ways an embedder can't see.

- **(A) #223 — ambient observational events are networked-only.** The
  `ClientOutput` family `CargoDropped` / `GhostBuildFailed` /
  `ConstructionDispatchAborted` has no `LocalClientEvent` siblings, so a
  single-player (listen-host) embedder gets none of this UI feedback. The
  ruling (Wave-1, following the #217 `SegmentDecompiled` precedent):
  **parity**, not documented-networked-only.
- **(B) #147 residual — world-tier handle-mapping asymmetry.** The client's
  world-tier apply discards `result.id_mappings` while the server indexes
  `AppliedMappings::World` — the client mirror diverges from the server's
  handle index, and the client's `RemoveWorld` cleanup arm for world entries
  is dead code.
- **(C) Late-arrival misdiagnosis.** When a `*MutationScheduled` arrives
  at/after its `apply_at_tick` (the `min_apply_latency` floor
  under-provisioned for the client's real RTT), the only breadcrumb is the
  drain-time warn attributing it to "likely a snapshot-rehydration race"
  (`mutation_pump.rs:132-135`). The real failure mode — apply-late →
  checksum divergence → resync, repeating while RTT exceeds the floor — is
  invisible as such to the operator.

## 2. Current-state code map

**(A) The parity gap — the signal is already delivered, then dropped.**

- The three networked-only variants: `ClientOutput::GhostBuildFailed`
  (`factory-client/src/lib.rs:493`, emitted :2511 from
  `pending_construction_ingest`), `ConstructionDispatchAborted` (:506,
  emitted :2472 — a client-mirror recompute off a wire `GhostDispatched` —
  and :2487 from a wire `ConstructionEvent::DispatchAborted`), `CargoDropped`
  (:517, emitted :2553 from `pending_cargo_dropped`, field :807). All drained
  in the `tick_sim_inner` tail (:2400-2579).
- `LocalClientEvent` (`factory-host/src/lib.rs:173-283`, 14 variants) has the
  `SegmentDecompiled` sibling only; its docstring (:181-186) names this gap
  as #223.
- **Key grounded fact:** listen-host runs the authoritative tick
  (`ServerView::force_tick` → `execute_tick_impl`,
  `factory-server/src/lib.rs:5139`), which stages these signals
  authoritatively (`pending_cargo_dropped` producers `sim.rs:3144`/`5333`;
  construction aborts via `SpatialSim::abort_dispatch` `sim.rs:2878`/`2895`
  into `last_construction_outputs.aborts`; `GhostBuildFailed` pushed by the
  bridge `factory-server/src/lib.rs:4878-4884`/`4968-4979`) and
  `encode_per_client_tick_frames` (:1083, called :5384) builds a `SpatialTick`
  **for every registered client including `LISTEN_HOST_LOCAL_CLIENT`**
  carrying `construction_events` (`factory-drone-protocol/src/lib.rs:194`)
  and `cargo_dropped` (:214). The listen-host translator's `SendAddonTick`
  arm (`factory-host/src/lib.rs:1470-1484`) already decodes that frame — and
  reads **only** `spatial_segment_mutations_applied`, silently dropping the
  other two fields. The fix is a drain in that arm; no new staging, no
  universe drain (contrast `SegmentDecompiled`, which drains
  `Universe::drain_segment_decompile_events` at :1289-1294 under a
  drain-once discipline — a different mechanism this plan must NOT copy).
- The networked recompute site (:2472) is unreachable in listen-host: the
  authoritative bridge produces first-class `DispatchAborted` events instead.
  S1-T3 verifies the material-step-abort class actually reaches
  `construction_events` (see §5).

**(B) #147 residual.**

- Client: `apply_scheduled_power_topology_impl`
  (`factory-client/src/mutation_pump.rs:454-488`) takes only `(universe,
  scheduled, request_to_handle)` — no `handle_mappings`/`apply_ticks` params —
  and discards `apply_world_ops(...)`'s `result.id_mappings` (:476). Caller:
  `lib.rs:2330-2334` (vs the segment sibling's six args :2292-2299).
- The lines to mirror: segment-tier insert `mutation_pump.rs:240-247`
  (`handle_mappings.insert(handle, AppliedMappings::Segment { .. })` +
  `apply_ticks.insert`); server world-tier sibling
  `factory-server/src/lib.rs:4675-4682` (`index_transition_applied(handle,
  AppliedMappings::World { world_id, mappings }, apply_tick)`).
- `AppliedMappings::World { world_id, mappings: WorldIdMappings }`
  (`factory-protocol/src/lib.rs:223-226`; `WorldIdMappings` =
  `power_wire_ops.rs:280-287`, four `(u16, Id, u16)` vecs). SimState fields to
  thread: `handle_mappings` + `handle_mapping_apply_ticks`
  (`world_mutations.rs:97-104`). GC already sweeps the shared map
  (`mutation_pump.rs:175` runs before the segment drain).
- Today this is **symmetry/GC hygiene, not an active mis-resolution**: the
  segment resolver rejects `AppliedMappings::World` as `CrossScopeRef`
  (`resolver.rs:414-421`) and no world-tier `PendingInScheduled` exists; the
  one client reader (`RemoveWorld` cleanup, `factory-client/src/lib.rs:4364`)
  is dead for world entries because none are ever inserted. The fix makes the
  client mirror match the server's handle index and revives that cleanup arm.

**(C) Late-arrival surface.**

- Five ingest sites queue by `apply_at_tick`
  (`factory-client/src/lib.rs`): segment :4460, world :4570, universe :4610,
  spatial :4704, ghost :4799. The `*_inner` fns take `&mut SimState` only —
  `universe.current_tick()` is **not** threaded in (available in the
  `NetworkedClient` wrappers; each inner fn is shared by the bare and
  concurrent paths, e.g. lib.rs:1487 + concurrent.rs:487).
- During a resync window these inputs are buffered, not ingested (gate
  :1448; `is_bufferable_during_resync` :3501), and the full-resync drain
  drops entries `apply_at_tick <= at_tick` (:3448-3453) — so an ingest-site
  check fires only for genuine late arrivals (plus subscribe-driven replays
  that would apply late anyway, which deserve the warn).
- The shared drain warn: `drain_due_scheduled`
  (`mutation_pump.rs:122-144`), one warn text for all five tiers
  ("mutations" :177, "spatial mutations" :278, "ghost mutations" :371,
  "power-topology requests" :460, "universe mutations" :525).
- No `ClientOutput` diagnostic exists for this; the adjacent family is
  `PendingResultMismatch` / `PendingOpFailedAtApply` (:571/:584) — log-only
  is the chosen v1 shape (§3 D4).

## 3. Design decisions (locked; challenge at landing review)

### D1 — Parity via translator drain, not mirror-apply

Add three `LocalClientEvent` variants mirroring the `ClientOutput` shapes
1:1: `CargoDropped { correlation, station, item, qty }`, `GhostBuildFailed {
ghost_id, reason }`, `ConstructionDispatchAborted { ghost_id, world }`.
Extend the existing `SendAddonTick` arm body (`factory-host/src/lib.rs:1470`)
to walk the already-decoded frame's `construction_events` (→
`GhostBuildFailed`, `DispatchAborted` → `ConstructionDispatchAborted`) and
`cargo_dropped` (→ `CargoDropped`) and push events. The shared universe is
already authoritative — surfacing only, no state application. Emit in frame
order (the frame is built deterministically by the authoritative encoder).
Field mapping (e.g. where the `world` for `ConstructionDispatchAborted` lives
in the frame's bucketing) is grounded by the executor against the
`SpatialTick` shape (`factory-drone-protocol/src/lib.rs:194/:214`).

Other `ConstructionEvent` kinds in the frame (e.g. `GhostDispatched`) stay
boundary-invisible in listen-host — they drive networked mirror state that
the shared universe already has; do not surface them.

### D2 — The material-step-abort question is verified, not assumed

Networked mode surfaces some aborts by recomputation (:2472). The claim this
plan rests on: in authoritative mode every player-relevant abort reaches
`construction_events` as a first-class `DispatchAborted`. S1-T3 exercises the
abort path end-to-end in listen-host mode; **if an abort class provably never
reaches the frame, the executor stops and reports rather than inventing a new
staging path** — that would be a real design change outside this plan's
mandate.

### D3 — #147: thread-and-insert, mirroring both siblings

Extend `apply_scheduled_power_topology_impl`'s signature with
`handle_mappings` + `apply_ticks` (matching the segment pump's param shape,
`mutation_pump.rs:162-163`), thread `sim_state.requests.handle_mappings` /
`handle_mapping_apply_ticks` at the caller(s), and insert
`AppliedMappings::World { world_id: req.wire.world_id, mappings:
result.id_mappings }` + the apply tick after a successful apply — the exact
world-tier content the server indexes (`lib.rs:4675-4682`). No GC changes
(the shared-map sweep already covers new entries). No resolver changes —
world-tier `PendingInScheduled` remains nonexistent; `CrossScopeRef`
rejection stands.

### D4 — Late-arrival diagnostic: ingest-site warn, log-only

Plumb `current_tick: Ticks` into the five `*_scheduled_inner` fns (both bare
+ concurrent call sites). On `apply_at_tick <= current_tick`, emit a
`tracing::warn!` naming the mutation family, both ticks, and the real causes:
"scheduled mutation arrived at/after its apply tick — the min_apply_latency
floor is under-provisioned for this client's RTT (or an RTT spike /
post-resync replay); it will apply late and desync this world until resync."
Reword the shared drain warn (`mutation_pump.rs:132-135`) to cover both
categories (late wire arrival vs snapshot-rehydration replant) instead of
asserting the rehydration race. Log-only: no new `ClientOutput` variant (no
consumer today; filed as future work §9 if an embedder wants a programmatic
signal). Ingest keeps queueing the entry exactly as today — the drain's
apply-late behavior and the checksum/resync self-heal are unchanged.

### D5 — Docs are part of the deliverable

- `client-integration.md` "Handling events (both modes)" table (:494-508):
  add rows for the three ambient events + `SegmentDecompiled` (none are
  listed today); the ":496 same-events claim" becomes accurate for the
  observational family.
- `LocalClientEvent` docstring (`factory-host/src/lib.rs:181-186`): drop the
  "#223 gap" caveat, state the parity contract.
- `networking.md` `### ClientInput / ClientOutput` (:312) + the listen-host
  `Loopback API` enum listing (:387): add the new variants.
- #223 asks for the decision to be recorded either way — the record is:
  parity, via the frame-drain pattern.

## 4. What does NOT change

- **No wire/version changes**: PROTOCOL 49 / SAVE 41 / SPATIAL 40 untouched
  (`LocalClientEvent` is in-process; C is log-only; B is client-local
  bookkeeping).
- No new staging fields, no `SpatialTick` shape changes, no server emit
  changes.
- Networked-mode behavior identical (except warn text).
- Parity goldens expected byte-identical; run the `--all-features` gate
  (wake-trace oracle) in addition to sanity-check.

## 5. Phase breakdown (one Opus session ≈ one commit, green through the full pre-commit gate)

### S1 — #223 parity

- `factory-host`: 3 `LocalClientEvent` variants + the `SendAddonTick`
  drain (D1) + docstring update (D5).
- Tests (`factory-host/tests/listen_mode.rs`, following the existing
  `SegmentDecompiled` tests :374-524 as fixtures-and-shape reference):
  - **T1 CargoDropped**: drive an owner-gone cargo-drop (reuse the drone
    station-removal fixture patterns) through `ListenHost::tick`; assert the
    event surfaces with correct `(correlation, station, item, qty)`.
  - **T2 GhostBuildFailed**: a ghost whose born-config `Add` fails (existing
    ghost fixtures); assert the event.
  - **T3 ConstructionDispatchAborted**: a pickup-bounce / material-step
    abort; assert the event (this is also the D2 verification — if the abort
    class never reaches the frame, stop and report).
  - Each test asserts **non-vacuously**: the event list is non-empty AND
    field-correct (not just "no panic"); where a networked-mode sibling test
    already covers the same scenario, name it in a comment (parity contract).
- Docs: `client-integration.md` event-table rows.

#### S1 executor notes (landed 2026-07-06)

Shipped exactly to D1/D5. The drain (`crates/factory-host/src/lib.rs`
`SendAddonTick` arm) walks `spatial.construction_events`
(`GhostBuildFailed` → `LocalClientEvent::GhostBuildFailed`; `DispatchAborted` →
`ConstructionDispatchAborted`; other kinds boundary-invisible) then
`spatial.cargo_dropped` → `CargoDropped`, in frame order, with **no** discard
discipline (the encoder drained the stagings once for all clients). Three
tests in `crates/factory-host/tests/listen_mode.rs`, all green under
`--features sanity-check` and `--all-features`:

- **D2 VERIFIED (T3).** A material-step pickup bounce **does** reach the local
  `SpatialTick` frame's `construction_events` as a first-class
  `DispatchAborted` in listen-host mode — no new staging path was needed, the
  design premise held. The networked recompute site (`factory-client`
  `apply_dispatch_material_effects` `Aborted` arm) is correctly unreachable in
  listen-host (the authoritative bridge emits the first-class event).
- **T3 timing technique (test-mechanics only, not a design change).** The
  abort's reserve→pickup window is a fixed **one tick** (`dispatch →
  dispatch+1`, `MIN_CONSTRUCTION_TRAVEL_TICKS`), and the `min_apply_latency`
  floor (≥ the one-tick lead) means it can't be hit *reactively* through the
  `ListenHost::tick` loop. The re-type (`SegmentOp::SetSlotItemType` via
  `schedule_server_mutation`) is instead **pre-scheduled** off the empirically
  pinned dispatch timing: ghost placed at `current == 3` ⇒ dispatch+reserve at
  core tick 3, pickup at core tick 4, so the re-type is scheduled at
  `current == 2` with `delay == 3` (`apply_at_tick == 5`). Deterministic (not
  flaky); a mid-run `reserved == 4` assertion fails loudly if the scheduler's
  dispatch timing ever shifts, rather than silently vacuously passing.
- **T1 trigger choice.** `CargoDropped` is driven via the **construction
  material** path (material-station `RemoveSlotBank` + a `CancelGhost` ghost
  mutation, the `depot_materials`
  `cancel_with_material_station_removed_notifies_cargo_dropped` scenario),
  reusing T3's material-station fixture — **not** the logistics drone-network
  path, whose supplier/demander segment builders are test-only in the
  `factory-drone` crate (`tests/common/mod.rs`) and unavailable cross-crate.
  The removal is scheduled one tick before the cancel so the cancel's
  aboard-gate reads the owner as gone. Both applies land inside the wide
  kit-aboard window (10-tick travel).
- **Setup-API note.** `ListenHost::commit_segment_batch` is the paired
  (`SpatialSim` + `Universe`) commit (via `ClientWorldMut`), so the material
  station adds through it; the slot-bank family (`AddSlotBank` /
  `RemoveSlotBank` / `SetSlotItemType`) all exist as core wire `SegmentOp`s,
  so removal/re-type ride `schedule_server_mutation` — the same in-contract
  path the `SegmentDecompiled` test uses.

### S2 — hygiene pair

- **#147**: D3 threading + insert; tests: (a) apply a world-tier scheduled
  mutation containing an Add op through the client pump → assert
  `handle_mappings` holds `AppliedMappings::World` with the same
  `WorldIdMappings` content the apply returned; (b) extend the RemoveWorld
  cleanup test to assert the world-tier entry is scrubbed (the revived arm
  `lib.rs:4364` now observable).
- **D4 diagnostic**: plumb + warn + drain-warn reword. Test only if an
  in-repo tracing-capture pattern already exists (grep first, §7); if none,
  ship log-only with no new test harness — do not build tracing
  infrastructure for a warn.
- Docs: `networking.md` enum listings; any remaining docstring touch-ups.
- Close-out (Fable, not the executor): prune this plan; close #223; tick the
  #147 residual (closing #147 if that empties it); note the diagnostic on the
  #138 epic.

#### S2 executor notes (landed 2026-07-06)

Shipped D3 + D4 to design; grounded against live `PROTOCOL 50 / SAVE 41 /
SPATIAL 40` (the plan was written at 49 — #143 took 50 since; irrelevant here,
no bumps). Full gate green (`--features sanity-check` + `--all-features`
wake-trace oracle); parity goldens byte-identical.

- **D3 (#147) — thread-and-insert, exactly as designed.**
  `apply_scheduled_power_topology_impl` gained `handle_mappings` + `apply_ticks`
  params (order mirrors the segment sibling: `scheduled, handle_mappings,
  apply_ticks, request_to_handle`); after a successful `apply_world_ops` it
  inserts `AppliedMappings::World { world_id: req.world_id, mappings:
  result.id_mappings }` + the apply tick — the exact content the server's
  `index_transition_applied` records (`factory-server`
  `apply_pending_power_topology_impl`). Insert lives **after** the
  missing-world `else`-continue, so a failed apply indexes nothing on either
  peer (mirrors the segment pump's insert-on-commit placement). **No GC
  change** confirmed sound: the pump order in `tick_sim_inner` is universe →
  segment → spatial → ghost → power-topology, and the segment pump runs
  `gc_handle_mappings` over the **shared** `handle_mappings`/`apply_ticks` maps
  before the power-topology pump inserts, so world-tier entries GC on the same
  liveness window as segment entries. **No resolver change** (world-tier
  `PendingInScheduled` still nonexistent; the segment resolver keeps rejecting
  `AppliedMappings::World` as `CrossScopeRef`) — the insert only revives the
  `on_world_removed_inner` World-scrub arm and matches the server's index.

- **D4 — ingest-site warn, log-only.** A single shared `warn_if_scheduled_late`
  helper (condition `apply_at_tick <= current_tick`; `<=` because the pumps
  drain at `current + 1`, so exactly-`current+1` is on time) is called near the
  top of all five `*_scheduled_inner` fns after each computes `apply_at_tick`.
  It fires **unconditionally** at ingest (not gated on the `already_queued`
  dedupe) so subscribe-driven replays that would apply late also warn — the
  intended behavior per §2(C). `current_tick: Ticks` is a new **trailing**
  param on all five inner fns, threaded at every call site: the 5 bare callers
  compute `self.current_tick()` into a local **before** the disjoint
  `&mut self.sim_state` borrow (the method borrows all of `self`, so it must be
  a local first); the 5 concurrent callers compute
  `sim.host.universe().current_tick()` into a local before `&mut sim.sim_state`.
  The shared `drain_due_scheduled` warn was reworded to name both causes (late
  wire arrival vs snapshot-rehydration replant). **No new `ClientOutput`
  variant** and **no tracing-capture test** — `grep -rn "tracing::subscriber\|
  with_default\|tracing_test"` found only example-binary setup, so per the plan
  D4 ships with no test harness (the warn is exercised by the existing pump
  paths; asserting log text would require building capture infra the plan
  forbids for a warn).

- **Tests — both #147 tests, non-vacuous.**
  (a) `power_topology_pump_indexes_world_tier_handle_mappings` (inline
  `mutation_pump.rs` `mod tests`, where the `pub(crate)` pump lives): drives the
  pump with a one-op `AddPowerNode` world batch and asserts the inserted
  `AppliedMappings::World` matches a **twin universe's** `apply_world_ops`
  output, compared field-by-field (`WorldIdMappings` derives no `PartialEq`).
  **Neuter-verified**: with the D3 insert stubbed out the test fails "expected
  `AppliedMappings::World`, got `None`". (b)
  `remove_world_scrubs_world_tier_handle_mappings` (new inline lib.rs
  `world_removal_tests` module — `on_world_removed_inner` needs `SimState` +
  `ClientServices`, whose fields are `pub(crate)`, so it builds a
  `NetworkedClient::new()` and split-borrows its private `sim_state`/`services`;
  an integration test in `tests/` can't reach those). Pre-populates
  `handle_mappings` with a removed-world World entry + a **sibling-world** World
  decoy + an unrelated Segment decoy, calls `on_world_removed_inner`, and
  asserts the removed-world entry (and its parallel `apply_ticks` index) is
  gone while both decoys survive — proving the revived arm is world-selective
  and doesn't over-scrub.

- **Doc divergence (flagged for review).** D5 lists the `networking.md`
  `### ClientInput / ClientOutput` ASCII diagram for update. I synced the
  genuinely-stale artifact — the `LocalClientEvent` enum listing under
  `### Loopback API` (it was missing all four ambient variants, including S1's
  `SegmentDecompiled`) — and added a new "Ambient event parity" prose note. I
  **left the `ClientInput`/`ClientOutput` box-drawing diagram untouched**: it is
  an explicitly-curated subset that already omits `SegmentDecompiled` (a
  pre-existing `ClientOutput` variant since #217) and ~10 others, S1/S2 added
  **zero** new `ClientOutput` variants (the ambient family pre-existed as
  networked-only), and one left-column entry already fills the aligned width so
  adding a right column would force repadding the whole block. The parity note
  names the networked `ClientOutput` siblings in prose, so the contract is
  documented without expanding a fragile subset diagram. Reversible in a
  one-line follow-up if the reviewer prefers the diagram expanded.

## 6. Test matrix (summary)

| Concern | Test | Phase |
|---|---|---|
| CargoDropped listen-host surfacing | T1, field-exact | S1 |
| GhostBuildFailed listen-host surfacing | T2 | S1 |
| DispatchAborted listen-host surfacing + D2 verification | T3 | S1 |
| No event regression in networked mode | existing suites (must stay green) | S1 |
| World-tier handle_mappings populated | new client pump test | S2 |
| RemoveWorld scrubs world-tier entries | extended cleanup test | S2 |
| Late-arrival warn | only if tracing-capture precedent exists | S2 |

## 7. Executor pitfalls

- **Ground first** (anchors rot): `grep -n "SendAddonTick" -A20
  crates/factory-host/src/lib.rs`; `grep -n "construction_events\|
  cargo_dropped" crates/factory-drone-protocol/src/lib.rs` (frame field
  shapes + bucketing); `grep -rn "apply_scheduled_power_topology_impl"
  crates/factory-client/` (all callers — bare AND concurrent); `grep -rn
  "handle_universe_mutation_scheduled_inner\|_scheduled_inner("
  crates/factory-client/src/ | grep -v fn` (every inner-fn call site needs
  the D4 tick param); `grep -rn "tracing::subscriber\|with_default\|
  tracing_test" crates/` (does a warn-capture pattern exist?).
- `translate_server_outputs` is an **exhaustive match on `ServerOutput`** —
  extend the existing `SendAddonTick` arm body; do not add arms or a second
  decode (the frame is already decoded there).
- **Do not copy the `SegmentDecompiled` drain-once/discard discipline**
  (`factory-host/src/lib.rs:1281-1294`, `discard_decompile_events`
  deliberately absent from `execute_tick_impl` —
  `factory-server/src/lib.rs:1735-1741`): that mechanism exists because the
  decompile log is a universe-resident side channel. The ambient events ride
  the per-client frame; `encode_per_client_tick_frames` already drained the
  stagings exactly once for all clients. No discard logic anywhere.
- The listen-host local client is subscribed to every world by construction
  (subscribe-on-add), so no assigned-worlds filtering surprises in T1–T3.
- #147: keep the insert **after** the successful apply only (mirror the
  segment pump's placement relative to commit success); failed applies must
  not index mappings on either peer.
- D4's condition is `apply_at_tick <= current_tick` (an arrival at exactly
  `current_tick + 1` is on time — the pumps drain at `current + 1`).
- `LocalClientEvent` gets `Debug`-friendly derives matching its existing
  variants; check what the enum currently derives before adding payload
  types.

## 8. Locked defaults (presented as decided)

- Parity for the ambient family (the #217 precedent generalized), via
  translator frame-drain; networked-only is NOT the documented contract.
- Log-only late-arrival diagnostic; no new ClientOutput variant.
- #147 fix is thread-and-insert symmetry; no resolver/wire changes.
- No version bumps.

## 9. Forward work (file at landing, if warranted)

- A programmatic late-arrival signal (`ClientOutput` variant beside
  `PendingResultMismatch`) when an embedder needs to auto-tune or surface
  connection quality — pairs with the roadmap §8 `acked_tick`
  lag-distribution observability item (#148's metrics gate).
- The translator drain is one more concrete `SPATIAL_ADDON_TAG` decode-site
  datum for the #216 client-composition-seam inventory — note it there at
  landing; do not generalize now.
