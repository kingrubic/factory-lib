# Construction depots (#192) — implementation plan

> **Status: P1a LANDED (`9c1e325`, 2026-07-01) + P1b (materials) LANDED
> (local main, 2026-07-02) — see §1b for P1b's as-built deltas.** Remaining
> before the workstream closes: the docs/claude distill + this plan's prune
> (P2 relays / P3 roboport stay deferred, §5). Four Codex design-review
> rounds: R1/R2 (2026-06-29, against the pre-#200 draft) surfaced the power
> settle-at-apply gap + the materials free-build hole and the workstream **held**
> for the upstream logistics fix; that fix landed as **#200 bounce-and-react**
> (+ #202 station-removal, #203 flight-storage), the design was rebuilt on it
> (2026-07-01), and R3/R4 reviewed the rebuild — R3 NO-GO with 2 real BLOCKINGs
> (both fixed, see *Review history*), R4 **GO**. Phased P1a/P1b; grounded in the
> current tree (file:line refs below). Pruned on landing; enduring architecture
> distills into `docs/claude/construction-subsystem.md`.
>
> Tracks [#192](https://github.com/richkcho/factory-lib/issues/192). Supersedes the
> "Forward direction" sketch in `docs/claude/construction-subsystem.md`.
> **Defers all of [#191](https://github.com/richkcho/factory-lib/issues/191)** — see D4.

## 0. Goal & the one-paragraph shape

A construction **depot** is a placed, powered building (one per world; relays
later) that holds + launches construction drones. A ghost is built by: the server
picks the world's depot when it has a free drone + enough buffered power (+ the
material kit, P1b), reserves all of it, launches a drone (`origin` = depot
coords, dest = ghost coords, duration from the deterministic `TripCost` metric),
**picks the kit up at the depot one tick after dispatch** (P1b — the kit is
physically aboard for the flight), and on arrival commits the born-config `Add`
(the #189 path, **unchanged** — the kit being aboard makes the commit
unconditional) while both peers synchronously drain the reserved power.
Cancel-while-Outbound **turns the drone around** (Option C: a real `Returning`
leg; the pool frees at landing) and brings the kit home. Clients stay pure
mirrors (every authoritative decision is server-side + broadcast; every
core-state side effect is applied at the same wave-relative position on every
peer).

**The spine, in one line:** the depot needs **no new core primitive** — power
reuses `ActivePowerBuffer` + a server-only reservation ledger with a both-peer
synchronous drain; materials reuse the logistics `reserved_outgoing` +
`PortWithdraw` effect seam with the #200 bounce-react. So #192 stays spatial-tier
(no `factory_protocol::PROTOCOL_VERSION` bump) and **all of #191 is deferred**.

## 1. What exists today (grounding, verified 2026-07-01 — PRE-P1a)

> **Line numbers below predate P1a** (`9c1e325` shifted them; the structures
> and facts still hold except where §1a supersedes them). A P1b session
> should re-ground line refs on resume; §1a is the authoritative inventory
> of what P1a added/changed.

- **Construction subsystem**: `crates/factory-drone/src/construction/mod.rs` —
  `ConstructionSubsystem` (`:752`) with per-`WorldId` maps `build_queue` (`:755`),
  `drone_pools` (`:757`, `ConstructionDronePool{total,in_flight}` `:543`),
  `construction_flights` (`:759`, `ConstructionFlightArrays` `:591` — columns
  `ghost_ids`/`dispatch_ticks`/`arrival_ticks`/`return_ticks`/`states`/`is_active`/
  `free_slots`; **no origin/cargo/energy columns**), `construction_build_times`
  (`:769`). `CONSTRUCTION_BUILD_TICKS = 10` (`:49`).
- **Ghosts**: `GhostArrays` (`:196` — `states`/`coords`/`target_segments`/`specs`/
  `generations`) on `SegmentSpatialState` (`segment_spatial_state.rs:171`), riding
  `segment_repr` checksum + `SpatialSnapshot.segment_spatial`.
- **Decider**: `SpatialSim::run_construction_decider` (`sim.rs:1222`, server-only,
  `pre_core`); duration **hoisted loop-invariant** at `sim.rs:1260-1262`; emits
  `ConstructionEvent::GhostDispatched { ghost_id, world, flight, dispatch_tick,
  arrival_tick, return_tick }` (`construction/mod.rs:406-419`).
- **Advance**: `advance_construction_flights` (`sim.rs:1312`, both peers,
  `pre_core`, **before** dispatch); arrival pushes `ConstructionCommitRequest`
  (server-only emission, `sim.rs:1348-1355`); return frees the pool
  (`construction/mod.rs:1117-1121`). Orphan reconcile runs before advance
  (`pre_core` order: reconcile `sim.rs:6814` → advance `:6825` → decider `:6829`).
- **Recall**: `recall_ghost_flight` (`sim.rs:1567`) is **Option A today** — the
  flight is tombstoned on the spot, pool freed same tick, ghost row torn down;
  `dispatch_ticks` is kept-but-unread as the Option C seed; wire-event-free
  (recomputed from the replicated `CancelGhost` apply). The doc reserves Option C
  (a `Returning` flight) as a one-seam swap — **this plan executes that swap** (D7).
- **Bridge**: `run_construction_bridge` (`factory-server/src/lib.rs:4818`) drains
  `take_construction_outputs` (`:4866`), schedules the born-config `Add` (`:4895`),
  records `handle → ghost` (`:4911`), transitions `Building` + broadcasts
  `GhostCommitting` (`:4914-4917`), emits `GhostBuildFailed` (`:4856`/`:4940`),
  drains add-cancels (`:4959`). Runs after `CompositionDriver::run` (`:5185`),
  before the per-world checksums.
- **Client mirror**: construction events ride `SpatialTick.construction_events`;
  the client stashes at ingest and applies them **after** `CompositionDriver::run`
  for that tick (`factory-client/src/lib.rs:2335` run → `:2354` drain →
  `mirror_apply_ghost_dispatched` `:2390`) — i.e. **post-wave**, before the
  end-of-tick hash.
- **Ghost ops**: `GhostOp` (`crates/factory-drone/src/mutation.rs:442`) —
  spatial-tier, creates **no core entity**. `ConfigureGhost` is a whole-spec
  replace; the apply predicate (`:1043-1049`) allows configure while `Intent`
  **or** while the flight is still `Outbound` (the `:452-455` enum doc-comment
  saying "iff Intent" is stale — fix in passing). `CancelGhost` applies in the
  shared pre-tick ghost-apply slot on all peers.
- **The #200 machinery (landed)**: `PortWithdraw` at apply bounces **only** on a
  cross-item-type mismatch (`segment.rs:2195-2201`), releasing the stale
  `reserved_outgoing` without touching `item_count`; **insufficient quantity does
  not bounce — it silently saturates**, so reservations stay load-bearing for
  exactness. On success `remove_items_with_reservation` debits `item_count` and
  `reserved_outgoing` atomically (`drone/station.rs:290`). `PortDeposit` bounces
  on cross-item only; overflow saturates. Effects live in
  `SegmentPortState.effect_apply_queue` (**hashed + saved**), enqueued via `pub`
  `enqueue_effect` (`segment_state.rs:180`), swept via
  `sweep_effects(correlation, kinds)` (`:284`), peeked via `has_pending_effect`
  (`:315+`); every queued variant carries a `station_generation` ABA stamp.
  `CoreCorrelationId = RequestId`, allocated per-segment; the effect-seam doc
  **explicitly permits a second consumer** with its own correlation lookup
  (`drone/effect.rs:66-86`). The react paths (`react_to_deposit_bounces`
  `sim.rs:2705`, `react_to_withdraw_bounces` `sim.rs:2902`; server-only,
  `post_core`, correlation-sorted) currently resolve every correlation against
  the logistics `active_flights` registry: an unknown deposit-bounce falls
  through to a spurious `CargoDropped`, an unknown withdraw-bounce
  `debug_assert!(false)`s — **the routing gap P1b closes**.
- **Retype semantics**: `SetStationSlotItemType` is `Scheduled`-only and changes
  only the type tag — `item_count`/`reserved_outgoing`/`reserved_incoming` are
  preserved (`drone/station.rs:1117-1128`) — which is exactly why the cross-item
  bounce guard exists.
- **Addon model**: `pre_core`/`post_core` take `&Universe`; per-segment core
  mutation flows through `Arc<Mutex<Segment>>` interior mutability; a `pre_core`
  enqueue may be same-tick-stamped, a `post_core` enqueue must be future-stamped
  ≥ `current+1` (`factory-composition/src/lib.rs:237-288`).
- **Power**: `ActivePowerBuffer` charge is **hashed + saved** core state
  (`WorldSnapshot.active_power_buffer_arrays`, `snapshot.rs:116`);
  `fill_active_power_buffers` runs in `core_pre` PHASE 1a and only grows charge
  (`power_api.rs:2660-2662`); `drain_active_power_buffer_checked` is
  generation-gated (`power_api.rs:2547-2567`); the wire drain produces **no
  `OpResult`** (`power_wire_apply.rs:574-599`) and `AppliedWorldMutation` has no
  `op_results` field. Server `pending_world_mutations` is **transient** (not part
  of the save blob — `lib.rs:857`; save = `core.snapshot()` + `SpatialSnapshot`).
- **Distance metric**: `TripCost { energy_cost, travel_ticks }` from
  `TransportCostConfig::cost_for_distance` (deterministic `Fixed` Q16,
  `factory-drone/src/transport_cost.rs`).
- **Versions**: `SAVE_VERSION = 33` (`snapshot.rs:688`),
  `SPATIAL_PROTOCOL_VERSION = 35` (`factory-drone-protocol/src/lib.rs:634`),
  `factory_protocol::PROTOCOL_VERSION = 41`. The spatial archive rides the single
  core `SAVE_VERSION`.

## 1a. P1a as-built (`9c1e325`) — the seams P1b builds on

Landed exactly per D1–D4/D7/D8 with these concrete shapes (all in
`crates/factory-drone` unless noted):

- **`construction/mod.rs`**: `ConstructionDepot` (+ `depots` map replacing
  `drone_pools`; `construction_transport_costs`, absent ≡ default),
  `MIN_CONSTRUCTION_TRAVEL_TICKS = 2`, `ConstructionPowerDrain`,
  `ConstructionArrival { world, ghost, reserved_energy }`,
  `OrphanedConstructionFlight`. `ConstructionFlightArrays` gained the
  `reserved_energy` column + `dispatch_tick`/`reserved_energy` accessors +
  `turn_around(flight, now)`. `dispatch_next` → `dispatch_ghost(world,
  ghost, d, a, r, energy)` (caller names the ghost — P1b's per-line material
  gate slots into the same decider scan); `dispatch_mirror` takes the wire
  `reserved_energy` and debug-asserts the depot exists; `recall` →
  `turn_around`; `advance_flights` returns `Vec<ConstructionArrival>`;
  `reconcile_orphans(now, live) -> Vec<(WorldId, energy)>` turns dead-ghost
  Outbound flights around; `remove_depot` drops the depot + ALL its world's
  flights (no Returning stubs — a stub would decrement a future depot's
  pool); `place_depot`/`world_depot`/`depot_worlds`/`world_transport_cost
  (_stored)`; `set_construction_capacity -> bool` (false ⇒ per-op `NoDepot`).
- **`sim.rs`**: the decider is a per-world **skip-scan** (depot gate → free
  drones + `power_budget = charge − ledger`, in-scan running totals; an
  unaffordable ghost is skipped, not head-of-line-blocked — a permanently
  unaffordable ghost must not jam the queue, and the P1b materials gate
  reuses this scan). `pending_power_drains` (both-peers transient, composed
  in `pre_core` advance, debug-asserted empty at next `pre_core`) +
  `construction_power_ledger` (server-only; rebuilt by
  `rebuild_construction_power_ledger` at both snapshot installs). Pub seams:
  `place_construction_depot`, `remove_construction_depot`,
  `construction_depot`, `set_construction_transport_cost`,
  `take_due_construction_power_drains`, `settle_construction_power_drains`
  (mirror no-op — uniform embedder shape); crate-private `teardown_depot`
  (shared by the remove op + the depot-segment-death reconcile pass, which
  runs BEFORE the ghost-orphan pass) and `release_construction_power`.
  `recall_ghost_flight` = Option C. `SpatialSim::tick` applies the drains
  itself at its tail (it IS an embedder).
- **Embedder drain sites** (the both-peer synchronous arrival drain —
  `world_mut(d.world) → drain_active_power_buffer_checked(d.buffer,
  d.buffer_generation, d.amount)` then `settle_…`): `factory-server`
  `execute_tick_impl` immediately before `run_construction_bridge`;
  `factory-client` `tick_sim_inner` right after the construction-event
  ingest; `SpatialSim::tick`'s tail. ListenHost is single-universe — the
  server site covers it. **P1b's material side effects should mirror these
  positions** (per §2).
- **`mutation.rs`**: `GhostOp::{PlaceConstructionDepot,
  RemoveConstructionDepot, SetConstructionTransportCost}` + the
  `SetConstructionCapacity` `NoDepot` failure. Validation via the now-`pub`
  `Universe::validate_active_power_buffer_ref` (the sole core code touch).
- **Wire/save**: `GhostDispatched` gained `origin` + `reserved_energy`
  (carried, not recomputed — partial mirrors can't read ghost coords);
  `SpatialWorldBundle.construction_drone_pool` → `construction_depot` +
  `construction_transport_cost`. `SAVE_VERSION = 34`,
  `SPATIAL_PROTOCOL_VERSION = 36`, `PROTOCOL_VERSION = 41`.
- **Tests**: new `tests/depot.rs` (wire-validation arms, gates, per-ghost
  distance + min-leg, drain/ledger arithmetic, save/restore ledger-rebuild
  lockstep, Option C pool timing, server⇄mirror hash convergence through
  the drain). Convention for legacy suites: `place_test_depot` /
  `place_zero_cost_depot` helpers (zero-energy fixed-10-tick config +
  `ActivePowerBufferId::NONE` — reproduces the legacy
  `CONSTRUCTION_BUILD_TICKS = 10` timing; zero-cost trips pass the power
  gate with no real buffer) in `tests/construction.rs`,
  `factory-server/tests/client_server_integration.rs`, and
  `tests/parity/drone_seam.rs`. Parity: **all 23 `wake_traj` byte-identical**
  (as D8 predicted); `state_traj` re-recorded via `PARITY_RECORD=1`.
- **Doc-gate lesson**: a newly-`pub` item must not intra-doc-link private
  siblings (`cargo doc` denies it) — de-link with plain backticks.

## 1b. P1b as-built (2026-07-02) — deltas vs the D5/D6 letter

Landed per D5/D6 with these implementation resolutions (all user-ruled or
verification-forced during the P1b session; details in the #192 memory
topic file):

- **Bill home**: `ConstructionSpec` is core-homed (a pure `SegmentOp::Add*`
  projection shared with the render overlay), so the literal "materials on
  `ConstructionSpec`" collides with D5/D8's *only-core-touch-is-comments*
  constraint. **User-ruled**: the bill lives drone-side — `GhostSpec
  { target: ConstructionSpec, materials: Vec<(ItemType, u16)> }` in
  `factory-drone` is the ghost's spec payload everywhere (rows, ghost wire
  ops, `GhostPlaced`); the overlay keeps the bare core type. D6's gate
  compares `materials` exactly (order-sensitive — line index pairs bill
  entries with flight lines); `MAX_GHOST_MATERIAL_LINES = 16` + `qty > 0`
  extend `ghost_spec_well_formed`.
- **§6.1 resolved by verification**: `DroneQueues.next_sequence` is
  rkyv-hashed into `world_state_hash` and advances at demand-gen on BOTH
  peers — so a server-only decider allocation would desync the hash. The
  per-line correlations are allocated at the **shared post-wave position on
  both peers** (server `post_core` dispatch-material step, which stamps them
  into the pending `GhostDispatched` before the bridge broadcasts; client
  construction ingest re-derives them, debug-asserts equality, and uses the
  wire values) — the free-list cross-check shape of the
  `FlightInfo.request_id` pattern.
- **Event name**: `ConstructionEvent::DispatchAborted` (user-ruled — the
  *dispatch* aborts; the ghost is untouched and falls back to `Intent`).
  Self-contained: absolute `return_tick` + the shared deposit-back header
  `(material_segment/station/generation, deposit_at_tick)` + one
  `MaterialDepositBack { correlation, slot, item, qty }` per **debited**
  line. §6.3 resolved: **yes** — the client surfaces
  `ClientOutput::ConstructionDispatchAborted { ghost_id, world }` (also on
  the locally-recomputed reserve-failure abort).
- **Flight routing column**: `ConstructionFlightArrays.material_lines`
  (`MaterialLine { correlation, slot }` per bill line, hashed + saved) —
  routing only, **no kit snapshot** (D6 letter intact): a pre-pickup recall
  releases reservations from the swept `PortWithdraw` entries themselves
  (`(slot, qty)` ride the effect — the cancel-lane release-from-swept
  discipline), and the aboard paths read the bill from the live ghost spec.
  The one unreadable-bill corner (ghost segment dies post-pickup) is
  **user-ruled out** by the segment-lifecycle contract — debug_assert +
  deterministic skip, tracked in **GH #204**.
- **Checked reserve + wire-event-free abort arm** (verification-forced):
  the post-wave reserve re-checks live availability (the wave between the
  decider's boundary read and the post-wave step can drain the slot — the
  logistics `reserve_flight_outgoing` belt-race posture). A short line
  unwinds the bill's prior reserves and aborts the dispatch in place
  (turn-around at `dispatch_tick`, ledger release, `Intent` fallback) —
  computed identically on every peer from replicated state, no event.
- **Bounce routing**: the withdraw-bounce log partitions by a
  live-flight-lines scan (`ConstructionSubsystem::find_material_flight` —
  the "construction-owned map" implemented as the logistics-react-style
  per-bounce scan; bounces are cold). Deposit-bounce re-bounces need **no**
  partition: a deposit-back's lines are cleared at compose, so its re-bounce
  takes the logistics unknown-flight arm — the identical one-hop
  observational `CargoDropped` keyed on the material station. The logistics
  unknown-withdraw `debug_assert` message now reads unknown-to-both.
- **post_core order (lockstep-load-bearing)**: logistics reacts → material
  step → construction abort react, mirroring the client's
  pre-run-drone-ingest / post-run-construction-ingest split so shared
  `(segment, tick)` effect buckets fill identically (redirects before
  pickups before abort deposit-backs); the bridge broadcasts
  `outputs.aborts` after the dispatches for the same reason.
- **Depot link**: `ConstructionDepot.{material_station: StationRef,
  material_station_generation}` +
  `ConstructionDepot::NO_MATERIAL_STATION` sentinel (unbacked depot —
  bill-less ghosts only; the P1a zero-cost-test shape). The generation claim
  is the kit's owner identity: every gate/compose re-reads live
  `is_valid && generation == claim` (a removed/reused station → skip
  dispatch / `CargoDropped`, never donate — the #202 discipline).
- **Versions/parity**: `SAVE_VERSION` 34→35, `SPATIAL_PROTOCOL_VERSION`
  36→37, `PROTOCOL_VERSION` 41 (core touches = the `remove_unreserved_items`
  comment family only). Parity: all 23 pre-existing `wake_traj` goldens
  **byte-identical** (better than D8's declared re-record — deposit-back
  wakes only occur in bill-carrying scenarios, and no legacy scenario
  carries one); `state_traj` re-recorded everywhere (the declared rkyv
  reshape); new `ghost_material_bounce_cancel_{seq,par4}` goldens
  (seq == par4 byte-identical).
- **Tests**: `factory-drone/tests/depot_materials.rs` (16 tests: gate/budget,
  bounce abort + Intent fallback, partial-line deposit-backs, cancel races
  pre/post pickup, re-bounce drop, owner-gone notify, D6 gate matrix,
  malformed bills, depot-op link validation, depot-removal matrix,
  ghost-segment-death sweep, save/restore, server⇄mirror two-position
  oracle), the real-wire
  `construction_material_bounce_recovery_and_late_join_over_wire`
  (factory-server; wire retype → bounce → client-ingest abort → re-dispatch
  → mid-flight late-join → client-origin wire cancel → full-bill
  deposit-back on all peers, per-world checksums every tick), and the
  parity scenario above.

## 2. The wave-position rule (the mechanism this plan adds)

The server decider mutates in `pre_core` (pre-wave); the client applies
construction events **post-wave**. For spatial-only state (#189) both land inside
the same tick boundary — harmless. For **core** state (`reserved_outgoing`, the
effect queue, buffer charge) the wave-relative position matters: a same-tick wave
observer (e.g. `StationSlotRemoveItems`, which clamps to
`item_count − reserved_outgoing`) would see the mutation on one peer and not the
other → `state_hash` divergence.

**The rule: every core-state side effect of a construction decision applies at
the same wave-relative position on every peer.** Concretely:

| Side effect | Server position | Client position | Both are |
|---|---|---|---|
| Material reserve + pickup enqueue (keyed `T+1`) | a `post_core` step over this tick's dispatches | construction-event ingest (post-run) | post-wave `T`, pre-hash |
| Power drain + ledger release at arrival | bridge position (post-run) | construction-ingest position (post-run) | post-wave `T_a`, pre-hash |
| Cancel sweep + reservation release + deposit-backs | the replicated `CancelGhost` apply | same (shared pre-tick slot) | pre-tick, identical slot |
| Abort deposit-backs (keyed at return) | `post_core` react (emit `GhostDispatchAborted`) | ingest of that event | post-wave, future-keyed |

Spatial-only mutations (pool, flight rows, ghost state) keep #189's existing
positions — boundary-identical is enough for them.

## 3. Locked decisions

Locked with the user 2026-07-01 (superseding the 2026-06-29 spine where noted).
R3/R4 reviewed these as written.

### D1 — Depot: per-world on `ConstructionSubsystem`. *(Amends the old per-segment D2.)*

`Depot { segment: SegmentId, coords: GlobalPosition, pool { total, in_flight },
power_buffer: (ActivePowerBufferId, generation), material_station: (StationRef,
generation) /* P1b */ }` stored as `depots: BTreeMap<WorldId, Depot>`, **one per
world** (the place op rejects a second; relays = P2). The `drone_pools` map is
**absorbed** into `Depot.pool`. Rides the existing `construction_repr` hash fold
(`sim.rs:5743-5753`), `SpatialSnapshot.construction`, and the per-world resync
bundle — the same free rides the per-segment home would have had, without a new
per-segment SoA or a `segment_spatial` reshape. Core entities (the `Station`, the
`ActivePowerBuffer`) are **embedder-created via existing core ops**; the depot op
only **links** validated, generation-stamped refs — the closed core never names
"depot". **No depot in a world → no dispatch** (the queue accumulates;
`CONSTRUCTION_BUILD_TICKS` dies).

### D2 — New spatial-tier ops (`GhostOp` family).

`PlaceConstructionDepot { segment, coords, power_buffer ref+gen, capacity }`
(P1b adds `material_station ref+gen`), `RemoveConstructionDepot`,
`SetConstructionTransportCost { config }` (per-world, like
`SetConstructionBuildTime`). `SetConstructionCapacity` retargets to the world's
depot (`depot.pool.total`; per-op failure if no depot). Apply-time validation
(all against replicated state): segment live + in-world, refs live + generation
match (`validate_active_power_buffer_ref`, `orchestrator.rs:1422`), one depot per
world. `RemoveConstructionDepot` orphans that depot's in-flight flights (each
treated exactly like a cancel: D7 turn-around + P1b sweep/deposit-back), releases
its ledger reservations (server-only), and drops the row.

### D3 — Distance travel + per-dispatch origin.

`travel = max(TripCost.travel_ticks, 2)` from
`cost_for_distance(metric(depot.coords, ghost.coords))` with construction's own
per-world `TransportCostConfig`, computed **per-ghost inside** the dispatch loop
(replacing the hoisted constant at `sim.rs:1260-1262`). `arrival = dispatch +
travel`, `return = arrival + travel`. The **minimum-2 leg** reserves the pickup
tick: the P1b kit pickup fires at `dispatch+1`, and the commit at arrival must be
strictly after it (`arrival ≥ dispatch+2`) so a bounced pickup's abort react
(`post_core` of the pickup tick) always beats the arrival commit (`pre_core` of a
strictly later tick). `GhostDispatched` gains `origin: GlobalPosition` (render +
P3 mobile-origin proofing). **No depot ref on the wire** — with one depot per
world it is derivable (world → depot); revisit at P2 relays.

### D4 — Power: server-only ledger + both-peer synchronous drain. Defer all of #191. *(R3-B1 fix.)*

Each depot owns a *private* `ActivePowerBuffer` (embedder-assigned; the only
debit path is construction's own drain — an embedder-owned invariant, documented).
So reservations need only gate *server-only* dispatch → a **server-only ledger**,
and the drain needs no wire op at all:

- **Stamp at dispatch**: per-trip energy = `TripCost.energy_cost`, stored in a
  new `reserved_energy` column on `ConstructionFlightArrays` (**hashed + saved**)
  — immune to a mid-flight `SetConstructionTransportCost` (reserve, drain, and
  release always use the stamp); the ledger rebuild on restore =
  Σ `reserved_energy` over `Outbound` flights.
- **Gate** (server decider): `charge − ledger[world] ≥ cost`; reserve
  `ledger[world] += stamp`. Charge is hashed + saved core state — replicated;
  only the server reads it (clients never dispatch).
- **Drain at arrival — both-peer synchronous direct call, NOT a scheduled op.**
  The amount (the stamp on the hashed flight row), the tick (arrival, detected by
  both peers' ungated `pre_core` advance), and the target (the depot's buffer
  ref+gen, replicated on the depot row) are all replicated state. Both peers
  record the due drain on a `take_due_construction_power_drains()` channel in
  `pre_core` advance and apply `drain_active_power_buffer_checked(id, gen, stamp)`
  with `&mut Universe` at the **same post-wave pre-hash position** — the server
  at the construction-bridge position, the client at the construction-ingest
  position → `state_hash` converges at the arrival boundary. The server releases
  the ledger entry at the same synchronous point. **Nothing is ever pending
  across a save boundary** (a save either has the flight still `Outbound` — the
  rebuild re-reserves, the drain happens post-restore — or the drain already
  applied): this is what closes R3-B1 (the scheduled-op design parked an unsaved
  drain in the transient `pending_world_mutations`, a #197-class hole, and the
  Σ-Outbound rebuild missed it too). The drain is **exact** (`charge ≥ Σreserved`:
  fill only grows charge, the gate reserves first, every arrival drains exactly
  its stamp); a mid-flight buffer removal makes the `_checked` call skip
  identically on both peers (generation-gated, replicated inputs).
- **Release at recall/orphan**: `ledger[world] −= stamp` (server-only; nothing
  was drained — the trip's energy is simply un-reserved).
- **Why still no #191**: the private buffer makes the server-only ledger
  sufficient; 191a (first-class `reserved_energy` on `ActivePowerBuffer`) would
  build the abstraction ahead of a *shared* reserved consumer; 191b stays a later
  cleanup. No core wire/save/behavior change (`PROTOCOL_VERSION` stays 41).

### D5 — Materials (P1b): consume-at-pickup with bounce-react. *(Supersedes the old consume-at-arrival D5; closes R2-B2/B3.)*

- **Bill**: `materials: Vec<(ItemType, qty)>` on `ConstructionSpec`
  (embedder-provided; `ghost_spec_well_formed` extends: bounded len, `qty > 0`).
  Bill lines resolve against the depot station's **typed demand slots** by item
  type (first matching slot index — deterministic). Logistics/belts keep the
  demand slots stocked; the two networks meet only at the slot (the #189
  invariant).
- **Dispatch** (server decider, `pre_core T`): gate `free drone ∧ power ∧
  ∀lines available_to_supply ≥ qty`, read against boundary state **with in-loop
  running totals** (two same-tick dispatches cannot double-count one slot).
- **Material side effects apply post-wave on both peers** (§2): one shared
  helper — server in a `post_core` step over this tick's dispatches, client at
  construction-event ingest — does `slot_reserve_outgoing` per line + enqueues a
  per-line `PortWithdraw` keyed `T+1` (per-line correlations, server-allocated,
  carried on `GhostDispatched`; the mirror uses the wire values — the logistics
  `FlightInfo.request_id` pattern). The reservation is boundary-visible for
  exactly one boundary, protecting the slot from any wave-`T+1` drain ordered
  before the pickup.
- **Pickup** (wave head `T+1`): the withdraws debit items + consume reservations
  atomically. A retype in the one-tick window bounces that line (core releases
  its reservation, debits nothing), leaving other lines debited.
- **Bounce react** (server `post_core`, **routed**): the drained bounce logs are
  partitioned by a construction-owned `correlation → (world, flight, line)` map
  before the logistics lookup; misses fall through to logistics unchanged (its
  unknown-withdraw `debug_assert` relaxes to unknown-to-both). Construction
  react: flip the flight to `Returning` (D7 timing), requeue the ghost → `Intent`
  (ascending-`GhostId` order preserved; the gate now fails on the retyped slot so
  no dispatch loop), and emit a **new replicated**
  `ConstructionEvent::GhostDispatchAborted { …, deposit_backs }` (self-contained,
  #200 `BouncedRedeposit` style) so every peer flips the same state and enqueues
  identical `PortDeposit`s for exactly the **debited** lines, keyed at the return
  tick.
- **Cancel-while-Outbound — sweep + binary aboard-gate** *(R3-B2 fix)*: the
  recall (inside the replicated `CancelGhost` apply — the identical pre-tick
  position on every peer) first **sweeps the flight's still-pending pickup
  withdraws** (`sweep_effects(correlation, [Withdraw])` per line) and **releases
  their reservations** (`clear_outgoing_reservation`). Deposit-backs are enqueued
  **only when the kit is aboard**, and the gate is binary: all pickups share the
  single tick `T+1`, and any pickup bounce flips the flight `Returning` +
  requeues the ghost at the prior `post_core` — so at any cancel apply,
  **flight-still-`Outbound` ⇔ pickups all-pending (sweep; no deposit-back) xor
  all-debited (full-bill deposit-back keyed `tick_later(return_tick, now+1)`)**,
  distinguished via the replicated `has_pending_effect` peek. A cancelled
  flight's pickups never fire → its correlations never reach the react (no
  resurrect path). Deposit-backs can re-bounce (slot retyped again) → **one-hop
  drop** via the existing observational `CargoDropped` (shape fits:
  correlation/world/station/item/qty).
- **Station removed while the kit is aboard**: at the cancel/orphan compose
  point, gate on station liveness — alive → deposit-back; gone → `CargoDropped`
  notify (the #202 aboard-gate discipline). Normal arrivals are unaffected (the
  kit is consumed by the build; the commit path never touches the depot station).
- **Core comment/sanity carry**: `reserved_outgoing > 0` on a *demand* slot is
  now a real (transient, and on the cancel path boundary-visible) state — update
  the `drone/station.rs:1302` comment family + any `sanity_check` that assumes it
  away. This is the **only** `factory-core` touch (no behavior/wire/save change).

### D6 — Configure-while-Outbound stays; bill-equality gate once dispatched. *(User-locked; replaces the "lock at dispatch" alternative.)*

`ConfigureGhost` stays a whole-spec replace allowed while `Intent` **or**
`Outbound` (`mutation.rs:1043-1049`). **New**: once dispatched (`Construction`
state), the apply additionally requires `bill(new_spec) == bill(old_spec)` — a
per-op failure otherwise (both operands replicated → every peer decides
identically). Recipe-only changes pass; building/cost swaps require cancel +
re-place (the user's model: "reconfigure = recipe change"). While `Intent`:
unrestricted (nothing picked yet). Consequence: **kit == bill(current spec)** at
every point after dispatch, so pickup, deposit-back, and abort all derive from
the same replicated spec — no kit-snapshot column.

### D7 — Option C turn-around-on-cancel (P1a). *(User-locked; executes the #189 G4b one-seam swap.)*

`recall_ghost_flight` flips the `Outbound` flight to `Returning` with
`return_tick = T_c + elapsed` (`elapsed = T_c − dispatch_tick ≥ 1`: a cancel
applying at the dispatch tick is impossible — the pre-tick cancel apply runs
before the decider, so the ghost is still `Intent` and takes the plain
Intent-cancel path). The **pool frees at landing** (advance's existing
`Returning → complete` arm), not at cancel — cancel-spam no longer insta-recycles
drones. The ghost row still drops at cancel (unchanged); sanity relaxes to allow
a `Returning` flight with a dead ghost back-ref (the arrival/commit branch only
reads the ghost for `Outbound` flights). Wire-event-free recall is preserved
(every peer recomputes the identical flip from the replicated `CancelGhost`
apply). The P1b pickup-bounce abort produces the same `Returning` shape.

### D8 — Versioning + parity.

`SAVE_VERSION` 33→34 in P1a (depots map + `reserved_energy` column + resync
bundle reshape; the spatial archive rides the core save version) — P1b reshapes
again under whatever the current version is at land time (bump once per landed
phase). `SPATIAL_PROTOCOL_VERSION` 35→36 in P1a (`GhostDispatched.origin`, the
new ops, bundle field), →37 in P1b (per-line correlations, `GhostDispatchAborted`,
`PlaceConstructionDepot.material_station`, spec bill).
**`factory_protocol::PROTOCOL_VERSION` stays 41** — the only `factory-core`
touches are the D5 comment/sanity updates. Parity: `state_traj` re-records in
both phases (archive reshape); `wake_traj` expected byte-identical in P1a (no new
station wakes — verify, declare if scheduling shifts) and re-recorded
(**declared**) in P1b (deposit-back wakes on abort/cancel paths).

## 4. Phasing

Each phase lands independently through the full gate (fmt/clippy/doc/nextest +
parity discipline).

### P1a — depot + distance + power + turn-around ✅ LANDED `9c1e325`

All six items below landed as written (as-built inventory in §1a; the
legacy-test convention + parity outcome are recorded there too).

1. `Depot` struct + `depots` map (absorb `drone_pools`); checksum/snapshot/
   resync-bundle/mirror-ingest plumbing (`construction/mod.rs`, `sim.rs`,
   `spatial_snapshot.rs`, `factory-drone-protocol`, `factory-client`).
2. The three new `GhostOp`s + validation + `SetConstructionCapacity` retarget
   (`factory-drone/src/mutation.rs`).
3. Per-ghost `TripCost` in the decider (+ the depot/power gate);
   `GhostDispatched.origin`; `reserved_energy` column.
4. The server-only ledger + the both-peer synchronous arrival drain
   (`take_due_construction_power_drains()` on `SpatialSim`; drained + applied at
   the server-bridge / client-ingest positions in `factory-server`,
   `factory-client`, `factory-host`).
5. Recall → Option C; depot-removal orphan reconcile (recall-shaped).
6. Tests (depot lifecycle, gating, distance timing, Option C pool timing,
   save/restore ledger rebuild, late-join) + golden re-records (state; wake
   expected identical). Existing construction tests updated to place a depot.

### P1b — materials ✅ LANDED (2026-07-02; as-built deltas in §1b)

1. `ConstructionSpec.materials` + well-formedness + the `ConfigureGhost`
   bill-equality gate (`mutation.rs:995` arm); `PlaceConstructionDepot` gains
   `material_station` ref+gen.
2. The shared post-wave dispatch-material-effects helper (server `post_core`
   step ⊕ client ingest); per-line correlations on `GhostDispatched`.
3. Bounce-react routing partition + construction react + `GhostDispatchAborted`
   + deposit-back composition (all on existing seams: `enqueue_effect`,
   `sweep_effects`, `tick_later`, `schedule_wake`).
4. Cancel sweep + aboard-gate + station-liveness gate (D5); `station.rs`
   comment/sanity updates.
5. Tests: pickup-bounce abort+requeue, cancel-at-pickup-tick race (sweep wins),
   cancel deposit-back at return tick, partial-line bounce, deposit-back
   re-bounce → `CargoDropped`, config bill gate, depot/station removal matrix,
   save/restore, late-join, the two-position enqueue lockstep oracle, wake-trace
   asserts per the wake-correctness discipline. Goldens re-recorded (both,
   declared).

### Deferred (see §5)

Dimensional/`StoragePull` material backing + the ordered source-list
generalization (filed **#207**); P2 relays (filed **#205**); P3 personal
roboport (filed **#206**).

## 5. Out of scope / deferred / known limitations

**Do not flag these as gaps or recommend pulling them forward.**

- **All of #191** (D4 rationale).
- **Dimensional material backing** + its consume-timing (`StoragePull` +
  `OpResult` settle) + the multi-entry material-source list — additive on the
  D1 ref seam; couples #198. **Filed as #207** (2026-07-02; consolidates the
  persisted fragments + open questions).
- **Logistics-*drone* fill of a `Storage` backing** — P1b's logistics fill is
  via demand **station slots**.
- **Relays (P2), personal roboport / mobile origin (P3), drone-in-motion render
  mirror** — own issues; P1 ships a single static depot per world. **P2 filed
  as #205** with the user's 2026-07-02 clarification: relays are **cheap range
  extenders** (coverage geometry for the world's one depot — the depot
  singleton + D3's no-depot-ref-on-wire derivability survive), NOT independent
  depots; the multi-depot mesh stays separately deferred. **P3 filed as #206**
  (the mobile per-dispatch-origin sketch + the P1b material-station
  interaction).
- **Multi-depot-per-world mesh; exotic travel** (pathfinding, speed tiers — the
  broadcast-ticks model admits them with no wire change).
- **#197 server-restart `Add` re-drive** — unchanged scope; note the D4 drain is
  deliberately *not* in that class anymore (nothing pending across a save).
- **Validated #189 non-goals** — re-queue/bounded-retry/occupied-tile, drone-loss.
- **Advisory event on pickup-bounce requeue** — open question (§6), not a gap.

## 6. Open items to pin at implementation (not blockers)

1. `DroneQueues.next_sequence` mirror/hash semantics — copy logistics' exact
   correlation-allocation pattern (server allocates, wire carries, mirror
   consumes).
2. Stale doc nit: `mutation.rs:452-455` ("iff Intent") vs the actual relaxed
   predicate at `:1043-1049` — fix in passing.
3. Whether a `GhostBuildFailed`-style advisory should accompany a pickup-bounce
   requeue (the replicated state change is embedder-visible regardless).

## Review history

**Round 1** — Codex `gpt-5.5`, high effort, 2026-06-29, against the pre-#200
draft. **NO-GO, 3 BLOCKING — all real, all addressed**: (B1) power cannot "settle
against an `OpResult`" (`DrainActivePowerBuffer` returns none); (B2)
`PortWithdraw` is the effect seam (both-peer recompute), not a server-origin
mutation-API op; (B3) station slots are not construction-drain-only
(`StationSlotRemoveItems`) → protection must be the *reservation*, not
exclusivity.

**Round 2** — Codex `gpt-5.5`, high effort, 2026-06-29. **NO-GO**: (B1) the
drain applies at emit+floor, so releasing a ledger at *emission* over-commits —
settle-at-apply required; (B2/B3) `SetStationSlotItemType` could retype a depot
slot mid-trip → the consume-at-arrival `PortWithdraw` silently skipped while the
born-config `Add` still materialized → **free build**. The workstream **held**
for the upstream fix; it landed as **#200 bounce-and-react** (+ #202/#203), and
the design was rebuilt on it: consume-at-**pickup** + bounce-react (D5) replaces
consume-at-arrival, closing B2/B3 without an ownership gate.

**Round 3** — Codex `gpt-5.5`, high effort, 2026-07-01, against the rebuilt
design (constrained mandate; deferral list injected). **NO-GO, 2 BLOCKING — both
real, both fixed**: (B1) the settle-at-apply power drain was a *scheduled* op in
the transient `pending_world_mutations` (not saved) and by emission the flight
was already `Returning`, so a save in the [emission, apply) window lost the debit
→ **fixed by removing the scheduled op**: the both-peer synchronous drain (D4) —
nothing pending across any boundary. (B2) a `CancelGhost` applying in the
pre-tick slot of the pickup tick landed *between* the post-wave dispatch effects
and the wave-head pickups: un-swept withdraws fired after the recall, a same-tick
retype bounce fabricated full-bill deposit-backs for never-debited lines, and the
abort react touched a cancelled ghost → **fixed by the cancel sweep + binary
aboard-gate** (D5).

**Round 4** — fresh Codex pass over the two R3 fixes (same constrained mandate).
**GO, no BLOCKING findings** — both R3 BLOCKINGs confirmed closed; the both-peer
synchronous drain and the cancel sweep/aboard-gate introduce no new fatal flaw.
