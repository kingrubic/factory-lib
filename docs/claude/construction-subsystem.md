# Construction subsystem (ghosts, depots, materials)

The canonical multiplayer build loop — place-and-drag default factory ghosts →
configure one → copy-paste that config onto the rest → **construction drones
fly a material kit out from a placed, powered depot and build over time** —
modelled as **server-authoritative** state layered on the closed core. The
core never holds a ghost; an entity becomes real only at the born-configured
`SegmentOp::Add*` the drone's arrival commits. Landed as GH #189 (G0–G5, the
ghost subsystem) + GH #192 P1 (P1a depots / distance travel / power,
P1b consume-at-pickup materials).

> **Status: landed + distilled (2026-07-02; #189 G0–G5, #192 P1a `9c1e325`
> + P1b `0069a11`).** Clients are **pure mirrors** — every authoritative
> decision is server-side and broadcast; every core-state side effect lands
> at the same wave-relative position on every peer (the wave-position rule
> below). Forward work is issue-tracked, not doc-tracked: **#205** relays
> (cheap range extenders), **#206** personal roboport (mobile per-dispatch
> origin), **#207** dimensional material backing (multi-entry source list),
> **#208** the drone-in-motion render mirror, **#197** server-process
> restart re-drive (the one deferred #189 item), **#191** power-buffer
> convergence, **#204** the segment-lifecycle contract, **#188** the
> in-band addon promotion.

## The lifecycle in one pass

A ghost is placed (server-origin `request_ghost_placement` or the
client-origin `GhostOp::PlaceGhost` wire family) → sits `Intent` in its
world's build queue → the server decider's **skip-scan** dispatches it when
its world's depot has a **free drone ∧ affordable power ∧ coverable material
bill** → the flight is stamped (per-ghost `TripCost` distance ticks with the
**minimum 2-tick leg**, trip-energy stamp, depot `origin`) and broadcast as
`GhostDispatched` → the **post-wave material step** reserves each bill line
and enqueues its pickup `PortWithdraw` keyed `dispatch + 1` → the pickup
debits the kit at the wave head one tick after dispatch (the kit is
physically aboard for the flight) → at `arrival_tick` the server emits the
born-config commit-request and **both peers synchronously drain the stamped
trip energy** → the bridge schedules the `Add`; the ghost turns `Building` →
the `Add` applies and the **handle-match teardown** drops the ghost the same
tick the real entity appears (no flicker). The drone flies home; the pool
slot frees at `return_tick`.

Cancel-while-Outbound is the **Option C turn-around**: the flight flips
`Returning` with the symmetric `return = now + elapsed`, the pool frees at
landing, and the material state resolves through the cancel sweep +
aboard-gate (below). A bounced pickup **aborts the dispatch** — the ghost
falls back to `Intent` untouched and re-dispatches when the gate passes
again.

## Storage & replication map

- **`GhostArrays`** — per-segment SoA on `SegmentSpatialState`
  (`states` / `coords` / `target_segments` / `specs` / per-slot ABA
  `generations`), riding the existing `segment_spatial` snapshot / resync /
  per-world-checksum plumbing. The spec column is the drone-side
  **`GhostSpec { target: ConstructionSpec, materials: Vec<(ItemType, u16)> }`**:
  `target` is the core `Add*` payload (core-homed, shared with the render
  overlay), `materials` is the construction-process **bill** (spatial-tier —
  the closed core never sees it). Lifecycle
  `GhostState { Intent | Construction{flight} | Building{add_apply_tick, add_handle} }`;
  the `Building.add_handle` rides the **hashed row** so a resyncing client
  rebuilds its handle-match teardown index from installed rows.
- **`ConstructionSubsystem`** (cross-segment, per-world buckets → the
  per-world checksum + resync bundle): the build queue (ascending `GhostId`),
  `depots: BTreeMap<WorldId, ConstructionDepot>` (**one depot per world**;
  relays/multi-source are #205/#206), `construction_flights`
  (`ConstructionFlightArrays`), build times, per-world construction
  `TransportCostConfig` (absent ≡ default, hash-invariant).
- **`ConstructionDepot`** — the placed, powered building: anchor `segment` +
  `coords` (every flight's origin), the pool `{total, in_flight}` (an
  abstract counter — no positioned drones), and two **generation-stamped
  links to embedder-created core entities** (the closed core never names
  "depot"): the private **segment power-buffer** power foot in the depot's
  anchor segment (`(PowerBufferId, PowerBufferGeneration)` — co-segment,
  the station `power_source` posture; GH #191 P2a retargeted it off the
  world-tier `ActivePowerBuffer`), and the **material
  station** whose typed demand slots hold the build kits
  (`NO_MATERIAL_STATION` sentinel ⇒ an unbacked depot — bill-less ghosts
  only). The generation claims are the owner identity every later
  drain/compose re-gates against.
- **`ConstructionFlightArrays`** — per-world SoA of **stamped schedules**,
  not trajectories: `ghost_ids` (slot-reuse ABA back-ref), `dispatch/arrival/
  return_ticks`, `reserved_energy` (the trip's energy stamp — reserve, drain,
  and release always use it, immune to mid-flight config changes),
  `material_lines` (`MaterialLine { correlation, slot }` per bill line —
  **routing only, no kit snapshot**: the bill stays readable from the ghost
  spec because of the D6 gate), `states: Outbound | Returning`.
- **Replicated events** (`SpatialTick.construction_events`, world-filtered):
  `GhostPlaced`, `GhostDispatched` (+ `origin`, `reserved_energy`,
  `material_correlations` — all **carried, not recomputed**),
  `DispatchAborted` (the pickup-bounce abort), `GhostCommitting`
  (handle-link), and the **observational** `GhostBuildFailed`.
- **Transients** (never hashed/saved/wired): the server-only power ledger
  (rebuilt on snapshot install), `ConstructionOutputs`
  (placements/dispatches/commits/aborts — the bridge's `take_*` channel),
  pending placements, add-cancel requests; the **both-peers**
  `pending_power_drains` (composed in `pre_core` advance, drained by the
  embedder every tick — debug-asserted empty at the next `pre_core`).

## The wave-position rule

The server decider mutates in `pre_core` (pre-wave); the client applies
construction events **post-wave** (its ingest runs after
`CompositionDriver::run`). For spatial-only state that asymmetry is harmless
(boundary-identical). For **core** state (`reserved_outgoing`, the effect
queue, buffer charge, the hashed request-id counter) a same-tick wave
observer would see the mutation on one peer and not the other →
`state_hash` divergence. **The rule: every core-state side effect of a
construction decision applies at the same wave-relative position on every
peer.**

| Side effect | Server position | Client position | Both are |
|---|---|---|---|
| Material reserve + pickup enqueue (keyed `dispatch+1`) + correlation allocation | the `post_core` dispatch-material step | construction-event ingest (post-run) | post-wave `T`, pre-hash |
| Power drain + ledger release at arrival | immediately before the construction bridge | right after the construction ingest | post-wave `T_a`, pre-hash |
| Cancel sweep + reservation release + deposit-backs | the replicated `CancelGhost` apply | same (shared pre-tick slot) | pre-tick, identical slot |
| Abort deposit-backs (keyed at return) | `post_core` react (emits `DispatchAborted`) | ingest of that event | post-wave, future-keyed |

## Dispatch — the skip-scan decider (server, `pre_core`)

Per world in ascending order, over the queue in ascending `GhostId` order:
a ghost whose gate fails **is skipped, never head-of-line-blocked** (a
permanently unaffordable ghost must not jam the queue). Gates, each over
replicated boundary state with **in-scan running debits** so two same-tick
dispatches cannot double-count one budget:

1. **Free drone** — `depot.pool.available()`.
2. **Power** — `charge − ledger ≥ TripCost.energy_cost`, where `charge` is
   the hashed segment `PowerBufferArrays` state (a generation-gated read —
   a removed/reused slot reads 0, degrading the depot to unpowered) and
   the **ledger** is the server-only per-world Σ of outstanding `Outbound`
   stamps.
3. **Materials** — every bill line's resolved demand slot covers its `qty`
   out of `available_to_supply` minus the scan's per-slot running total.
   Lines resolve against the depot material station's **typed demand slots
   by item type, first matching slot index**; the station must be live and
   match the depot's place-time generation claim (a removed/reused link
   never dispatches a bill-carrying ghost).

Travel is per-ghost: `travel = max(TripCost.travel_ticks, 2)` from the
world's construction `TransportCostConfig` over the depot→ghost distance;
`arrival = dispatch + travel`, `return = arrival + travel`. The **minimum
2-tick leg reserves the pickup tick**: pickups fire at `dispatch + 1`, so a
bounced pickup's abort react (`post_core` of the pickup tick) always beats
the arrival commit (`pre_core` of a strictly later tick).

## Power — server ledger + both-peer synchronous drain

Per-trip energy is **stamped at dispatch** on the hashed flight row. The
gate is server-only (clients never dispatch); the **drain at arrival is a
both-peer synchronous direct call, not a scheduled op**: both peers' ungated
`pre_core` advance composes the due drains from replicated inputs (the stamp
+ the depot's buffer ref/generation), and the **embedder** applies them via
the segment lock + `PowerBufferArrays::drain_checked` at the post-wave
pre-hash position —
`factory-server` immediately before `run_construction_bridge`,
`factory-client` right after the construction ingest, `SpatialSim::tick` at
its own tail (ListenHost is single-universe; the server site covers it).
The `drain_checked` generation gate makes a removed/reused buffer a deterministic
no-op on every peer. **Nothing is ever pending across a save boundary**: a
drain either ran with its tick or is still implied by an `Outbound` flight —
which the ledger rebuild (Σ `Outbound` stamps, on both snapshot installs)
re-reserves. Recall/orphan/abort release the stamp instead (reserved but
never drained — the drain fires only at a true arrival).

## Materials — consume-at-pickup with bounce-react

The kit is consumed **at pickup** (`dispatch + 1`), not at arrival — the
one-tick reserve→pickup window is exactly what the #200 bounce-and-react
machinery covers, and it is what makes the arrival commit unconditional
(the kit is aboard; the commit path never touches the depot station).

- **The bill** lives on the ghost spec (`GhostSpec.materials`; well-formed:
  ≤ `MAX_GHOST_MATERIAL_LINES = 16` lines, every `qty > 0`; duplicate item
  types allowed — they stack on one slot). **The D6 bill-equality gate**:
  `ConfigureGhost` stays a whole-spec replace allowed while `Intent`
  (unrestricted) or while the flight is `Outbound` — but once dispatched it
  additionally requires `materials(new) == materials(old)` (exact `Vec`
  equality; order is load-bearing — line index pairs bill entries with
  flight `MaterialLine`s), a per-op `BillMismatch` failure otherwise. So
  **kit == bill(current spec)** at every point after dispatch, and pickup,
  deposit-back, and abort all derive from the same replicated spec.
- **The post-wave material step** (the shared helper, server `post_core`
  step ⊕ client ingest): per line, allocate the correlation **from the
  material segment's request-id counter on both peers** (the counter is
  hashed state advancing at both-peers demand-gen — a server-only
  allocation would desync it; the wire `material_correlations` are the
  authoritative cross-check, the `FlightInfo.request_id` pattern),
  **checked-reserve** the slot (`reserved_outgoing`, live re-check — the
  wave between the decider's boundary read and this step can drain the
  slot; a lost belt race unwinds the bill's reserves and **aborts the
  dispatch in place, wire-event-free** — every peer recomputes the identical
  failure), enqueue the pickup `PortWithdraw` keyed `dispatch + 1`, and
  stamp the flight's `material_lines`. The reservation is boundary-visible
  for exactly one boundary — which is why a *demand* slot can now carry
  transient `reserved_outgoing` (the `remove_unreserved_items` clamp in
  core is what keeps a player removal in that window off the committed
  kit).
- **Pickup bounce → `DispatchAborted`.** A slot re-typed inside the window
  bounces that line at the wave head (core releases its reservation, debits
  nothing — the #200 cross-item guard). The `post_core` withdraw-bounce log
  is **partitioned by construction ownership before the logistics
  `active_flights` lookup** (a live-flight `material_lines` scan; misses
  fall through unchanged, so the logistics unknown-withdraw assert now means
  unknown-to-*both*). The construction react — bounces sorted by
  correlation, grouped per flight — composes the **self-contained,
  replicated** `DispatchAborted`: absolute `return_tick` (the symmetric
  turn-around, clock-free at apply), deposit-backs for exactly the
  **debited** lines keyed `tick_later(return, now+1)`, gated on the owner
  identity. It applies locally **through the same path every mirror's
  ingest uses**, then rides `construction_events`. Effect: flight
  `Returning` (pool frees at landing), routing lines cleared, ledger
  released, **the ghost falls back to `Intent` + the queue untouched** (the
  gate now fails on the re-typed slot, so no dispatch loop; it
  re-dispatches once restocked/fixed). The client surfaces the advisory
  `ClientOutput::ConstructionDispatchAborted`.
- **Cancel sweep + binary aboard-gate** — the recall shape, shared by all
  three replicated positions (the `CancelGhost` apply, the dead-ghost
  orphan turn-around, the depot teardown). The gate is **binary** because
  all pickups share the single tick `dispatch + 1` and any bounce already
  flipped the flight `Returning` at that tick's `post_core`, so a
  still-`Outbound` recall finds the pickups **all-pending XOR all-debited**
  (one `has_pending_effect` peek decides):
  * **All-pending** (the recall beat the pickup — including the
    cancel-at-pickup-tick race, where the pre-tick apply slot beats the
    wave-head drain): sweep every line's queued withdraw and release its
    reservation **from the swept entry itself** (`(slot, qty)` ride the
    effect — no bill read).
  * **All-debited** (kit aboard): enqueue the full bill back at the exact
    slots the pickup debited, keyed `tick_later(return_tick, now+1)`.
    Owner-identity gate (the #202 discipline): station alive per the
    depot's place-time claim → deposit-backs (a since-re-typed home slot
    re-bounces them into the **one-hop observational `CargoDropped`**, via
    the logistics unknown-flight drop arm — a deposit-back's lines are
    cleared at compose, so its re-bounce is a deliberate miss); gone /
    reused → per-line `CargoDropped` staged for the react (**never donate
    the kit to an unrelated occupant**). The one unreadable-bill corner —
    the ghost's segment (the bill's home) dying with the kit aboard — is
    ruled out by the segment-lifecycle contract (**GH #204**):
    debug-asserted, deterministic skip in release.
- **`post_core` order is lockstep-load-bearing**: logistics reacts → the
  dispatch-material step → the construction abort react — mirroring the
  client's pre-run drone-ingest / post-run construction-ingest split, so a
  shared `(segment, tick)` effect bucket fills in the same `Vec` order on
  every peer (redirects before pickups before abort deposit-backs). The
  bridge broadcasts `outputs.aborts` **after** the dispatches for the same
  reason.

## The two-layer bridge + cancel-of-committed-`Add` (#189)

`SpatialSim`'s `Addon` hooks only get `&Universe`, so it cannot schedule
server mutations: it **emits** commit-requests on
`take_construction_outputs()`; `factory-server` drains them the same tick
(after `CompositionDriver::run`), schedules the born-config `Add` at
`delay = build_time` (clamped up to the apply floor — a larger per-world
`SetConstructionBuildTime` opens the cancel window), transitions the ghost
`Construction → Building { add_apply_tick, add_handle }` (broadcast as the
handle-link `GhostCommitting`), and tears the ghost down by **handle-match
when the `Add` applies** — success or per-op failure alike (the real `Add`
failures are non-transient; no re-queue/retry). A failed `Add` additionally
broadcasts the observational `GhostBuildFailed { AddFailed }`. A
`CancelGhost` on a `Building` ghost still cancels the scheduled `Add` iff
`cancel.apply_at_tick < add_apply_tick` (a replicated predicate — every
peer decides identically); at/after the boundary the build won
(`CancelLocked`).

## Configure / cancel lockout

| Ghost state | `ConfigureGhost` | `CancelGhost` |
|---|---|---|
| `Intent` | unrestricted (target + bill) | clean teardown |
| `Construction`, flight `Outbound` | allowed, **bill must be identical** (`BillMismatch` otherwise) | Option C recall + material sweep/deposit-back |
| `Construction`, flight `Returning` (arrived or aborted) | `ConfigLocked` | `CancelLocked` (aborted ghosts are already `Intent` again) |
| `Building`, `Add` pending | `ConfigLocked` (spec baked into the commit) | allowed iff `apply < add_apply_tick` (cancel-of-committed-`Add`) |

The flight back-reference (`ghost_ids[flight] == ghost`) is the slot-reuse
ABA defense on every `Outbound` check.

## Save / restart — the durable-ghost model

All construction state is canonical (per-segment rows + per-world buckets →
snapshot / resync / save / per-world checksums). Verified levels: **client
disconnect** (the placing client can quit; the build completes — server-owned
`Add`) and **late-join / resync** (mid-`Building` handle-index rebuild from
the hashed rows; mid-flight material routing rides the flight rows).
**Nothing is pending across a boundary**: power drains are synchronous with
their tick, the server ledger rebuilds as Σ `Outbound` stamps, and material
pickups / deposit-backs ride the **core** `effect_apply_queue` save. The one
deferred piece is the **server-process restart re-drive** of a `Building`
ghost's transient scheduled `Add` — GH #197.

## The determinism cut

**Anything feeding `arrival_tick` / `return_tick` / the born-config `Add` /
pool capacity / the kit is sim state (server-decided + broadcast, or a pure
function of replicated state at a fixed wave-relative position); anything
purely visual (drone position between ticks, path shape) is client state.**
Versions as of the workstream close: `SAVE_VERSION = 35`,
`SPATIAL_PROTOCOL_VERSION = 37`, `factory_protocol::PROTOCOL_VERSION = 41`
(untouched by #192 — the only core touches were the pub widening of
`validate_active_power_buffer_ref` and the `remove_unreserved_items`
comment family). GH #191 P2a later retargeted the depot's power foot onto
the segment power buffer (`SAVE 37→38` / `SPATIAL_PROTOCOL 38→39`: the
`ConstructionDepot` row + `GhostOp::PlaceConstructionDepot`, which now
carries a `PowerSourceWireRef` validated co-segment with the depot's
anchor at apply); #191 P2b then deleted the world-tier
`ActivePowerBuffer` family outright (`validate_active_power_buffer_ref`
went with it — the depot link validates via
`Universe::validate_power_buffer_ref`).

## Maintenance clause

This doc is the enduring architecture for the construction subsystem
(#189 + #192 P1). Keep it current with:
`SpatialSim::{run_construction_decider, advance_construction_flights,
reconcile_construction_orphans, teardown_depot, recall_ghost_flight,
apply_dispatch_material_effects, run_dispatch_material_effects,
react_to_construction_pickup_bounces, apply_dispatch_aborted,
resolve_recalled_flight_materials, take_construction_outputs,
take_due_construction_power_drains}`, the `construction_material_gate` /
`resolve_bill_slots` / `reserve_and_enqueue_pickups` helpers, the
`GhostSpec` / `MaterialLine` / `ConstructionDepot` /
`ConstructionFlightArrays` shapes, the `ConstructionEvent` wire family
(esp. `GhostDispatched`'s carried fields + `DispatchAborted`),
`apply_wire_ghost_batch`'s gate order, `run_construction_bridge`, the
`factory-client` construction-ingest arms, and the `post_core` step order.
Cross-check [drone-cargo-resilience.md](drone-cargo-resilience.md) on any
bounce-machinery change (construction is its second consumer) and
[reconfiguration-lockout.md](reconfiguration-lockout.md) on the
scheduled-mutation cancel/lockout discipline.

## Cross-references

- `docs/claude/drone-cargo-resilience.md` — the #200 bounce-and-react
  machinery the material pickups ride (partitioned withdraw-bounce log,
  cross-item guards, `CargoDropped` timing).
- `docs/claude/closed-core-boundary.md` — the substrate↔consumer partition
  + the agent-agnostic `PortReserve`/`Withdraw`/`Deposit` seam.
- `docs/claude/out-of-band-consumers.md` — power-buffer consumption +
  apply-latency tiers.
- `docs/claude/overlay.md` — the handle-match teardown pattern the
  ghost-drop reuses.
- GH #189 / #192 (closed) — the design history; #205 / #206 / #207 / #208 —
  the filed forward work (relays, personal roboport, dimensional backing,
  the drone-in-motion render mirror).
