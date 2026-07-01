# Construction-request (ghost) subsystem

The canonical multiplayer build loop — place-and-drag default factory ghosts →
configure one → copy-paste that config onto the rest → **construction drones
build them out over time** — modelled as **server-authoritative** state that
layers on top of the closed core (GH #189, the "Model C" of that issue). The
core never holds a ghost; an entity becomes real only at the born-configured
`SegmentOp::Add*` the drone commits on arrival.

> **Status: landed (#189 complete, G0–G5; #192 P1a landed on top).** This doc
> is the enduring architecture for the construction-request subsystem as of
> #189. **#192 P1a supersedes parts of the as-built below**: the per-world
> abstract pool is now a placed **depot** (`ConstructionDepot`: coords + pool
> + a private `ActivePowerBuffer` power foot), travel is distance-based per
> dispatch (`TripCost`, min 2-tick leg — `CONSTRUCTION_BUILD_TICKS` is gone),
> dispatch is power-gated (server ledger + a both-peer synchronous arrival
> drain), and cancel-while-Outbound is the **Option C turn-around** (the pool
> frees at landing). Until the #192 workstream completes (P1b materials) and
> this doc is re-distilled, the authoritative #192 design is
> `docs/plans/construction-depots-192.md`; the *forward-direction sketch*
> below predates that plan and survives only for the parts P1b has not yet
> landed (materials). The one deliberately-deferred #189 follow-up is the
> *server-process-restart re-drive* (re-scheduling a `Building` ghost's
> born-config `Add` after a SimHost reload — see
> [Save / restart](#save--restart-the-durable-ghost-model)).

## As-built (G0–G5)

Owned by `SpatialSim` in `factory-drone`, layered on the closed core; clients
are **pure mirrors** (they never run dispatch — every authoritative decision is
server-side and broadcast, applied at the broadcast tick).

- **Ghost** — a `GhostId` (segment-embedding, RequestId-style) addressing a
  per-segment `GhostArrays` SoA row on `SegmentSpatialState`. The lifecycle is
  `state: GhostState{ Intent | Construction{flight: FlightId} | Building{add_apply_tick, add_handle} }`
  (G5 adds `Building`: the drone has arrived and the born-config `Add` is
  scheduled). Plus `coords` (build destination), `target_segment`, born-config
  `spec: ConstructionSpec`, per-slot ABA `generation`. Rides the existing
  `segment_spatial` snapshot / resync / per-world-checksum plumbing. The
  `Building.add_handle` is the handle-match teardown linkage carried **on the
  hashed row** (server-allocated + broadcast, so byte-identical on every peer),
  so a resyncing / late-joining client rebuilds its teardown index from the
  installed rows (the side map is learned only from live `GhostCommitting` and
  cleared on resync — see [Save / restart](#save--restart-the-durable-ghost-model)).
- **`ConstructionSubsystem`** (cross-segment, per-world): the build queue
  (Intent ghosts in ascending `GhostId` order), the drone pool, the in-flight
  construction flights, and the per-world **build time** (G5) — all bucketed by
  owning world for the per-world checksum + resync bundle.
- **`ConstructionDronePool {total, in_flight}`** — an **abstract counter**, not
  a fleet of positioned drones. `total` is seeded by the spatial-tier
  `GhostOp::SetConstructionCapacity` config op (capacity is spatial-tier, never
  core `StationSpec` — keeps `factory_protocol::PROTOCOL_VERSION` untouched).
- **Build time** (G5) — a per-world `construction_build_times` (set by the
  spatial-tier `GhostOp::SetConstructionBuildTime{ticks}` config op, default 0 ≡
  absent, hash-invariant): the ticks the born-config `Add` is delayed *after* the
  drone arrives, before the entity materializes. The bridge passes it as the
  `schedule_server_mutation` delay (clamped up to the apply floor), so the `Add`
  applies at `add_apply_tick = arrival + 1 + max(build_time, floor)`. A larger
  build time opens the cancel-of-committed-`Add` window; `build_time ≤ floor`
  closes it (the cancel can't outrun the apply — "build time < network latency ⇒
  no cancel").
- **`ConstructionFlightArrays`** — a per-world SoA of **pure tick-stamps**:
  `{ghost_ids, dispatch_ticks, arrival_ticks, return_ticks, states:
  Outbound|Returning}`. A flight is a *schedule*, not a trajectory — no drone
  position, no path, no supplier, no materials (the "abstract build" v1
  decision: drone arrives → entity appears). `CONSTRUCTION_BUILD_TICKS` is the
  fixed one-way travel time; the *dynamic* build time falls out of capacity +
  the queue. The `ghost_ids` column is the slot-reuse ABA back-reference.
- **Dispatch** (server-only, in the decider, `pre_core`): per world ascending,
  while a drone is free and the queue is non-empty → push an Outbound flight,
  `in_flight++`, drop the queue entry, flip `Intent → Construction{flight}`,
  emit the replicated `ConstructionEvent::GhostDispatched`.
- **Advance** (both peers, ungated, `pre_core` *before* dispatch):
  `Outbound→Returning` at `arrival_tick` (only the server emits the born-config
  commit-request, reading the ghost's *current* spec); complete + `in_flight--`
  at `return_tick`. Only commit *emission* is server-gated; the flight/pool/
  ghost-state mutations are identical on every peer.
- **The two-layer bridge** (`factory-server`): `SpatialSim` sits below
  `factory-server` and its `Addon` hooks only get `&Universe`, so it cannot
  `schedule_server_mutation`. It *emits* commit-requests on a
  `take_construction_outputs()` channel; the server drains them the same tick
  (after `CompositionDriver::run`, before the per-world checksum), schedules the
  born-config `Add` (at `delay = build_time`), transitions the ghost
  `Construction → Building{add_apply_tick, add_handle}` (broadcast on
  `GhostCommitting`, mirrored client-side — the same replicated-transition slot as
  `GhostDispatched`), tracks `add_handle → ghost`, and the ghost is dropped by
  **handle-match** when the `Add` applies (same tick the real entity appears → no
  flicker). On a per-op-failed `Add` (validated: only non-transient modes — an
  invalid slot-limit config id or a stale embedded ref) the handle-match teardown
  still drops the ghost (no entity built) and the bridge broadcasts an
  **observational** `ConstructionEvent::GhostBuildFailed{AddFailed}`
  (`ClientOutput::GhostBuildFailed`) — no re-queue/retry (a re-fire of the
  identical broken `Add` has no consumer).
- **Lockout** (G3/G4a/G4b): config/cancel are apply-time checks over replicated
  flight + `GhostState` in the shared `apply_wire_ghost_batch`. Allowed while the
  ghost is `Intent` OR while its construction drone is still `Outbound`
  (`SpatialSim::ghost_flight_is_outbound`, with the `ghost_ids[flight] == ghost`
  back-ref as the slot-reuse ABA defense); locked once the flight arrives (flips
  `Returning` — the born-config `Add` is committed). A **cancel**-while-Outbound
  **recalls** the drone (free the pool, drop the flight + ghost) — wire-event-free
  (computed from the replicated `CancelGhost` apply on both peers) + isolated to
  one seam (`recall_ghost_flight`) so the deferred turn-around-on-cancel stays a
  one-seam swap; a **configure**-while-Outbound rewrites the spec the arrival
  commit reads (flight/pool untouched). The cancel/arrival tick boundary is clean
  iff `apply_at_tick <= arrival_tick + 1` (applied in `pre_core` step-1 at
  `current == arrival` the flight is still `Outbound`, so the cancel beats +
  suppresses the step-2 commit).
- **Cancel-of-committed-`Add`** (G5b, best-effort): once the drone arrives (the
  ghost is `Building{add_apply_tick}`), a `CancelGhost` may still cancel the
  scheduled `Add` **iff `cancel_op.apply_at_tick < add_apply_tick`** (the `Add`
  not yet applied) — a replicated predicate (both operands are replicated/hashed,
  so every peer decides identically). At/after the boundary the build won the race
  → `CancelLocked` (the `Add`, a Segment mutation, drains before the ghost-slot
  cancel in the same pre-tick call). When allowed, the `CancelGhost` apply drops
  the ghost row (replicated, both peers) and the server bridge `cancel_scheduled`s
  the born-config `Add` (a tick-aligned `BroadcastCancelled` clients ingest to drop
  the scheduled `Add` — it never applies on any peer). The predicate guarantees the
  `Add` is still scheduled when the bridge runs, so the cancel cannot be `TooLate`.
  `Configure`-while-`Building` is always locked (the spec was baked into the commit
  at arrival). The "hard `Add`-disposition" matrix items that *collapsed* under
  validation — re-queue / bounded retry / occupied-tile (the core `Add` never fails
  on occupancy — upper-layer; the real failures are non-transient) and drone-loss
  (the pool is an abstract counter, no positioned drone) — are non-goals, replaced
  by the unconditional drop + the `GhostBuildFailed` event.

The determinism cut that disciplines all of it: **anything feeding
`arrival_tick` / `return_tick` / the born-config `Add` / pool capacity is sim
state (server-decided + broadcast, or a pure function of replicated state);
anything purely visual (a drone's position between ticks, the path shape) is
client state.**

## Save / restart (the durable-ghost model)

The full construction state — ghost rows (incl. `Building`), build queue, pool,
build time, and in-flight flights — is canonical `segment_spatial` /
`ConstructionSubsystem` state, so it folds into the per-world checksum and rides
the snapshot / resync / save plumbing. Two distinct safety levels (both verified
by the G5 test matrix, `factory-server/tests/client_server_integration.rs`):

- **Client disconnect (the #189 hard requirement) — MET.** The placing client can
  quit while the server keeps running; the ghost + the server-origin born-config
  `Add` are server-owned (a client's disconnect cancels only *its own* scheduled
  ops), so the build completes and a late-joiner sees the entity (`..._placer_disconnects_build_completes_v1`).
- **Late-join / resync rehydration — MET.** A client joining mid-`Building`
  rehydrates the full state and rebuilds its handle-match teardown index from the
  installed `Building` rows (the `add_handle` is on the hashed row; the side map
  is learned only from live `GhostCommitting` and cleared on resync). Without the
  rebuild the late-joiner keeps the ghost after the server drops it → checksum
  divergence (`..._late_join_mid_building_tears_down_two_clients`).
- **Server-process restart re-drive — durable-ghost model documented; the rebuild
  is the deferred follow-up.** `factory-server` has no save surface (save is
  SimHost-only); the `SpatialSnapshot` round-trips the mid-`Building` state
  byte-identically (`..._save_round_trip_mid_building_v3`), but the transient
  scheduled `Add` (in the `ServerSubsystem` sidecar) is not saved. On a reload the
  durable `Building` ghost is the **source of truth**; re-driving its build means
  the server re-schedules a *fresh* born-config `Add` (a new handle) for a
  `Building` ghost whose entity is absent. That re-emit is the one deliberately
  deferred #189 item (the build-time parameter widens the window it covers) —
  tracked in [#197](https://github.com/richkcho/factory-lib/issues/197).

## Forward direction (sketch — not built, not locked)

> **Tracked in [#192](https://github.com/richkcho/factory-lib/issues/192)** (the
> construction-depots umbrella: powered depot building, per-dispatch origin +
> distance travel, in-crate routing, materials, multi-depot / mobile-player
> sources) **and [#191](https://github.com/richkcho/factory-lib/issues/191)**
> (the `ActivePowerBuffer` + opt-in-reservations power-buffer convergence the
> depot's power foot depends on). Both `parked` — consumer-gated.

Goal: a **simpler embedder API** — factory-drone owns drone selection, routing,
and travel time in-crate; the embedder just places buildings + ghosts and ticks.
The schedule-as-broadcast model already supports this with no wire/determinism
change (the server decides the ticks however it likes; clients mirror).

- **Per-dispatch origin.** The flight gains `origin: GlobalPosition` (the
  launching depot's coords) alongside the dest (ghost coords); both ride
  `GhostDispatched`. One datum serves both jobs: the lib computes the
  deterministic duration from (origin, dest) via the `factory-spatial`
  fixed-point metric, and the client interpolates the drone render from the
  *same* pair + the ticks (the deferred `FlightInfo`-style render mirror).
- **In-crate routing / selection.** A server-side deterministic decision: pick
  the nearest depot with a free drone (tie-break by depot id), route
  origin→dest, derive the duration, stamp the flight. Clients never recompute —
  determinism stays "decide + broadcast," just with the policy in-crate instead
  of an embedder hook. (Exotic travel — pathfinding, speed tiers — can later be
  a server-side knob without touching the wire, since the ticks are broadcast.)
- **A construction-drone depot building.** A placed, powered building that holds
  + launches drones. The pool moves **per-world → per-depot** (bucketed into the
  depot's world for the checksum; the snapshot/resync/hash plumbing re-buckets,
  as the per-world bucketing already does). Depot place/remove is a new spatial
  building op; removing one mid-flight orphans *its* in-flight flights + frees
  its energy foot — the same orphan-cleanup pattern G4a-ii built, re-keyed from
  segment to depot.
- **The depot's power foot — interfaces with the core power system.** This is
  the one place construction reaches *down into the closed core*, so the core
  must see a power *primitive*, never a "construction depot" (the closed-core
  proof — no `factory-core → factory-drone` edge — must survive). Core has two
  similar-but-distinct power-buffer mechanisms today: `StationPowerBuffers`
  (segment-local, station-bound, in-band, **with #118 reservations**) and
  `ActivePowerBuffer` (a world-level *placeable* power-topology entity with a
  full add/remove/attach/detach lifecycle, **no reservations** — the out-of-band
  combat foot). They share the *concept* (charge ∝ satisfaction → drain) but not
  much code (separate `fill_*` paths, different keying/tier).
  - **Target (the unify-at-depot-time move):** make **`ActivePowerBuffer` the
    one consumer-owned power-buffer primitive, with reservations as an opt-in
    protocol.** It already has the placeable lifecycle a depot building needs
    (the load-bearing reuse — `StationPowerBuffers` lacks it); the only gap is
    the #118 reserve/consume/release (a contained addition — 3 columns + an
    apply-time gate, which `drain_active_power_buffer_checked` already
    foreshadows). The depot attaches an `ActivePowerBuffer` and **reserves at
    dispatch / consumes at arrival / releases at recall** (a construction flight
    *is* a drone trip); combat keeps using the same buffer best-effort
    (`reserved = 0`). `StationPowerBuffers` can migrate later if the dedup proves
    worth it, or stay as the in-band logistics path. This **reduces
    factory-drone's future hooks on core** — the depot reuses one generic entity
    instead of a third bespoke foot, and core never names "depot."
  - **Do NOT unify speculatively now.** The forcing consumer (the depot) doesn't
    exist yet, and the only current `ActivePowerBuffer` user (combat) is
    best-effort and doesn't want reservations — adding them now builds the
    abstraction ahead of its consumer (the "wait for the concrete consumer"
    discipline). The non-negotiable is just: *don't build a third bespoke power
    mechanism for the depot* — `ActivePowerBuffer` + reservations is the target.
  - **Determinism note (sharp):** power-gated dispatch is a new dynamic-build-
    time input (capacity *and* charge gate it), and the charge read + drain must
    be **replicated state + a deterministic op**, not an ad-hoc `pre_core` peek
    at live network state (dispatch runs off-worker, before the core wave — an
    ad-hoc draw there would race the power balance, which is exactly why the
    #118 reservation exists). A buffer the grid fills in the power phase and the
    dispatch reads/drains sidesteps that.

## Materials / "dimensional storage" — a separate axis

Independent of travel + power. When materials stop being abstract, a
construction drone becomes *just another consumer* pulling from a supplier via
the **agent-agnostic core seam** (`PortReserve` / `Withdraw` / `Deposit`) — the
same one logistics drones and combat use; the core never knows "construction
drone." Exotic storage (e.g. "dimensional storage") then lives in one of two
places without special construction support: an **in-core storage variant** the
pull seam resolves uniformly, or an **upper-layer source** the embedder
satisfies. The hatch stays open as long as the drone's material-source is a
**resolved supplier reference** (validated at apply, like the ghost refs) rather
than a baked-in storage *type*.

## The unifying principle

Library owns **mechanism + deterministic state** (the schedule, the pool, the
born-config `Add`, the replicated endpoints, the agent-agnostic pull seam, the
generic power-consumer foot). Embedder owns **policy** (when it's a hook —
exotic travel) and **presentation** (drone motion, path, animation) and **exotic
content** (storage types behind the seam). Same split as the rest of
`factory-core` / `factory-drone`, so it composes rather than forks.

## Cross-references

- `docs/claude/closed-core-boundary.md` — the substrate↔consumer partition + the
  agent-agnostic `PortReserve`/`Withdraw`/`Deposit`/`EnergyWithdraw` seam.
- `docs/claude/out-of-band-consumers.md` — the `ActivePowerBuffer` foot + the
  `{Immediate, Scheduled}` apply-latency tiers (the combat precedent).
- `docs/claude/spatial-boundary.md` / `docs/claude/drone-subsystem.md` — the
  logistics flight schedule + the `active_flights`/`FlightInfo` render-mirror
  pattern this subsystem mirrors.
- `docs/claude/overlay.md` — the render-side overlay + the handle-match teardown
  pattern this subsystem reuses for the ghost-drop (GH #189 lands here from
  overlay's #176-Phase-2 cancellation).
- `docs/claude/reconfiguration-lockout.md` — the scheduled-mutation
  cancel/lockout discipline the ghost config/cancel lockout mirrors.
- GH #189 (closed) — the design history (G0–G5): the two-layer bridge, the
  cancel-of-committed-`Add` window, the G4b "Option C" (turn-around-on-cancel)
  forward-compat guardrails on the recall seam, and the deferred restart re-drive.
