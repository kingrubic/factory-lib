# Power-buffer convergence (#191) — implementation plan

**This is an implementation/workstream plan (`docs/plans/`), not architecture
(`docs/claude/`).** It rots by design — file:line refs, phasing, the deletion
checklist. **On completion: distill the enduring architecture into the existing
docs** (`closed-core-boundary.md` litmus + state partition,
`out-of-band-consumers.md` combat seam retier, `architecture.md` power phase,
`construction-subsystem.md` depot foot) **and delete this plan.** See
`docs/plans/README.md`.

**Status (2026-07-02):** design **reviewed → GO** (4 Codex rounds, constrained
mandate per `docs/claude/design-review.md`; history in §9). **P1a + P1b +
P2a landed** (see the landing order in §7); P2b next — **fresh sessions
enter via the §12 handoff**. The
[#191 issue comment](https://github.com/richkcho/factory-lib/issues/191#issuecomment-4862890934)
is the review-artifact snapshot; **this file is the living plan** during
implementation. The #191 issue body carries the deletion checklist (the
no-cruft close condition) and the History of the direction inversion.

**P1a as-landed deviations** (implementation-layer, design semantics
unchanged):
- **Attach/detach are world-tier `PowerTopologyOp::{AttachPowerBuffer,
  DetachPowerBuffer}`**, not `SegmentOp`s as §1 sketched: the segment-batch
  apply (`commit_inner`) deliberately has `&mut Segment` only — node
  validation and the node index are world state, so attachment follows the
  `AttachToPowerNode`/`AttachActivePowerBuffer` precedent (this is exactly
  why stations hold raw network ids, i.e. the #209 mechanism). They carry
  the new external-only `SegmentPowerBufferWireRef` — a world batch cannot
  name a pending segment entity, so placement is segment-batch-then-world-
  batch (the composition contract's two-step fallback is the primary path).
- **The SoA gained a `nodes: Vec<PowerNodeId>` column** (authoritative
  attachment; `network_ids` stays the cached resolution) — mirrors the APB's
  `node` column; needed for detach/node-removal/remove-while-attached
  bookkeeping.
- **Three topology-rewrite sites, not two**: the disconnect-split
  (`disconnect_power_nodes`) is a separate reconcile from the node-removal
  split — caught by the §7 regression pair's cached-network assert (the
  charge-continuity assert alone false-passed).
- `RemovePowerBuffer` is a segment op; its world-side node-index sweep rides
  a new `CommitResult::removed_power_buffers` carrier processed by the
  Universe commit wrapper (the `power_consumers_offline` pattern).

**Decisions locked (user, 2026-07-02):**
- **Lower into segment-local** — generalize the segment mechanism; retire the
  world-tier `ActivePowerBufferArrays` by migrating its consumers down. (The
  pre-#192 issue body proposed the inverse; #192 inverted it.)
- **Reservations are consumer-side** (the #192 depot pattern) — zero core
  reservation state.
- **P1/P2 phasing inside one issue; P1 without P2 is not a valid resting
  state** (it leaves two generic mechanisms — the cruft outcome the deletion
  checklist exists to prevent).
- **Factory-model node-derived network membership** (fixes #209's class).
- **Co-segment constraint** on a station's power source (review-forced, §4).

---

## §1 The entity — `PowerBufferArrays` (per-segment)

- New segment-resident SoA adapted from `StationPowerBuffers`' hot columns:
  `charge`, `capacity`, `charge_rate`, `energy_remainder`, `is_charging_online`
  (PackedBitmap, segment convention), `network_ids` (cached membership, §2) +
  `impl_tombstoned_arrays!` (`u16` `PowerBufferId`, `PowerBufferGeneration`
  sidecar, free list). **Dropped columns**: `reserved_energy` (reservations
  leave core), `waiting_for_power` (dead — no setter exists at HEAD),
  `consumer_types` (no consumer identity in core).
- Cross-segment ref: `PowerBufferRef { segment, buffer }` (+ a claimed
  generation wherever stamped) — the `FluidNetworkRef` pattern.
- Rides segment save + `state_hash` like every segment SoA (core
  `SAVE_VERSION` bump; `StationPowerBuffers` leaves the same snapshot).
- **Fill**: in `prepare_and_run_segment`
  (`crates/factory-core/src/world/orchestrator.rs:2641`), the exact position
  of today's `fill_station_buffers` (wave head, after the substrate-effect
  apply, before `run()`) — same fractional-accumulator formula +
  pre-charge-fullness demand transitions, minus the dead wake arm. The
  per-segment order **effects → charge → run is unchanged**.
- **Lifecycle**: `SegmentOp::{AddPowerBuffer { capacity, charge_rate },
  RemovePowerBuffer { buffer, claimed_generation }}` — queued mutation-API ops
  on the structural floor, wire-ABA-validated like every `Add*`/`Remove*`
  family. Remove detaches from its node (§2); consumers' stale
  generation-stamped claims decay to no-ops.

## §2 Membership + topology (fixes #209)

Follow the **factory model**, not today's station model:

- A buffer attaches to a world `PowerNodeId`
  (`SegmentOp::{AttachPowerBuffer, DetachPowerBuffer}`; attach validates the
  node against the graph sidecar at apply and writes the resolved
  `PowerNetworkId` into the segment's cached `network_ids` column).
- The world keeps `node_segment_power_buffers: HashMap<PowerNodeId,
  Vec<PowerBufferRef>>` (the `node_active_buffers` precedent,
  `crates/factory-core/src/world/power_api.rs:2437`), maintained at
  attach/detach/node-removal.
- The two topology-rewrite sites gain a buffer loop beside the factory one:
  `sync_network_merge` (`power_api.rs:1699`) remaps `old → new` across segment
  buffer columns (the `FactoryArrays::remap_power_network` shape);
  `reconcile_node_removal_split` (`power_api.rs:890`) walks `nodes_in_new` →
  the node index → rewrites each buffer's cached column to its component's
  network and transfers charging demand (the split's existing active-buffer
  accounting precedent, `power_api.rs:960`). This closes #209's class:
  membership is answerable at splits because it is node-derived.
- Unattached buffer ⇒ `network_ids = NONE` ⇒ never charges — well-defined,
  the same posture as today's `None`-network station.

## §3 The two drain ingresses (the item-side symmetry)

| ingress | vocabulary | lane / position | consumer |
|---|---|---|---|
| mutation API | `SegmentOp::DrainPowerBuffer { buffer, claimed_generation, amount }` | segment `Immediate` lane (`IMMEDIATE_APPLY_LATENCY = 1`) — passes the out-of-band §3.1 checklist: best-effort clamp at apply, generation-gated, infallible-at-apply, no cancel/reservation/reconfig-drain need (the `StoragePull` precedent) | out-of-band (combat battery, P2) |
| effect seam | `CoreEffect::PowerBufferDrain { buffer, buffer_generation, owner, owner_generation, amount }` — replaces `PortEnergyWithdraw`; `PortEnergyReserve` is **deleted with no successor** | per-segment `effect_apply_queue`, wave-head apply — the exact position `PortEnergyWithdraw` holds today | in-band drone addon (logistics trips, P1) |

Both are generation-gated best-effort (#119-class defense: a removed/reused
buffer deterministically no-ops on every peer). The effect additionally
carries the owner-station gate (§4). Neither is reconfig-gated (no slot-retype
interaction); the classification gets a row in `reconfiguration-lockout.md`'s
placement map at land.

## §4 Drone logistics rework (P1)

- **Link**: the spatial-side per-station config (the #104 slice) gains
  `power_source: Option<(PowerBufferRef, PowerBufferGeneration)>`, set by a new
  spatial wire op (`SetStationPowerSource` — the #108 `SetStationDroneCount`
  precedent). `None` ⇒ no trip energy ⇒ the dispatch gate fails — parity with
  today's never-charging `None`-network station.
- **Co-segment constraint**: the linked buffer must live in the station's own
  segment — validated (and rejected otherwise) at `SetStationPowerSource`
  apply. Three things depend on it: the drain stays bucketed to
  `flight.src.segment` exactly as today, so (a) the owner-ABA gate and the
  buffer gate check under **one** segment lock at the wave-head apply, (b)
  `CancelFlightRef`'s existing src/dst sweep coverage
  (`crates/factory-drone/src/messages.rs:491`, `sim.rs:4333`) reaches every
  queued drain (it carries no third segment), and (c) the flight stamp's
  segment is derivable from the immutable `owner_stations` column. A remote
  power foot is a future-consumer design (#205-class), not this workstream.
- **Composition contract**: the embedder composes station + buffer + node
  attach + link (the depot precedent, generalized). Same-batch placement
  resolves refs through the established pending-ref contract
  (`wire-aba-validation.md`); if the cross-tier pending-ref remap (core
  `PowerBufferRef` inside a spatial op) proves unsupported at implementation,
  the fallback is two-step placement (link after the core batch commits) — a
  composition-flow detail, not an architecture fork.
- **Scheduler gate (unchanged shape)**: the supplier cache keeps its energy
  field + anticipation clock (`crates/factory-drone/src/cache.rs:69`), with a
  **semantic swap** from "available (physical − core reserve)" to "physical
  charge projection". Cache = last broadcast − Σ commit debits; broadcasts
  carry real charge, so the cache under-estimates while charging — the safe
  direction, exactly as today. **Clock semantics change with the swap**: the
  commit debit raises `energy_modified_tick` to the drain's **apply tick**,
  not the enqueue tick as today — broadcasts between commit and apply carry
  still-undrained physical charge and must not resurrect the debited energy.
  (Today's enqueue-tick stamp is correct only because the core reserve makes
  post-enqueue broadcasts already-net; that prop disappears with
  `reserved_energy`.)
- **Commit (server-only)**: gate `charge(real) − ledger(buffer) ≥ trip energy`
  under the segment lock at the commit position → increment the **server-only
  per-buffer ledger**, stamp the flight row (new parallel columns on
  `FlightArrays`: `(PowerBufferId, PowerBufferGeneration, reserved_energy)`,
  NONE-sentinel for unpowered trips; the segment half of the ref is derivable
  from the immutable `owner_stations` column under the co-segment constraint —
  the #192 flight-stamp pattern widened to the full drain target), and enqueue
  the drain effect keyed at the dispatch-apply tick (both peers enqueue via
  `enqueue_flight_events` ⊕ `collect_flight_events` — no new lockstep path).
  A gate failure aborts the commit exactly where a failed
  `apply_port_energy_reserve` aborts today
  (`crates/factory-core/src/drone/segment_state.rs:433` — the `#[must_use]`
  contract holds; the cache pre-check keeps it debug-assert-rare). **The
  rejected-flight rollback contract holds**: the commit flow reserves energy
  before the outgoing-cargo reserve and unwinds on
  `Insufficient`/`ItemTypeMismatch`/`InvalidSlot` (today's explicit energy
  rollback in `enqueue_outputs`) — on exactly that path the ledger entry and
  flight stamp are dropped and **no drain is enqueued**. **The commit-time
  core mutation disappears entirely** — today's in-place both-peer
  `PortEnergyReserve` alignment problem goes away; commit's only lockstep
  artifact is the queued drain.
- **Stamp source — one authoritative read, at commit**: the scheduler/cache
  path (`CapacityUpdate` → `StationMeta` → `SupplierCandidate`) carries energy
  as a **value only**; buffer identity never enters the cache. The committed
  drain target is bound by a **single read of the live `power_source` link at
  the main-thread commit position** — the same segment-lock hold as the energy
  gate, so `(link, charge, ledger)` are mutually consistent — and every
  downstream reader consumes that stamp. A link that is `None` or
  generation-dead at commit aborts through the existing rejected-flight path.
  A link mutated between the pipelined scheduler decision and the commit
  affects only future commits — the pipelined job never binds identity.
- **Carried, not derived (the #192 discipline)**: the flight wire envelope
  (`FlightInfo`) gains the committed drain payload
  `(PowerBufferId, PowerBufferGeneration)` (the amount rides the existing
  `energy_cost` carriage; the segment is `flight.src.segment` under the
  co-segment constraint — today's exact routing); **both** enqueue paths, the
  restore rebuild, and the ledger consume the carried stamp and never consult
  the live `power_source` link. Today's collection derives the consumer from
  the station — sound only because the station→consumer link is
  add-time-immutable; the new link is **mutable** (`SetStationPowerSource`),
  so any post-commit re-derivation would skew. Precisely: **derivation happens
  exactly once, at commit, on the authority that owns the decision;
  re-derivation at ingest/restore is what is eliminated.**
- **Owner-ABA gate preserved**: `CoreEffect::PowerBufferDrain` carries the
  owner station stamp `(station, station_generation)` alongside the buffer
  generation, and the wave-head apply no-ops unless **both** match — the #119
  removed-owner discipline kept exactly: removed-owner cancels are
  future-stamped (`removal + drone_pipeline_delay`,
  `crates/factory-drone/src/network.rs:379`), so an owner removed after
  enqueue can have its dispatch-tick drain fire before the cancel sweep
  arrives; today the `station_generation` gate on `PortEnergyWithdraw`
  (`crates/factory-core/src/world/segment.rs:2300`) no-ops that drain, and a
  buffer-only gate would have spent charge for a killed flight. (The combat
  **op** ingress carries no owner stamp — best-effort by design; only the
  flight-tied effect needs the owner gate.)
- **Apply**: the drain fires at the wave head of the dispatch-apply tick on
  both peers, clamped + double-generation-gated (buffer + owner). The server
  retires the ledger entry once its drain has **actually applied**: the
  `pre_core` sweep drops entries with `apply_at < current_tick` (**strictly
  past** — a due drain applies at the wave head of its own tick, after that
  tick's `pre_core`; retiring at `apply_at ≤ now` would expose one tick of
  still-undrained charge to same-tick commit gates). The ≤1-tick overlap in
  the other direction (drain applied at the wave head, entry swept next
  `pre_core`) double-counts conservatively — a marginal commit may abort,
  never over-commit. (#192's composed-due mirror; server-only bookkeeping,
  never lockstep state.)
- **Cancel-before-apply** (recall inside the pipeline window): the recall
  path's queue-presence check keeps its exact semantics — still-queued →
  un-queue the drain (the existing #120-symmetric cancel lane) + drop the
  ledger entry; already-fired → energy spent, no compensation (today's
  behavior). No release exists because nothing was reserved in core; the cache
  self-heals at the next broadcast (the anticipation clock already owns
  stale-clobber protection).
- **Restore**: the queued drains themselves persist natively — the
  `effect_apply_queue` is hashed, saved core state on every peer (no
  re-enqueue). The server-only ledger rebuilds as Σ stamped
  `(buffer, reserved_energy)` over flights whose dispatch-apply is still
  future, keyed by `(owner_stations[i].segment, stamped buffer id)` — the
  #192 rebuild-from-`Outbound`-stamps mirror, **never consulting the live
  `power_source` link** (which may have changed since commit). **Nothing new
  is pending across a save**: a drain either applied with its tick or sits in
  the hashed queue with its flight stamp.

## §5 Capacity/observable plumbing

- `PortObservable` drops `available_energy` — it is already documented as the
  *pure-core substrate-only* projection whose spatial fields are composed
  consumer-side (`crates/factory-core/src/drone/segment_state.rs:443`); buffer
  charge joins `coordinates`/`network_id`/drone-counts as an
  **addon-composed** `CapacityUpdate` field, read via a new
  `Segment::power_buffer_charge(id) -> Option<CompactEnergy>` during the same
  post_core visit that builds capacity updates (joined through the station's
  `power_source` link).
- `CapacityUpdate` keeps carrying energy (semantic swap to physical charge):
  the supplier cache is replicated spatial state (#164 partition + carrier),
  so mirrors keep maintaining it identically. `SPATIAL_PROTOCOL` bump.

## §6 P2 — lower the world consumers, retire the world tier

- **Combat battery**: placement composes `AddPowerBuffer` (+ attach) instead
  of the `PowerTopologyOp` family; the per-tick drain becomes
  `SegmentOp::DrainPowerBuffer` — combat's two writes (ammo `StoragePull` +
  battery drain) now ride **one** segment `Immediate` lane. Reads: the
  snapshot exposes segment buffer charge; the client render surface moves from
  `active_power_buffer_cache` to a segment entity-cache row.
- **Depot foot**: `ConstructionDepot`'s generation-stamped power link
  retargets to `(PowerBufferRef, generation)` in its anchor segment; the
  both-peer `pending_power_drains` embedder call sites keep their exact
  wave-relative positions, calling a segment-scoped
  `drain_power_buffer_checked`. Ledger + gate mechanics unchanged.
- **Retire**: `ActivePowerBufferArrays`, `fill_active_power_buffers` (the
  PHASE 1a block at `orchestrator.rs:2429` deletes), the world
  `drain_active_power_buffer*` surface, `node_active_buffers`, the
  `PowerTopologyOp::*ActivePowerBuffer*` wire family + validate/apply arms,
  `active_power_buffer_cache`.
- **World `Immediate` lane disposition**: `DrainActivePowerBuffer` was that
  lane's only op. At P2 either a remaining consumer exists or the
  `world_batch_floor` machinery is pruned / documented dormant — decided at
  P2 on the issue checklist, never silently left.

## §7 Versions, oracles, tests

- Bumps: core `SAVE` (segment SoA swap + `StationConfig` shape), `PROTOCOL`
  (SegmentOp additions; `StationSpec` shape; the P2 world-family removal),
  `SPATIAL_PROTOCOL` (EffectKind swap, the `FlightInfo` drain-payload
  carriage, `CapacityUpdate` semantic, `SetStationPowerSource`), spatial
  `SAVE` (station link, the flight stamp columns
  `(PowerBufferId, PowerBufferGeneration, reserved_energy)`, depot link).
- Parity: state re-record expected (hashed columns added/deleted);
  **wake_traj must hold byte-identical through P1's logistics rework** — the
  fill keeps its position and the drain keeps its tick, so any wake diff is a
  regression signal, not a declared shift. `--all-features` run on every
  landing commit (the parity binary is not in the sanity gate).
- Tests: the #209 regression pair (merge starvation + slot-reuse aliasing →
  green on node-derived membership); lockstep divergence tests for the drain
  effect (mirror parity across dispatch / cancel / restore); an ABA pair for
  the `DrainPowerBuffer` op + effect (two-commit add/remove split, the #119
  lesson); depot flows re-run at P2; the `out_of_band_consumer.rs` mock
  retargets at P2.

### Landing order (every commit passes the full gate)

1. **P1a ✅ LANDED `a36bb76`** — core `PowerBufferArrays` + lifecycle/drain
   segment ops + world-tier attach/detach + the node index + **three**
   topology-rewrite loops (+ the #209 regression pair). Additive; no
   consumer yet. `SAVE 35→36` / `PROTOCOL 41→42`; parity state re-recorded,
   wake_traj byte-identical ×25. As-landed deviations in the header above.
2. **P1b ✅ LANDED** — drone logistics cutover (link +
   co-segment validation + commit stamp + carried payload + ledger + drain
   effect + cache clock swap) and the core deletion sweep
   (`StationPowerBuffers`, `PortEnergyReserve`/`PortEnergyWithdraw`,
   `StationConfig` energy fields + `StationSpec.power_network_id`,
   `PortObservable.available_energy`, `PowerConsumerId`-family types).
   `SAVE 36→37` / `PROTOCOL 42→43` / `SPATIAL_PROTOCOL 37→38`.
   As-landed deviations from the §10 sketch: the ledger is
   entry-keyed `(segment, buffer) → correlation → (apply_at, amount)`
   (rebuild = re-insert all `Outbound` stamps; the always-first
   `pre_core` strictly-past sweep retires stale ones — no tick param at
   restore); the commit-gate failure is a QUIET reject, not a
   debug-assert (the `Immediate`-lane `DrainPowerBuffer` op + a second
   network sharing the buffer make mid-window decreases legal);
   unpowered trips (`energy_cost == 0` — e.g. co-located local under
   the default cost config) enqueue **no** drain and carry the NONE
   stamp; `SetStationPowerSource` wire-carries a full
   `PowerSourceWireRef { segment, buffer, generation }` (co-segment
   REJECTED at apply, wire shape ready for a #205 relaxation).
3. **P2a ✅ LANDED `8cbfd9b`** — combat battery + depot foot lowered onto
   the segment primitive (op retarget, entity-cache row, depot link +
   drain call sites at the same wave-relative positions). `SAVE 37→38` /
   `SPATIAL_PROTOCOL 38→39`; `PROTOCOL` stays 43 (#211 claims 44).
   Parity: the 6 ghost-scenario state goldens re-recorded, wake_traj
   byte-identical ×25. As-landed deviations from the §11 sketch:
   - The `GhostOp::PlaceConstructionDepot` reshape is ONE
     `power_source: PowerSourceWireRef` field (the type generalized to
     both link consumers), not two parallel fields; the wire keeps the
     pre-P2a semantic that a wire place carries a live buffer —
     unpowered depots (`PowerBufferId::NONE` +
     `PowerBufferGeneration::ZERO` on the depot row) stay
     trusted-seam-only.
   - The decider's budget read became **generation-gated** (the old
     world read was id-only): a removed/reused slot reads 0 and the
     depot degrades to unpowered instead of budgeting against an
     unrelated occupant.
   - The mock's Scheduled-floor leg re-anchored on the surviving
     `PowerTopologyOp::AddPowerNode` so P2b never edits the mock again;
     the world-`Immediate` lane already has no end-to-end exerciser
     (its `world_batch_floor` unit tests remain,
     `factory-server/src/lib.rs:6628`) — the lane disposition stays the
     P2b checklist item.
   - The render row joined `ObservationSet` (`power_buffers:
     Vec<PowerBufferRef>` + facade observe/unobserve/set/clear arms) —
     the storage-cache family shape, sync-every-tick (no dirty bitmap).
   - New core reads: `WorldRef::power_buffer_charge(PowerBufferRef)`
     (membership-validated) and `Segment::network_satisfaction`
     (the cache's fill-rate input).
4. **P2b — NEXT** (see the §12 handoff) — world-tier retirement + the
   world-`Immediate`-lane disposition + docs distill + this plan pruned
   (issue closes on the checklist).

## §8 Out of scope / deliberately deferred (do not pull forward)

**In scope to KEEP (do not misread the deletion checklist):** the power-node
graph, networks, and the world-tier **entity↔node attachment family** —
including the new `PowerTopologyOp::{AttachPowerBuffer, DetachPowerBuffer}`.
That surface is *topology*, not a buffer mechanism: networks span segments,
and every powered entity (factories via `AttachToPowerNode`, generators,
consumers, buffers) attaches through it. What P2 deletes is the world-tier
buffer **entity** (`ActivePowerBufferArrays` + its fill/drain surface + the
`PowerTopologyOp::*ActivePowerBuffer*` family). After P2 the world tier's
only involvement with power buffers is graph membership — no entity, no
charge, no fill, no drain.

- #205 / #206 / #207 designs (relays / personal roboport / dimensional
  backing) — this design only guarantees the buffer primitive stays
  consumer-agnostic. Includes any remote / cross-segment power foot (the
  co-segment constraint's relaxation).
- #204 segment-lifecycle contract; buffer behavior on segment removal is
  inherited (dies with its segment; stale claims generation-decay), not
  redesigned here.
- Any world-tier / mobile buffer resurrection (vehicles) —
  wait-for-the-consumer.
- The in-band addon-framework promotion (#188).
- Renaming core's `drone/` module (the item seam keeps its residence; naming
  is cosmetic follow-up).
- Client rendering of station energy (never existed; the P2 entity-cache row
  serves combat's battery only).
- Resurrecting the `waiting_for_power` wake arm (dead code being deleted, not
  fixed).
- Atomic / preview mutation semantics (the #181 decline stands).

## §9 Review history

Constrained design review (`docs/claude/design-review.md`, Codex gpt-5.5
high): **4 rounds → GO** (2026-07-02).

- **r1 NO-GO(1)**: mirror ingest derived the drain target from the mutable
  `power_source` link (FlightInfo carried no buffer ref) → fixed: **carried
  payload** on the flight envelope. +3 SHOULDs folded: the commit debit's
  anticipation clock raises to the **apply** tick (physical-charge broadcasts
  must not resurrect the debit); the rejected-flight path drops ledger entry +
  stamp and enqueues no drain; the ledger sweep retires **strictly past**
  entries only.
- **r2 NO-GO(3)**: the drain lost today's #119 owner-ABA gate (removed-owner
  cancels are future-stamped and can lose the race to the dispatch-tick
  drain) → fixed: **double-generation-gated drain** (buffer + owner stamps); a
  drain bucketed in a third segment escapes `CancelFlightRef`'s src/dst
  sweep → fixed: **co-segment constraint** on `power_source`; the server
  ledger was unrebuildable at restore (amount-only stamp) → fixed: the flight
  row stamps the full `(PowerBufferId, PowerBufferGeneration,
  reserved_energy)`.
- **r3 NO-GO(1)**: the committed stamp had no specified source (the
  scheduler/cache path is value-only, and re-reading the live link looked like
  the eliminated derivation) → fixed: **§4 stamp-source clarification** — one
  authoritative read at the main-thread commit position; what is eliminated is
  *re*-derivation at ingest/restore, not the commit's own read.
- **r4 GO** — r3 closed; no new fatal flaws.

## §10 P1b handoff (fresh-session entry point) — ✅ CONSUMED

**P1b landed; this section is retained as the what-was-built record**
(the as-landed deviations live in the §7 landing-order entry). A fresh
P2 session enters via §6 + the landing order. Anchors below are as of
`a36bb76` (pre-P1b) and have shifted.

**State**: P1a landed (`a36bb76`); the new entity + ops exist end-to-end
with tests (`crates/factory-core/tests/power/power_buffer.rs`) but nothing
consumes them in production yet. The parallel **#211** workstream may have
uncommitted files in the tree — **stage explicitly, never `git add -A`** —
and #211 also claims the next `PROTOCOL_VERSION`; check the live constant
before bumping (P1a took 42; whoever lands next takes the next free slot).

**P1b goal**: cut drone logistics trip energy over to per-station segment
buffers; delete the core energy machinery. **wake_traj must stay
byte-identical** (the drain keeps `PortEnergyWithdraw`'s exact tick and
queue; the fill keeps its position) — any wake diff is a regression, not a
declared shift. state_traj re-records (archives reshape).

**Ordered work list** (anchors from the P1a session):

1. **Link**: the spatial-side per-station config gains
   `power_source: Option<(PowerBufferRef, PowerBufferGeneration)>` + a
   `SetStationPowerSource` wire op on the `SpatialSegmentOp` family
   (`factory-drone/src/mutation.rs`; the #108 `SetStationDroneCount`
   precedent). **Co-segment constraint validated at apply** (reject
   `buffer.segment != station.segment`). `None` ⇒ the dispatch energy gate
   fails (parity with today's never-charging `None`-network station).
2. **Scheduler gate**: the supplier cache's energy field swaps semantic to
   *physical charge projection*; the commit debit raises
   `energy_modified_tick` to the drain's **apply tick**, not the enqueue
   tick (`factory-drone/src/cache.rs:69` clock doc, `:674` decrement,
   `:608` ingest guard). Verified: the clock guards stale-clobber only (no
   recharge projection), so the cache under-estimates while charging — the
   safe direction survives the swap.
3. **Commit** (server-only, `enqueue_outputs`, `factory-drone/src/sim.rs`
   ~`:5966`): **one authoritative read of the live `power_source` link at
   the segment-lock commit position** → gate
   `charge(real) − ledger(buffer) ≥ trip energy` (charge via
   `Segment::power_buffer_arrays().charge(id)`) → increment the server-only
   per-buffer ledger → stamp new `FlightArrays` parallel columns
   `(PowerBufferId, PowerBufferGeneration, reserved_energy)`
   (`factory-drone/src/flight.rs` ~`:212`; NONE-sentinel for unpowered
   trips). **Rejected-flight rollback**: drop ledger entry + stamp, enqueue
   no drain, on exactly the arms that roll back energy today (`sim.rs`
   ~`:6029`/`:6110`). The abort contract mirrors today's `#[must_use]`
   `apply_port_energy_reserve` (`factory-core/src/drone/segment_state.rs:433`).
4. **Carried payload**: `FlightInfo` gains
   `(PowerBufferId, PowerBufferGeneration)` (`factory-drone/src/messages.rs`
   ~`:104`; the amount rides the existing `energy_cost`); **both**
   `enqueue_flight_events` ⊕ `collect_flight_events` (`sim.rs` ~`:6340`;
   today's per-flight EnergyWithdraw enqueue at ~`:6374` hard-routes to
   `flight.src.segment` — keep the routing, swap the payload) consume the
   carried stamp. Never read the live link at ingest or restore.
5. **The drain effect**: replace `CoreEffect::PortEnergyWithdraw`
   (`factory-core/src/drone/effect.rs:194`) with `PowerBufferDrain
   { buffer, buffer_generation, owner, owner_generation, amount }`; the
   wave-head apply arm (`factory-core/src/world/segment.rs` ~`:2300`) keeps
   the owner `station_aba_ok` gate and adds the buffer gate
   (`PowerBufferArrays::drain_checked`). Delete `PortEnergyReserve` — no
   successor. Cancel lane keeps queue-presence semantics (`sim.rs` ~`:4383`
   recall: still-queued → un-queue + drop ledger entry; fired → spent, no
   compensation). Ledger sweep retires strictly-past entries
   (`apply_at < now`) in `pre_core`.
6. **Core deletion sweep**: `StationPowerBuffers`
   (`factory-core/src/power/buffers.rs`, whole file) +
   `PowerConsumerId`/`PowerConsumerType`/`PowerConsumerGeneration`/
   `PowerConsumerRef` + `validate_power_consumer_ref`; the station fill +
   wake block in `prepare_and_run_segment`
   (`factory-core/src/world/orchestrator.rs` ~`:2661` — keep the P1a
   `power_buffer_arrays` fill beside it); `add_station`'s auto-registration
   + `StationConfig.{energy_buffer_capacity, energy_charge_rate}` (wire
   `StationSpec` reshapes ⇒ `PROTOCOL` bump — check the #211 collision);
   `PortObservable.available_energy`
   (`factory-core/src/drone/segment_state.rs` ~`:443`–`:527`) — the addon
   composes buffer charge at `CapacityUpdate`-build via the station's
   `power_source` link instead; the reserve/consume/release trio; the
   Segment eq/diff/sanity arms; keep only the `power_buffer_arrays` halves
   of the demand-recompute + segment-removal sweeps (`orchestrator.rs`
   ~`:2342` region, `power_api.rs` ~`:578` region — P1a added them beside
   the station ones).
7. **`CapacityUpdate`**: keeps carrying energy, semantic swap to physical
   charge (`factory-drone/src/network.rs` ~`:621`); the supplier cache is
   replicated spatial state (#164), so mirrors keep maintaining it
   identically.
8. **Versions + oracles**: core `SAVE 36→37` (segment archive loses
   `StationPowerBuffers`; `FlightArrays` gains the stamp columns — spatial
   sections gate under the single core `SAVE_VERSION`); `PROTOCOL 42→`
   next-free (`StationSpec` shape); `SPATIAL_PROTOCOL 37→38` (`FlightInfo`
   payload, `CapacityUpdate` semantic, `SetStationPowerSource`, the
   EffectKind swap). Gate: full pre-commit suite + `PARITY_RECORD=1 cargo
   nextest run --all-features -E 'binary(parity)'`, then assert
   `git diff <goldens> | grep -c '^[-+]wake'` = 0.
9. **Tests**: mirror-lockstep divergence across dispatch / cancel / restore
   (`factory-server/tests/client_server_integration.rs` precedents);
   restore ledger rebuild = Σ stamps over future-dispatch flights, never
   the live link; wake-correctness on the demander paths (the #200
   PUSH-stall lesson: `schedule_wake`, min-wins, on shared sweep paths);
   #120-symmetric cancel routing.

**Verified in the P1a session (don't re-derive)**: client and server share
the `Universe::commit_segment_batch*` post-processing (the wire pipeline's
`commit_segment_batch_scheduled` hook routes both peers through it), so the
power side-effect block — including the P1a node-index sweep — is
peer-symmetric. `StationPowerBuffers.waiting_for_power` has no setter (the
fill's wake arm is dead; deleting it sheds no behavior).

**Then P2a / P2b** per §6 and the landing order — combat battery + depot
foot lowering, world-tier retirement, the world-`Immediate`-lane
disposition, docs distill (§8's KEEP note bounds the deletion), plan prune.

## §11 P2a handoff (fresh-session entry point) — ✅ CONSUMED

Consumed by the P2a session (landed `8cbfd9b`; as-landed deviations in
the §7 landing-order entry). Kept for the record.

Start here. Read §6 (the reviewed P2 design), §8 (the KEEP note — the
world-tier **attachment family is topology and stays**; only the
`ActivePowerBufferArrays` ENTITY dies), and the §7 landing-order P1b
entry (as-landed deviations). Anchors are as of `df15322`.

**State**: P1a `a36bb76` + P1b `df15322` landed (SAVE 37 / PROTOCOL 43 /
SPATIAL 38; wake_traj held byte-identical ×25 through both). Two generic
buffer mechanisms now coexist — the segment `PowerBufferArrays` (in
production for logistics trips) and the world `ActivePowerBufferArrays`
(combat battery + depot foot) — which is exactly the cruft resting state
the deletion checklist forbids; P2 removes the world **entity**. The
parallel **#211** may hold uncommitted files — **stage explicitly,
never `git add -A`** — and #211 claims the next `PROTOCOL_VERSION`
(44); P2b's world-family removal must check the live constant first.
P2a itself needs no `PROTOCOL` bump (spatial-tier only).

**P2a goal**: retarget both world-buffer consumers onto the segment
primitive so P2b is a pure deletion. Wake_traj must hold again (no
logistics timing change; the depot drains keep their exact
wave-relative positions); state re-records (`ConstructionDepot` row +
`GhostOp` reshape ⇒ spatial-section `SAVE 37→38` +
`SPATIAL_PROTOCOL 38→39`).

**Ordered work list** (anchors from the P1b session):

1. **Depot foot retarget** (the lib-resident consumer):
   `ConstructionDepot.{power_buffer: ActivePowerBufferId,
   power_buffer_generation: u16}`
   (`factory-drone/src/construction/mod.rs:788-790`) →
   `(PowerBufferId, PowerBufferGeneration)` **in the depot's anchor
   segment** (the station link's co-segment posture);
   `GhostOp::PlaceConstructionDepot.power_buffer{,_generation}`
   (`factory-drone/src/mutation.rs:634-637`) reshapes likewise, apply
   validation swaps `validate_active_power_buffer_ref` →
   `Universe::validate_power_buffer_ref` (pub since P1b) + co-segment
   vs the op's `segment` field (apply arms `mutation.rs:1433/1459/1507`).
2. **Drain carrier + call sites keep positions**:
   `ConstructionPowerDrain` (`construction/mod.rs:840`) carries the
   segment ref (keep `world` — the ledger stays per-world keyed, one
   depot per world; `release_construction_power` unchanged,
   `sim.rs:2019`); the decider's budget read
   `active_power_buffer_charge(depot.power_buffer)` (`sim.rs:1683`) →
   segment lock + generation-gated `power_buffer_arrays().charge()`;
   the drain composition at arrival (`sim.rs:1832` region) swaps
   payload; the three embedder apply sites swap
   `world.drain_active_power_buffer_checked(..)` → segment lock +
   `power_buffer_arrays_mut().drain_checked(..)` at the SAME
   wave-relative positions: server bridge
   (`factory-server/src/lib.rs:5218-5231`), client construction-event
   ingest (`factory-client/src/lib.rs:2497-2510`), and the
   `SpatialSim::tick` convenience embedder (`sim.rs:~8100`).
   `rebuild_construction_power_ledger` mechanics unchanged.
3. **Combat battery seam retarget** (combat itself is embedder-side —
   the in-repo surface is the mock + docs): the
   `factory-server/tests/out_of_band_consumer.rs` mock's placement
   composes `SegmentMutationBatch::add_power_buffer` + world-tier
   attach instead of `add_active_power_buffer`, and its per-tick drain
   becomes `SegmentOp::DrainPowerBuffer` (already `Immediate` since
   P1a) — combat's two writes (ammo `StoragePull` + battery drain) then
   ride ONE segment `Immediate` request; assert that composition.
4. **Read surface + client render row**: there is NO facade read for
   segment buffer charge yet — add `WorldRef::power_buffer_charge`
   (sibling of `active_power_buffer_charge`, `view.rs:436`) for the
   out-of-band read path, and a per-segment power-buffer **entity-cache
   row** in `factory-client` (charge/capacity; the
   `station_cache.rs`-family sync pattern, core-only — no spatial
   half) surfaced via `render_view.rs`. The old
   `active_power_buffer_cache.rs` stays until P2b deletes it with the
   family.
5. **Tests**: depot flows re-fixture (`tests/depot.rs`,
   `tests/depot_materials.rs` — embedder composes buffer+attach+place);
   the mock test asserts the one-lane combat composition; ghost
   archives are hashed, so parity state re-records — wake must hold.

**Then P2b** (§6 retire list, all anchors live): delete
`ActivePowerBufferArrays` (`power_api.rs:383`) + the PHASE 1a fill
(`orchestrator.rs:2408/2448-2454`) + the world drain surface
(`power_api.rs:2661-2723`, `view.rs:1003-1026`) + `node_active_buffers`
+ `PowerTopologyOp::{Add,Remove,Attach,Detach}ActivePowerBuffer` +
`ActivePowerBufferIdRef` (`power_wire_ops.rs:81/227+`) + validate/apply
arms + `active_power_buffer_cache.rs` (+ its `services.rs`/`world.rs`/
`lib.rs`/`concurrent.rs`/`render_view.rs` plumbing) + the
`ActivePowerBufferId`/`Generation` types; decide the world-`Immediate`
lane on the issue (`world_batch_floor`,
`factory-server/src/lib.rs:1395/2111` — `DrainActivePowerBuffer` is its
only op: prune or document dormant, **never silently left**); `PROTOCOL`
bump (next free slot — check #211); docs distill per the plan header +
prune this file; #191 closes on the issue's deletion checklist.

**Verified in the P1b session (don't re-derive)**: the P1b test
fixtures of record are `tests/common/mod.rs`'s
`add_linked_power_buffer` (seeded) / `back_station_with_charging_buffer`
(charging — golden-safe) / `buffer_charge`, plus
`PowerBufferArrays::add_charge` for direct seeding; the zero-quantity
**probe flight** pattern (`tests/power/commit_gate.rs`) is the clean
commit-gate observable. Parity procedure: `PARITY_RECORD=1 cargo
nextest run --all-features -E 'binary(parity)'`, then assert
`git diff <goldens> | grep -c '^[-+]wake'` = 0.

## §12 P2b handoff (fresh-session entry point)

Start here. Read §6 (the reviewed P2 design), §8 (the KEEP note — the
world-tier **attachment family is topology and stays**: the power-node
graph, `PowerTopologyOp::{AttachPowerBuffer, DetachPowerBuffer}`, and the
`node_segment_power_buffers` index are NOT on the retire list; only the
`ActivePowerBufferArrays` ENTITY family dies), and the §7 landing-order
P2a entry (as-landed deviations). Anchors are as of `8cbfd9b`.

**State**: P1a `a36bb76` + P1b `df15322` + P2a `8cbfd9b` landed (SAVE 38 /
PROTOCOL 43 / SPATIAL_PROTOCOL 39; wake_traj held byte-identical through
all three). The world `ActivePowerBufferArrays` now has **zero consumers**
— P2b is the pure deletion the checklist demands, plus the docs distill
and this plan's pruning. The parallel **#211** may hold uncommitted files —
**stage explicitly, never `git add -A`** — and #211 claims
`PROTOCOL_VERSION 44`; P2b's world-family removal bumps `PROTOCOL` to the
**next free slot — check the live constant first** (43 today ⇒ 44 unless
#211 landed). Spatial-section `SAVE` bumps too if the resync
`WorldSnapshotBundle` shape changes with the wire family (check what the
family's removal reshapes: `PowerTopologyOp` rides the world snapshot's
pending mutations).

**P2b goal**: delete the world-tier buffer entity + its wire family + its
render cache; decide the world-`Immediate` lane on the issue; distill the
docs; prune this plan; close #191 on the issue's deletion checklist.

**Retire list (all anchors live at `8cbfd9b`)**:

1. **Core entity + fill + drain surface**: `ActivePowerBufferArrays`
   (`power_api.rs:383`, `pub(crate)`) + the PHASE 1a fill
   (`orchestrator.rs:2453-2454` span + `World::fill_active_power_buffers`)
   + `drain_active_power_buffer{,_best_effort,_checked}`
   (`power_api.rs:2659-2723` region) + `node_active_buffers`
   (`power_api.rs:811/996`) + `active_power_buffer_{info,charge}` +
   `add/remove/attach/detach_active_power_buffer` (World + WorldMut
   `view.rs:429-438/957-1026` region) +
   `Universe::validate_active_power_buffer_ref` (`orchestrator.rs:1437`).
2. **Wire family**: `PowerTopologyOp::{Add,Remove,Attach,Detach}
   ActivePowerBuffer` + `ActivePowerBufferIdRef`
   (`power_wire_ops.rs:81/227+`) + their validate/apply/latency arms
   (grep `ActivePowerBuffer` in `power_wire_ops.rs`,
   `factory-server/src/lib.rs`, `factory-client/src/world_mutations.rs`).
3. **Client render family**: `active_power_buffer_cache.rs` + the
   `EntityId for ActivePowerBufferId` impl (`entity_cache.rs:54`) + the
   services partition (`active_power_buffer_caches`,
   `services.rs:87-88/572-600` region + sync fns) + the world.rs surface
   (`observed_active_power_buffers` `world.rs:897`,
   `set_observed_active_power_buffers` `world.rs:1330`, `has_apb_cache`
   `world.rs:1421`, the `ObservationSet.active_power_buffers` field +
   `with_active_power_buffers` + the set/extend/clear arms) + the
   `render_view.rs:97-101` accessor + `lib.rs`
   observe/unobserve/sync plumbing (`lib.rs:1407-1416/3250`) + the
   `concurrent.rs:672` doc example.
4. **Types**: `ActivePowerBufferId` (`factory-types:928`) +
   `ActivePowerBufferGeneration` (`factory-types:759-760`) — grep for
   stragglers after the family goes (error enums, `PoweredEntityId`
   variants, snapshot rows).
5. **World-`Immediate` lane disposition** (decided ON THE ISSUE, never
   silently left): `world_batch_floor`
   (`factory-server/src/lib.rs:1395/2111` + unit tests `:6628`) —
   `DrainActivePowerBuffer` was its only `Immediate` op. Either prune the
   lane machinery with the op, or document it dormant with a rationale.
   (`PowerTopologyOp::latency_class` loses its `Immediate` arm either
   way.)
6. **Version bumps**: `PROTOCOL` next-free (see above; the
   `PowerTopologyOp` family is core wire). Core `SAVE` if the world
   archive reshapes (the `ActivePowerBufferArrays` row is in the world
   save — it does). Parity: state re-records again; **wake must hold**.
7. **Docs distill** (per the plan header): `out-of-band-consumers.md`
   §§1–3 re-target to the segment battery (the §4 mock paragraph already
   describes P2a; the maintenance-clause reader list swaps
   `active_power_buffer_charge` → `power_buffer_charge` etc.),
   `closed-core-boundary.md` litmus/state-partition mentions,
   `architecture.md` power phase, `construction-subsystem.md` (already
   P2a-current; drop the "until P2b" hedges), `CLAUDE.md` header + the
   docs-list line for this plan. Then **delete this plan file** and close
   #191 on the issue's deletion checklist.

**Verified in the P2a session (don't re-derive)**: the depot/mock/test
fixtures of record are `tests/depot.rs::add_charging_buffer` (paired
`AddPowerBuffer` batch + world attach, returns `(id, generation)`),
`tests/depot_materials.rs::add_charging_buffer` (same, returns the
`PowerSourceWireRef`), and the mock's `build_turret_world`; the parity
procedure is `PARITY_RECORD=1 cargo nextest run --all-features -E
'binary(parity)'` then `git diff <goldens> | grep -c '^[-+]wake'` = 0.
`cargo check --workspace --tests` is the fast whole-tree probe between
deletion sweeps.
