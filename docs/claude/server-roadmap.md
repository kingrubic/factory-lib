# Server Module Roadmap

High-level architecture and roadmap for the authoritative simulation server in `factory-server`. **Design doc** — the WHY and HIGH-LEVEL WHAT. Implementation plans (PR sequencing, code sketches, file:line citations of mutation sites) live in `.tmp/server-impl/` as ephemeral working notes that get rewritten against the codebase fresh when each phase begins.

**Date drafted:** 2026-05-01.
**Owners (decision-of-record):** Richard Cho.
**Adversarial review:** codex (high reasoning), two passes; revisions integrated 2026-05-02.

## 1. Purpose & scope

### In scope
- The dedicated authoritative server's responsibilities for first real multi-client deployment.
- The wire-protocol and `factory-server` API gaps required to support **per-client world subscription** ("server knows everything; clients clone individual worlds").
- The relationship between subscription, the existing wire-ABA validation, and the existing snapshot-based resync.

### Out of scope (covered elsewhere or deferred)
- Replication-model fundamentals — see [`multiplayer.md`](multiplayer.md) and [`networking.md`](networking.md).
- Client-side per-world local simulation scoping — explicitly deferred (§6.6); requires real drone-network-projection design that this roadmap does not attempt.
- Combat subsystem, persistent save/load, inter-process scaling, admin/moderation tooling.
- An explicit historical mutation log (deliberately rejected — see §7).

### Companion docs
- [`multiplayer.md`](multiplayer.md) — replication model, apply-at-tick latency budget, tick-rate decisions.
- [`networking.md`](networking.md) — protocol message inventory, mutation flow.
- [`wire-aba-validation.md`](wire-aba-validation.md) — apply-time wire validation pipeline.
- [`id-generation.md`](id-generation.md) — sidecar pattern that wire-ABA depends on.
- [`client-facades.md`](client-facades.md) — `WorldRef` / `ClientWorldMut` / `ObservationMut` hierarchy.
- [`drone-subsystem.md`](drone-subsystem.md) — server-authoritative drone-network architecture, wire envelope, snapshot policy. Design-of-record for Phase 1.5.

### Implementation working notes
Per-phase impl plans live in `.tmp/server-impl/` (ephemeral; rewritten against the codebase when work begins):
- [`phase-0-tiered-types.md`](../../.tmp/server-impl/phase-0-tiered-types.md) — Phase 0 rename refactor detail.
- [`phase-1-impl-notes.md`](../../.tmp/server-impl/phase-1-impl-notes.md) — Phase 1 algorithms, audit table, code sketches.
- [`phase-1-closeout.md`](../../.tmp/server-impl/phase-1-closeout.md) — Phase 1 close-out steps (non-drone review findings).
- [`phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md) — Phase 1.5 implementation working notes.
- [`migration-order.md`](../../.tmp/server-impl/migration-order.md) — PR sequencing with file:line refs and ordering constraints.

## 2. Replication-model recap

The factory simulation does **deterministic state replication with input ordering by an authoritative server** ([`multiplayer.md`](multiplayer.md)). The server ticks at its own clock and never waits on clients; lagging clients catch up by consuming buffered tick broadcasts; clients that fall further than `LIVENESS_TIMEOUT_TICKS` behind get disconnected. The transport's per-client send buffer is the *implicit* replay log under a transport contract the embedder is responsible for honoring (§7). Determinism is enforced by `Universe::state_hash()` and the `world_state_hash_determinism_*` tests. Cross-segment / cross-world drone traffic is server-authoritative — the server runs the drone scheduler, clients are pure mirrors, and per-tick segment-targeted drone outputs flow on the wire as `ServerTick.drone_outputs` (filtered to each client's owned segments). See [`drone-subsystem.md`](drone-subsystem.md) for the full subsystem design.

The word "lockstep" appears in older comments and is colloquial; the doc-of-record contradicting that phrasing is `multiplayer.md`. New work should not reintroduce lockstep semantics.

## 3. Current state inventory

### What works
- **`DedicatedServer` + `ServerSubsystem` + `ServerView`** — production-shape. Owns `Universe`, runs ticks, manages a client registry, schedules and applies mutations, broadcasts `ServerTick`, handles checksum-mismatch resync.
- **`Universe` owns multiple `World`s** via `DenseMap<WorldId, World>` with a `segment_to_world` reverse index. Worlds are power-closed; cross-world traffic is drones only.
- **Wire-ABA validation** via the four-phase pipeline in `apply_single_mutation`. See [`wire-aba-validation.md`](wire-aba-validation.md).
- **Per-client `assigned_worlds: Vec<WorldId>`** populated by `ServerInput::AssignClient`.
- **`UniverseSnapshot`** for full-state serialization and resync.
- **Per-tick liveness check** — one drift formula covers Healthy and AwaitingResync states uniformly.
- **Determinism end-to-end**: per-world `state_hash()` on `CHECKSUM_INTERVAL_TICKS` cadence, filtered per-client by `assigned_worlds`.
- **`ListenHost`** shares a single `Universe` between an in-process client and the server pipeline.

### What is partially done
- `assigned_worlds` is populated but **not used to filter `segment_mutations_applied` or `world_mutations_applied` on the broadcast path**. Subscription is currently expressed only as observability scoping.
- `ServerInput::AssignClient` is the only ingress that updates `assigned_worlds`; no client-side subscribe message.

### What is broken (not just missing)
- **Cross-batch refs can silently cross segments and worlds.** `SegmentMutationRequest` is single-segment, but `HandleIndexEntry::Applied` ([`crates/factory-server/src/lib.rs:332-336`](../../crates/factory-server/src/lib.rs#L332)) does not carry the source segment, so the resolver projects mappings onto the referencing batch without checking that source-segment == target-segment. Local IDs (`FactoryId`, `BeltId`, …) are u16 and segment-scoped, so generation-sidecar collisions across segments are not just possible — they are *expected* early in a session. The wire validator catches the mismatch only when the local-(id, gen) tuple happens not to collide. **Today, not a future hazard**; §6.3 is a Phase 1 correctness fix.
- ~~**Drone-network architecture has drifted from the design-of-record.**~~ *Resolved by Phase 1.5 (2026-05-08) and the follow-up correctness pass (2026-05-09)*: the client universe no longer runs the drone scheduler (`Universe::is_client_mirror` gates it off), and the legacy `ServerTick.incoming_drone_flights` projection has been replaced by the per-tick segment-targeted `DroneSegmentOutputs` envelope. Two close-out attempts (v2 per-client snapshot filter, v3 drop-cross-world-cargo-locally) failed because the architectural fix was bigger than a TODO close — the design-of-record is at [`drone-subsystem.md`](drone-subsystem.md); impl notes at [`phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md).

### What does not exist
- Subscribe-protocol messages.
- Per-world snapshot.
- Client-local `Universe` scoped to subscribed worlds.
- Wire ops for universe-level mutations (slot/transport/stack-size configs, research, world lifecycle).
- Bootstrap-grace state for snapshot-loading clients.
- **Explicit scope-tiered wire types.** Today's two-tier structure (segment / world) is implicit in field types but not in the wire-type names; "Mutation" is overloaded. Phase 0 (§6.0) reifies the tiering.

## 4. Goals & invariants

### Goals (in priority order)
1. **Server owns everything.** All worlds in the universe live on the server.
2. **Clients clone subscribed worlds.** Phase 1 ships full `UniverseSnapshot` to every client and uses subscription purely as a *broadcast filter*; per-world snapshot and per-world local sim land in later phases.
3. **Determinism preserved end-to-end.** Adding subscription must not change *which* mutations the server applies or *the order* in which it applies them — only *which clients hear about each one*.
4. **DRY.** Reuse the existing wire-ABA validation pipeline, snapshot machinery, handle-index GC, and liveness check.
5. **No new replay log.** Transport buffer is the implicit log; snapshot resync handles long lag.

### Invariants this work must preserve
- **Apply-time validation is the single ABA gate.** New op variants must use the existing `External { id, generation }` ref pattern.
- **`Universe::state_hash()` per-world is the determinism oracle.** Subscription filtering must not affect what gets hashed.
- **Liveness is one formula.** New client states (e.g., a future "Bootstrapping" sub-state) flow through `check_client_drift_impl` without forking the drift check.
- **Cross-batch refs are same-segment.** Stated as a *design rule*, not just "what we observe". After Phase 0 the source scope is structurally encoded; Phase 1 adds the runtime check.
- **Scope is type-encoded.** After Phase 0, every wire request, lifecycle message, and `AppliedMappings` variant carries explicit scope (segment / world / [future] universe). The compiler tells you at every callsite which tier you're operating on.

## 5. Phased roadmap

The phases are ordered so each is independently mergeable and individually leaves the system in a coherent state. Per-phase impl plans live in `.tmp/server-impl/`.

### Phase 0 — Reify the implicit scope tiering
Lifts the existing two-tier (segment/world) structure out of comments and into the type system. Mechanical refactor with no semantic change; lands ahead of Phase 1 because it makes §6.3 and §6.7 *structurally* simpler rather than requiring optional fields and bolt-on flags.

Exit criteria: every wire request, lifecycle message, and apply-time bookkeeping field carries explicit scope. §6.3's `Option<SegmentId>` workaround replaced by a real `AppliedMappings::Segment.segment_id` field. §6.7's "bolt-on vs sibling family" wire-shape question pre-answered: universe-scope additions in Phase 2+ become a third sibling tier (`UniverseMutationRequest`).

### Phase 1 — Subscription correctness for first multi-client deploy
Closes the gaps that block running multiple distinct-world clients against one dedicated server. Builds on Phase 0's typed scopes.

Exit criteria: a client subscribes to a world, receives only that world's lifecycle events (schedule / cancel / applied), and a research-driven config change reaches every client at the same agreed tick. Cross-segment refs from a buggy or malicious client surface as `SegmentMutationErrorKind::CrossSegmentRef` instead of corrupting state. Partial-world subscriptions are gated by an interim guard (rejected at subscribe time) until Phase 1.5 lands.

### Phase 1.5 — Drone server-authority
Brings the drone-network implementation into line with the documented "client cannot derive cross-segment drone payload locally" intent (§2). Client universe stops running the drone scheduler; server emits per-tick segment-targeted drone outputs filtered by owned segments; client applies them to its segment queues. Replaces the legacy `incoming_drone_flights` projection with a `DroneSegmentOutputs` envelope (`PROTOCOL_VERSION` bump). Mutation-driven cleanup (e.g. station removal) emits `DemandExpired` entries through the same channel so the demander's reservation releases on both sides. Bundle-level replay rejection via `ServerTick.tick`.

Exit criteria: client's `Universe::run` does not advance drone networks; per-world / partial-world subscriptions work end-to-end; Phase 1's interim subscribe-rejection guard removed. Design-of-record at [`drone-subsystem.md`](drone-subsystem.md); impl notes at [`.tmp/server-impl/phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md).

### Phase 2 — Per-world snapshot bandwidth
Reduces per-client bandwidth at subscribe time without changing simulation scope.

Exit criteria: subscribe to one world out of N transfers ~1/N of the data instead of all of it (modulo universe-level metadata, which stays small).

### Phase 3 — Per-world local simulation scope (DEFERRED, design needed)
Moves from "subscription = broadcast filter" to "subscription = local simulation scope". **Not in this roadmap.** §6.6 is a placeholder; the actual design lives in a follow-up doc once the drone-network projection model is real.

### Phase 4 — UX hardening
Bootstrap-grace state (only if observed need), spectator demotion, subscribe-time auth/policy gates.

## 6. Per-gap design notes

### 6.0 (Phase 0) Tiered mutation wire types

The wire types are tiered (segment via `SegmentMutationRequest`, world via `WorldMutationRequest`); the handle index family-tags via `AppliedMappings::{Segment, World, Universe}`. Phase 0 surfaced this in the type system.

**Why now:** removed the need for an `Option<SegmentId>` workaround in §6.3, pre-answers the wire-shape question in §6.7, and makes the universe tier (§6.4) symmetric to add later.

**Naming convention:** `<Scope>MutationRequest` / `<Scope>MutationScheduled` / `Applied<Scope>Mutation` / `<Scope>MutationRejected` for lifecycle types; `<Scope>Op` for the inner op enums (drop the redundant "Mutation" since the request type names it). Scopes are `Segment` (`segment_id` field), `World` (`world_id` field), `Universe` (no scope field; broadcast to all). `WorldOp` today contains only the `PowerTopology(PowerTopologyOp)` variant but is named for the tier so future world-scoped ops fit symmetrically.

**Naming overlap resolved:** the per-world client facade was renamed `WorldMutationClient` → `WorldMutator` to free up the `WorldMutation*` namespace for the wire tier.

**Companion docs to update in the same PR:** `multiplayer.md`, `networking.md`, `wire-aba-validation.md`, `id-generation.md`, `client-facades.md` all use "mutation" generically.

Impl detail: [`.tmp/server-impl/phase-0-tiered-types.md`](../../.tmp/server-impl/phase-0-tiered-types.md).

### 6.1 Subscribe protocol

**New wire surface:** `SubscribeWorld` / `UnsubscribeWorld` from client; `WorldSubscribed` / `SubscribeRejected` / `WorldUnsubscribed` from server.

**Subscription set:** `assigned_worlds` per client. Subscribe appends, unsubscribe removes. Subscribe-time validation: world exists; (Phase 4) optional auth gate.

**`AssignClient` retention:** keep as a server-driven path during Phase 1 (existing tests, `ListenHost` boot); deprecate once subscribe is exercised on both `DedicatedServer` and `ListenHost`.

**Welcome-time semantics:** today `ServerWelcome` carries `assigned_worlds` populated by a prior `AssignClient`. After the welcome-semantics flip (post-Phase 1), welcome carries empty sets and the client drives subscription explicitly. The `UniverseSnapshot` still ships at welcome (separate `SendUniverseSnapshot` output) and pre-populates the client's local universe with all worlds, so subscriptions are pure broadcast-filter state until per-world snapshot lands in Phase 2.

**Open question:** auto-subscribe at welcome to a default world for backward-compat with single-world clients? Cleanest: no. Decide once a real Bevy/Godot client lands.

### 6.2 Broadcast filtering by subscription

**The fan-out points to filter — the whole broadcast lifecycle, not just the applied broadcast.** Clients drive their local sim from `BroadcastSegmentMutationScheduled`, not from `segment_mutations_applied`. Filtering only the applied-side leaves unsubscribed clients receiving and locally-applying other worlds' ops.

| Broadcast | Client effect | Filter? |
|---|---|---|
| `BroadcastSegmentMutationScheduled` | client queues for local apply at `apply_at_tick` | yes |
| `BroadcastCancelled` | client drops the queued schedule | yes (must mirror Scheduled) |
| `SendTick.segment_mutations_applied` | client cross-checks `id_mappings` for early drift detection; emits `ClientOutput::SegmentMutationApplied` for embedder UI | yes (must mirror Scheduled) |
| `BroadcastWorldMutationScheduled` / `SendTick.world_mutations_applied` | analogs (cancel rides the unified `BroadcastCancelled` row above) | yes |

**Why `segment_mutations_applied` is not redundant.** Even though the client populates its own `handle_mappings` mirror at local-apply time, that mirror reflects the *local* apply — which can drift from the server's authoritative apply. `segment_mutations_applied` is the **early drift signal** (immediate `RequestResync` on mismatch instead of waiting up to 32 ticks for the next checksum) and the trigger for the user-facing `SegmentMutationApplied` event.

**Consistency invariant.** If a client doesn't receive `BroadcastSegmentMutationScheduled` for handle H, it must not receive `Cancelled` or `segment_mutations_applied` for handle H either. The simplest enforcement is the **same predicate at every fan-out point**: `world_for_segment(seg) ∈ assigned_worlds` for the segment family, `world_id ∈ assigned_worlds` for the world family.

**Determinism.** Filtering does not change which entries the server applies — those are computed once over all worlds. Filtering only affects each client's view.

Impl detail (filter algorithm sketch, ListenHost prerequisite, schedule/cancel-time fan-out): [`.tmp/server-impl/phase-1-impl-notes.md`](../../.tmp/server-impl/phase-1-impl-notes.md).

### 6.3 Same-segment cross-batch ref containment

**Design rule:** Cross-batch refs (`PendingInScheduled { handle, op_index }`) are **same-segment**. There is no use case for cross-segment cross-batch refs: a `SegmentMutationRequest` is single-segment, the SegmentIdMappings produced by a batch are local to that one segment, and cross-segment coordination uses pre-allocated `ConnectionBuffer` ports. Same-world is automatic since segments are world-scoped.

**Original gap:** `HandleIndexEntry::Applied` did not carry the source segment, so the resolver couldn't enforce same-segment. Local-(id, gen) collisions across segments were likely (u16 IDs, low generations early in a session); cross-segment refs slipped through and validated against the wrong entity in the referencing batch's segment.

**Fix (landed in Phase 0):** `AppliedMappings::Segment { segment_id, .. }` carries scope structurally, and the resolver enforces same-segment at apply time. Cross-segment refs surface as `SegmentMutationErrorKind::CrossSegmentRef`; cross-tier refs surface as `SegmentMutationErrorKind::CrossScopeRef`.

**World/universe family enforcement.** `WorldOp` today carries only `PendingInBatch`, not `PendingInScheduled` — so cross-batch refs across world-scope batches don't exist. Same-world enforcement on the world tier is **future work, conditional on `PendingInScheduled` ever landing for that family** (likewise `UniverseOp`). The cross-scope reject defends preemptively: a segment batch whose `PendingInScheduled` resolves to a `World { .. }` mappings entry surfaces `CrossScopeRef`, regardless of whether intentional cross-tier refs ever land.

**Adjacent concern: `SegmentId` ABA.** If a `SegmentId` is reusable inside the handle-index GC window, the same-segment check passes structurally but actually points at a different segment. Tracked separately under `segment-id-aba-audit` (§9).

Impl detail (runtime check spec, error variants, test coverage): [`.tmp/server-impl/phase-1-impl-notes.md`](../../.tmp/server-impl/phase-1-impl-notes.md).

### 6.4 Universe-level mutation API audit

Phase 1 deliverable: the audit *issue* (the actual op variants land per-issue in subsequent PRs).

**Already known to be universe-level mutable state without wire coverage:** slot/transport/stack-size config registries (with both add and update), research state (`research_accumulator` / `research_caps` / `research_blocked_bitmap`), worlds (add/remove), drone networks (lifecycle).

**Wire shape is pre-answered by Phase 0:** universe-level mutations are `UniverseOp` variants under `UniverseMutationRequest` (sibling family). The audit issue lists which variants `UniverseOp` needs and what data each carries.

**Default origin: server-only.** Universe-level mutations like "global research unlock raises slot limits" originate in game logic and are injected via the server-origin scheduling path so they land at all clients on the same agreed tick.

Audit table with file:line citations of current mutators, per-slice issue template: [`universe-mutation-audit.md`](universe-mutation-audit.md).

### 6.5 (Phase 2) Per-world snapshot

**Wire shape:** `WorldSnapshot` carrying `world_id`, the `World` subset, segments, power state (networks + generation sidecar + power_cycles), `at_tick`. The existing snapshot infrastructure already partitions by world; extracting a single entry is straightforward.

**Pending mutations and handle mappings** filter by world using §6.2's logic; source-scope context per §6.3 ships alongside via the `AppliedMappings` enum.

**Universe-level metadata** rides separately (§6.7).

**Drone networks excluded.** They are universe-scoped and, after Phase 1.5, server-authoritative — the per-world snapshot does not carry network state. Stations retain `network_id` for grouping; the `DroneNetwork` struct itself rides via universe metadata or is omitted on the client per Phase 1.5's snapshot policy ([`drone-subsystem.md`](drone-subsystem.md) Sec D).

Impl detail: [`.tmp/server-impl/phase-1-impl-notes.md`](../../.tmp/server-impl/phase-1-impl-notes.md) (Phase 2 sketch).

### 6.6 (Phase 3) Per-world local simulation scope

The user-facing aspiration ("client runs only its subscribed worlds in parallel") implies the client's local `Universe` contains only subscribed worlds. After Phase 1.5 the drone-network half of this work is solved: drone networks are server-authoritative ([`drone-subsystem.md`](drone-subsystem.md)), the client doesn't run the scheduler, cross-segment cargo / returns / dispatches arrive on the wire as `DroneSegmentOutputs`. What remains in Phase 3 is straightforward:

- Constructing the client's local `Universe` from a per-world snapshot subset (Phase 2 ships the snapshot wire shape; Phase 3 wires the rehydrate path to consume just the subscribed slice).
- Trimming `pending_segment_mutations` / `pending_world_mutations` ingress to subscribed worlds (already filtered by §6.2 broadcast filter).
- Verifying that client-local `Universe::run` over the subscribed-worlds-only universe produces byte-identical state-hash to the server's per-world hash.

**Phase 3 deliverable:** the rehydrate-from-`WorldSnapshot` path + an integration test against a partial-subscription client.

**Until then:** Phase 1 ships full `Universe` to every client and runs all worlds locally. Phase 1.5 stops drone scheduling on the client (drone networks become server-only inputs to the client). Phase 2 lets a per-world subscribe transfer ~1/N data. Phase 3 lets the client's own simulation be ~1/N as well.

### 6.7 (Phase 2) Universe-level metadata propagation

`Universe`-level state every client needs regardless of subscription: `current_tick`, slot-limit / transport-cost / stack-size configs, research state, drone networks.

**Wire shape (pre-answered by Phase 0):** `ServerWelcome` carries a `UniverseContext` payload (frozen-at-welcome). Universe-level mutations ride the `UniverseMutationRequest` / `UniverseMutationScheduled` / `AppliedUniverseMutation` lifecycle — symmetric to the segment and world tiers from Phase 0. §6.2's filter recognises the universe tier and routes its lifecycle messages to every connected client (no per-world filtering).

### 6.8 (Phase 4, conditional) Bootstrap-grace state

**Today:** `acked_tick` resets to `current_tick` when a snapshot ships, giving a full `LIVENESS_TIMEOUT_TICKS` window for snapshot processing. Sufficient for fast-network/fast-CPU clients; possibly not for slow ones.

**If observed need exists, the fix is a distinct state, not just a drift-check tweak.** A dedicated `ClientSyncState::Bootstrapping` alongside `Healthy` and `AwaitingResync`, with its own (longer) timeout. `try_tick` excludes `Bootstrapping` clients from its readiness check; drift check stays one formula with per-state timeout values.

**Per-client, not server-wide.** A server-wide gate is classical lockstep and would let one slow client stall everyone.

## 7. Things deliberately NOT being built

1. **Server-side mutation-history ring.** Transport per-client send buffer is the implicit replay log under the contract below. A behind-but-not-too-behind client catches up by draining its socket queue. A behind-too-far client hits the liveness timeout and gets a snapshot resync. There is no third tier.

   **Transport contract this depends on (the embedder's responsibility):**
   - Ordered, reliable delivery (TCP, QUIC, or equivalent).
   - Server-side per-client queuing of unsent `ServerTick` frames during transient slowness — i.e., the transport buffers, not blocks, when the client is behind.
   - Client tick-loop drains buffered frames faster than the server emits them while behind. There is no built-in rate limiter on `tick_sim`; the embedder's tick driver decides cadence and must be willing to run extra ticks to catch up.

   If any of these break, `LIVENESS_TIMEOUT_TICKS` catches it as a hard cutoff and the client is disconnected.

2. **Client-side prediction for factory mutations.** Already decided against; see [`multiplayer.md` §"Client-side prediction"](multiplayer.md). Ghosts are pure render layer.

3. **Per-tick state diffs (delta compression of `ServerTick`).** Mutations + drone arrivals are already the diff. Subscription filtering reduces per-client bandwidth; further compression is not justified.

4. **Per-world `Server` type or per-world tick loop.** The server runs `Universe::run()` over all worlds at the global tick. Per-world parallelism inside the run is the existing `SimulationPool` story (segment-grain, sticky thread affinity).

5. **Cross-segment cross-batch refs.** §6.3 codifies same-segment as a *design rule*. Cross-segment coordination uses two batches reconciled at the application level, not a single batch with cross-segment refs.

## 8. Risks, invariants, open questions

### Risks
- **Determinism regression on filtering.** Filtering must preserve canonical apply order; never reorder. §6.2 reflects this.
- **Cross-batch ref migration.** Phase 0 wire break requires `PROTOCOL_VERSION` bump; coordinate with §6.3 in the same release.
- **`SegmentId` ABA inside the GC window.** Tracked separately (§9 `segment-id-aba-audit`).
- **Drone-projection design ambiguity.** Per-world local sim is blocked on real design work (§6.6).
- **Bootstrap-window observability.** §6.8 may not surface inadequacy until real deployments time out; add metrics on `acked_tick` lag distribution before relying on the existing window.
- **Subscription churn during a single tick.** Snapshot `assigned_worlds` at the start of the tick.
- **Universe-level mutation broadcast spam.** Re-evaluate if the universe-level mutation surface grows large.
- **Bootstrap-grace abuse.** Rate-limit `RequestResync` per-client.

### Invariants (restated for the reviewer)
- Wire-ABA validation runs on every applied mutation, including server-origin ones.
- `Universe::state_hash()` per world is computed against the canonical `Universe`, never against a filtered projection.
- One drift formula handles Healthy / AwaitingResync / (future) Bootstrapping.
- Cross-batch refs are same-segment.
- Filtering preserves canonical apply order.

### Open questions
- Subscribe ack format (inline snapshot vs. follow-up message): defer to Phase 2.
- Resubscribe semantics: snapshot by default.
- Default-world auto-subscribe at welcome: §6.1 open question.
- Server-side admin ops: out of scope; tracker-only.
- Combat subsystem integration: settles into the factory via `SegmentMutationRequest` from a separate subsystem.

## 9. GitHub issues to file

To be filed once this doc is reviewed and merged. Each becomes a tracking issue with its detailed design as the body.

- **tiered-mutation-types** (§6.0, Phase 0) — **landed**: rename + scope-typed `AppliedMappings` shipped, `PROTOCOL_VERSION` bumped 1→2.
- **cross-batch-ref-source-segment** (§6.3) — **landed bundled with Phase 0** (Q4 decision): runtime same-segment / same-scope check active, surfaces `SegmentMutationErrorKind::CrossSegmentRef` / `CrossScopeRef`.
- **subscribe-protocol** (§6.1): `SubscribeWorld` / `UnsubscribeWorld` messages.
- **broadcast-filter-by-world** (§6.2): per-client filter at every fan-out point.
- **universe-mutation-audit** (§6.4): full traversal of `Universe` and `World` fields; per-slice issues are children. Drone-network lifecycle (create/destroy/membership) becomes a `UniverseOp` candidate naturally after Phase 1.5.
- **drone-server-authority** (Phase 1.5, was `client-incoming-drone-flights` + `drone-projection-design`): server-authoritative drone networks, `DroneSegmentOutputs` wire envelope (`(SegmentId, payload)` tuples), bundle-level replay rejection via `ServerTick.tick`, mutation-driven cleanup via the existing `DemandExpired` channel. Supersedes the original "close the `incoming_drone_flights` TODO" framing — the work is architectural, not a TODO patch. Design-of-record: [`drone-subsystem.md`](drone-subsystem.md).
- **segment-id-aba-audit** (§6.3 adjacent): are `SegmentId`s reusable inside the handle-index GC window?
- **per-world-snapshot** (§6.5, Phase 2): drone networks excluded after Phase 1.5; per-world slice is power + segments + world subset only.
- **universe-context-channel** (§6.7, Phase 2).
- **client-local-universe-scope** (§6.6, Phase 3): unblocked once Phase 1.5 lands.
- **bootstrap-grace-state** (§6.8, Phase 4 conditional).
- **spectator-demotion** (Phase 4).

**Deferred from Phase 0 review (2026-05-06):**

- **client-world-mapping-symmetry** (§6.3 follow-up): the client's `apply_scheduled_power_topology_impl` (`crates/factory-client/src/mutation_pump.rs`) does not insert `AppliedMappings::World { world_id, mappings }` into its local `handle_mappings` mirror, while the server does. A buggy / malicious `SegmentOp::*PendingInScheduled { handle }` naming a world handle therefore emits `CrossScopeRef` on the server but `UnresolvedHandle` on the client — divergent failure-reason strings for the same op (state convergence preserved, `id_mappings` stay equal, drift detection doesn't fire). Today only buggy-by-construction clients can hit this; widening to a full client-side mirror is conditional on world-tier `PendingInScheduled` ever landing (per §6.3 "World/universe family enforcement"). Fix is ~3 lines mirroring the segment path.
- **phase-0-resolver-test-tightening** (§6.0 follow-up): the new resolver reject tests in `crates/factory-protocol/src/resolver.rs` use `..` to discard `op_index` / `handle` / `kind` fields on `CrossSegmentRef` and assert only the variant tag on `CrossScopeRef`. A regression that populated those fields with the wrong in-scope variable would still pass. Also missing: explicit `AppliedMappings::Universe` rejection coverage (rides the same match arm as `World`, but a 5-line analog would close the loop) and a dedicated multi-ref-per-op test (e.g. `AddEdge` with both endpoints `PendingInScheduled` cross-segment) to pin the `failed: bool` short-circuit behaviour.

## 10. Migration order

PR sequencing with file:line references and ordering constraints lives in [`.tmp/server-impl/migration-order.md`](../../.tmp/server-impl/migration-order.md). High-level shape:

1. **Phase 0** — wire-break for the type-rename (landed).
2. **Phase 1** — subscribe protocol → source-segment plumb → cross-segment enforcement → ListenHost world-tracking → broadcast filtering → audit issue → boot-path migration → welcome-semantics flip → `AssignClient` deprecation. Close-out (per [`phase-1-closeout.md`](../../.tmp/server-impl/phase-1-closeout.md)) adds an interim partial-world-subscription guard.
3. **Phase 1.5** — drone server-authority ([`phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md)). Replaces the `incoming_drone_flights` projection. Removes the Phase 1 interim guard on exit. Blocks Phase 2.
4. **Phase 2** — per-world snapshot bandwidth.
5. **Phase 3** — per-world local simulation scope.
6. **Phase 4** — UX hardening (conditional).
