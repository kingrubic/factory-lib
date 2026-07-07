# Networking Architecture

Client-server networking for multiplayer factory simulation. Transport-agnostic — the embedding application handles socket I/O (QUIC, TCP, WebSocket, etc.).

## Replication model: deterministic copy replication

`factory-lib` runs on a **deterministic copy-replication** model:

- The **server** holds an authoritative `Universe` and ticks it forward.
- Each **client** holds a local *copy* of its assigned `World`(s) (a World is a power-closed segment group within the Universe) and ticks them forward **independently** using the same deterministic simulation.
- The only traffic the server streams per-tick is the payload a client **cannot** compute locally: cross-segment drone arrivals, mutation broadcasts (accept / reject), and periodic per-World checksums (`world_checksums: Vec<(WorldId, u64)>`) for desync detection.
- All gameplay changes to the universe go through **mutations**. Clients submit `SegmentMutationRequest`s; the server validates, schedules, and broadcasts them back for all clients (including the originator) to apply at a known future `apply_at_tick`.

This is the classical lockstep/RTS model: both sides compute the same sequence of universe states from the same initial snapshot plus the same ordered mutation stream. The checksum is the backstop — determinism is now a **protocol contract**, not just a design philosophy. The existing `world_state_hash_determinism_*` tests in `crates/factory-drone/tests/execution/determinism.rs` enforce it per commit.

## Crate Roles

| Crate | Role |
|-------|------|
| **factory-protocol** | Wire format: message types with rkyv serialization |
| **factory-server** | `ServerSubsystem` / `DedicatedServer` — authoritative simulation, mutation validation, liveness enforcement, client-initiated resync handling |
| **factory-client** | `SimState` / `NetworkedClient` — local simulation, mutation request flow, render caches, checksum-driven desync detection |
| **factory-host** | `ListenHost` — single-process listen-host deployment hosting an in-process local client via a loopback |

## Design Principles

1. **Server never waits on clients** — ticks regardless of client state. A client that can't keep up asks for a resync; a client that goes silent gets disconnected by the liveness timeout.
2. **Min-apply-latency floor absorbs latency** — construction-only `with_min_apply_latency(floor)` (no runtime setters). Floor applies uniformly to all four scheduled-mutation families (segment / world / universe / spatial-segment); upper layers that want per-mutation variable delays (construction drones, timed events) inject via the server-origin primitive `schedule_server_mutation` with their own delay.
3. **Drone flights mask inter-segment latency** — flights take many ticks, arrival is deterministic. Drones are the only cross-segment traffic the server has to stream each tick.
4. **Unified broadcast** — server broadcasts `SegmentMutationScheduled` to all clients with an `origin: Client(ClientId) | Server` tag. Originator matches by `request_id` and treats it as its own ack; other clients queue the entry by `handle` for deterministic apply at `apply_at_tick`. Server-origin entries have no `request_id` to ack.
5. **Deterministic local simulation** — clients simulate their assigned segments locally. The per-tick stream carries drone arrivals, mutation broadcasts, and the periodic checksum — not per-entity state deltas.
6. **Client-initiated resync** — the server never speculates about drift-based snapshot delivery. Clients notice a checksum mismatch against the server's broadcast, emit `RequestResync`, and the server responds with the resync stream (`SendUniverseContext` head for full resync + per-world `SendWorldSnapshot` + `ResyncComplete` terminator).
7. **Liveness is a single hard timeout** (`LIVENESS_TIMEOUT_TICKS`, defined in `factory-protocol`, currently 480 ticks = 15s @ 32 TPS). Healthy and AwaitingResync clients share the same drift check; snapshot delivery resets `acked_tick = current` so the resyncing client gets a fresh window.

## Transport contract

Transport-agnostic does not mean assumption-free. The embedder's socket layer must provide, per connected client:

1. **One reliable, totally-ordered stream (per direction) carrying every lockstep-family message** — everything in `factory-protocol` and `factory-drone-protocol`: ticks, the mutation lifecycle, cancels, resync streams, addon frames. One TCP connection or a single QUIC stream qualifies; **spreading these messages across parallel QUIC streams does not** — QUIC orders only within a stream, and cross-message order is load-bearing in at least two places: drone replay rejection is bundle-level via `SpatialTick.tick` under an explicit in-order assumption (§Replay rejection below; `last_drone_apply_tick` in `crates/factory-client/src/lib.rs`), and the resync stream depends on subsequent `ServerTick`s queuing *behind* the snapshot bundles in the same ordered queue ([`server-roadmap.md`](server-roadmap.md) §6.5).
2. **Buffering, not blocking, during transient client slowness.** The server-side per-client send queue is the implicit replay log — there is deliberately no mutation-history ring (rationale in [`server-roadmap.md`](server-roadmap.md) §7).
3. **A client tick-driver willing to run faster than the server while behind.** There is no built-in rate limiter on `tick_sim`; catch-up cadence is the embedder's job.

If any of these break, `LIVENESS_TIMEOUT_TICKS` is the hard backstop (disconnect); a violated ordering assumption typically surfaces earlier as a per-world checksum mismatch → resync. An under-provisioned `min_apply_latency` floor announces itself before the resync churn: the client logs a distinct ingest-time warn (`warn_if_scheduled_late` in `factory-client`, all five scheduled-mutation families) when a scheduled entry arrives at/after its own `apply_at_tick`.

**Out-of-band advisory wires may ride parallel streams.** Wire families off the lockstep contract are not `ClientInput` and may use their own stream — e.g. the dimensional-storage advisory wire (`DimensionalMessage`, handed to `NetworkedClient::apply_dimensional_advisory` by the embedder; see [`dimensional-storage.md`](dimensional-storage.md)), or a future embedder-side channel at a higher tickrate (combat). Each such family needs ordering + reliability **within its own stream** (dimensional deltas carry absolute values, so re-delivery is idempotent, but a drop or reorder leaves a stale value until the next delta or snapshot) and needs **no ordering relative to the lockstep stream** — nothing in the lockstep families synchronizes against it.

**Robustness beyond the contract is defense-in-depth, not license.** The client sorts same-tick scheduled-mutation buckets by server-allocated handle before applying (`drain_due_scheduled` in `crates/factory-client/src/mutation_pump.rs`), so same-tick apply order tolerates arrival reordering — but the mechanisms above still require the ordered stream.

## Protocol Messages (`factory-protocol`)

### Client → Server

| Message | Purpose |
|---------|---------|
| `ClientHello` | Connection request with `requested_home_segment` and `protocol_version` |
| `ClientTickAck` | Acknowledges tick completion (`tick`). Used by the server as the liveness signal. |
| `SegmentMutationRequest` | Requests mutation on a segment (`request_id`, `segment_id`, `operations: Vec<SegmentOp>`). Commit semantics are best-effort per-op; per-op failures surface in `AppliedSegmentMutation::operation_failures`. |
| `WorldMutationRequest` | Requests world-scoped power-topology ops (connect / disconnect / attach / detach). Parallel to `SegmentMutationRequest` for the world-scoped wire family. |
| `CancelScheduledMutation` | Asks the server to withdraw a scheduled entry by `handle` before its `apply_at_tick`. Best-effort (no ack); if the handle already applied or never existed, the server drops the message silently. Emitted client-side via `WorldMutator::cancel(request_id)`, which resolves the local request id to its server-allocated handle through `request_to_handle` bookkeeping. |
| `ClientRequestResync` | Client notices a `world_checksums` mismatch and asks the server to ship a fresh resync stream. Carries `at_tick`, `local_checksum`, and `world_subset: Option<Vec<WorldId>>` discriminating full (`None`) from subscribe-driven (`Some(ws)`) resync. |

### Server → Client

| Message | Purpose |
|---------|---------|
| `ServerWelcome` | Assigns segments and initial tick. `assigned_worlds` ships empty in perpetuity — `SendUniverseContext` is the sole subscription-delivery channel. |
| `SendUniverseContext` | Universe-tier boot/replace payload (`UniverseContext`). Emitted once at welcome and once at the head of every full-resync stream. Carries the per-recipient `assigned_worlds`; the drone/spatial half (`SendSpatialUniverseContext` carrying `SpatialUniverseContext` with the `active_flights_projection`) is the paired spatial emission. |
| `SendWorldSnapshot` | Per-world snapshot bundle (`WorldSnapshotBundle`) — segments + power half + pending mutations + handle mappings. One per subscribed world in a resync stream. The paired `SendSpatialWorldSnapshot` ships the `SpatialWorldBundle` (per-segment spatial state, `active_flights_touching_world`, pending spatial mutations). |
| `ResyncComplete` | Resync stream terminator. Carries `at_tick`, `worlds`, `assigned_worlds` (authoritative subscription set), and `kind: ResyncKind { Full, SubscribeDriven }` discriminating the two flavors. Clients drain their buffered inputs (filter branches on `kind`) and clear `awaiting_resync` on receipt. |
| `ServerTick` | Per-tick core sync: `segment_mutations_applied`, `segment_mutations_scheduled`, `world_mutations_applied` / `world_mutations_scheduled`, and `world_checksums: Vec<(WorldId, u64)>` (populated every `CHECKSUM_INTERVAL_TICKS` ticks, empty otherwise). Drone traffic is NOT in this envelope — it rides the paired `SendSpatialTick` (`factory_drone_protocol::SpatialTick`: `drone_outputs` with `flights: Vec<FlightInfo>` broadcast-per-flight to clients whose `assigned_worlds` contains either endpoint world plus `demand_expirations: Vec<CancelOp>`, the `spatial_world_checksums` companion, and `spatial_segment_mutations_applied`; replay rejection runs at the bundle level via `SpatialTick.tick` — see [`drone-subsystem.md`](drone-subsystem.md) §6 for the cursor design). Cancels are NOT bundled into the per-tick envelope — they ride on the standalone `Cancelled` broadcast (one wire path, no risk of producer/consumer drift). |
| `SegmentMutationScheduled` | Broadcast: mutation accepted (or server-origin-injected), apply at `apply_at_tick`. Carries `handle: ScheduledMutationHandle` (unique across all three wire families: segment + power-topology + universe) and `origin: ScheduledMutationOrigin::{Client(ClientId), Server}`. |
| `WorldMutationScheduled` | World-scoped sibling of `SegmentMutationScheduled`. Same `handle` + `origin` fields. |
| `BroadcastUniverseMutationScheduled` | Universe-tier sibling. Server-origin only; universally broadcast (every connected client). Carries `UniverseMutationScheduled { handle, apply_at_tick, op: UniverseOp }`. Current op variants: `SetResearchCap`, `UpdateResearchBlocked`, `RemoveWorld { world_id }`, the config-registry trio `SetSlotLimitConfig { id, config }` (raise-only, D3 wake), `AddSlotLimitConfig { config }` (deterministic `len()` mint), `SetStackSizeConfig { config }` (#143), and the world/segment lifecycle add-side `AddWorld { coords }` (deterministic `DenseMap::allocate_with` mint) + `AddWorldSegment { world_id }` (payload-free empty shell — content rides the segment tier) (#144). See [`universe-mutation-audit.md`](universe-mutation-audit.md) for the per-slice catalogue + design rationale (server-origin only; no client-facing `Request` / `Rejected` types). |
| `BroadcastAppliedUniverseMutation` | Universe-tier applied payload (`AppliedUniverseMutation`). Universally broadcast. |
| `Cancelled` | Broadcast: a scheduled entry was cancelled before its `apply_at_tick` (or its server-side apply returned `Err` for a server-origin entry). Carries `handle`, `reason: CancellationReason::{ServerRequested, ClientRequested, ApplyFailed}`, and `cancel_at_tick: Ticks` so every participant tears the entry down at the same simulation tick. Shared across all three wire families (handle identifies the family). The `ApplyFailed` variant is a desync-detection / debug breadcrumb — clients discover apply failures locally via their own deterministic `commit_segment_batch` call; the broadcast is belt-and-suspenders. |
| `SegmentMutationRejected` | Unicast to originator: mutation failed with `SegmentMutationErrorKind` (including the `AwaitingResync` variant for ingress arriving during the resync window). |

### SegmentOp Variants

Maps 1:1 to `SegmentMutationBatch` queued-op methods (also reachable through `SegmentMutation` via `Deref`). The shared executor `apply_ops_to_batch(&mut SegmentMutationBatch, &[SegmentOp])` walks a wire batch and replays it against a builder; `apply_ops_to_mutation(&mut SegmentMutation, ...)` is a thin compat wrapper for closure-form callers.

Field types use `*IdRef` wire references (generation-validated at ingress) unless noted. Canonical definition: [`crates/factory-core/src/world/wire_ops.rs`](../../crates/factory-core/src/world/wire_ops.rs).

| Variant | Effect |
|---------|--------|
| `AddFactory { spec }` | Add factory |
| `AddStorage { spec }` | Add storage |
| `AddRouter { spec }` | Add router |
| `AddSlotBank { spec }` | Add slot bank |
| `AddEdge { spec }` | Add belt edge |
| `RemoveFactory { factory, cascade }` | Remove factory (optionally cascade belts) |
| `RemoveStorage { storage, cascade }` | Remove storage |
| `RemoveRouter { router, cascade }` | Remove router |
| `RemoveSlotBank { bank, cascade }` | Remove slot bank (cascades every slot) |
| `RemoveBelt { belt }` | Remove belt |
| `SetFactoryRecipe { factory, recipe, ticks_per_cycle }` | Set recipe |
| `ClearFactoryRecipe { factory }` | Clear recipe |
| `ResizeFactoryBuffers { factory, target_inputs, target_outputs }` | Resize buffers |
| `SetFactoryRecipeWithBuffers { factory, recipe, ticks_per_cycle }` | Set recipe + auto-resize |
| `ConnectBeltToRouter { belt, belt_end, router, port_slot }` | Connect belt to router |
| `DisconnectBeltEnd { belt, belt_end }` | Disconnect belt |
| `AddFluidNode` | Add fluid node as its own singleton network |
| `RemoveFluidNode { node }` | Remove fluid node (splits network on bridge removal) |
| `ConnectFluidNodes { a, b }` | Merge two fluid nodes (networks merge on cross-network connect) |
| `DisconnectFluidNodes { a, b }` | Disconnect fluid nodes (splits network proportionally if severed) |
| `AddTank { node, capacity }` | Add fluid tank to node; capacity joins enclosing network's pool |
| `RemoveTank { tank }` | Remove fluid tank |
| `AddPassiveFluidSource { rate }` | Allocate unattached passive fluid source |
| `RemovePassiveFluidSource { source }` | Remove passive fluid source (detaches first if attached) |
| `AttachPassiveFluidSource { source, node }` | Bind passive fluid source to a node |
| `DetachPassiveFluidSource { source }` | Unbind passive fluid source |
| `ConnectFluidInput { factory, port, node }` | Connect factory fluid input port to a node |
| `DisconnectFluidInput { factory, port }` | Disconnect factory fluid input port |
| `ConnectFluidOutput { factory, port, node }` | Connect factory fluid output port to a node |
| `DisconnectFluidOutput { factory, port }` | Disconnect factory fluid output port |

### SegmentMutationErrorKind

| Variant | When |
|---------|------|
| `NodeNotFound` | Entity doesn't exist |
| `InvalidOperation` | Structurally invalid |
| `SegmentNotAssigned` | Client unauthorized for segment |
| `StaleReference` | Generation mismatch |
| `ConcurrentModification` | Overlapping pending mutations |
| `UnresolvedHandle { handle, op_index, kind }` | Cross-batch `PendingInScheduled` ref named a `ScheduledMutationHandle` the resolver couldn't resolve (unknown handle, out-of-range `op_index`, or kind mismatch between the ref and the referenced `Add{Kind}`). |
| `MutationFailed` | Internal segment error |

### Resync stream

Recovery flows ship a **stream** rather than a one-shot snapshot:

1. **`SendUniverseContext`** (full resync only — `world_subset.is_none()`). Universe-tier boot/replace payload (`factory_core::world::UniverseContext`): registries, research caps + blocked bitmap, world metadata, `assigned_worlds`, and the tick cursor. The spatial half — drone networks and an active-flights projection filtered to the recipient's subscribed worlds — rides the paired `SendSpatialUniverseContext` (`SpatialUniverseContext`).
2. **`SendWorldSnapshot`** — one per world in the resync set (or per-subscribed-world for full resync; just the subset for subscribe-driven). Carries `WorldSnapshotBundle { world_id, world: WorldSnapshot, segments, at_tick, pending_segment_mutations, pending_world_mutations, handle_id_mappings }`; the paired `SendSpatialWorldSnapshot` carries the `SpatialWorldBundle` (per-segment spatial state, `active_flights_touching_world`, pending spatial mutations).
3. **`ResyncComplete`** — terminator. Carries `at_tick: Ticks` (server's `current_tick` at snapshot time), `worlds: Vec<WorldId>` (the resync set), `assigned_worlds: Vec<WorldId>` (authoritative subscription set), and `kind: ResyncKind { Full, SubscribeDriven }` (drives the drain-filter branch on the client).

The resync stream is shipped in response to `ClientRequestResync`. **`ClientHello` does NOT trigger a resync stream** — universe-tier state lands via `SendUniverseContext` emitted by `handle_client_connected_impl`, and per-world bundles arrive on-demand via subscribe-driven resync (when the client emits `RequestResync { world_subset: Some(vec![ack.world_id]), ... }` from the auto-resync path inside `handle_world_subscribed_inner`).

**Subscribe-driven resync** (`world_subset: Some(ws)`): server skips `SendUniverseContext`, ships only bundles for the named worlds, terminates with `ResyncComplete`. The client already has universe-tier state.

**Full resync** (`world_subset: None`): server emits `SendUniverseContext` head + one `SendWorldSnapshot` per assigned world + `ResyncComplete`.

**Client buffering during the resync window**: while `awaiting_resync == true`, the client buffers every state-mutating `ClientInput` (ticks, mutation broadcasts, subscribe acks) into `SimState.buffered_inputs`. `ReceiveResyncComplete` drains the buffer in FIFO order with a filter that branches on `ResyncKind`:
- **Full**: discards *every* buffered timed input whose effective tick ≤ `at_tick` (the bundle's REPLACE semantics cover this state, so re-applying would duplicate). Subscribe-driven late-comers that race in are still kept by tick.
- **SubscribeDriven**: applies no filter — buffered Scheduled/Cancelled for *already*-subscribed worlds are new events that must apply against the running sim; dedupe-by-handle catches duplicates targeting the newly-subscribed world. The new world's bundle is queued into `SimState.deferred_world_bundles` if `bundle.at_tick > universe.current_tick()` and applied via `apply_deferred_world_bundles_inner` once the cursor catches up via the normal tick pipeline (`ResyncComplete` does not `set_current_tick`-jump the cursor on subscribe-driven; buffered `ServerTick`s drive old-world segments forward naturally).

**`is_client_mirror` mode** on the client's mirror spatial sim (constructed via `SpatialSim::new_client_mirror`) gates the drone scheduler off, so the mirror's tick performs no drone scheduling — the per-tick `FlightInfo` / `CancelOp` broadcast is the only source of drone updates.

### Replay rejection — drone subsystem (bundle-level via `SpatialTick.tick`)

The drone-output envelope (`SpatialTick.drone_outputs`) is replay-rejected at the *bundle* level using the surrounding `SpatialTick.tick`. Clients hold a single `last_drone_apply_tick: Ticks` cursor in `SimState`; any incoming `SpatialTick` whose `tick <= cursor` is dropped before any per-kind dispatch. The cursor reseeds on resync (full-resync apply sets it to `at_tick` and drops any stashed pre-resync bundle).

**Why bundle-level, not per-message.** With reliable in-order transport (TCP/QUIC) and one `SpatialTick` per simulation tick, the tick number is sufficient: there is no scenario where two distinct bundles share a tick or arrive out-of-order. A per-message `wire_seq` (an earlier iteration) only catches one extra bug class — server-side object reuse — that's already obvious in code review. See [`drone-subsystem.md`](drone-subsystem.md) §6 for the full design and the threat-coverage table.

ABA on segment slots is a separate concern — drone wire payloads carry full `SegmentId { index, generation }` values (the one ID with an embedded generation, see [`id-generation.md`](id-generation.md)), so a tombstoned segment's reused index cannot alias.

Other wire families (segment / world mutations) do not have a separate replay cursor either. They use `ScheduledMutationHandle` (allocated server-side, broadcast in `*MutationScheduled`) for unique identity and the `apply_at_tick` mechanism for ordering — replay is handled by the deterministic apply path's idempotence on already-applied handles.

## Server (`factory-server`)

### `ServerSubsystem` + `DedicatedServer`

Synchronous state machine. `DedicatedServer { host: SimHost, server: ServerSubsystem }` owns the authoritative `SimHost` and bundles the server sidecar. `ServerSubsystem` on its own does *not* own a `Universe` — it is a sidecar whose methods act on a `&mut Universe` borrowed through a transient `ServerView<'a>`. This is what makes the `factory-host::ListenHost` loopback possible: both the client and the server sidecars operate on the same externally-owned `Universe`.

**Constructors:**
- `DedicatedServer::new(universe)` / `empty()` — standard authoritative server
- `ServerSubsystem::new_bare()` — bare sidecar for `ListenHost` to drive against an externally-owned `Universe`

**Config (construction-only):**
- `DedicatedServer::with_min_apply_latency(universe, floor)` / `ListenHost::with_min_apply_latency(floor)` / `ServerSubsystem::new_bare_with_min_apply_latency(floor)` / `empty_with_min_apply_latency(floor)`. Floor is `Ticks`, default `DEFAULT_MIN_APPLY_LATENCY` = `drone_pipeline_delay + 2` = 3. The paired `DedicatedServer` / `ListenHost` constructors assert the lead-time floor `>= drone_pipeline_delay + 2` against their spatial; `new_bare_with_min_apply_latency` is spatial-less and asserts only `>= 1`, with the lead-time floor enforced (and re-validated before every tick/apply) when its subsystem is paired with a spatial through `ServerView::new`. Applies uniformly to all four scheduled-mutation families (segment / world / universe / spatial-segment). Setters were removed because a runtime-mutable floor would invalidate the single-slot `pending_research_bitmap_target` guard (schedule order = apply order).

**Server-origin scheduling:**
- `DedicatedServer::schedule_server_mutation(world_id, segment, ops, delay)` → `Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError>` — inject a scheduled mutation with caller-chosen delay (clamped up against the floor). Upper-layer game rules (construction drones, NPC actions, timed events) use this instead of routing through a synthetic client. Returns a handle the caller can later pass to `cancel_scheduled`.
- `DedicatedServer::schedule_server_power_topology(...)` — sibling for the world-scoped wire family.
- `DedicatedServer::cancel_scheduled(handle)` — withdraw a scheduled entry (segment or power-topology) before its `apply_at_tick`. Emits `BroadcastCancelled` on success; `CancelError::NotFound` if the handle is unknown OR already applied (storage cannot distinguish drained-past-apply from never-existed; both collapse to the same variant).

**Tick execution:**
- `try_tick()` — advance only if all clients acked (lockstep)
- `force_tick()` — advance regardless (single-player/debug)

Cache sync between server-applied commits and client-side observation flows through segment dirty/removed bitmaps, not through tick callbacks. `ListenHost` walks those bitmaps in step 4 of its tick sequence (`NetworkedClient::sync_render_caches`); networked clients receive equivalent state via the broadcast `AppliedSegmentMutation` / `SendTick` outputs.

**Client management:**
- `ClientConnected { client }` → server inserts the client (Healthy, empty subscriptions) and emits `SendWelcome` (empty `assigned_worlds` always) immediately followed by `SendUniverseContext` (universe-tier boot payload). Subscriptions arrive via `ClientSubscribeWorld`.
- `ClientRequestResync` → emits the resync stream (`SendUniverseContext` head for full resync + per-world `SendWorldSnapshot` + `ResyncComplete`). Transitions to `AwaitingResync`.
- Liveness timeout → emits `DisconnectClient` when `current - acked_tick > LIVENESS_TIMEOUT_TICKS` regardless of `sync_state`. Resync delivery resets `acked_tick = current` so an `AwaitingResync` client gets a fresh window to apply the stream and ack.

### Mutation Flow

```
Client                    Server                          All Clients
  |--- SegmentMutationRequest --->|                                   |
  |                        | validate against projected        |
  |                        | state (current + pending)         |
  |                        |--- BroadcastSegmentMutationScheduled --> all
  |<-- SegmentMutationScheduled ----------- (via broadcast) ----------|
  |  (matches request_id   |                                   |
  |   = our ack)           |                                   |
  |                        |                                   |
  |              ... ticks pass until apply_at_tick ...         |
  |                        |                                   |
  |                        | apply mutation to universe           |
  |                        |--- SendTick(segment_mutations_applied) --> all
  |<-- segment_mutations_applied ----------- (via tick) ---------------|
  |  apply to local universe  |                    apply to local universe
```

**Projected state validation**: Server clones the segment, replays all pending mutations for that segment in order, then applies the new mutation. Prevents accepting mutations that would fail at apply time.

### Cancel and server-origin scheduling

Two additional flows extend the basic mutation pipeline:

```
Client                    Server                          All Clients
  |--- CancelScheduledMutation { handle } -->|                    |
  |                        | locate handle in pending queues      |
  |                        | (segment + power-topology)           |
  |                        |--- BroadcastCancelled -----> all
  |<-- Cancelled ------------- (via broadcast) -----------|
  |   drop scheduled entry, clear ghost      drop scheduled entry, clear ghost
```

```
Upper layer                Server                          All Clients
  |  game-rule decides:    |                                   |
  |  schedule_server_mutation(world, seg, ops, delay)          |
  |                        | clamp delay to floor              |
  |                        | allocate handle, push to queue    |
  |                        |--- BroadcastSegmentMutationScheduled --> all
  |  (no SegmentMutationAccepted ack — caller already has handle)     |
  |                        |              ... apply at tick ...|
  |                        |--- SendTick(segment_mutations_applied) -->|
```

`SegmentMutationScheduled.origin: Server` lets every client distinguish player-driven from rule-driven entries (relevant for animation cues; non-originators see both via the same broadcast). Server-origin apply failures emit `Cancelled { reason: ApplyFailed }` as a desync / debug breadcrumb — the client's own deterministic local apply remains the load-bearing teardown trigger.

### Resync & Liveness (client-initiated)

Two orthogonal concerns share the `ClientSyncState` enum for API shape, but are independent fields internally on `ClientState`:

- **`acked_tick: Ticks`** — monotonic liveness counter. The last tick the client has acknowledged. Any `ClientTickAck` advances it.
- **`awaiting_resync: bool`** (modelled as `ClientSyncState::AwaitingResync`) — transient recovery flag set when the client emits `RequestResync`. Cleared by `ReceiveResyncComplete` after the resync stream's bundles have been applied and the buffered-inputs queue drained.

The state enum has exactly two variants:

| State | Condition | Action |
|-------|-----------|--------|
| `Healthy` | No resync in flight | Normal operation. Disconnect if `current - acked_tick > LIVENESS_TIMEOUT_TICKS`. |
| `AwaitingResync` | Client emitted `RequestResync`; server is shipping the resync stream | `ReceiveResyncComplete` clears the flag → `Healthy`. Disconnect under the same `LIVENESS_TIMEOUT_TICKS` drift formula — stream emission resets `acked_tick = current`, so the grace window restarts at snapshot time. |

The server does not speculate about when a client needs resync. The client knows better — only the client has the actual local state to hash — and signals via `ClientRequestResync`.

### Desync detection via `world_checksums`

On every `CHECKSUM_INTERVAL_TICKS`-th tick (currently `32`, defined in `factory_core::CHECKSUM_INTERVAL_TICKS`), the server computes a per-World checksum for each assigned world and embeds the `Vec<(WorldId, u64)>` in every outgoing `ServerTick.world_checksums`. Clients hash their local world(s) after `tick_sim` and compare against the broadcast:

- Match → nothing happens; the client is deterministically in sync.
- Mismatch on any World → the client emits `ClientOutput::RequestResync { at_tick, local_checksum, world_subset: None }` (full resync). The game layer forwards it to the server as `ClientRequestResync { client, at_tick, local_checksum, world_subset }`. The server ships the resync stream (`SendUniverseContext` + per-world `SendWorldSnapshot` + `ResyncComplete`) and marks the client `AwaitingResync`. The next ack after the client drains its buffered inputs transitions it back to `Healthy`.

Client-side rate-limit: after emitting a `RequestResync`, the client sets `awaiting_resync` and starts buffering every state-mutating `ClientInput` until `ReceiveResyncComplete` drains the buffer. The fallback if the resync stream never arrives is the unified `LIVENESS_TIMEOUT_TICKS` drift timeout — the server's stream emission resets `acked_tick = current`, so a client that never acks after that will disconnect on the same drift formula as any silent client.

**Faster drift detection via id_mappings cross-check**: each `AppliedSegmentMutation` carries its `handle`, and the client compares the authoritative `id_mappings` against the entry it locally populated in `handle_mappings` at apply time. A mismatch is a certain lockstep divergence and triggers `RequestResync` immediately, without waiting for the next `CHECKSUM_INTERVAL_TICKS` cadence. Catches drift ≤1 tick after the offending batch applies instead of ≤32.

Checksums are per-World: the server hashes each world once per cadence (`World::state_hash()` — segments + power state), and ships a per-world **spatial** companion (`SpatialSim::world_state_hash()`) via `SpatialTick.spatial_world_checksums` on the same cadence — `World::state_hash` is core-only, so spatial-owned state would otherwise escape desync detection. Drone state is universe-scoped and excluded from the core per-World checksums; the per-tick `SpatialTick.drone_outputs` envelope (`flights: Vec<FlightInfo>` broadcast per flight, plus `demand_expirations: Vec<CancelOp>` fanned out to both endpoint worlds via each op's embedded `flight` ref) keeps server and clients in sync directly. See `docs/claude/drone-subsystem.md` for the broadcast-routing rationale.

### ServerInput / ServerOutput

```
ServerInput                                ServerOutput
├── ClientConnected { client }              ├── SendWelcome { client, assigned_worlds: empty, initial_tick }
├── ClientTickAck { client, tick }          ├── SendUniverseContext { client, context }
├── ClientDisconnected { client }           ├── SendSpatialUniverseContext { client, spatial }
├── ClientSubscribeWorld { client, req }    ├── SendWorldSnapshot { client, bundle }
├── ClientUnsubscribeWorld { client, req }  ├── SendSpatialWorldSnapshot { client, spatial }
├── ClientMutation { client, req }          ├── ResyncComplete { client, at_tick, worlds, assigned_worlds }
├── ClientPowerTopology { client, req }     ├── SendTick { client, tick, ..., world_checksums }
├── ClientSpatialMutation { client, req }   ├── SendSpatialTick { client, spatial }
├── ClientCancelScheduledMutation {         ├── BroadcastSegmentMutationScheduled(SegmentMutationScheduled)
│     client, cancel }                      ├── BroadcastWorldMutationScheduled(WorldMutationScheduled)
└── ClientRequestResync {                   ├── BroadcastSpatialSegmentMutationScheduled(...)
      client, at_tick, local_checksum,      ├── BroadcastUniverseMutationScheduled(UniverseMutationScheduled)
      world_subset: Option<Vec<WorldId>>    ├── BroadcastAppliedUniverseMutation(AppliedUniverseMutation)
    }                                       ├── BroadcastCancelled(Cancelled)  // carries cancel_at_tick
                                            ├── SendWorldSubscribed { client, ack }
                                            ├── SendSubscribeRejected { client, rejection }
                                            ├── SendWorldUnsubscribed { client, ack }
                                            ├── RejectMutation { client, rejection }  // includes AwaitingResync
                                            ├── RejectPowerTopology { client, rejection }
                                            ├── RejectSpatialMutation { client, rejection }
                                            ├── DisconnectClient { client, reason }
                                            └── TickCompleted { tick }
```

**`SendWorldUnsubscribed` dual triggering.** The `WorldUnsubscribed { request_id, world_id, reason: UnsubscribeReason }` ack carries an `UnsubscribeReason { UserRequested, WorldRemoved }` discriminator. `UserRequested` is the response to a client's `UnsubscribeWorld` (the `request_id` echoes the submission); `WorldRemoved` is a server-driven emission produced as a side effect of `UniverseOp::RemoveWorld` apply (the `request_id` is `ClientRequestId::NONE`). Client-side handler is reason-agnostic — the cleanup path runs identically for both flavors.

## Client (`factory-client`)

### `SimState` + `NetworkedClient`

`NetworkedClient { host: SimHost, sim_state: SimState, services: ClientServices }` owns the client-side `SimHost` and exposes the three top-level fields as disjoint `&mut` borrows via `split_mut`. The tick path is split across three phases:

- `tick_sim()` — Phase 1, advances `&mut Universe + &mut SimState`, returns per-tick wire outputs. Cache-sync deltas are recorded in segment dirty/removed bitmaps as a side effect.
- `sync_render_caches()` — Phase 2, walks segment dirty/removed bitmaps + post-tick state and pushes deltas into `&mut ClientServices`. Borrows `&Universe + &mut SimState + &mut ClientServices`.
- `render_view()` — Phase 3, returns a `&self` view over the caches plus the universe.

**Constructors:**
- `NetworkedClient::new()` → starts in `AwaitingWelcome`, processes `ClientInput` events. The standard networked-mode constructor.
- `NetworkedClient::new_standalone()` → starts in `Running` directly, no welcome handshake. Test-only shim for exercising client-side behavior without a server. Real single-player should use `factory_host::ListenHost`.

### State Machine (Networked)

`ClientState` has three variants: `AwaitingWelcome` → (receive welcome) → `Running` (→ `Disconnected`).

`ReceiveWelcome` transitions straight to `Running` (it mirrors `assigned_worlds` into the local universe as placeholder worlds and emits `Ready`). Authoritative universe-tier state then arrives via `ReceiveUniverseContext` (+ the paired spatial context), and per-world state via subscribe-driven resync bundles.

### Mutation Request Flow

1. `client.world_mut(world).unwrap().mutations().request_segment(segment_id, ops)` → allocates `request_id`, emits `SendSegmentMutationRequest`. Commit semantics are best-effort per-op.
2. `ReceiveSegmentMutationScheduled` → matches `request_id`, queues for `apply_at_tick`, emits `SegmentMutationAccepted`.
3. At tick N: drain `scheduled_mutations`, apply to local universe, emit `SegmentMutationApplied` with `SegmentIdMappings`.

Or on rejection:
2. `ReceiveSegmentMutationRejected` → matches `request_id`, emits `SegmentMutationRejected`.

### ClientInput / ClientOutput

```
ClientInput                                    ClientOutput
├── ReceiveWelcome { assigned_worlds,          ├── Ready
│     initial_tick }                           ├── SendTickAck { tick }
├── ReceiveUniverseContext { context }         ├── SendSegmentMutationRequest(SegmentMutationRequest)
├── ReceiveSpatialUniverseContext { .. }       ├── SendWorldMutationRequest(WorldMutationRequest)
├── ReceiveWorldSnapshot { bundle }            ├── SendSpatialSegmentMutationRequest(..)
├── ReceiveSpatialWorldSnapshot { .. }         ├── SendCancelScheduledMutation(CancelScheduledMutation)
├── ReceiveResyncComplete {                    ├── SendSubscribeWorld(SubscribeWorld)
│     at_tick, worlds, assigned_worlds }       ├── SendUnsubscribeWorld(UnsubscribeWorld)
├── ReceiveTick { tick,                        ├── SegmentMutationAccepted { request_id, apply_at_tick }
│     segment_mutations_applied,               ├── SegmentMutationRejected { request_id, error }
│     world_mutations_applied,                 ├── SegmentMutationApplied(AppliedSegmentMutation)
│     world_checksums }                        ├── WorldMutationAccepted { request_id, apply_at_tick }
├── ReceiveSpatialTick { spatial }             ├── WorldMutationRejected { request_id, error }
├── ReceiveSegmentMutationScheduled(...)       ├── WorldMutationApplied(AppliedWorldMutation)
├── ReceiveSegmentMutationRejected(...)        ├── SpatialMutationAccepted { request_id, apply_at_tick }
├── ReceiveWorldMutationScheduled(...)         ├── SpatialMutationRejected { request_id, error }
├── ReceiveWorldMutationRejected(...)          ├── SpatialMutationApplied(..)
├── ReceiveSpatialSegmentMutationScheduled(..) ├── Cancelled { handle, reason }
├── ReceiveSpatialMutationRejected(..)         ├── PendingResultMismatch { .. }
├── ReceiveUniverseMutationScheduled(...)      ├── PendingOpFailedAtApply { .. }
├── ReceiveUniverseMutationApplied(...)        ├── WorldSubscriptionRejected { request_id, world_id, reason }
├── ReceiveCancelled(Cancelled)                ├── TickCompleted { tick }
├── ReceiveWorldSubscribed(WorldSubscribed)    └── RequestResync { at_tick, local_checksum, world_subset }
├── ReceiveSubscribeRejected(SubscribeRejected)
├── ReceiveWorldUnsubscribed(WorldUnsubscribed)
└── Disconnected
```

While `awaiting_resync == true`, the client buffers every state-mutating `ClientInput` (everything except the three resync-bundle variants + pure-rejection + welcome + disconnect). `ReceiveResyncComplete` drains the buffer in FIFO order.

### No opaque metadata channel

The wire carries mechanism only — ops, IDs, origin, scheduling ticks, and the `ScheduledMutationHandle`. There is no per-op or per-batch metadata field anywhere in the mutation or power-topology families; an earlier `operation_metadata: Vec<Option<Vec<u8>>>` channel was removed because it was pure passthrough (no in-tree producer, no consumer) and invited upper-layer state into factory-lib's pipeline. Game-specific payload (placement prefab id, player id for attribution, visuals) rides in the **upper layer's own envelope**, correlated with our wire entries by `ScheduledMutationHandle`. The handle is broadcast in every `SegmentMutationScheduled` / `AppliedSegmentMutation` / `Cancelled` (and power-topology siblings), so a consumer envelope can key off it without embedding factory-lib's wire inside its own. Same scope-boundary rationale that removed `apply_delay_fn` — see [scope-boundaries.md](scope-boundaries.md).

## ID Mappings

When mutations add entities, the server assigns actual IDs. `AppliedSegmentMutation::id_mappings` maps pending operation indices to `(actual_id, generation)` tuples, one per supported entity kind:

```rust
pub struct SegmentIdMappings {
    pub factories: Vec<(u16, FactoryId, u16)>,   // (pending_index, actual_id, generation)
    pub storages: Vec<(u16, StorageId, u16)>,
    pub routers: Vec<(u16, RouterId, u16)>,
    pub belts: Vec<(u16, BeltId, u16)>,
    pub slot_banks: Vec<(u16, SlotBankId, u16)>,
    pub fluid_nodes: Vec<(u16, FluidNodeId, u16)>,     // generation bumped on slot reuse
    pub fluid_tanks: Vec<(u16, FluidTankId, u16)>,
    pub fluid_sources: Vec<(u16, PassiveFluidSourceId, u16)>,
}
```

The `pending_index` is the 0-based index within the operations list for `Add*` operations of that kind. The `generation` is the per-array sidecar value at allocation time — clients cite it back on subsequent wire refs so `validate_wire_ops` can ABA-check.

`SegmentIdMappings` is built by `factory_protocol::mutation::build_id_mappings(&CommitResult)` — a pure function shared by the server's broadcast path and the client's local-apply mirror. The per-kind Vecs are sorted by `pending_index` on output so the structure is byte-identical across participants (the underlying `CommitResult.*_id_map` HashMaps use `RandomState` with process-local seeds, so raw iteration order is nondeterministic).

## Cross-batch refs

A submission can reference entities allocated by an earlier still-pending batch. Any `*IdRef` enum (`FactoryIdRef`, `BeltIdRef`, etc.) supports a `PendingInScheduled { handle, op_index }` variant; `BufferedNodeRef` carries parallel `ScheduledFactory` / `ScheduledStorage` / `ScheduledPort` variants.

At apply time every participant (server + every networked client) runs `factory_protocol::resolver::resolve_cross_batch_refs` against its own handle-mappings mirror before forwarding ops to the builder. The resolver rewrites `PendingInScheduled` refs to `Existing { id, generation }` in place; unresolvable refs surface as per-op `SegmentMutationErrorKind::UnresolvedHandle` failures and the containing op is filtered from the effective batch. Each participant then runs `collect_wire_validation_failures` to filter stale-generation refs — this pass is identical on server and client to preserve lockstep under slot-reuse races.

Handle-mapping retention is tick-based with a shared `LIVENESS_TIMEOUT_TICKS` window: entries older than that are unreachable (the originator, if any, would already be past the liveness timeout). The server's `gc_handle_index` and the client's `gc_handle_mappings` both call `factory_protocol::handle_retention_cutoff(current_tick)` so the windows match exactly.

Late-join / resync clients receive `WorldSnapshotBundle.handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>` on each per-world bundle, carrying terminal scope-typed mappings for every handle the world's `pending_segment_mutations` cite via cross-batch refs. The server scans pending batches with `factory_protocol::resolver::collect_referenced_handles` (inside `build_world_snapshot_bundle`) and ships only the reachable subset. The `AppliedMappings::Segment { segment_id, mappings }` variant lets the resolver enforce the same-segment cross-batch contract (§6.3 — `CrossSegmentRef` / `CrossScopeRef`). Without this, a resyncing client would `UnresolvedHandle` the first batch after snapshot while the server applied it cleanly — a guaranteed divergence.

**Consumer timing:** a client that wants to reference batch 1's entities via `PendingInScheduled { handle, op_index }` in batch 2 must wait for batch 1's `SegmentMutationScheduled` broadcast — that event delivers the server-allocated `handle` value. `validate_wire_ops` and `validate_power_topology_ops` skip `PendingInScheduled` refs entirely (resolver concern, not ingress concern), so submission itself is safe at that point. A client that additionally wants *local* confirmation that the handle will resolve can run `factory_protocol::resolver::resolve_cross_batch_refs` against its own `handle_mappings` mirror, but that mirror is only populated when batch 1 applies locally — at its `apply_at_tick`, which the server guarantees is `>= accepted_at_tick + min_apply_latency` (the lead-time floor, default 3), i.e. strictly later than the tick the `SegmentMutationScheduled` was accepted/broadcast. See [api-guide.md — Speculative / pre-submit validation](api-guide.md#speculative--pre-submit-validation) for the full ordering recipe.

## Listen-host deployment (`factory-host`)

`ListenHost` is a single-process deployment that hosts both the authoritative server and an in-process local client against one shared `Universe`. Single-player and multiplayer flow through the same server pipeline — there is no offline fast path that bypasses the authoritative tick.

### Loopback API

`ListenHost::tick` takes a `Vec<LocalClientRequest>` and returns a `Vec<LocalClientEvent>`:

```rust
pub enum LocalClientRequest {
    Mutation(SegmentMutationRequest),
    PowerTopology(WorldMutationRequest),
    SpatialMutation(SpatialSegmentMutationRequest),
    RequestResync { at_tick: Ticks, local_checksum: Option<u64> },
}

pub enum LocalClientEvent {
    TickCompleted { tick: Ticks },
    // Ambient observational family — the listen-host mirror of the
    // networked `ClientOutput` siblings (#217 SegmentDecompiled, #223 the
    // other three). Surfaced at the boundary so single-player UI feedback
    // is not lost to the deployment mode. See "Ambient event parity" below.
    SegmentDecompiled { segment: SegmentId, reason: DecompileReason },
    GhostBuildFailed { ghost_id: GhostId, reason: GhostBuildFailureReason },
    ConstructionDispatchAborted { ghost_id: GhostId, world: WorldId },
    CargoDropped { correlation: RequestId, station: SlotBankRef, item: ItemType, qty: u16 },
    SegmentMutationAccepted { request_id: u64, apply_at_tick: Ticks, handle: ScheduledMutationHandle },
    SegmentMutationRejected { request_id: u64, error: SegmentMutationErrorKind },
    SegmentMutationApplied(Box<AppliedSegmentMutation>),
    WorldMutationAccepted { request_id: u64, apply_at_tick: Ticks, handle: ScheduledMutationHandle },
    WorldMutationRejected { request_id: u64, error: WorldMutationErrorKind },
    WorldMutationApplied(Box<AppliedWorldMutation>),
    SpatialMutationAccepted { request_id: u64, apply_at_tick: Ticks, handle: ScheduledMutationHandle },
    SpatialMutationRejected { request_id: u64, error: SpatialMutationRejectionReason },
    SpatialMutationApplied(Box<AppliedSpatialSegmentMutation>),
    Cancelled { handle: ScheduledMutationHandle, reason: CancellationReason },
    PendingResultMismatch { request_id: u64, op_index: u32, predicted: OpPrediction, authoritative: OpResult },
    PendingOpFailedAtApply { request_id: u64, op_index: u32, failure: OperationFailureInfo },
}
```

Each `LocalClientRequest` variant maps 1:1 to a `ServerInput` under the reserved `LISTEN_HOST_LOCAL_CLIENT` handle. The returned events are the translation of server outputs addressed to the local client.

**Ambient event parity.** The observational family (`SegmentDecompiled`, `GhostBuildFailed`, `ConstructionDispatchAborted`, `CargoDropped`) is surfaced at the listen-host boundary as a first-class parity contract (#217 generalized by #223): a single-player embedder observes the same observational events a networked client does, so UI feedback — a compiled segment's compile→revert loop, a construction build failure, a dispatch abort, a dropped cargo — is not lost to the deployment mode. Two delivery mechanisms sit behind the one contract: the three construction/cargo events are drained from the per-client `SpatialTick` frame the authoritative encoder already built for every registered client (including the local one) in the `SendAddonTick` translator arm — surfacing only, no state application, since the shared universe is already authoritative — while `SegmentDecompiled` drains a universe-resident side channel once per tick. These are the only `LocalClientEvent`s with no corresponding `LocalClientRequest`; every other variant is an ack/reject/apply for a submitted request. In-process API, no wire version bump.

`ClientInput` is **deliberately NOT reused** at the listen-host boundary. Its variants (`ReceiveTick`, `ReceiveWelcome`, `ReceiveSegmentMutationScheduled`, `ReceiveUniverseContext`, `ReceiveWorldSnapshot`, `ReceiveResyncComplete`, …) all model "the server sent me something" — meaningless in a single-process loopback where the server's output feeds directly back in. Routing `ClientInput::ReceiveTick` through listen-host would double-tick the universe.

### `ListenHost::tick` sequence

1. **Stamp liveness** for the in-process local client at `universe.current_tick()`. The loopback never forgets to ack its own client.
2. **Forward requests** as `ServerInput` events through `server_view().process(...)`, collecting their outputs.
3. **Run the authoritative tick** via `ServerView::force_tick` (`tick_sim`). Cache-sync deltas land in segment dirty/removed bitmaps as a side effect.
4. **Sync render caches** via `NetworkedClient::sync_render_caches()` — walks segment bitmaps, post-tick executed/satisfaction state, and runs iterate-all sync (APBs, fluid pools). No local sim tick — the server already ran the authoritative tick in step 3.
5. **Translate server outputs** into `LocalClientEvent`s via an exhaustive match on `ServerOutput`. Adding a new `ServerOutput` variant upstream forces a compile-time decision about whether it's observable at the local-client boundary.

The in-process local client is registered under `factory_server::LISTEN_HOST_LOCAL_CLIENT = ClientHandle(u64::MAX)` — a reserved constant far from sequential test handles. `ListenHost::add_segment` / `insert_segment` mirror new segments onto the local client's assigned-segment list so gameplay `SegmentMutationRequest`s pass the server's ownership check without any explicit `AssignClient` plumbing.

Since listen-host shares memory between the server path and the client sidecar, checksum comparison always matches and `RequestResync` is only exercised by tests. The resync code path still flows through the loopback for parity with networked mode — the resync stream (`SendUniverseContext` / `SendWorldSnapshot` / `ResyncComplete`) emitted by the server is short-circuited at the translator for `LISTEN_HOST_LOCAL_CLIENT` because applying REPLACE against identical shared memory would be a no-op (and destructive in the universe-context case).

### Setup-time vs gameplay mutations

`ListenHost` exposes two families of methods:

- **Setup-time direct forwarders** (`add_segment`, `add_slot_limit_config`, `add_power_node`, `add_passive_generator`, `add_fluid_node`, …). These mutate the shared `Universe` directly. Appropriate for fixture construction before any gameplay starts. Under the copy-replication model this is where the initial shared state is built.
- **Gameplay mutations** (`LocalClientRequest::Mutation(...)` via `tick`). These route through the authoritative server pipeline the same way a networked client's `SegmentMutationRequest` would. Use this for anything the player does during gameplay — it is the only path that produces `SegmentMutationApplied` events and keeps the copy-replication model honest.

Mixing the two is allowed but should be intentional: setup-time mutators are for "build the starting universe," not for "the player placed a factory."

## Test Coverage

- **Protocol**: roundtrip tests for all `SegmentOp` variants, error types, messages
- **Server**: client management, mutation validation, liveness/resync split, `ClientRequestResync` handling (resync stream: `SendUniverseContext` + per-world `SendWorldSnapshot` + `ResyncComplete`), AwaitingResync ingress gating (`MutationErrorKind::AwaitingResync`)
- **Client**: networked mode (welcome → load → run), standalone mode, mutation request flow, checksum-driven resync emission
- **Integration** (`crates/factory-server/tests/client_server_integration.rs`): multi-client sync, mutations, snapshots, client-initiated resync recovery, liveness timeout
- **Listen-host** (`crates/factory-host/tests/listen_mode.rs`): loopback correctness, bitmap-driven cache sync, `SegmentMutationApplied` event observation, long-run liveness
- **Snapshot roundtrip**: snapshot serialization in factory-core
- **Determinism** (`crates/factory-drone/tests/execution/determinism.rs` + `crates/factory-drone/tests/world/determinism.rs`): `world_state_hash` stability + mutation detection + parallel-vs-sequential determinism. This is the per-commit enforcement of the copy-replication model's correctness contract.
