# Networking Architecture

Client-server networking for multiplayer factory simulation. Transport-agnostic — the embedding application handles socket I/O (QUIC, TCP, WebSocket, etc.).

## Replication model: deterministic copy replication

`factory-lib` runs on a **deterministic copy-replication** model:

- The **server** holds an authoritative `Universe` and ticks it forward.
- Each **client** holds a local *copy* of its assigned `World`(s) (a World is a power-closed segment group within the Universe) and ticks them forward **independently** using the same deterministic simulation.
- The only traffic the server streams per-tick is the payload a client **cannot** compute locally: cross-segment drone arrivals, mutation broadcasts (accept / reject), and periodic per-World checksums (`world_checksums: Vec<(WorldId, u64)>`) for desync detection.
- All gameplay changes to the universe go through **mutations**. Clients submit `SegmentMutationRequest`s; the server validates, schedules, and broadcasts them back for all clients (including the originator) to apply at a known future `apply_at_tick`.

This is the classical lockstep/RTS model: both sides compute the same sequence of universe states from the same initial snapshot plus the same ordered mutation stream. The checksum is the backstop — determinism is now a **protocol contract**, not just a design philosophy. The existing `world_state_hash_determinism_*` tests in `crates/factory-core/tests/execution/determinism.rs` enforce it per commit.

## Crate Roles

| Crate | Role |
|-------|------|
| **factory-protocol** | Wire format: message types with rkyv serialization |
| **factory-server** | `ServerSubsystem` / `DedicatedServer` — authoritative simulation, mutation validation, liveness enforcement, client-initiated resync handling |
| **factory-client** | `SimState` / `NetworkedClient` — local simulation, mutation request flow, render caches, checksum-driven desync detection |
| **factory-host** | `ListenHost` — single-process listen-host deployment hosting an in-process local client via a loopback |

## Design Principles

1. **Server never waits on clients** — ticks regardless of client state. A client that can't keep up asks for a resync; a client that goes silent gets disconnected by the liveness timeout.
2. **Min-apply-latency floor absorbs latency** — server-wide `set_min_apply_latency(Option<Ticks>)`. Floor applies uniformly to both wire families; upper layers that want per-mutation variable delays (construction drones, timed events) inject via the server-origin primitive `schedule_server_mutation` with their own delay.
3. **Drone flights mask inter-segment latency** — flights take many ticks, arrival is deterministic. Drones are the only cross-segment traffic the server has to stream each tick.
4. **Unified broadcast** — server broadcasts `SegmentMutationScheduled` to all clients with an `origin: Client(ClientId) | Server` tag. Originator matches by `request_id` and treats it as its own ack; other clients queue the entry by `handle` for deterministic apply at `apply_at_tick`. Server-origin entries have no `request_id` to ack.
5. **Deterministic local simulation** — clients simulate their assigned segments locally. The per-tick stream carries drone arrivals, mutation broadcasts, and the periodic checksum — not per-entity state deltas.
6. **Client-initiated resync** — the server never speculates about drift-based snapshot delivery. Clients notice a checksum mismatch against the server's broadcast, emit `RequestResync`, and the server responds with a fresh `UniverseSnapshot`.
7. **Liveness is a single hard timeout** (`LIVENESS_TIMEOUT_TICKS`, defined in `factory-protocol`, currently 480 ticks = 15s @ 32 TPS). Healthy and AwaitingResync clients share the same drift check; snapshot delivery resets `acked_tick = current` so the resyncing client gets a fresh window.

## Protocol Messages (`factory-protocol`)

### Client → Server

| Message | Purpose |
|---------|---------|
| `ClientHello` | Connection request with `requested_home_segment` and `protocol_version` |
| `ClientTickAck` | Acknowledges tick completion (`tick`). Used by the server as the liveness signal. |
| `SegmentMutationRequest` | Requests mutation on a segment (`request_id`, `segment_id`, `operations: Vec<SegmentOp>`). Commit semantics are best-effort per-op; per-op failures surface in `AppliedSegmentMutation::operation_failures`. |
| `WorldMutationRequest` | Requests world-scoped power-topology ops (connect / disconnect / attach / detach). Parallel to `SegmentMutationRequest` for the world-scoped wire family. |
| `CancelScheduledMutation` | Asks the server to withdraw a scheduled entry by `handle` before its `apply_at_tick`. Best-effort (no ack); if the handle already applied or never existed, the server drops the message silently. Emitted client-side via `WorldMutator::cancel(request_id)`, which resolves the local request id to its server-allocated handle through `request_to_handle` bookkeeping. |
| `ClientRequestResync` | Client notices a `world_checksums` mismatch and asks the server to ship a fresh `UniverseSnapshot`. Carries `at_tick` and `local_checksum` for diagnostics. |

### Server → Client

| Message | Purpose |
|---------|---------|
| `ServerWelcome` | Assigns segments and initial tick |
| `ServerTick` | Per-tick sync: `drone_outputs` (per-segment-targeted cargo / returns / dispatches / pickups / demand-expirations, filtered to client's owned segments and stamped with a `wire_seq` for old-message rejection — see [`drone-subsystem.md`](drone-subsystem.md) §5-§6), `segment_mutations_applied`, `segment_mutations_scheduled`, power-topology mirrors, and `world_checksums: Vec<(WorldId, u64)>` (populated every `CHECKSUM_INTERVAL_TICKS` ticks, empty otherwise). Cancels are NOT bundled into the per-tick envelope — they ride on the standalone `Cancelled` broadcast (one wire path, no risk of producer/consumer drift). *(Today the field is named `incoming_drone_flights: Vec<DroneFlightSchedule>` and carries a per-tick projection of in-flight drones; Phase 1.5 replaces it with the segment-targeted `DroneSegmentOutputs` envelope described above and bumps `PROTOCOL_VERSION`.)* |
| `SegmentMutationScheduled` | Broadcast: mutation accepted (or server-origin-injected), apply at `apply_at_tick`. Carries `handle: ScheduledMutationHandle` (unique across both wire families) and `origin: ScheduledMutationOrigin::{Client(ClientId), Server}`. |
| `WorldMutationScheduled` | World-scoped sibling of `SegmentMutationScheduled`. Same `handle` + `origin` fields. |
| `Cancelled` | Broadcast: a scheduled entry was cancelled before its `apply_at_tick` (or its server-side apply returned `Err` for a server-origin entry). Carries `handle` + `reason: CancellationReason::{ServerRequested, ClientRequested, ApplyFailed}`. Shared across both wire families (handle identifies the family). The `ApplyFailed` variant is a desync-detection / debug breadcrumb — clients discover apply failures locally via their own deterministic `commit_segment_batch` call; the broadcast is belt-and-suspenders. |
| `SegmentMutationRejected` | Unicast to originator: mutation failed with `SegmentMutationErrorKind` |
| `UniverseSnapshot` (delivered via `SendUniverseSnapshot`) | Full-universe payload sent in response to `ClientHello` (initial sync) or `ClientRequestResync` (recovery) |

### SegmentOp Variants

Maps 1:1 to `SegmentMutationBatch` queued-op methods (also reachable through `SegmentMutation` via `Deref`). The shared executor `apply_ops_to_batch(&mut SegmentMutationBatch, &[SegmentOp])` walks a wire batch and replays it against a builder; `apply_ops_to_mutation(&mut SegmentMutation, ...)` is a thin compat wrapper for closure-form callers.

Field types use `*IdRef` wire references (generation-validated at ingress) unless noted. Canonical definition: [`crates/factory-core/src/world/wire_ops.rs`](../../crates/factory-core/src/world/wire_ops.rs).

| Variant | Effect |
|---------|--------|
| `AddFactory { spec }` | Add factory |
| `AddStorage { spec }` | Add storage |
| `AddRouter { spec }` | Add router |
| `AddStation { spec }` | Add station |
| `AddEdge { spec }` | Add belt edge |
| `RemoveFactory { factory, cascade }` | Remove factory (optionally cascade belts) |
| `RemoveStorage { storage, cascade }` | Remove storage |
| `RemoveRouter { router, cascade }` | Remove router |
| `RemoveStation { station, cascade }` | Remove station (cascades every slot) |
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

### Universe Snapshots

Initial sync and resync use `factory_core::UniverseSnapshot` directly (not a protocol-level type). Contains all segments, power/fluid/drone networks, research state, and config registries. Serialized with rkyv. The snapshot is shipped in response to `ClientHello` (join flow) or `ClientRequestResync` (recovery flow) — it is never pushed speculatively.

### `wire_seq` — old-message rejection (drone subsystem only)

The drone-output envelope (`ServerTick.drone_outputs`, post-Phase-1.5) carries a per-message `wire_seq: u32`, stamped at server-side emission from a single per-universe monotonic counter. Clients hold a single `last_applied_wire_seq: u32` cursor in `SimState` and drop any envelope message whose `wire_seq <= cursor`. The cursor is rebuilt from `snapshot.wire_seq` on resync.

**Scope: replay rejection only.** `wire_seq` is *not* a message identifier (the existing `RequestId` is the demand identifier), *not* a routing key (`SegmentId` is), *not* an in-flight reordering buffer (the embedder's transport must provide in-order delivery within a stream). The cursor relies on strict monotonicity and nothing else; treating `wire_seq` as anything else introduces design pressure the cursor wasn't built for and breaks under partial-world subscription (where each client sees only a sparse subset of the global emission stream).

ABA on segment slots is a separate concern — handled at the routing layer via the `SegmentId { index, generation }` field. Per-segment cursor bookkeeping is unnecessary; see [`drone-subsystem.md`](drone-subsystem.md) §6 for the full discussion.

Other wire families (segment / world mutations) do not carry `wire_seq`. They use `ScheduledMutationHandle` (allocated server-side, broadcast in `*MutationScheduled`) for unique identity and the `apply_at_tick` mechanism for ordering — replay is handled by the deterministic apply path's idempotence on already-applied handles.

## Server (`factory-server`)

### `ServerSubsystem` + `DedicatedServer`

Synchronous state machine. `DedicatedServer { host: SimHost, server: ServerSubsystem }` owns the authoritative `SimHost` and bundles the server sidecar. `ServerSubsystem` on its own does *not* own a `Universe` — it is a sidecar whose methods act on a `&mut Universe` borrowed through a transient `ServerView<'a>`. This is what makes the `factory-host::ListenHost` loopback possible: both the client and the server sidecars operate on the same externally-owned `Universe`.

**Constructors:**
- `DedicatedServer::new(universe)` / `empty()` — standard authoritative server
- `ServerSubsystem::new_bare()` — bare sidecar for `ListenHost` to drive against an externally-owned `Universe`

**Config:**
- `DedicatedServer::set_min_apply_latency(floor)` / `ServerSubsystem::set_min_apply_latency(floor)` — server-wide apply-latency floor (default: `None` → auto, today meaning 1 tick; future RTT-observed). Applies uniformly to both wire families.

**Server-origin scheduling:**
- `DedicatedServer::schedule_server_mutation(world_id, segment, ops, delay)` → `Result<(ScheduledMutationHandle, Vec<ServerOutput>), ScheduleError>` — inject a scheduled mutation with caller-chosen delay (clamped up against the floor). Upper-layer game rules (construction drones, NPC actions, timed events) use this instead of routing through a synthetic client. Returns a handle the caller can later pass to `cancel_scheduled`.
- `DedicatedServer::schedule_server_power_topology(...)` — sibling for the world-scoped wire family.
- `DedicatedServer::cancel_scheduled(handle)` — withdraw a scheduled entry (segment or power-topology) before its `apply_at_tick`. Emits `BroadcastCancelled` on success; `CancelError::NotFound` if the handle is unknown OR already applied (storage cannot distinguish drained-past-apply from never-existed; both collapse to the same variant).

**Tick execution:**
- `try_tick()` — advance only if all clients acked (lockstep)
- `force_tick()` — advance regardless (single-player/debug)

Cache sync between server-applied commits and client-side observation flows through segment dirty/removed bitmaps, not through tick callbacks. `ListenHost` walks those bitmaps in step 4 of its tick sequence (`NetworkedClient::sync_render_caches`); networked clients receive equivalent state via the broadcast `AppliedSegmentMutation` / `SendTick` outputs.

**Client management:**
- `AssignClient { client, worlds: Vec<WorldId> }` → server resolves each world's segments, emits `SendWelcome { assigned_segments, ... }` + `SendUniverseSnapshot` (with pending mutations). Inserts the client into the registry with `sync_state = Healthy` and `acked_tick = current`.
- `ClientRequestResync` → emits `SendUniverseSnapshot` (with pending mutations for the client's assigned segments), transitions to `AwaitingResync`.
- Liveness timeout → emits `DisconnectClient` when `current - acked_tick > LIVENESS_TIMEOUT_TICKS` regardless of `sync_state`. Snapshot delivery resets `acked_tick = current` so an `AwaitingResync` client gets a fresh window to apply the snapshot and ack.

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
- **`awaiting_resync: bool`** (modelled as `ClientSyncState::AwaitingResync`) — transient recovery flag set when the server has shipped a snapshot in response to a `ClientRequestResync`. Cleared on the next ack post-snapshot.

The state enum has exactly two variants:

| State | Condition | Action |
|-------|-----------|--------|
| `Healthy` | No resync in flight | Normal operation. Disconnect if `current - acked_tick > LIVENESS_TIMEOUT_TICKS`. |
| `AwaitingResync` | Server shipped a snapshot in response to `ClientRequestResync` | Wait for any ack → `Healthy`. Disconnect under the same `LIVENESS_TIMEOUT_TICKS` drift formula — snapshot send reset `acked_tick = current`, so the grace window restarts at snapshot time. |

The server does not speculate about when a client needs resync. The client knows better — only the client has the actual local state to hash — and signals via `ClientRequestResync`.

### Desync detection via `world_checksums`

On every `CHECKSUM_INTERVAL_TICKS`-th tick (currently `32`, defined in `factory_core::CHECKSUM_INTERVAL_TICKS`), the server computes a per-World checksum for each assigned world and embeds the `Vec<(WorldId, u64)>` in every outgoing `ServerTick.world_checksums`. Clients hash their local world(s) after `tick_sim` and compare against the broadcast:

- Match → nothing happens; the client is deterministically in sync.
- Mismatch on any World → the client emits `ClientOutput::RequestResync { at_tick, local_checksum }`. The game layer forwards it to the server as `ClientRequestResync { world, at_tick, local_checksum }`. The server ships a fresh `UniverseSnapshot` + the pending-mutation subset for the client's assigned segments, and marks the client `AwaitingResync`. The next ack after the client applies the snapshot transitions it back to `Healthy`.

Client-side rate-limit: after emitting a `RequestResync`, the client sets an internal `awaiting_resync` flag and suppresses further resync outputs until the snapshot arrives. This prevents a persistent desync from spamming the server every cadence tick. The fallback if the snapshot never arrives is the unified `LIVENESS_TIMEOUT_TICKS` drift timeout — snapshot send resets `acked_tick = current`, so a client that never acks after that will disconnect on the same drift formula as any silent client.

**Faster drift detection via id_mappings cross-check**: each `AppliedSegmentMutation` carries its `handle`, and the client compares the authoritative `id_mappings` against the entry it locally populated in `handle_mappings` at apply time. A mismatch is a certain lockstep divergence and triggers `RequestResync` immediately, without waiting for the next `CHECKSUM_INTERVAL_TICKS` cadence. Catches drift ≤1 tick after the offending batch applies instead of ≤32.

Today the single default World lets the server compute `Universe::state_hash()` once and emit a single-entry vec. When multi-World support lands, checksums become per-World hashes computed from each `World`'s segments + power state. Drone state is Universe-level and excluded from per-World checksums (server broadcasts drone arrivals explicitly via `incoming_drone_flights`).

### ServerInput / ServerOutput

```
ServerInput                             ServerOutput
├── ClientTickAck { client, tick }       ├── SendTick { client, tick, flights, segment_mutations_applied, ..., world_checksums }
├── ClientDisconnected { client }        ├── SendWelcome { client, segments, initial_tick }
├── AssignClient { client, worlds }      ├── BroadcastSegmentMutationScheduled(SegmentMutationScheduled)
├── ClientMutation { client, req }       ├── BroadcastCancelled(Cancelled)
├── ClientPowerTopology { client, req }  ├── SendUniverseSnapshot { client, snapshot, pending_segment_mutations,
├── ClientCancelScheduledMutation {      │     pending_world_mutations, handle_id_mappings }
│     client, cancel }                   ├── RejectMutation { client, rejection }
└── ClientRequestResync {                ├── RejectPowerTopology { client, rejection }
      client, world, at_tick,            ├── DisconnectClient { client, reason }
      local_checksum }                   └── TickCompleted { tick }
```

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

`AwaitingWelcome` → (receive welcome) → `LoadingSegments` → (all loaded) → `Running`

Alternative path via universe snapshot:
`AwaitingWelcome` → (receive welcome) → `LoadingSegments` → (receive snapshot) → `Running`

### Mutation Request Flow

1. `client.world_mut(world).unwrap().mutations().request_segment(segment_id, ops)` → allocates `request_id`, emits `SendSegmentMutationRequest`. Commit semantics are best-effort per-op.
2. `ReceiveSegmentMutationScheduled` → matches `request_id`, queues for `apply_at_tick`, emits `SegmentMutationAccepted`.
3. At tick N: drain `scheduled_mutations`, apply to local universe, emit `SegmentMutationApplied` with `SegmentIdMappings`.

Or on rejection:
2. `ReceiveSegmentMutationRejected` → matches `request_id`, emits `SegmentMutationRejected`.

### ClientInput / ClientOutput

```
ClientInput                                    ClientOutput
├── ReceiveWelcome { segments, initial_tick }  ├── NeedSegment { segment_id }
├── LoadSegment { segment_id, segment }        ├── Ready
├── ReceiveTick { tick, flights, applied,      ├── SendTickAck { tick }
│     world_mutations_applied, world_checksums }├── SendSegmentMutationRequest(SegmentMutationRequest)
├── ReceiveSegmentMutationScheduled(SegmentMutationScheduled)├── SegmentMutationAccepted { request_id, apply_at_tick }
├── ReceiveSegmentMutationRejected(SegmentMutationRejected)  ├── SegmentMutationRejected { request_id, error }
├── ReceiveWorldMutationScheduled(...)         ├── SegmentMutationApplied(AppliedSegmentMutation)  // carries handle
├── ReceiveWorldMutationRejected(...)          ├── WorldMutationApplied(...)
├── ReceiveCancelled(Cancelled)├── Cancelled { handle, reason }
├── ReceiveUniverseSnapshot {                  ├── TickCompleted { tick }
│     snapshot, pending_segment_mutations,              └── RequestResync { at_tick, local_checksum }
│     pending_world_mutations,
│     handle_id_mappings }
└── Disconnected
```

### No opaque metadata channel

The wire carries mechanism only — ops, IDs, origin, scheduling ticks, and the `ScheduledMutationHandle`. There is no per-op or per-batch metadata field anywhere in the mutation or power-topology families; an earlier `operation_metadata: Vec<Option<Vec<u8>>>` channel was removed because it was pure passthrough (no in-tree producer, no consumer) and invited upper-layer state into factory-lib's pipeline. Game-specific payload (placement prefab id, player id for attribution, visuals) rides in the **upper layer's own envelope**, correlated with our wire entries by `ScheduledMutationHandle`. The handle is broadcast in every `SegmentMutationScheduled` / `AppliedSegmentMutation` / `Cancelled` (and power-topology siblings), so a consumer envelope can key off it without embedding factory-lib's wire inside its own. Same scope-boundary rationale that removed `apply_delay_fn` in Phase 8 — see [scope-boundaries.md](scope-boundaries.md).

## ID Mappings

When mutations add entities, the server assigns actual IDs. `AppliedSegmentMutation::id_mappings` maps pending operation indices to `(actual_id, generation)` tuples, one per supported entity kind:

```rust
pub struct SegmentIdMappings {
    pub factories: Vec<(u16, FactoryId, u16)>,   // (pending_index, actual_id, generation)
    pub storages: Vec<(u16, StorageId, u16)>,
    pub routers: Vec<(u16, RouterId, u16)>,
    pub belts: Vec<(u16, BeltId, u16)>,
    pub stations: Vec<(u16, StationId, u16)>,
    pub fluid_nodes: Vec<(u16, FluidNodeId, u16)>,     // generation always 0 today
    pub fluid_tanks: Vec<(u16, FluidTankId, u16)>,
    pub fluid_sources: Vec<(u16, PassiveFluidSourceId, u16)>,
}
```

The `pending_index` is the 0-based index within the operations list for `Add*` operations of that kind. The `generation` is the per-array sidecar value at allocation time — clients cite it back on subsequent wire refs so `validate_wire_ops` can ABA-check.

`SegmentIdMappings` is built by `factory_protocol::mutation::build_id_mappings(&CommitResult)` — a pure function shared by the server's broadcast path and the client's local-apply mirror. The per-kind Vecs are sorted by `pending_index` on output so the structure is byte-identical across participants (the underlying `CommitResult.*_id_map` HashMaps use `RandomState` with process-local seeds, so raw iteration order is nondeterministic).

## Cross-batch refs

A submission can reference entities allocated by an earlier still-pending batch. Any `*IdRef` enum (`FactoryIdRef`, `BeltIdRef`, etc.) supports a `PendingInScheduled { handle, op_index }` variant; `BufferedNodeRef` carries parallel `ScheduledFactory` / `ScheduledStorage` / `ScheduledStationSlot` variants.

At apply time every participant (server + every networked client) runs `factory_protocol::resolver::resolve_cross_batch_refs` against its own handle-mappings mirror before forwarding ops to the builder. The resolver rewrites `PendingInScheduled` refs to `Existing { id, generation }` in place; unresolvable refs surface as per-op `SegmentMutationErrorKind::UnresolvedHandle` failures and the containing op is filtered from the effective batch. Each participant then runs `collect_wire_validation_failures` to filter stale-generation refs — this pass is identical on server and client to preserve lockstep under slot-reuse races.

Handle-mapping retention is tick-based with a shared `LIVENESS_TIMEOUT_TICKS` window: entries older than that are unreachable (the originator, if any, would already be past the liveness timeout). The server's `gc_handle_index` and the client's `gc_handle_mappings` both call `factory_protocol::handle_retention_cutoff(current_tick)` so the windows match exactly.

Late-join / resync clients receive `SendUniverseSnapshot.handle_id_mappings: Vec<(ScheduledMutationHandle, AppliedMappings)>` carrying terminal scope-typed mappings for every handle their `pending_segment_mutations` cite via cross-batch refs. The server scans pending batches with `factory_protocol::resolver::collect_referenced_handles` and ships only the reachable subset. The `AppliedMappings::Segment { segment_id, mappings }` variant lets the resolver enforce the same-segment cross-batch contract (§6.3 — `CrossSegmentRef` / `CrossScopeRef`). Without this, a resyncing client would `UnresolvedHandle` the first batch after snapshot while the server applied it cleanly — a guaranteed divergence.

**Consumer timing:** a client that wants to reference batch 1's entities via `PendingInScheduled { handle, op_index }` in batch 2 must wait for batch 1's `SegmentMutationScheduled` broadcast — that event delivers the server-allocated `handle` value. `validate_wire_ops` and `validate_power_topology_ops` skip `PendingInScheduled` refs entirely (resolver concern, not ingress concern), so submission itself is safe at that point. A client that additionally wants *local* confirmation that the handle will resolve can run `factory_protocol::resolver::resolve_cross_batch_refs` against its own `handle_mappings` mirror, but that mirror is only populated when batch 1 applies locally — one tick later than the `SegmentMutationScheduled` ack. See [api-guide.md — Speculative / pre-submit validation](api-guide.md#speculative--pre-submit-validation) for the full ordering recipe.

## Listen-host deployment (`factory-host`)

`ListenHost` is a single-process deployment that hosts both the authoritative server and an in-process local client against one shared `Universe`. Single-player and multiplayer flow through the same server pipeline — there is no offline fast path that bypasses the authoritative tick.

### Loopback API

`ListenHost::tick` takes a `Vec<LocalClientRequest>` and returns a `Vec<LocalClientEvent>`:

```rust
pub enum LocalClientRequest {
    Mutation(SegmentMutationRequest),
    PowerTopology(WorldMutationRequest),
    RequestResync { at_tick: Ticks, local_checksum: u64 },
}

pub enum LocalClientEvent {
    TickCompleted { tick: Ticks },
    SegmentMutationAccepted { request_id: u64, apply_at_tick: Ticks },
    SegmentMutationRejected { request_id: u64, error: SegmentMutationErrorKind },
    SegmentMutationApplied(Box<AppliedSegmentMutation>),
    WorldMutationAccepted { request_id: u64, apply_at_tick: Ticks },
    WorldMutationRejected { request_id: u64, error: WorldMutationErrorKind },
    WorldMutationApplied(Box<AppliedWorldMutation>),
    Cancelled { handle: ScheduledMutationHandle, reason: CancellationReason },
}
```

Each `LocalClientRequest` variant maps 1:1 to a `ServerInput` under the reserved `LISTEN_HOST_LOCAL_CLIENT` handle. The returned events are the translation of server outputs addressed to the local client.

`ClientInput` is **deliberately NOT reused** at the listen-host boundary. Its variants (`ReceiveTick`, `ReceiveWelcome`, `ReceiveSegmentMutationScheduled`, `ReceiveUniverseSnapshot`, `LoadSegment`, `Disconnected`) all model "the server sent me something" — meaningless in a single-process loopback where the server's output feeds directly back in. Routing `ClientInput::ReceiveTick` through listen-host would double-tick the universe.

### `ListenHost::tick` sequence

1. **Stamp liveness** for the in-process local client at `universe.current_tick()`. The loopback never forgets to ack its own client.
2. **Forward requests** as `ServerInput` events through `server_view().process(...)`, collecting their outputs.
3. **Run the authoritative tick** via `ServerView::force_tick` (`tick_sim`). Cache-sync deltas land in segment dirty/removed bitmaps as a side effect.
4. **Sync render caches** via `NetworkedClient::sync_render_caches()` — walks segment bitmaps, post-tick executed/satisfaction state, and runs iterate-all sync (APBs, fluid pools). No local `Universe::run` — the server already ran it in step 3.
5. **Translate server outputs** into `LocalClientEvent`s via an exhaustive match on `ServerOutput`. Adding a new `ServerOutput` variant upstream forces a compile-time decision about whether it's observable at the local-client boundary.

The in-process local client is registered under `factory_server::LISTEN_HOST_LOCAL_CLIENT = ClientHandle(u64::MAX)` — a reserved constant far from sequential test handles. `ListenHost::add_segment` / `insert_segment` mirror new segments onto the local client's assigned-segment list so gameplay `SegmentMutationRequest`s pass the server's ownership check without any explicit `AssignClient` plumbing.

Since listen-host shares memory between the server path and the client sidecar, checksum comparison always matches and `RequestResync` is only exercised by tests. The resync code path still flows through the loopback for parity with networked mode — the shipped `UniverseSnapshot` from the server is swallowed by the translator because applying it against identical memory would be a no-op.

### Setup-time vs gameplay mutations

`ListenHost` exposes two families of methods:

- **Setup-time direct forwarders** (`add_segment`, `add_slot_limit_config`, `add_power_node`, `add_passive_generator`, `add_fluid_node`, …). These mutate the shared `Universe` directly. Appropriate for fixture construction before any gameplay starts. Under the copy-replication model this is where the initial shared state is built.
- **Gameplay mutations** (`LocalClientRequest::Mutation(...)` via `tick`). These route through the authoritative server pipeline the same way a networked client's `SegmentMutationRequest` would. Use this for anything the player does during gameplay — it is the only path that produces `SegmentMutationApplied` events and keeps the copy-replication model honest.

Mixing the two is allowed but should be intentional: setup-time mutators are for "build the starting universe," not for "the player placed a factory."

## Test Coverage

- **Protocol**: roundtrip tests for all `SegmentOp` variants, error types, messages
- **Server**: client management, mutation validation, liveness/resync split, `ClientRequestResync` handling, snapshot build, rate limiting
- **Client**: networked mode (welcome → load → run), standalone mode, mutation request flow, checksum-driven resync emission
- **Integration** (`crates/factory-server/tests/client_server_integration.rs`): multi-client sync, mutations, snapshots, client-initiated resync recovery, liveness timeout
- **Listen-host** (`crates/factory-host/tests/listen_mode.rs`): loopback correctness, bitmap-driven cache sync, `SegmentMutationApplied` event observation, long-run liveness
- **Snapshot roundtrip**: snapshot serialization in factory-core
- **Determinism** (`crates/factory-core/tests/execution/determinism.rs`): `world_state_hash` stability + mutation detection + parallel-vs-sequential determinism. This is the per-commit enforcement of the copy-replication model's correctness contract.
