# Networking Architecture

Client-server networking for multiplayer factory simulation. Transport-agnostic — the embedding application handles socket I/O (QUIC, TCP, WebSocket, etc.).

## Crate Roles

| Crate | Role |
|-------|------|
| **factory-protocol** | Wire format: message types with rkyv serialization |
| **factory-server** | `FactorySubsystem` — authoritative simulation, mutation validation, drift detection |
| **factory-client** | `ClientSubsystem` — local simulation, mutation request/apply flow, render caches |

## Design Principles

1. **Server never waits on clients** — ticks regardless of client state (clients catch up or get resynced/disconnected)
2. **Construction delays absorb latency** — game layer configures per-mutation delay via `set_apply_delay()`, giving the network time to propagate
3. **Drone flights mask inter-segment latency** — flights take many ticks, arrival is deterministic
4. **Unified broadcast** — server broadcasts `MutationScheduled` to all clients (originator matches by `request_id` as ack, others treat as new event)
5. **Deterministic local simulation** — clients simulate their segments locally, only sync mutations and cross-segment drone flights

## Protocol Messages (`factory-protocol`)

### Client → Server

| Message | Purpose |
|---------|---------|
| `ClientHello` | Connection request with `requested_home_segment` and `protocol_version` |
| `ClientTickAck` | Acknowledges tick completion (`tick`) |
| `MutationRequest` | Requests mutation on a segment (`request_id`, `segment_id`, `operations: Vec<MutationOp>`, `operation_metadata`) |

### Server → Client

| Message | Purpose |
|---------|---------|
| `ServerWelcome` | Assigns segments and initial tick |
| `ServerTick` | Per-tick sync: `incoming_drone_flights`, `mutations_applied`, `mutations_scheduled`, `game_state_delta` |
| `MutationScheduled` | Broadcast: mutation accepted, apply at `apply_at_tick` |
| `MutationRejected` | Unicast to originator: mutation failed with `MutationErrorKind` |

### MutationOp Variants

Maps 1:1 to `SegmentMutation` API methods:

| Variant | Effect |
|---------|--------|
| `AddFactory { spec }` | Add factory |
| `AddStorage { spec }` | Add storage |
| `AddRouter { spec }` | Add router |
| `AddStation { spec }` | Add station |
| `AddEdge { spec }` | Add belt edge |
| `RemoveFactory { id, cascade }` | Remove factory (optionally cascade belts) |
| `RemoveStorage { id, cascade }` | Remove storage |
| `RemoveRouter { id, cascade }` | Remove router |
| `RemoveBelt { id }` | Remove belt |
| `SetFactoryRecipe { factory_id, recipe, ticks_per_cycle }` | Set recipe |
| `ClearFactoryRecipe { factory_id }` | Clear recipe |
| `ResizeFactoryBuffers { factory_id, target_inputs, target_outputs }` | Resize buffers |
| `SetFactoryRecipeWithBuffers { factory_id, recipe, ticks_per_cycle }` | Set recipe + auto-resize |
| `ConnectBeltToRouter { belt_id, belt_end, router_id, port_kind }` | Connect belt to router |
| `DisconnectBeltEnd { belt_id, belt_end }` | Disconnect belt |

### MutationErrorKind

| Variant | When |
|---------|------|
| `NodeNotFound` | Entity doesn't exist |
| `InvalidOperation` | Structurally invalid |
| `SegmentNotAssigned` | Client unauthorized for segment |
| `StaleReference` | Generation mismatch |
| `ConcurrentModification` | Overlapping pending mutations |
| `MutationFailed` | Internal segment error |

### World Snapshots

Initial sync and resync use `factory_core::WorldSnapshot` directly (not a protocol-level type). Contains all segments, power/fluid/drone networks, research state, and config registries. Serialized with rkyv.

## Server (`factory-server`)

### `FactorySubsystem`

Synchronous state machine. Processes `FactoryInput` events, emits `FactoryOutput` events.

**Constructor & config:**
- `new(world)` / `empty()`
- `set_apply_delay(fn)` — game-configurable mutation delay (default: 1 tick)

**Tick execution:**
- `try_tick()` — advance only if all clients acked (lockstep)
- `force_tick()` — advance regardless (single-player/debug)

**Client management:**
- `AssignClient` → emits `SendWelcome` + `SendWorldSnapshot` (with pending mutations)
- Per-client drift tracking (see below)

### Mutation Flow

```
Client                    Server                     All Clients
  |--- MutationRequest --->|                              |
  |                        | validate against projected   |
  |                        | state (current + pending)    |
  |                        |--- BroadcastMutationScheduled -->|
  |<--- MutationScheduled -------- (via broadcast) -------|
  |  (matches request_id   |                              |
  |   = our ack)           |                              |
  |                        |                              |
  |              ... ticks pass until apply_at_tick ...    |
  |                        |                              |
  |                        | apply mutation to world      |
  |                        |--- SendTick (mutations_applied) -->|
  |<--- mutations_applied -|-------- (via tick) ----------|
  |  apply to local world  |                    apply to local world
```

**Projected state validation**: Server clones the segment, replays all pending mutations for that segment in order, then applies the new mutation. This prevents accepting mutations that would fail at apply time.

### Drift Detection & Resync

Per-client sync state machine:

| State | Condition | Action |
|-------|-----------|--------|
| `Healthy` | drift ≤ 30 ticks | Normal operation |
| `Drifting` | drift > 30 ticks | Warning logged, no intervention |
| `NeedsResync` | drift > 300 ticks | Send `WorldSnapshot` to client |
| `AwaitingResync` | snapshot sent | Wait for any tick ack → `Healthy` |
| *(disconnect)* | 600 ticks since resync sent | Emit `DisconnectClient` |

### FactoryInput / FactoryOutput

```
FactoryInput                          FactoryOutput
├── ClientTickAck { client, tick }    ├── SendTick { client, tick, flights, mutations_applied, game_state_delta }
├── ClientDisconnected { client }     ├── SendWelcome { client, segments, initial_tick }
├── AssignClient { client, segments } ├── BroadcastMutationScheduled(MutationScheduled)
└── ClientMutation { client, req }    ├── SendWorldSnapshot { client, snapshot, pending_mutations }
                                      ├── RejectMutation { client, rejection }
                                      ├── DisconnectClient { client, reason }
                                      └── TickCompleted { tick }
```

## Client (`factory-client`)

### `ClientSubsystem`

Two modes:
- **Networked**: `new()` → starts in `AwaitingWelcome`, processes `ClientInput` events
- **Offline**: `new_offline()` → starts in `Running`, direct mutation via `mutate_segment()`

### State Machine (Networked)

`AwaitingWelcome` → (receive welcome) → `LoadingSegments` → (all loaded) → `Running`

Alternative path via world snapshot:
`AwaitingWelcome` → (receive welcome) → `LoadingSegments` → (receive snapshot) → `Running`

### Mutation Request Flow

1. `request_mutation(segment_id, ops, metadata)` → allocates `request_id`, emits `SendMutationRequest`
2. `ReceiveMutationScheduled` → matches `request_id`, queues for `apply_at_tick`, emits `MutationAccepted`
3. At tick N: drain `scheduled_mutations`, apply to local world, emit `MutationApplied` with `IdMappings`

Or on rejection:
2. `ReceiveMutationRejected` → matches `request_id`, emits `MutationRejected`

### ClientInput / ClientOutput

```
ClientInput                                    ClientOutput
├── ReceiveWelcome { segments, initial_tick }  ├── NeedSegment { segment_id }
├── LoadSegment { segment_id, segment }        ├── Ready
├── ReceiveTick { tick, flights, applied }     ├── SendTickAck { tick }
├── ReceiveMutationScheduled(MutationScheduled)├── SendMutationRequest(MutationRequest)
├── ReceiveMutationRejected(MutationRejected)  ├── MutationAccepted { request_id, apply_at_tick }
├── ReceiveWorldSnapshot { snapshot, pending } ├── MutationRejected { request_id, error }
└── Disconnected                               ├── MutationApplied(AppliedMutation)
                                               └── TickCompleted { tick }
```

### Opaque Metadata

`operation_metadata: Vec<Option<Vec<u8>>>` travels alongside `operations` in all mutation messages. The core protocol passes it through without interpreting. Game layer uses it for positions, visuals, scores, etc. Indexed parallel to the operations list.

## ID Mappings

When mutations add entities, the server assigns actual IDs. `AppliedMutation::id_mappings` maps pending operation indices to actual entity IDs:

```rust
IdMappings {
    factories: Vec<(u32, FactoryId)>,  // (pending_index, actual_id)
    storages: Vec<(u32, StorageId)>,
    routers: Vec<(u32, RouterId)>,
    belts: Vec<(u32, BeltId)>,
}
```

The `pending_index` is the 0-based index within the operations list for add operations of that type. Clients use this to update their local references.

## Test Coverage

- **Protocol**: 20 roundtrip tests (all MutationOp variants, error types, messages)
- **Server**: 30+ tests (client management, mutation validation, drift detection)
- **Client**: 20+ tests (networked mode, offline mode, mutation handling)
- **Integration**: 6 tests (multi-client sync, mutations, snapshots, drift)
- **Snapshot roundtrip**: 7 tests in factory-core
