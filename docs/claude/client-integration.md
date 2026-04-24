# Client Integration Guide

Developer-facing reference for embedding `factory-lib` in a game engine. Covers the two supported deployment modes, the game-loop shape for each, and the client-side surfaces for rendering, mutation submission, and event handling.

This doc is the entry point. It keeps things narrow enough to read end-to-end; deeper material lives in the cross-references below.

| If you want to understand… | Read |
|---|---|
| The full API method list | [`api-guide.md`](api-guide.md) |
| Which facade has which borrow, and why | [`client-facades.md`](client-facades.md) |
| The wire protocol and message shapes | [`networking.md`](networking.md) |
| Why the design looks the way it does (determinism, apply-at-tick, no client-side prediction) | [`multiplayer.md`](multiplayer.md) |
| What the library does NOT do (e.g. no renderer, no collision, no metadata channel) | [`scope-boundaries.md`](scope-boundaries.md) |
| Pre-submit validation and cross-batch refs | [`api-guide.md`](api-guide.md) (§ Speculative / pre-submit validation) |

## Deployment modes

`factory-lib` supports exactly two client deployment shapes. Pick one per process:

| Mode | Type | When to use |
|---|---|---|
| **Local (networked)** client | `factory_client::NetworkedClient` | Multiplayer client connecting to a remote authoritative server over the game's transport (QUIC, TCP, WebSocket, …). |
| **Listen host** (client-is-server) | `factory_host::ListenHost` | Single-player, or "host your own session" where the server runs in the same process as one of the players. |

Both exercise the same authoritative server pipeline. There is no "offline fast path" that bypasses the server — single-player looks identical to multiplayer from the simulation's perspective. This is deliberate (see [`multiplayer.md`](multiplayer.md)).

If you want to host remote clients alongside a local player, you wrap `ListenHost` with your own transport layer and expose the server's wire path to remote connections. That transport glue is out of scope for this library (see [`scope-boundaries.md`](scope-boundaries.md)).

## How the pieces fit

Both modes are compositions of three pieces from three crates, with `factory-core::SimHost` as the sole `Universe` owner:

```
factory-core:    Universe  ─  SimHost          (single owner of Universe, hands out &mut via views)

factory-client:  ClientSubsystem               (bare: caches, request bookkeeping, state machine)
                 ClientView<'a> { &mut Universe, &mut ClientSubsystem }

factory-server:  ServerSubsystem               (bare: client registry, pending mutations, handle index)
                 ServerView<'a>  { &mut Universe, &mut ServerSubsystem }

Deployments:
  NetworkedClient = SimHost + ClientSubsystem                  (remote-client)
  DedicatedServer = SimHost + ServerSubsystem                  (headless server)
  ListenHost      = NetworkedClient + ServerSubsystem (bare)   (single-process, shared SimHost)
```

Only one subsystem holds `&mut Universe` at any instant; the view types enforce this at compile time (no locks). `ListenHost::tick` alternates ownership — forward requests through a `ServerView`, run the authoritative tick, then drain buffered commits into a `ClientView` to sync caches. No tick logic is duplicated; listen-host is pure composition.

## Mental model: four jobs per frame

Regardless of mode, client code has exactly four jobs each frame:

1. **Collect requests** — translate the player's intents (build a factory, take from storage, etc.) into `MutationRequest` / `PowerTopologyRequest` values. Nothing applies yet.
2. **Advance one tick** — hand the collected requests to `host.tick(requests)` (listen-host) or pump them through the transport and call `client.process(ReceiveTick)` (networked). **Inside one tick call the order is: schedule the new requests, drain & apply every mutation whose `apply_at_tick` matches, then run the simulation.** Mutations are applied *before* the sim runs, not after — so this tick's sim sees the new universe.
3. **Handle events** — drain the events the tick produced (`MutationApplied`, `MutationRejected`, `MutationCancelled`, `TickCompleted`, `RequestResync`, …). They report what already happened in step 2.
4. **Render** — update observation (frustum culling), then read the render caches with a `RenderTick` for sub-tick interpolation.

The "apply at tick `N+1`" label you'll see on `MutationAccepted { apply_at_tick }` is just the tick number a mutation is attributed to so every client agrees; it does **not** mean "applies after tick `N+1`'s sim runs." Inside one `tick()` call there is no "submit, wait, then sim" — submit, apply, and sim all happen back-to-back.

Everything below is elaboration on those four jobs.

## Facade hierarchy at a glance

Both `NetworkedClient` and `ListenHost` expose the same per-world facades for read / mutate / observe:

```
NetworkedClient (or ListenHost wrapping one)
├── .world(WorldId)           → ClientWorldRef        (read-only world queries)
├── .world_mut(WorldId)       → ClientWorldMut        (mutations + setup-time ops)
│   └── .mutations()          → WorldMutationClient   (wire submission: request_segment / request_power_topology / cancel)
├── .observation(WorldId)     → ObservationRef        (read observation state)
├── .observation_mut(WorldId) → ObservationMut        (set observed factories / belts / APBs / fluid tanks)
├── .services() / .services_mut() → ClientServices    (per-segment render caches: belts, factories, fluid buffers)
└── .universe()               → &Universe             (read-only escape hatch for queries without a facade method yet)
```

`client_facades.md` has the full borrow table. Two rules that keep the borrow checker happy in frame code:

- `observation_mut(w)` and `world_mut(w)` are disjoint borrows of different substructures — you can acquire one, drop it, then acquire the other.
- `services_mut()` can overlap with a dropped `world_mut(w)` — acquire it after your mutation submissions for the frame are done.

Single-world setups (the common case) use `client.sole_world().unwrap()` instead of threading a `WorldId` through every call. It returns `Err` on zero or multi-world universes.

## Mode 1 — Local (networked) client

### Connection state machine

`NetworkedClient` is a pure synchronous state machine. Your transport layer pushes `ClientInput` events in; the state machine emits `ClientOutput` events you route to the wire.

```
AwaitingWelcome
  └── ClientInput::ReceiveWelcome { assigned_segments, initial_tick }
      ├── emits: ClientOutput::NeedSegment { .. } for each assigned segment
      └── state → LoadingSegments { loaded: 0, total: N }

LoadingSegments { loaded, total }
  └── ClientInput::LoadSegment { segment_id, segment }
      ├── final segment → ClientOutput::Ready, state → Running
      └── otherwise     → state → LoadingSegments { loaded: loaded+1, total }

Running
  └── ClientInput::ReceiveTick { tick, incoming_flights, mutations_applied, power_topology_applied, world_checksums }
      ├── emits ClientOutput::SendTickAck { tick }
      ├── emits ClientOutput::MutationApplied(applied) for each applied entry
      ├── emits ClientOutput::RequestResync { .. } if checksum diverged
      └── emits ClientOutput::TickCompleted { tick }

any state → ClientInput::Disconnected → Disconnected
```

Additional `Running`-state transitions driven by broadcasts (all produce matching `ClientOutput` events surfaced to the game layer):

| `ClientInput` | Typical `ClientOutput` |
|---|---|
| `ReceiveMutationScheduled(m)` | `MutationAccepted { request_id, apply_at_tick }` (originator only) |
| `ReceiveMutationRejected(r)` | `MutationRejected { request_id, error }` |
| `ReceivePowerTopologyScheduled(m)` | `PowerTopologyAccepted { .. }` |
| `ReceivePowerTopologyRejected(r)` | `PowerTopologyRejected { .. }` |
| `ReceiveMutationCancelled(m)` | `MutationCancelled { handle, reason }` |
| `ReceiveUniverseSnapshot { snapshot, pending_mutations, pending_power_topology, handle_id_mappings }` | none directly; rehydrates the local universe and re-queues pending entries |

### End-to-end flow

```rust
use factory_client::{ClientInput, ClientOutput, NetworkedClient, RenderTick};
use factory_protocol::ClientId;

let mut client = NetworkedClient::new();

// --- Handshake (your transport delivers the welcome) ---
for out in client.process(ClientInput::ReceiveWelcome {
    assigned_segments: welcome.assigned_segments,
    initial_tick: welcome.initial_tick,
}) {
    match out {
        ClientOutput::NeedSegment { segment_id } => {
            let segment = transport.fetch_segment(segment_id).await;
            client.process(ClientInput::LoadSegment { segment_id, segment });
        }
        _ => {}
    }
}
client.set_client_id(ClientId(welcome.assigned_client_id));

// --- Per-frame loop ---
loop {
    // Job 1: translate input into wire submissions.
    let w = client.sole_world().unwrap();
    for intent in drain_player_intents_this_frame() {
        let ack = client
            .world_mut(w).unwrap()
            .mutations()
            .request_segment(intent.segment_id, intent.ops)?;
        for output in ack.outputs {
            route_client_output(output, &mut transport);
        }
    }

    // Job 2: process whatever the transport delivered this frame
    //        (tick broadcasts, scheduled/rejected/applied broadcasts, snapshots,
    //        disconnect). Each call to process(...) yields a batch of outputs.
    for input in transport.drain_inbound() {
        for output in client.process(input) {
            route_client_output(output, &mut transport);
        }
    }

    // Job 3 is interleaved — outputs from process(...) already surfaced via
    // route_client_output. See "Handling events" below.

    // Job 4: observe what the camera sees, then render with interpolation.
    client
        .observation_mut(w).unwrap()
        .set_observed_factories(camera_segment, &visible_factories);

    let rt = RenderTick::new(client.current_tick(), frame_fraction);
    let services = client.services_mut();
    if let Some(cache) = services.belt_cache_mut(camera_segment) {
        for (distance, item_type) in cache.get_mut(belt_id).distances(rt) {
            draw_item(distance, item_type);
        }
    }
}
```

`route_client_output` is where job 3 happens; see [Handling events](#handling-events-both-modes) below.

### Submitting mutations

Two wire families, reached through the same `WorldMutationClient` facade:

```rust
let w = client.sole_world().unwrap();
let mut mutations = client.world_mut(w).unwrap();
let mut submit = mutations.mutations();

// Segment-scoped (build / destroy / recipe changes / belt edges).
let ack = submit.request_segment(segment_id, vec![
    MutationOp::AddFactory { spec },
    MutationOp::AddEdge { spec: edge_spec },
])?;

// World-scoped (power topology: nodes, generators, energy buffers, attach/detach).
let ack = submit.request_power_topology(vec![
    PowerTopologyOp::AddPowerNode,
    PowerTopologyOp::AddPassiveGenerator { output_per_tick: 1_000 },
    PowerTopologyOp::AttachPassiveGenerator {
        generator: PassiveGeneratorIdRef::Pending(0),
        node:      PowerNodeIdRef::Pending(0),
    },
])?;
```

Both return a `SubmissionAck { request_id, outputs }`. Dispatch every output to the transport — they contain the `SendMutationRequest` / `SendPowerTopologyRequest` envelope plus any bookkeeping events.

Key behaviors:

- **`request_power_topology` pre-validates locally** (via `validate_power_topology_ops`) and fails fast with `WorldMutationError::InvalidPowerTopology` before the wire. `request_segment` does NOT pre-validate mutation-family ops beyond the cross-world segment check — if you want ghost-time validity checks, call `Universe::validate_wire_ops(segment, &ops)` yourself. See [`api-guide.md` § Speculative / pre-submit validation](api-guide.md#speculative--pre-submit-validation).
- **Commit semantics are best-effort.** The server applies every op that passes validation; per-op failures surface in `AppliedMutation::operation_failures`. If you want all-or-nothing, run the validators pre-submit and treat any non-empty `operation_failures` on the apply broadcast as a full rollback.
- **Pending IDs inside a batch** use `PendingInBatch(N)` refs. Resolution is automatic at the server and mirrored locally on apply — you get the final IDs via `AppliedMutation::id_mappings` in the `MutationApplied` output.
- **Cross-batch refs** (batch 2 referencing a pending ID allocated by batch 1) use `PendingInScheduled { handle, op_index }` — but the client does not learn `handle` until `MutationScheduled` arrives for batch 1. Build batch 2 only after that. Full rules in [`api-guide.md` § Cross-batch refs](api-guide.md#cross-batch-refs-wait-for-the-server-ack).

### Cancelling a submitted mutation

```rust
let outputs = client
    .world_mut(w).unwrap()
    .mutations()
    .cancel(request_id)?;   // Err(CancelError::NotYetScheduled) if the MutationScheduled broadcast hasn't arrived yet
for output in outputs {
    route_client_output(output, &mut transport);
}
```

Cancellation is best-effort. The server silently drops the cancel if the handle already applied. You'll hear back via `MutationCancelled { handle, reason }` if it succeeded.

### Checksum resync

Every `CHECKSUM_INTERVAL_TICKS = 32` ticks the server broadcasts `world_checksums`. The client compares its own post-tick `state_hash`; on mismatch it emits `ClientOutput::RequestResync { at_tick, local_checksum }`. Forward that to the server (`ServerInput::ClientRequestResync`); the server responds with a fresh `UniverseSnapshot` which you deliver as `ClientInput::ReceiveUniverseSnapshot`. The client auto-rate-limits — no further resync requests fire until a snapshot arrives.

## Mode 2 — Listen host

`ListenHost` is the single-process deployment. It owns a `NetworkedClient` (for caches and observation), a bare `ServerSubsystem`, and exposes a narrower boundary API that hides the transport entirely.

### Setup vs gameplay mutations

There are three mutation paths and the distinction matters:

| Path | Applies when? | Use for |
|---|---|---|
| **Setup-time forwarders** (`add_segment`, `add_power_node`, `add_passive_generator`, `add_fluid_node`, `add_slot_limit_config`, …) | Immediately — direct forwarders into the shared `Universe`. | Building the initial universe before gameplay starts. |
| **Gameplay mutations** (`LocalClientRequest::Mutation` / `::PowerTopology` via `tick()`) | At `apply_at_tick` — routed through the authoritative server pipeline. | Every runtime player action (build, destroy, change recipe). |
| **Server-origin scheduling** (`schedule_server_mutation`, `schedule_server_power_topology`, `cancel_scheduled`) | At the caller-chosen `delay` — routed through the server but not attributed to any client. | Upper-layer game rules firing sim mutations: drone arrival, NPC action, timed unlock. |

Rule of thumb: if the player can undo it or retry it, it's a gameplay mutation. If the simulation schedules it (drones landing, timer expiring), it's server-origin.

### End-to-end flow

```rust
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_client::RenderTick;

let mut host = ListenHost::new();
let w = host.sole_world().unwrap();

// --- Setup time: build the initial universe ---
let segment_id = host.add_segment(w, build_starting_segment())?;
let node       = host.add_power_node(w);
let gen        = host.add_passive_generator(w, 10_000);
host.attach_passive_generator(gen, node)?;

// --- Game loop ---
loop {
    // Job 1: collect this frame's requests. Empty vec is fine.
    let requests: Vec<LocalClientRequest> = drain_player_actions();

    // Jobs 2 + 3: advance one tick, drain events.
    for event in host.tick(requests) {
        match event {
            LocalClientEvent::MutationAccepted { request_id, apply_at_tick } => {
                // Start drawing a pending-placement ghost until apply_at_tick.
            }
            LocalClientEvent::MutationApplied(applied) => {
                // Rebind any local handles from `applied.id_mappings`.
            }
            LocalClientEvent::MutationRejected { request_id, error } => {
                show_placement_failure(request_id, error);
            }
            LocalClientEvent::MutationCancelled { handle, reason } => {
                tear_down_ghost(handle, reason);
            }
            LocalClientEvent::PowerTopologyAccepted { .. }
            | LocalClientEvent::PowerTopologyApplied(_)
            | LocalClientEvent::PowerTopologyRejected { .. } => { /* mirror */ }
            LocalClientEvent::TickCompleted { tick } => { /* per-tick hook */ }
        }
    }

    // Job 4: observe + render.
    host.client_mut()
        .observation_mut(w).unwrap()
        .set_observed_factories(segment_id, &visible_factory_ids);

    let rt = RenderTick::new(host.current_tick(), frame_fraction);
    if let Some(cache) = host.services_mut().belt_cache_mut(segment_id) {
        for (distance, item_type) in cache.get_mut(belt_id).distances(rt) {
            draw_item(distance, item_type);
        }
    }
}
```

The `LocalClientRequest` / `LocalClientEvent` boundary is the listen-host API surface. It deliberately omits transport-only variants (`ReceiveTick`, `SendTickAck`, `ReceiveWelcome`, …) that would double-tick the universe in a loopback.

### Default apply latency

`ListenHost::new()` sets a minimum apply latency of **1 tick**, so a mutation submitted in frame N takes effect at frame N+1 — the synchronous feel single-player code expects. Use `ListenHost::with_min_apply_latency(Some(n))` for tests that want to exercise deeper scheduling queues.

## Rendering (both modes)

Render cache synchronisation is gated on **observation**. Unobserved entities don't populate caches — memory is O(visible entities), not O(entities in the universe). Observation is per-world, per-entity-kind, and re-declarable every frame (the library diffs internally).

| Cache | Populated when… | Read via |
|---|---|---|
| Belt cache | `observation_mut(w).observe_belt(seg, id)` or `.observe_segment_belts(seg)` | `services_mut().belt_cache_mut(seg)?.get_mut(belt_id).distances(rt)` |
| Factory cache | `observation_mut(w).set_observed_factories(seg, &ids)` | `services().factory_cache(seg)?.get(id).progress(rt)` / `.power_satisfaction()` / `.status()` |
| Fluid buffer cache | Same observation set as factories | `services().fluid_buffer_cache(seg)?.get(id).consumer_fill_ratio(port, rt)` |
| Active power buffer cache | `observation_mut(w).set_observed_active_power_buffers(&[id])` (world-scoped) | `observation(w).active_power_buffer_cache()?.get(id).fill_ratio(rt)` |
| Fluid network pool cache | `observation_mut(w).set_observed_fluid_tanks(&[tank_ref])` (world-scoped; cache keyed by network) | `observation(w).fluid_network_pool_cache()?.get(network).tank_fill(rt, capacity)` |

For declarative per-frame observation, build an `ObservationSet` and call `set_observation(&set)` — see [`api-guide.md` § Rendering Caches](api-guide.md#rendering-caches) for the worked pattern.

### `RenderTick` — sub-tick interpolation

```rust
let rt = RenderTick::new(client.current_tick(), frame_fraction /* 0.0..=1.0 */);
```

`frame_fraction` is the elapsed wall-clock fraction since the last tick; the game engine computes it from its fixed-timestep accumulator. All interpolated queries (`distances`, `progress`, `fill_ratio`, `tank_fill`, `consumer_level`, …) accept this `RenderTick` so item positions and progress bars move smoothly between simulation steps.

Cache sync is automatic during `process(ReceiveTick)` / `tick()`. Queries never mutate the universe; you can call them from a render thread as long as the `&mut NetworkedClient` isn't being held elsewhere.

## Handling events (both modes)

`NetworkedClient` emits `ClientOutput`; `ListenHost` flattens the transport-only variants and emits `LocalClientEvent`. The game-facing events are the same; here's the mapping and what to do with each:

| Event | Meaning | Game-side action |
|---|---|---|
| `MutationAccepted { request_id, apply_at_tick }` / `PowerTopologyAccepted` | Server scheduled your request. `apply_at_tick` is when it goes live. | Show a pending-placement ghost if you have one. |
| `MutationApplied(applied)` / `PowerTopologyApplied(applied)` | Server-confirmed apply. Contains final `id_mappings` for this batch. | Rebind any pending IDs in your game state to the real IDs; tear down the ghost. |
| `MutationRejected { request_id, error }` / `PowerTopologyRejected` | Request failed (ingress or apply-time validation). Unicast to the originator only. | Roll back any optimistic UI; surface `error` to the player. |
| `MutationCancelled { handle, reason }` | Scheduled entry withdrawn before `apply_at_tick`. Broadcast to everyone. `reason` distinguishes `ServerRequested` / `ClientRequested` / `ApplyFailed`. | Tear down ghosts / pre-apply animations keyed by `handle`. |
| `TickCompleted { tick }` | Local tick advanced. | Hook for per-tick audio, camera updates, cache reads. |
| `RequestResync { at_tick, local_checksum }` (`NetworkedClient` only) | Determinism divergence detected. | Forward to the server; when the `UniverseSnapshot` arrives, deliver it as `ReceiveUniverseSnapshot`. |
| `SendTickAck` / `SendMutationRequest` / `SendPowerTopologyRequest` / `SendCancelScheduledMutation` / `NeedSegment` / `Ready` (`NetworkedClient` only) | Transport traffic. | Route to the wire. |

There is **no client-side prediction layer**. Ghost placement, rollback on rejection, and UI animation between `MutationAccepted` and `MutationApplied` are game-engine concerns — the library supplies the events but not the rendering (see [`multiplayer.md` § Prediction as overlay, not simulation](multiplayer.md)).

## What the library does NOT provide

These are intentional gaps. See [`scope-boundaries.md`](scope-boundaries.md) for the full list.

- **Rendering.** No sprites, models, or draw calls. `RenderTick` + caches give you interpolated numeric state; you turn that into pixels.
- **Transport.** No sockets, no QUIC setup, no reconnection logic. `ClientInput` in, `ClientOutput` out.
- **Spatial collision / placement validation.** The library has no factory positions; whether a build placement collides with the player is outside its model.
- **Mutation metadata channel.** You cannot attach arbitrary game data to a mutation for the ack to carry back. Use your own `request_id`-keyed side table.
- **Client-side prediction / rollback.** Deliberately absent — mutations cascade across networks, so rollback is untenable. Use the ghost-overlay pattern.
- **Listen-host → remote clients.** `ListenHost` hosts one local player. "Host your own multiplayer game" needs your own transport layer wrapping `ListenHost` + `factory_server`.

## Quick troubleshooting

| Symptom | Likely cause |
|---|---|
| Belt cache is empty even though belts exist | Forgot to call `observe_belt(seg, id)` or `observe_segment_belts(seg)` — belts are opt-in. |
| Factory progress bar frozen | Factory not in `set_observed_factories(seg, &ids)`. |
| `request_segment` returns `CrossWorldSegment` | `segment_id` belongs to a different `WorldId` than the facade you used. |
| `CancelError::NotYetScheduled` | The `MutationScheduled` broadcast hasn't arrived yet; retry after one transport RTT. |
| `MutationApplied` never arrives | Check the ack — was it `MutationRejected` instead? Or are you still in `LoadingSegments`? |
| Checksum mismatch every tick | A server-side mutation isn't being applied on the client mirror — usually a missed `ReceiveMutationCancelled` or a snapshot that's missing `handle_id_mappings` for pre-snapshot cross-batch refs. |
| `UnresolvedHandle` on apply | Batch 2 referenced a handle from batch 1 via `PendingInScheduled`, but batch 1 hasn't applied locally yet. Either wait for `MutationApplied` on batch 1, or let the server's resolver do the work (it will — the local `UnresolvedHandle` surface is cosmetic). |
