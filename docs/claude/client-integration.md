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

Both modes are compositions of pieces from four crates, with `factory-core::SimHost` as the sole `Universe` owner and a paired `factory-drone::SpatialSim` addon:

```
factory-core:    Universe  ─  SimHost          (single owner of Universe, hands out &mut via views)

factory-client:  SimState                       (sim-only state; no render caches)
                 ClientServices                 (render caches: factory/belt/buffer/fluid/APB)
                 RenderView<'a>  { &ClientServices }                (Phase 3 read facade)
                 ClientView<'a>  { &mut Universe, &mut ClientServices } (single-segment sync paths)

factory-drone:   SpatialSim                     (paired spatial/drone addon; sim half on both peers.
                                                 Client = mirror mode: scheduler off, wire-fed. The
                                                 render half is ClientServices::spatial_render)

factory-server:  ServerSubsystem               (bare: client registry, pending mutations, handle index)
                 ServerView<'a>  { &mut Universe, &mut ServerSubsystem }

Deployments:
  NetworkedClient = SimHost + SimState + ClientServices + SpatialSim  (remote-client; four disjoint top-level fields)
  DedicatedServer = SimHost + ServerSubsystem + SpatialSim            (headless server)
  ListenHost      = NetworkedClient + ServerSubsystem (bare)          (single-process, shared SimHost)
```

Only one subsystem holds `&mut Universe` at any instant; the view types enforce this at compile time (no locks). `ListenHost::tick` alternates ownership — forward requests through a `ServerView`, run the authoritative tick (which records segment dirty/removed bits as a side effect), then `sync_render_caches()` walks those bitmaps to update the caches. No tick logic is duplicated; listen-host is pure composition.

## Mental model: sim ticks and render frames are independent

The simulation runs at a fixed cadence (32 TPS — see [`multiplayer.md`](multiplayer.md) for why). The renderer runs at whatever rate the display supports (60–144+ FPS). **They are not the same loop and they do not run in lockstep.** Between two sim ticks the renderer draws several frames, each interpolating the cached state forward by some fraction of a tick.

Game engines already provide separate scheduling for these two cadences:

| Engine | Fixed-rate (call `tick`) | Per-frame (read caches + render) |
|---|---|---|
| Godot | `_physics_process(delta)` | `_process(delta)` |
| Bevy | `FixedUpdate` schedule | `Update` schedule |
| Unity | `FixedUpdate()` | `Update()` |

You plug `host.tick(requests)` (or the equivalent on a `NetworkedClient`) into the fixed-rate callback and your render code into the per-frame callback. The engine decides when each runs — the fixed callback fires zero, one, or several times between renders depending on real-time elapsed; the renderer fires every frame.

Inside one `tick()` call the order is **schedule new requests → drain & apply mutations whose `apply_at_tick` matches → run the simulation**, so this tick's sim sees the new universe. Mutations are applied *before* the sim runs, not after. The `apply_at_tick` label on `SegmentMutationAccepted` is the tick number a mutation is attributed to so every client agrees on it; it is not "applies after tick N+1's sim runs."

Render frames consume a `RenderTick` that pairs the most recently applied sim tick with a fraction of a tick of "real time elapsed since that sim tick landed":

- **Bevy:** read `Time<Fixed>::overstep_fraction()` directly.
- **Godot:** track the wall-clock time of the most recent `_physics_process` call and divide elapsed-since-then by the configured tick duration.
- **Custom main loop:** maintain the accumulator yourself (sketch below).

Clamp the fraction to `[0, 1]`. A renderer that hasn't seen a tick in over a tick of real time should freeze rather than extrapolate into invented state.

### Threading

The bare types are single-threaded: a `&mut NetworkedClient` (or `&mut ListenHost`) is needed for both `tick(...)` and the cache-read path. In every default engine integration above, both the fixed-rate and per-frame callbacks run on the same thread (Godot's main thread, Bevy's main schedule, Unity's main thread), invoked sequentially by the engine — so the borrow checker is satisfied trivially.

If a single tick is long enough to cause a frame drop, you have a stutter problem rather than a borrow problem; the options are to make the tick faster, raise the tick budget, or move to the concurrent wrappers (`ConcurrentNetworkedClient` / `ConcurrentListenHost` — see [Multi-threaded sim/render](#multi-threaded-simrender) below).

### Custom main loops (no engine)

If you're integrating with an engine, skip this. For tests, headless runners, or engine-less clients, the engine's accumulator is your responsibility. The standard "fix your timestep" loop:

```rust
const TICK_DURATION: Duration = Duration::from_secs(1) / 32;  // 32 TPS
let mut accumulator = Duration::ZERO;
let mut last = Instant::now();

loop {
    let now = Instant::now();
    accumulator += now - last;
    last = now;

    let mut catch_up = 0;
    while accumulator >= TICK_DURATION && catch_up < 5 {
        for event in host.tick(drain_player_actions()) { handle_event(event); }
        accumulator -= TICK_DURATION;
        catch_up += 1;
    }

    let fraction = accumulator.as_secs_f32() / TICK_DURATION.as_secs_f32();
    render(&host, RenderTick::new(host.current_tick(), fraction));
}
```

The catch-up cap prevents a spiral-of-death after a long stall.

Everything below is elaboration on the engine-integration shape.

## Facade hierarchy at a glance

Both `NetworkedClient` and `ListenHost` expose the same per-world facades for read / mutate / observe:

```
NetworkedClient (or ListenHost wrapping one)
├── .world(WorldId)           → ClientWorldRef        (read-only world queries)
├── .world_mut(WorldId)       → ClientWorldMut        (mutations + setup-time ops)
│   └── .mutations()          → WorldMutator   (wire submission: request_segment / request_power_topology / cancel)
├── .observation(WorldId)     → ObservationRef        (read observation state)
├── .observation_mut(WorldId) → ObservationMut        (set observed factories / belts / APBs / fluid tanks)
├── .render_view()            → RenderView            (Phase 3 read-only render-cache facade — &self)
├── .services() / .services_mut() → ClientServices    (sync-path access to caches; renderers should prefer render_view())
└── .universe()               → &Universe             (read-only escape hatch for queries without a facade method yet)
```

`client_facades.md` has the full borrow table. Three rules that keep the borrow checker happy in frame code:

- `observation_mut(w)` and `world_mut(w)` are disjoint borrows of different substructures — you can acquire one, drop it, then acquire the other.
- `render_view()` is `&self`-clean; you can hold it for rendering without releasing other immutable borrows of the client.
- `services_mut()` is needed only for sync-path code (e.g. inside `sync_render_caches`); renderer code should use `render_view()` instead.

Single-world setups (the common case) use `client.assigned_worlds()[0]` instead of threading a `WorldId` through every call. `NetworkedClient::new_standalone()` and `ListenHost::new()` pre-populate `assigned_worlds` with `WorldId(0)`; networked clients see their assignment land via `ClientInput::ReceiveWelcome`. Multi-world clients should iterate `client.assigned_worlds()` (or pass the relevant `WorldId` through explicitly).

## Mode 1 — Local (networked) client

### Connection state machine

`NetworkedClient` is a pure synchronous state machine. Your transport layer pushes `ClientInput` events in; the state machine emits `ClientOutput` events you route to the wire.

```
AwaitingWelcome
  └── ClientInput::ReceiveWelcome { assigned_worlds, initial_tick }
      ├── mirrors assigned_worlds into the local universe as placeholder
      │   worlds (queryable via `client.assigned_worlds()`)
      ├── emits: ClientOutput::Ready
      └── state → Running
          (authoritative universe-tier state then arrives via
           ReceiveUniverseContext + the paired ReceiveSpatialUniverseContext;
           per-world state via subscribe-driven resync bundles)

Running
  ├── ClientInput::ReceiveSpatialTick { spatial }
  │     stashes the drone bundle (replay-gated on spatial.tick) + the
  │     spatial per-world checksums; ingest happens in the paired ReceiveTick
  └── ClientInput::ReceiveTick { tick, segment_mutations_applied,
                                 world_mutations_applied, world_checksums }
      ├── emits ClientOutput::SendTickAck { tick }
      ├── emits ClientOutput::SegmentMutationApplied(applied) for each applied entry
      ├── emits ClientOutput::RequestResync { .. } if checksum diverged
      └── emits ClientOutput::TickCompleted { tick }

any state → ClientInput::Disconnected → Disconnected
```

Additional `Running`-state transitions driven by broadcasts (all produce matching `ClientOutput` events surfaced to the game layer):

| `ClientInput` | Typical `ClientOutput` |
|---|---|
| `ReceiveSegmentMutationScheduled(m)` | `SegmentMutationAccepted { request_id, apply_at_tick }` (originator only) |
| `ReceiveSegmentMutationRejected(r)` | `SegmentMutationRejected { request_id, error }` |
| `ReceiveWorldMutationScheduled(m)` | `WorldMutationAccepted { .. }` |
| `ReceiveWorldMutationRejected(r)` | `WorldMutationRejected { .. }` |
| `ReceiveCancelled(m)` | `Cancelled { handle, reason }` |
| `ReceiveUniverseContext { context }` | none directly; REPLACE-applies universe-tier state (registries, research, world metadata). The paired `ReceiveSpatialUniverseContext` REPLACE-applies the drone/spatial half (drone networks, active-flights projection) |
| `ReceiveWorldSnapshot { bundle }` | none directly; REPLACE-applies one world's segments + power half + pending mutations + handle mappings |
| `ReceiveResyncComplete { at_tick, worlds, assigned_worlds, kind }` | drains buffered inputs (filter branches on `kind: ResyncKind`), reconciles `assigned_worlds`, clears `awaiting_resync` |

### End-to-end flow

```rust
use factory_client::{ClientInput, ClientOutput, NetworkedClient, RenderTick};
use factory_protocol::ClientId;

let mut client = NetworkedClient::new();

// --- Handshake (your transport delivers the welcome) ---
for out in client.process(ClientInput::ReceiveWelcome {
    assigned_worlds: welcome.assigned_worlds,
    initial_tick: welcome.initial_tick,
}) {
    match out {
        ClientOutput::Ready => {
            // Universe-tier state arrives next via ReceiveUniverseContext
            // (+ ReceiveSpatialUniverseContext); world payloads via
            // subscribe-driven resync bundles.
        }
        _ => {}
    }
}
client.set_client_id(ClientId(welcome.assigned_client_id));

// --- Engine integration ---
//
// Networked clients do NOT pace their own ticks — the server does, and
// each `ClientInput::ReceiveTick` the transport delivers advances the
// local sim exactly once. So both engine callbacks (fixed-rate and
// per-frame) just pump messages and read caches; neither calls `tick()`
// on a local timer.

// Fixed-rate or transport-poll callback — ideally run at least as often
// as the server's tick rate so latency stays low.
fn pump_transport(client: &mut NetworkedClient, transport: &mut Transport) {
    // Single-world client: read the lone assigned world.
    // Multi-world code should pass `w` in instead of grabbing `[0]`.
    let w = client.assigned_worlds()[0];

    // Outbound: translate player input into wire submissions.
    for intent in drain_player_intents() {
        let ack = client
            .world_mut(w).unwrap()
            .mutations()
            .request_segment(intent.segment_id, intent.ops)
            .expect("intent built against fresh state");
        for output in ack.outputs { transport.send(output); }
    }

    // Inbound: ReceiveTick / ReceiveMutation* / ReceiveUniverseContext /
    // ReceiveWorldSnapshot / ReceiveResyncComplete land here.
    // `process(...)` returns events the game layer routes back to the wire
    // (SendTickAck, …) or surfaces (SegmentMutationApplied, …).
    for input in transport.drain_inbound() {
        for output in client.process(input) {
            route_client_output(output, transport);
        }
    }
}

// Per-frame callback — observe what the camera sees, then render with
// a `RenderTick` whose fraction is "real time since last applied tick".
fn render_frame(client: &mut NetworkedClient, frame_fraction: f32) {
    let w = client.assigned_worlds()[0];
    client
        .observation_mut(w).unwrap()
        .set_observed_factories(camera_segment, &visible_factories);

    let rt = RenderTick::new(client.current_tick(), frame_fraction.clamp(0.0, 1.0));
    let mut scratch: Vec<u32> = Vec::new();
    let view = client.render_view();
    if let Some(entry) = view.belt_cache(camera_segment).and_then(|c| c.get(belt_id)) {
        let distances = entry.distances_into(rt, &mut scratch);
        let item_types = entry.item_types();
        for (i, &distance) in distances.iter().enumerate() {
            draw_item(distance, item_types[i]);
        }
    }
}
```

The engine wires these into its scheduler. `route_client_output` is where event handling happens; see [Handling events](#handling-events-both-modes) below.

### Submitting mutations

Two wire families, reached through the same `WorldMutator` facade:

```rust
let w = client.assigned_worlds()[0];
let mut mutations = client.world_mut(w).unwrap();
let mut submit = mutations.mutations();

// Segment-scoped (build / destroy / recipe changes / belt edges).
let ack = submit.request_segment(segment_id, vec![
    SegmentOp::AddFactory { spec },
    SegmentOp::AddEdge { spec: edge_spec },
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

Both return a `SubmissionAck { request_id, outputs }`. Dispatch every output to the transport — they contain the `SendSegmentMutationRequest` / `SendWorldMutationRequest` envelope plus any bookkeeping events.

Key behaviors:

- **`request_power_topology` pre-validates locally** (via `validate_power_topology_ops`) and fails fast with `WorldMutationError::InvalidPowerTopology` before the wire. `request_segment` does NOT pre-validate mutation-family ops beyond the cross-world segment check — if you want ghost-time validity checks, call `Universe::validate_wire_ops(segment, &ops)` yourself. See [`api-guide.md` § Speculative / pre-submit validation](api-guide.md#speculative--pre-submit-validation).
- **Commit semantics are best-effort.** The server applies every op that passes validation; per-op failures surface in `AppliedSegmentMutation::operation_failures`. If you want all-or-nothing, run the validators pre-submit and treat any non-empty `operation_failures` on the apply broadcast as a full rollback.
- **Pending IDs inside a batch** use `PendingInBatch(N)` refs. Resolution is automatic at the server and mirrored locally on apply — you get the final IDs via `AppliedSegmentMutation::id_mappings` in the `SegmentMutationApplied` output.
- **Cross-batch refs** (batch 2 referencing a pending ID allocated by batch 1) use `PendingInScheduled { handle, op_index }` — but the client does not learn `handle` until `SegmentMutationScheduled` arrives for batch 1. Build batch 2 only after that. Full rules in [`api-guide.md` § Cross-batch refs](api-guide.md#cross-batch-refs-wait-for-the-server-ack).

### Cancelling a submitted mutation

```rust
let outputs = client
    .world_mut(w).unwrap()
    .mutations()
    .cancel(request_id)?;   // Err(CancelError::NotYetScheduled) if the SegmentMutationScheduled broadcast hasn't arrived yet
for output in outputs {
    route_client_output(output, &mut transport);
}
```

Cancellation is best-effort. The server silently drops the cancel if the handle already applied. You'll hear back via `Cancelled { handle, reason }` if it succeeded.

### Checksum resync

Every `CHECKSUM_INTERVAL_TICKS = 32` ticks the server broadcasts `world_checksums`. The client compares its own post-tick `state_hash`; on mismatch it emits `ClientOutput::RequestResync { at_tick, local_checksum, world_subset: None }` (full resync). Forward that to the server (`ServerInput::ClientRequestResync`); the server responds with the resync stream: `SendUniverseContext` (full resync only) + one `SendWorldSnapshot` per subscribed world + a `ResyncComplete` terminator (each with its paired spatial emission). Deliver each in order as the matching `ClientInput::ReceiveUniverseContext` / `ReceiveWorldSnapshot` / `ReceiveResyncComplete`. The client buffers state-mutating inputs (ticks, broadcasts, subscribe acks) during `AwaitingResync` and drains them on `ReceiveResyncComplete`; the drain filter branches on `kind: ResyncKind { Full, SubscribeDriven }`. The client auto-rate-limits — no further resync requests fire until `ReceiveResyncComplete` clears `awaiting_resync`.

## Mode 2 — Listen host

`ListenHost` is the single-process deployment. It owns a `NetworkedClient` (for caches and observation), a bare `ServerSubsystem`, and exposes a narrower boundary API that hides the transport entirely.

### Setup vs gameplay mutations

There are three mutation paths and the distinction matters:

| Path | Applies when? | Use for |
|---|---|---|
| **Setup-time forwarders** (`add_segment`, `add_power_node`, `add_passive_generator`, `attach_power_buffer` / `detach_power_buffer`, `add_fluid_node`, `add_slot_limit_config`, …) | Immediately — direct forwarders into the shared `Universe`. | Building the initial universe before gameplay starts. A mid-session attach/detach must instead ride the wire (`PowerTopologyOp::{Attach,Detach}PowerBuffer`) — see the placement two-lane recipe in [out-of-band-consumers.md](out-of-band-consumers.md) §2. |
| **Gameplay mutations** (`LocalClientRequest::Mutation` / `::PowerTopology` via `tick()`) | At `apply_at_tick` — routed through the authoritative server pipeline. | Every runtime player action (build, destroy, change recipe). |
| **Server-origin scheduling** (`schedule_server_mutation`, `schedule_server_power_topology`, `cancel_scheduled`) | At the caller-chosen `delay` — routed through the server but not attributed to any client. | Upper-layer game rules firing sim mutations: drone arrival, NPC action, timed unlock. |

Rule of thumb: if the player can undo it or retry it, it's a gameplay mutation. If the simulation schedules it (drones landing, timer expiring), it's server-origin.

### End-to-end flow

```rust
use factory_host::{ListenHost, LocalClientEvent, LocalClientRequest};
use factory_client::RenderTick;

let mut host = ListenHost::new();
// `ListenHost::new()` auto-allocates `WorldId(0)` and registers it in
// the inner client's `assigned_worlds`.
let w = host.client().assigned_worlds()[0];

// --- Setup time: build the initial universe ---
let segment_id = host.add_segment(w, build_starting_segment())?;
let node       = host.add_power_node(w);
let gen        = host.add_passive_generator(w, 10_000);
host.attach_passive_generator(gen, node)?;

// --- Engine integration ---

// Fixed-rate callback — runs at sim cadence (32 TPS by default; set the
// engine's fixed step accordingly). Listen-host paces its own ticks here.
fn fixed_step(host: &mut ListenHost) {
    let requests: Vec<LocalClientRequest> = drain_player_actions();
    for event in host.tick(requests) {
        match event {
            LocalClientEvent::SegmentMutationAccepted { request_id, apply_at_tick } => {
                // Start drawing a pending-placement ghost until apply_at_tick.
            }
            LocalClientEvent::SegmentMutationApplied(applied) => {
                // Rebind any local handles from `applied.id_mappings`.
            }
            LocalClientEvent::SegmentMutationRejected { request_id, error } => {
                show_placement_failure(request_id, error);
            }
            LocalClientEvent::Cancelled { handle, reason } => {
                tear_down_ghost(handle, reason);
            }
            LocalClientEvent::WorldMutationAccepted { .. }
            | LocalClientEvent::WorldMutationApplied(_)
            | LocalClientEvent::WorldMutationRejected { .. } => { /* mirror */ }
            LocalClientEvent::TickCompleted { tick } => { /* per-tick hook */ }
        }
    }
}

// Per-frame callback — observe + render.
fn render_frame(host: &mut ListenHost, frame_fraction: f32) {
    let w = host.client().assigned_worlds()[0];
    host.client_mut()
        .observation_mut(w).unwrap()
        .set_observed_factories(segment_id, &visible_factory_ids);

    let rt = RenderTick::new(host.current_tick(), frame_fraction.clamp(0.0, 1.0));
    let mut scratch: Vec<u32> = Vec::new();
    let view = host.render_view();
    if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
        let distances = entry.distances_into(rt, &mut scratch);
        let item_types = entry.item_types();
        for (i, &distance) in distances.iter().enumerate() {
            draw_item(distance, item_types[i]);
        }
    }
}
```

The engine wires `fixed_step` into its fixed-rate slot and `render_frame` into its per-frame slot; both run on the same thread sequentially. The `LocalClientRequest` / `LocalClientEvent` boundary is the listen-host API surface — it deliberately omits transport-only variants (`ReceiveTick`, `SendTickAck`, `ReceiveWelcome`, …) that would double-tick the universe in a loopback.

### Default apply latency

`ListenHost::new()` sets a minimum apply latency of **3 ticks** — `DEFAULT_MIN_APPLY_LATENCY` = `drone_pipeline_delay + 2`, the mutation lead-time floor — so a mutation submitted in frame N takes effect at frame N+3. (This was previously 1 tick for a synchronous feel; that responsiveness is now restored at the render layer by the eager-apply render overlay, not by a sub-floor latency — the authoritative sim keeps the safe lead time so scheduled reconfigurations can drain in-flight drones.) Use `ListenHost::with_min_apply_latency(n)` for a deeper (floor-satisfying) scheduling queue. The floor is construction-only — `n: Ticks` (asserted `>= drone_pipeline_delay + 2` at every server/spatial pairing, including every `ServerView::new`, the tick/apply choke point); there are no runtime setters.

## Rendering (both modes)

Render cache synchronisation is gated on **observation**. Unobserved entities don't populate caches — memory is O(visible entities), not O(entities in the universe). Observation is per-world, per-entity-kind, and re-declarable every frame (the library diffs internally).

| Cache | Populated when… | Read via |
|---|---|---|
| Belt cache | `observation_mut(w).observe_belt(seg, id)` or `.observe_segment_belts(seg)` | `render_view().belt_cache(seg)?.get(belt_id).distances_into(rt, &mut scratch)` |
| Factory cache | `observation_mut(w).set_observed_factories(seg, &ids)` | `render_view().factory_cache(seg)?.get(id).progress(rt)` / `.power_satisfaction()` / `.status()` |
| Fluid buffer cache | Same observation set as factories | `render_view().fluid_buffer_cache(seg)?.get(id).consumer_fill_ratio(port, rt)` |
| Power buffer cache | `observation_mut(w).observe_power_buffer(seg, id)` or `set_observed_power_buffers(seg, &ids)` | `render_view().power_buffer_cache(seg)?.get(id).fill_ratio(rt)` / `.charge(rt)` |
| Fluid network pool cache | `observation_mut(w).set_observed_fluid_tanks(&[tank_ref])` (world-scoped; cache keyed by network) | `observation(w).fluid_network_pool_cache()?.get(network).tank_fill(rt, capacity)` |
| Station cache | `observation_mut(w).observe_station(seg, id)` or `set_observed_stations(seg, &ids)` | `render_view().station_cache(seg)?.get(id).config()` / `.slots()` |
| Router cache | `observation_mut(w).observe_router(seg, id)` or `set_observed_routers(seg, &ids)` | `render_view().router_cache(seg)?.get(id).num_priority_inputs()` / `.num_rr_outputs()` etc. |
| Storage cache | `observation_mut(w).observe_storage(seg, id)` or `set_observed_storages(seg, &ids)` | `render_view().storage_cache(seg)?.get(id).slots()` / `.capacity()` / `.occupied_count()` |
| Drone flights (addon render half) | **always** — no observation gate; published for every assigned world | `render_view().active_flights()` / `active_flight(net, id)`; interpolate with `flight_position_at(flight, rt)` |
| Construction flights (#208) | **always** — no observation gate; per-world | `render_view().construction_flights()`; interpolate with `construction_flight_position_at(entry, rt)` |
| Ghosts (#208) | `observation_mut(w).observe_segment_ghosts(seg)` (per-segment blanket) | `render_view().ghost_render(seg)` → `&[GhostRenderEntry]` (coords / spec / state) |

The last three rows are the spatial **addon render half** — a services-resident
projection, not entity caches. Flights and construction flights are **not**
observation-gated (the set is bounded by in-flight drones + a render margin);
only ghosts gate per-segment. See "Rendering drones, construction, and ghosts"
below.

For declarative per-frame observation, build an `ObservationSet` and call `set_observation(&set)` — see [`api-guide.md` § Rendering Caches](api-guide.md#rendering-caches) for the worked pattern.

### `RenderTick` — sub-tick interpolation

```rust
let rt = RenderTick::new(client.current_tick(), frame_fraction /* 0.0..=1.0 */);
```

`frame_fraction` is the elapsed wall-clock fraction since the last tick; the game engine computes it from its fixed-timestep accumulator. All interpolated queries (`distances`, `progress`, `fill_ratio`, `tank_fill`, `consumer_level`, …) accept this `RenderTick` so item positions and progress bars move smoothly between simulation steps.

Cache sync is automatic during `process(ReceiveTick)` / `tick()`. Queries never mutate the universe; you can call them from a render thread as long as the `&mut NetworkedClient` isn't being held elsewhere.

### Rendering drones, construction, and ghosts (the addon render half)

Drone flights, construction flights, and construction ghosts are the **spatial
addon's render projection** — a services-resident copy published in Phase 2 and
read through `RenderView`, exactly like the entity caches, so a render thread
reads them under a services-read guard and **never takes the sim lock** (see
[addon-architecture.md § 9](addon-architecture.md) and
[spatial-boundary.md](spatial-boundary.md)). Do **not** reach for
`client.spatial()` / `SimGuard::spatial()` to draw flights — those escape
hatches hold the sim lock and contend with `tick_sim`; they exist for tests,
tooling, and mutation-side passthroughs.

```rust
let rt = RenderTick::new(client.current_tick(), frame_fraction);
let view = client.render_view();

// Logistics drones (always available — no observation gate):
for flight in view.active_flights() {
    if let Some(pos) = flight_position_at(flight, rt) {
        draw_drone(pos);
    }
    // `None` = not visibly in motion (pre-dispatch, past return, Cancelled,
    // DeliveryComplete). The embedder fades/collapses from its own last-drawn
    // state — the library never invents a position.
}

// Construction drones (always available, #208):
for entry in view.construction_flights() {
    if let Some(pos) = construction_flight_position_at(entry, rt) {
        draw_construction_drone(pos);
    }
}

// Ghosts (observation-gated — observe the segment first):
// client.observation_mut(world)?.observe_segment_ghosts(seg);
if let Some(ghosts) = view.ghost_render(seg) {
    for g in ghosts {
        draw_ghost(g.coords, &g.spec, g.state);
    }
}
```

The projection is **event-paced**: it republishes only when the underlying
registry changes, and the two `*_position_at` helpers interpolate motion between
those events (`f64` lerp, render-only — the sim's spatial math stays `Fixed`).
Flights linger a few ticks past completion (a render margin) so a fade has state
to read; a ghost disappears the tick its born-config entity appears in the
caches (the no-flicker contract). The projection self-heals on resync (a
wholesale rebuild from the rehydrated sim half) and prunes a world's entries
when it is removed — you do not manage its lifecycle.

## Handling events (both modes)

`NetworkedClient` emits `ClientOutput`; `ListenHost` flattens the transport-only variants and emits `LocalClientEvent`. The game-facing events are the same; here's the mapping and what to do with each:

| Event | Meaning | Game-side action |
|---|---|---|
| `SegmentMutationAccepted { request_id, apply_at_tick }` / `WorldMutationAccepted` | Server scheduled your request. `apply_at_tick` is when it goes live. | Show a pending-placement ghost if you have one. |
| `SegmentMutationApplied(applied)` / `WorldMutationApplied(applied)` | Server-confirmed apply. Contains final `id_mappings` for this batch. | Rebind any pending IDs in your game state to the real IDs; tear down the ghost. |
| `SegmentMutationRejected { request_id, error }` / `WorldMutationRejected` | Request failed (ingress or apply-time validation). Unicast to the originator only. | Roll back any optimistic UI; surface `error` to the player. |
| `Cancelled { handle, reason }` | Scheduled entry withdrawn before `apply_at_tick`. Broadcast to everyone. `reason` distinguishes `ServerRequested` / `ClientRequested` / `ApplyFailed`. | Tear down ghosts / pre-apply animations keyed by `handle`. |
| `TickCompleted { tick }` | Local tick advanced. | Hook for per-tick audio, camera updates, cache reads. |
| `SegmentDecompiled { segment, reason }` | Observational, no hashed effect. A compiled segment reverted to interpreted execution (#217) — the one-shot compile→revert feedback. | Surface / clear any "compiled" UI badge; optionally re-attempt a compile. |
| `GhostBuildFailed { ghost_id, reason }` | Observational, no hashed effect. A construction ghost's born-config `Add` failed (e.g. `AddFailed`); the ghost is torn down symmetrically on every peer. | Surface the failure / offer a re-place. |
| `ConstructionDispatchAborted { ghost_id, world }` | Observational, no hashed effect. A construction drone's material pickup bounced (GH #192 P1b); the ghost fell back to `Intent` and re-queued. | Toast/log; the ghost re-dispatches on its own. |
| `CargoDropped { correlation, station, item, qty }` | Observational, no hashed effect. In-flight drone cargo left the sim deterministically (a PULL/PUSH bounce or a station-removal drop). | Decide drop-vs-disappear (e.g. spawn a ground pickup); advisory only. |
| `RequestResync { at_tick, local_checksum, world_subset }` (`NetworkedClient` only) | Determinism divergence (`world_subset: None`) or subscribe-driven (`Some(ws)`). | Forward to the server; deliver the resync stream (`SendUniverseContext` head for full + per-world `SendWorldSnapshot` + `ResyncComplete`) as `ReceiveUniverseContext` / `ReceiveWorldSnapshot` / `ReceiveResyncComplete`. |
| `SendTickAck` / `SendSegmentMutationRequest` / `SendWorldMutationRequest` / `SendCancelScheduledMutation` / `Ready` (`NetworkedClient` only) | Transport traffic. | Route to the wire. |

The **observational family** (`SegmentDecompiled` / `GhostBuildFailed` / `ConstructionDispatchAborted` / `CargoDropped`) reaches **both** deployment modes (#223 parity): networked mode drains it from the wire `SpatialTick`; listen-host drains the same authoritatively-built frame in its `SendAddonTick` translator arm (`SegmentDecompiled` is the one exception — a universe-resident side channel drained separately, same surface). None carry a hashed effect, so they never perturb determinism — they are pure UI feedback the single-player embedder must not silently lose.

There is **no client-side prediction layer**. Ghost placement, rollback on rejection, and UI animation between `SegmentMutationAccepted` and `SegmentMutationApplied` are game-engine concerns — the library supplies the events but not the rendering (see [`multiplayer.md` § Prediction as overlay, not simulation](multiplayer.md)).

## Multi-threaded sim/render

Both `factory-client` and `factory-host` expose wrapper types that let
a sim thread run ticks concurrently with one or more render threads.
The render thread blocks only while the sim thread holds services-write:
on `ConcurrentListenHost` that is overlay dispatch + the render-cache sync
(the long server tick runs sim-only); on `ConcurrentNetworkedClient`'s
`ReceiveTick` path the guard spans the whole chain — acquired before the sim
phase (`RemoveWorld` scrubs services in lockstep) and held through sync,
post-sync, and the addon late-publish. No
feature flag — the wrappers are always available.

Setup happens on the bare `ListenHost`; wrap when ready to share.

```rust
use std::sync::Arc;
use std::thread;
use factory_host::{ListenHost, LocalClientRequest};
use factory_host::concurrent::ConcurrentListenHost;

// 1. Build the host single-threaded with all setup-time state.
let mut host = ListenHost::new();
let world = host.client().assigned_worlds()[0];
let segment_id = host.add_segment(world, segment).unwrap();
host.client_mut()
    .observation_mut(world)
    .unwrap()
    .observe_segment_belts(segment_id);

// 2. Wrap and share.
let host = Arc::new(ConcurrentListenHost::from_inner(host));

// 3. Sim thread: drive the tick loop.
let sim_handle = {
    let host = Arc::clone(&host);
    thread::spawn(move || {
        loop {
            let inputs = drain_player_actions_this_frame();
            let _events = host.tick(inputs);
            // ...sleep until next tick...
        }
    })
};

// 4. Render thread: read every frame.
loop {
    let guard = host.render_view();
    let view = guard.view();
    if let Some(belts) = view.belt_cache(segment_id) {
        for (belt_id, entry) in belts.iter() {
            // ... render with sub-tick interpolation ...
        }
    }
    drop(guard);  // releases the services-read lock
}
```

**Lock structure** (see [`client-facades.md`](client-facades.md#concurrent-wrappers) for the full table):
- Sim thread holds `Mutex<SimSlot>` during `tick_sim` (long phase). On the listen-host wrapper render is **not** blocked (the server tick runs sim-only); on the networked wrapper `tick_sim` / `ReceiveTick` also hold services-write for the phase (the `RemoveWorld` scrub), so render is blocked for its duration.
- Both locks are taken during the render-cache sync (services-write window); on the networked `ReceiveTick` path the same guard was already acquired before the sim phase and extends across post-sync + the addon late-publish (see below).
- Render threads hold `RwLock<ClientServices>` reads concurrently.
- Lock order: **sim before services**, always.

**Mid-run observation changes** — call `host.with_observation(world, |obs| obs.observe_factory(seg, id))` from any thread; takes both locks briefly.

**Setup-time forwarders** (`add_segment`, `add_power_node`, …) are
**not** on the wrapper. Build the bare `ListenHost` first; wrap when
done. Tests that need to mutate the universe between ticks round-trip
via `into_inner` + `from_inner` — the friction is intentional.

**Wire input dispatch** for `ConcurrentNetworkedClient` is exposed via
`process(ClientInput)`. The wrapper runs each variant under its own lock
cadence — `ReceiveTick` holds sim continuously across the sim phase, the
render-cache sync, and the post-sync wire bookkeeping (id-mapping drift,
applied-mutation emission, checksum desync, `SendTickAck`). The services-write
guard is acquired **once, before the sim phase** (`UniverseOp::RemoveWorld`
applies during the sim phase and must scrub services in lockstep) and held
across sim → sync → post-sync → the addon render late-publish — never released
and reacquired mid-chain (a release between the sync and the late-publish would
open a reader window for a ghost+entity double-draw at the born-config
teardown). Render reads therefore block for the full `ReceiveTick` processing;
in steady state the pre-sync span holds the guard unused. The resync-stream variants
(`ReceiveUniverseContext` / `ReceiveWorldSnapshot` / `ReceiveResyncComplete`)
hold both locks for their duration (allocation + REPLACE, brief by
nature). All other variants are sim-only. See `client-facades.md` for
the per-variant table.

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
| `CancelError::NotYetScheduled` | The `SegmentMutationScheduled` broadcast hasn't arrived yet; retry after one transport RTT. |
| `SegmentMutationApplied` never arrives | Check the ack — was it `SegmentMutationRejected` instead? Or is the client not yet `Running` (still `AwaitingWelcome`)? |
| Checksum mismatch every tick | A server-side mutation isn't being applied on the client mirror — usually a missed `ReceiveCancelled` or a snapshot that's missing `handle_id_mappings` for pre-snapshot cross-batch refs. |
| Drones / construction drones not drawn | Reading them off `client.spatial()` instead of `render_view()`. Flights are always-on: iterate `render_view().active_flights()` / `.construction_flights()` and interpolate with `flight_position_at` / `construction_flight_position_at`. |
| Ghosts (`ghost_render(seg)`) return `None` | The segment isn't observed for ghosts — call `observation_mut(w).observe_segment_ghosts(seg)` (per-segment blanket, distinct from the per-entity caches). |
| Drone snaps between ticks instead of gliding | `flight_position_at` was passed `RenderTick::at_tick(t)` (fraction 0). Build the tick with the per-frame `RenderTick::new(tick, frame_fraction)`. |
| Still drawing drones after a `Disconnected` output | Expected — the render projection heals on resync (a wholesale rebuild), not on disconnect. Stop drawing when the client reports `Disconnected`. |
| `UnresolvedHandle` on apply | Batch 2 referenced a handle from batch 1 via `PendingInScheduled`, but batch 1 hasn't applied locally yet. Either wait for `SegmentMutationApplied` on batch 1, or let the server's resolver do the work (it will — the local `UnresolvedHandle` surface is cosmetic). |
