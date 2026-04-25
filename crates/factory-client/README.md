# factory-client

Client library for integrating `factory-lib` simulations into game engines (Bevy, Godot, custom). Provides:

- `NetworkedClient` — transport-agnostic client state machine for multiplayer
- `ClientWorldRef` / `ClientWorldMut` / `ObservationMut` / `WorldMutationClient` — per-world facades for reads, mutations, and observation
- `ClientServices` — per-segment render caches with sub-tick interpolation
- `RenderTick` — tick + frame-fraction bundle for smooth animation between sim steps

For single-player / "host your own session," see [`factory-host`](../factory-host/) which composes `NetworkedClient` with a bare `ServerSubsystem` against one shared `SimHost`. For the authoritative dedicated-server side, see [`factory-server`](../factory-server/).

## Quick Start (Networked Client)

```rust
use factory_client::{ClientInput, ClientOutput, NetworkedClient, RenderTick};
use factory_protocol::ClientId;

let mut client = NetworkedClient::new();

// --- Handshake: transport delivers the welcome ---
for out in client.process(ClientInput::ReceiveWelcome {
    assigned_segments: welcome.assigned_segments,
    initial_tick: welcome.initial_tick,
}) {
    if let ClientOutput::NeedSegment { segment_id } = out {
        let segment = transport.fetch_segment(segment_id).await;
        client.process(ClientInput::LoadSegment { segment_id, segment });
    }
}
client.set_client_id(ClientId(welcome.assigned_client_id));

// --- Engine integration ---
//
// Plug `pump_transport` into your engine's fixed-rate or transport-poll
// callback (Godot `_physics_process`, Bevy `FixedUpdate`); plug
// `render_frame` into the per-frame callback (Godot `_process`, Bevy
// `Update`). The server paces the sim — `process(ReceiveTick)` is what
// advances local state, not a wall-clock timer.

fn pump_transport(client: &mut NetworkedClient, transport: &mut Transport) {
    let w = client.sole_world().unwrap();

    for intent in drain_player_intents() {
        let ack = client
            .world_mut(w).unwrap()
            .mutations()
            .request_segment(intent.segment_id, intent.ops)
            .expect("intent built against fresh state");
        for output in ack.outputs { transport.send(output); }
    }

    for input in transport.drain_inbound() {
        for output in client.process(input) { transport.send(output); }
    }
}

fn render_frame(client: &mut NetworkedClient, frame_fraction: f32) {
    let w = client.sole_world().unwrap();
    client.observation_mut(w).unwrap()
          .set_observed_factories(segment_id, &visible_factory_ids);

    let rt = RenderTick::new(client.current_tick(), frame_fraction.clamp(0.0, 1.0));
    let mut scratch: Vec<u32> = Vec::new();
    let view = client.render_view();
    if let Some(entry) = view.belt_cache(segment_id).and_then(|c| c.get(belt_id)) {
        let distances = entry.distances_into(rt, &mut scratch);
        let item_types = entry.item_types();
        for (i, &distance) in distances.iter().enumerate() {
            draw_item(distance, item_types[i]);
        }
    }
}
```

See [`docs/claude/client-integration.md`](../../docs/claude/client-integration.md) for the full walkthrough: state machine, event table, mutation semantics, checksum resync, error handling, common pitfalls.

## Core Types

| Type | Purpose |
|---|---|
| [`NetworkedClient`](src/lib.rs) | Top-level container: owns `SimHost` + `SimState` + `ClientServices` as three disjoint top-level fields. Drive via `process(ClientInput)` → `Vec<ClientOutput>`, or split-phase via `tick_sim()` + `apply_commits()` + `render_view()`. |
| `SimState` | Sim-only state (request bookkeeping, scheduled mutations, state machine). Owned by `NetworkedClient`. Disjoint from `ClientServices` so Phase 1 (sim advance) doesn't touch render caches. |
| `ClientServices` | Per-segment / per-world render caches. Mutated only in Phase 2 (`apply_commits`) and Phase 3 read via `render_view()`. |
| `RenderView<'a>` | `&self`-flavoured Phase 3 facade returned by `client.render_view()` — disjoint from sim advance / cache sync. |
| `CommitBatch` / `SimTickResult` | Phase 1 output: per-segment / per-world commits a renderer needs to learn about, plus per-tick `ClientOutput` events. |
| `ClientView<'a>` | Transient `{ &mut Universe, &mut ClientServices }` bundle used by single-segment cache-sync paths (e.g. `mutate_segment`). The full three-phase tick path bypasses this. |
| `ClientWorldRef` / `ClientWorldMut` | Per-world facades reached from `client.world(w)` / `client.world_mut(w)`. Deref to core `WorldRef` / `WorldMut` for session-scope queries. |
| `ObservationRef` / `ObservationMut` | Per-world observation facades reached from `client.observation(w)` / `client.observation_mut(w)`. Deliberately decoupled from mutation. |
| `WorldMutationClient` | Wire submission facade reached from `client.world_mut(w)?.mutations()`. Handles both `request_segment` and `request_power_topology` wire families plus `cancel`. |
| `RenderTick` | `(tick: Ticks, fraction: f32)` — passed to every interpolation query. |

## Rendering Caches

Caches sync automatically on every tick, gated on observation. Unobserved entities incur zero memory and zero sync cost — observation is the frustum-culling signal.

| Cache | Populate | Read |
|---|---|---|
| Belt | `observation_mut(w).observe_segment_belts(seg)` (all) or `.observe_belt(seg, id)` (per-belt) | `render_view().belt_cache(seg)?.get(id).distances_into(rt, &mut scratch)` |
| Factory | `observation_mut(w).set_observed_factories(seg, &ids)` | `render_view().factory_cache(seg)?.get(id).progress(rt)` / `.power_satisfaction()` / `.status()` |
| Fluid buffer | Same observation set as factories | `render_view().fluid_buffer_cache(seg)?.get(id).consumer_fill_ratio(port, rt)` |
| Active power buffer | `observation_mut(w).set_observed_active_power_buffers(&[id])` (world-scoped) | `render_view().active_power_buffer_cache(w)?.get(id).fill_ratio(rt)` |
| Fluid network pool | `observation_mut(w).set_observed_fluid_tanks(&[tank_ref])` (world-scoped, cache keyed by network) | `render_view().fluid_network_pool_cache(w)?.get(network).tank_fill(rt, capacity)` |

Declarative form: build an `ObservationSet` and call `set_observation(&set)` — the library diffs against the current state. See [`docs/claude/api-guide.md`](../../docs/claude/api-guide.md) § Rendering Caches for the worked pattern and the "per-kind observation" design decisions.

## Submitting Mutations

Two wire families, same facade:

```rust
use factory_client::{WorldMutationError, SubmissionAck};

let mut submit = client.world_mut(w).unwrap().mutations();

// Segment family: build / destroy / recipe / edges.
let ack: SubmissionAck = submit.request_segment(segment_id, mutation_ops)?;

// World family: power topology.
let ack: SubmissionAck = submit.request_power_topology(power_topology_ops)?;

// Cancel a previously-submitted request.
let outputs = submit.cancel(ack.request_id)?;  // CancelError on failure
```

`request_power_topology` pre-validates locally (via `validate_power_topology_ops`) and fails fast with `WorldMutationError::InvalidPowerTopology` before the wire. `request_segment` does NOT pre-validate mutation-family ops beyond the cross-world segment check — call `Universe::validate_wire_ops(segment, &ops)` yourself for ghost-time checks. See [`docs/claude/api-guide.md`](../../docs/claude/api-guide.md) § Speculative / pre-submit validation.

Commit semantics are best-effort: the server applies every op that passes validation; per-op failures surface in `AppliedMutation::operation_failures` with `FailureKind::Direct | DependencyFailed`. Pre-validate locally if you want all-or-nothing.

## Game Engine Integration

### Bevy

```rust
#[derive(Resource)]
struct Sim { client: NetworkedClient }

fn simulation_tick(mut sim: ResMut<Sim>, transport: ResMut<Transport>) {
    for input in transport.drain_inbound() {
        for output in sim.client.process(input) { transport.send(output); }
    }
}

fn render_belts(sim: Res<Sim>, time: Res<Time>, /* ... */) {
    let rt = RenderTick::new(sim.client.current_tick(), frame_fraction(&time));
    // read sim.client.render_view().belt_cache(seg)?.get(belt_id).distances_into(rt, &mut scratch)
}
```

### Godot (gdext)

```rust
#[godot_api]
impl FactoryWorld {
    #[func]
    fn poll_network(&mut self) {
        for input in self.transport.drain_inbound() {
            for output in self.client.process(input) { self.transport.send(output); }
        }
    }

    #[func]
    fn belt_item_distances(&mut self, seg: i64, belt: i64) -> PackedFloat32Array {
        let rt = RenderTick::new(self.client.current_tick(), self.frame_fraction);
        let seg_id = SegmentId::from_raw(seg as u32);
        let belt_id = BeltId::new(belt as u16);
        let view = self.client.render_view();
        let Some(entry) = view.belt_cache(seg_id).and_then(|c| c.get(belt_id)) else {
            return PackedFloat32Array::new();
        };
        let mut scratch: Vec<u32> = Vec::new();
        entry.distances_into(rt, &mut scratch).iter().map(|&d| d as f32).collect()
    }
}
```

## Dependency

```toml
[dependencies]
factory-client = { path = "..." }
# factory-core and factory-types are re-exported by factory-client;
# you do NOT need to depend on them directly.
```

## License

See repository root.
