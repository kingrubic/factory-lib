# factory-lib

Rust libraries for simulating factory game components. Built for scale: deterministic tick-based simulation, SoA hot paths, lazy-evaluation sleep/wake, segment-level parallelism, and first-class multiplayer support via lockstep + client-initiated resync.

## Quick Start

Pick a deployment mode:

### Single-player / listen host (client-is-server)

```rust
use factory_host::{ListenHost, LocalClientRequest, LocalClientEvent};
use factory_client::RenderTick;
use factory_client::factory_core::logistics::SlotLimitConfig;
use factory_client::factory_core::utils::builders::{FactoryBuilder, SegmentBuilder};

let mut host = ListenHost::new();
let w = host.sole_world().unwrap();

// Setup-time: build the initial universe.
let node = host.add_power_node(w);
let gen  = host.add_passive_generator(w, 10_000);
host.attach_passive_generator(gen, node)?;

let cfg = host.add_slot_limit_config(SlotLimitConfig::unlimited());
let segment = SegmentBuilder::new()
    .factory(FactoryBuilder::source(1, 2, 60).with_power_consumer(node, 100))
    .storage(1000, cfg)
    .connect_factory_to_storage(0, 0)
    .build_for_world(host.universe(), w);
let segment_id = host.add_segment(w, segment)?;

// Game integration: plug `host.tick(...)` into your engine's fixed-rate
// callback (Godot `_physics_process`, Bevy `FixedUpdate`, Unity
// `FixedUpdate`) and your render code into the per-frame callback
// (Godot `_process`, Bevy `Update`, Unity `Update`). The engine schedules
// each at its own rate; both callbacks run sequentially on the same
// thread by default.

fn fixed_step(host: &mut ListenHost) {
    let requests: Vec<LocalClientRequest> = drain_player_actions();
    for event in host.tick(requests) {
        match event {
            LocalClientEvent::MutationApplied(m) => { /* rebind pending IDs */ }
            LocalClientEvent::TickCompleted { tick } => { /* per-tick hook */ }
            _ => {}
        }
    }
}

fn render_frame(host: &mut ListenHost, frame_fraction: f32) {
    let rt = RenderTick::new(host.current_tick(), frame_fraction.clamp(0.0, 1.0));
    // ... observation + cache reads
}
```

### Multiplayer client (connects to a remote `DedicatedServer`)

```rust
use factory_client::{NetworkedClient, ClientInput, ClientOutput};

let mut client = NetworkedClient::new();

// Drive via your transport layer. `process(ClientInput::*)` returns `Vec<ClientOutput>`;
// route each output to the wire (`SendMutationRequest`, `SendTickAck`, …) and each
// inbound message back in (`ReceiveWelcome`, `ReceiveTick`, …).
for output in client.process(ClientInput::ReceiveWelcome { /* … */ }) { /* … */ }
```

See [docs/claude/client-integration.md](docs/claude/client-integration.md) for the full game-loop walkthrough, event handling, rendering caches, and troubleshooting.

## Layer Hierarchy

```
SimState / ListenHost  ← Game engine integration, rendering caches
         │
         ▼
     Universe                 ← Session-level: research, drone networks, registries, current_tick
         │  owns: DenseMap<WorldId, World>
         ▼
      World                   ← Power-closed segment group: power graphs, fluid topology, segments
         │  owns: DenseMap<SegmentId, Arc<Mutex<Segment>>>
         ▼
     Segment                  ← Self-contained simulation unit: belts, factories, routers, storage, fluid, drones
```

Game clients interact through `factory-client` (remote) or `factory-host` (listen). Both re-export `factory-core` and `factory-types`, so a game crate only needs one direct dependency.

## Crates

| Crate | Description |
|-------|-------------|
| [factory-types](crates/factory-types/) | Shared ID types and primitives with rkyv derives (wire format). |
| [factory-core](crates/factory-core/) | Deterministic simulation: `Universe`, `World`, `Segment`; factories, belts, routers, power, fluid, drones. Owns `SimHost`. |
| [factory-protocol](crates/factory-protocol/) | Wire messages (rkyv): `MutationRequest`, `ServerTick`, `UniverseSnapshot`, `ScheduledMutationHandle`, … |
| [factory-server](crates/factory-server/) | `ServerSubsystem` (bare) + `DedicatedServer` (`SimHost` + `ServerSubsystem`) — authoritative simulation, mutation scheduling, liveness, resync. |
| [factory-client](crates/factory-client/) | `NetworkedClient` (`SimHost` + `SimState`) — transport-agnostic client: state machine, render caches, per-world facades. |
| [factory-host](crates/factory-host/) | `ListenHost` — single-process deployment composing `NetworkedClient` + bare `ServerSubsystem` against one shared `SimHost`. |

Every deployment (`DedicatedServer`, `NetworkedClient`, `ListenHost`) holds exactly one `SimHost`. Only one subsystem borrows `&mut Universe` at a time, enforced at compile time via `ClientView` / `ServerView` transient bundles — no locks.

## Documentation

Start here if you're integrating the library:

- **[Client Integration Guide](docs/claude/client-integration.md)** — game-loop walkthrough for `NetworkedClient` and `ListenHost`, event handling, rendering, troubleshooting.
- **[API Guide](docs/claude/api-guide.md)** — layer hierarchy, per-world facades, full quick-reference table of operations.
- **[Client Facades](docs/claude/client-facades.md)** — `ClientWorldRef` / `ClientWorldMut` / `ObservationMut` / `WorldMutator` borrow rules.

Architecture and design:

- **[Architecture](docs/claude/architecture.md)** — modules, systems, buffer design, SoA placement.
- **[Networking](docs/claude/networking.md)** — client-server protocol, mutation flow, listen-host loopback.
- **[Multiplayer](docs/claude/multiplayer.md)** — lockstep replication, apply-at-tick, tickrate, prediction-as-overlay rationale.
- **[ID Generation](docs/claude/id-generation.md)** — narrow IDs + per-array generation sidecars.
- **[Scope Boundaries](docs/claude/scope-boundaries.md)** — what the library does and does not do.

Other:

- [Patterns](docs/claude/patterns.md), [Review Checklists](docs/claude/review-checklists.md), [Test Organization](docs/claude/test-organization.md), [Future Work](docs/claude/future-work.md).

## Design Philosophy

- **Memory bandwidth over compute.** Factory sims are bottlenecked by cache pressure, not ALU throughput. SoA hot paths, sentinel IDs instead of `Option<T>` in hot arrays, narrow types where they fit.
- **Lazy evaluation.** Components sleep when idle and wake on events or scheduled ticks. Steady-state factories idle between cycles instead of polling every tick.
- **Satisfactory-style logistics.** Splitters / mergers / routers; belts branch and merge. No Factorio-style inserters.
- **Segment-local mutable state.** All mutable simulation state lives in a segment; segments run in parallel on a pinned worker pool (bin-per-worker by `segment_id`, so each segment stays on the same OS thread every tick for L1/L2 residency).
- **Determinism as a protocol contract.** Clients and server run the same simulation; the server streams only what clients can't compute locally (drone arrivals, mutation broadcasts, periodic checksums). Checksum divergence triggers a client-initiated resync.
- **Pay upfront, run cheap.** Topology caches rebuild on mutation so the tick path stays branch-free. Higher build cost, lower steady-state cost.

## Building and Testing

```bash
# Fast per-commit: runs under a second per stress test
cargo nextest run --features sanity-check
cargo test --doc

# Full-scale stress tests (~45s extra) — scale is selected by nextest profile,
# not a feature flag; the `stress` profile runs only the `*_stress_full` variants
cargo nextest run --profile stress --features sanity-check

# Lint (must pass with no warnings — pre-commit hook enforces)
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --all
```

`sanity-check` enables runtime invariant checks inside `sanity_check()` methods on SoA types. **Always run tests with it** — a test failure under `--features sanity-check` that passes without is almost never transient; it's a real tombstone / bookkeeping bug.

## License

GPL-3.0-only. See [LICENSE](LICENSE).

## Contributions

By opening a Pull Request, you agree to the CLA ([CLA.md](CLA.md)). Commercial licensing may be available from the project owner; see [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) (informational only).
