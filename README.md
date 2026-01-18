# factory-lib

Rust libraries for simulating factory game components. WIP! I *really* want to build a factory game simulation that can scale very hard. I think the interesting "mechanic" here is to be able to "compile" a factory segment, where we skip the intermediate stages in a factory pipeline once we've verified it is built properly.

# Design Considerations

I like the satisfactory style format that prefers splitters (Satisfactory) over inserters (Factorio, DSP). It seems like this should make scalability and optimizations easier, but who knows. So for now I'm going to have splitters/mergers and no inserters.

Exploit lazy eval where possible: most of the time things arent actually happening. The rendering part of the client has to update things every tick or every few ticks for visual feedback, but the actual factory simulation should be event based. There likely aren't scenarios where a factory is doing something meaningful 60 times a second, most factory games have a min cycle time of ~1 second, and throughput is scaled up through item stacks.

Exploit work batching where possible: This is just classic optimization - use work batching, simd, etc. Since the purpose is to scale, we need to be able to do operations in bulk if they take any meaningful amount of time.

Do less: If we can just do less, do less. We are ok paying more "upfront" cost on user interactions with factory in order to optimize the running steady state tickrate of the factory.

# Crates

| Crate | Description |
|-------|-------------|
| [factory-types](crates/factory-types/) | Shared ID types and primitives (wire format) |
| [factory-core](crates/factory-core/) | Deterministic simulation: segments, factories, belts, power, drones |
| [factory-protocol](crates/factory-protocol/) | Network messages (rkyv serialization) |
| [factory-server](crates/factory-server/) | Authoritative QUIC server |
| [factory-client](crates/factory-client/) | Client library for game engine integration (Bevy/Godot) |

See individual crate READMEs for detailed documentation.

# Vibes

Also, trying out how hard I can vibe. Current thoughts are mixed, but gotta push it hard to learn.

# License

This project is licensed under GPL-3.0-only. See [LICENSE](LICENSE).

# Contributions

By opening a Pull Request, you agree to the CLA ([CLA.md](CLA.md)).
Commercial licensing may be available from the project owner; see [COMMERCIAL_LICENSE.md](COMMERCIAL_LICENSE.md) (informational only).
