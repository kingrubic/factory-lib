# Future Work Notes

## Serialization (Serde)

When adding serde support for segments, consider introducing a unified `SleepState` DTO struct for clean serialization of component wake state. The struct would contain:
- `wake_at_tick: Option<Ticks>` - scheduled wake tick
- `last_computed_tick: Ticks` - for lazy fast-forward

Currently wake state is stored in SoA arrays (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`). For serialization, a unified DTO would simplify the serialize/deserialize paths.

## Networking

All core networking phases (1-7) are complete. See [networking.md](networking.md) for current architecture. Remaining work:

- **Segment-granularity snapshots**: Currently using universe-level `UniverseSnapshot` for initial sync and resync. For large worlds, segment-level delta sync would reduce bandwidth. Defer until universe snapshots prove too expensive.
- **Command batching**: Multiple mutations in rapid succession could be batched into a single protocol message to reduce per-message overhead. Not needed for alpha.
- **Blueprint pasting**: A blueprint paste is N `MutationOp` operations. Best-effort commit mode is implemented (see `mutate_segment_best_effort`), but the server doesn't yet accept a single meta-command that applies a blueprint atomically. Design the meta-command when needed.
- **Undo/cancel construction**: If a construction is in-progress and the player cancels, the client sends a cancel command. The server removes it from `pending_mutations` if not yet applied. Not yet implemented.
- **Authority transfer**: Currently clients can only mutate their assigned segments. Multi-player collaboration (both players building in the same segment) requires conflict resolution. Defer to post-alpha.
- **Protocol-level wire format**: The server currently sends `factory_core::UniverseSnapshot` directly for sync. If we need to decouple core serialization from the wire format (e.g., for versioning or compression), introduce a protocol-level snapshot type in `factory-protocol`.
