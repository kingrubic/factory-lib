# Future Work Notes

## Serialization (Serde)

When adding serde support for segments, consider introducing a unified `SleepState` DTO struct for clean serialization of component wake state. The struct would contain:
- `wake_at_tick: Option<Ticks>` - scheduled wake tick
- `last_computed_tick: Ticks` - for lazy fast-forward

Currently wake state is stored in SoA arrays (`FactoryArrays`, `BeltSleepArrays`, `RouterArrays`). For serialization, a unified DTO would simplify the serialize/deserialize paths.

## Networking

Core networking is complete (server as sole handle allocator, cross-batch refs, typed per-op failures, power-topology wire family; the opaque metadata channel was removed). See [networking.md](networking.md) for current architecture. Remaining work:

- **Segment-granularity snapshots**: Initial sync and resync currently ship per-world `WorldSnapshotBundle`s (full segment payloads for each subscribed world). For large worlds, segment-level delta sync would reduce bandwidth. Defer until per-world bundles prove too expensive.
- **Command batching**: Multiple mutations in rapid succession could be batched into a single protocol message to reduce per-message overhead. Not needed for alpha.
- **Blueprint pasting**: A blueprint paste is N `SegmentOp` operations. The wire protocol already delivers best-effort per-op semantics (`AppliedSegmentMutation::operation_failures`), which is what a blueprint paste wants — place what you can, report the rest. If a future need arises for single-message all-or-nothing blueprints, add a meta-command then.
- **Authority transfer**: Currently clients can only mutate their assigned segments. Multi-player collaboration (both players building in the same segment) requires conflict resolution. Defer to post-alpha.
- **Protocol-level wire format**: The resync payloads embed `factory-core` snapshot types directly (`UniverseContext` is a core type re-exported by `factory-protocol`; `WorldSnapshotBundle` carries core `WorldSnapshot` / segment payloads). If we need to decouple core serialization from the wire format (e.g., for versioning or compression), introduce fully protocol-owned snapshot types in `factory-protocol`.
