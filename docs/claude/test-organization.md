# Test Organization

Tests are organized by API access level:

## External tests (`crates/factory-core/tests/`)

Tests in `tests/` are compiled as a separate crate and can only use the **public API**. Both unit-style and integration-style tests belong here as long as they only need `pub` items.

```
tests/
├── common/              # Shared test utilities (assertions, segment helpers)
├── execution/           # Segment execution (batch scheduling, compiled mode, parallel visits, stress)
├── fluid/               # Fluid node topology (merge/split, tanks, sources, entity attachment)
├── logistics/           # Belt + buffer interactions (backpressure, travel times, routers)
├── power/               # Power systems (fuel bootstrap, partial satisfaction)
├── production/          # Factory + buffer chains (factory_arrays, simple_chain, recipe_change)
├── world/               # World orchestration (orchestrator, fluid integration, snapshots, station management, mutation integration)
└── *.rs                 # Entry point files declaring submodules
```

Drone/spatial tests (including determinism and the drone↔core parity suites) live in `crates/factory-spatial/tests/`, alongside the `closed_core_boundary.rs` dependency-cut assertion and the `composition.rs` Addon/CompositionDriver tests.

## Internal tests (`crates/factory-core/src/tests/`)

Integration-style tests that need `pub(crate)` methods or internal helpers to set up specific scenarios live in `src/tests/`. These are compiled as part of the crate and have full access to `pub(crate)` items, but are kept separate from source files to avoid bloating them.

```
src/tests/
├── mod.rs               # Declares submodules
├── belt/                # Belt integration tests needing pub(crate) access
│   ├── connection_io.rs # Belt↔router/factory connection IO behavior
│   ├── group_size.rs    # Belt group sizing
│   ├── mutation_lifecycle.rs # Belt mutation lifecycle behavior
│   ├── shrink_group.rs  # Group shrink on structural change
│   └── travel_times.rs  # End-to-end travel-time verification
├── factory/             # Factory integration tests needing pub(crate) access
│   ├── batch_execution.rs # Batch scheduling (classify, emit, consume-start)
│   ├── brownout.rs      # Power brownout scenarios (factory + power network interaction)
│   ├── buffer_loss_on_remove.rs # Buffer-content accounting on factory removal
│   └── recipe_change.rs # Mid-cycle recipe change behavior
├── fluid/               # Fluid integration tests needing pub(crate) access
│   └── type_mismatch.rs # Fluid type mismatch validation across node connections
└── router/              # Router integration tests needing pub(crate) access
    ├── buffer_loss_on_remove.rs
    ├── disconnect_belt_loss.rs
    ├── reassign_buffer_preservation.rs
    └── sleeping_wake.rs
```

## Inline tests (inline `#[cfg(test)]`)

Simple, focused tests of a single struct or function stay inline in their source file. Keep inline tests limited to the type they're colocated with — if a test exercises multiple components or grows into a multi-scenario suite, move it to `src/tests/`.

## Section Comments

Large test modules use section comments for organization:

```rust
// =========================================================================
// Wake Scheduling Tests
// =========================================================================

#[test]
fn wake_at_tick_schedules_correctly() { ... }
```

Common section groupings:
- **Panic/Validation Tests** - Input validation, bounds checking
- **Single Item Tests** - Basic operations with one item
- **Multi-Item Tests** - Batch operations, grouping behavior
- **Backpressure/Stall Tests** - Flow control, blocking conditions
- **State Query Tests** - Getters, inspection methods
