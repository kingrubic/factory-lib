# Client Facade Hierarchy

This doc is the reference map for the two-tier facade system on top of
`Universe`. It answers "which facade do I use to do X?" and "what does
each view borrow?" — the knobs you need to reason about borrowing and
caller ergonomics.

See also:
- [`api-guide.md`](api-guide.md) — layer hierarchy + method-level table.
- [`multiplayer.md`](multiplayer.md) — the lockstep model that drove the
  core-vs-client tier split.
- [`architecture.md`](architecture.md) — `Universe`/`World`/`Segment`
  relationships underneath the facades.

## Why two tiers

`Universe` is the shared simulation object. `factory-server`,
`factory-host`, and `factory-client` all need typed per-world access, but
only `factory-client` owns render-cache sync. The two-tier split lets the
server / listen-host consume a **core-tier** facade (`WorldRef` /
`WorldMut` in `factory-core::world::view`) without pulling in the client
cache wrapper, while game clients use the **client-tier** composition
(`ClientWorldRef` / `ClientWorldMut` in `factory-client::world`) that
wraps the core tier with automatic cache invalidation.

## Ownership

```
NetworkedClient                    (top-level; the one type GDExtension binds)
├── host: SimHost                  (sole owner of Universe — Option C, issue #69)
│   └── Universe                   (contains N worlds)
│       └── World { segments, power, ... }   × N
└── client: ClientSubsystem
    ├── services: ClientServices   (render caches: factory/belt/buffer/fluid/APB)
    ├── state:    ClientState
    ├── pending_requests          ┐
    ├── scheduled_mutations       ├─ back WorldMutationClient<'_>
    ├── scheduled_power_topology  │  (reached via ClientWorldMut::mutations)
    ├── next_request_id           ┘
    ├── pending_segments
    ├── awaiting_resync
    └── world_sync_scratch
```

## Facades handed out by `NetworkedClient`

```
NetworkedClient::
  worlds() -> impl Iterator<WorldId>                      ─ enumeration
  sole_world() -> Result<WorldId, WorldCountError>        ─ enumeration
  universe() -> &Universe                                 ─ escape hatch
  host() / host_mut()                                     ─ escape hatch
  services() / services_mut() -> &[mut] ClientServices    ─ escape hatch

  world(id)           -> Option<ClientWorldRef<'_>>       ┐ per-world,
  world_mut(id)       -> Option<ClientWorldMut<'_>>       │ client tier
  observation(id)     -> Option<ObservationRef<'_>>       │
  observation_mut(id) -> Option<ObservationMut<'_>>       ┘

  view_mut()          -> ClientView<'_>                   ─ pub(crate) internal
```

`ClientWorldMut::mutations()` returns the `WorldMutationClient<'_>`
wire-submission sub-view (see below) — the Phase 7 unified entry point
for both segment and power-topology wire families, scoped to the
enclosing world.

## Core tier vs client tier

```
factory-core::world::view                  factory-client::world
(canonical, caches-free)                   (composes core + caches)

WorldRef<'a> { &Universe, WorldId }  ◀── composed by ─── ClientWorldRef<'a>
                                                           { core: WorldRef<'a>,
                                                             services: &'a ClientServices }
                                                           Deref<Target = WorldRef>

WorldMut<'a> { &mut Universe, WorldId } ◀ composed by ─── ClientWorldMut<'a>
                                                           { core: WorldMut<'a>,
                                                             services: &'a mut ClientServices,
                                                             pending_requests: &'a mut ...,
                                                             next_request_id:  &'a mut u64,
                                                             scheduled_mutations: &'a ...,
                                                             scheduled_power_topology: &'a ... }
                                                           no DerefMut; .view() downgrades

                                                         ObservationRef<'a>       (client-only)
                                                         ObservationMut<'a>       (client-only)
                                                         WorldMutationClient<'a>  (client-only, from ClientWorldMut::mutations)
                                                         ClientView<'a>           (pub(crate), bundle)
```

`factory-server` and `factory-host` consume `WorldRef`/`WorldMut` directly
— they don't depend on `factory-client`.

## Scope + borrows

| View                    | Tier   | Scope       | Borrows (conceptual)                                                                |
|-------------------------|--------|-------------|--------------------------------------------------------------------------------------|
| `WorldRef<'a>`          | core   | one world   | `&Universe`                                                                          |
| `WorldMut<'a>`          | core   | one world   | `&mut Universe`                                                                      |
| `ClientWorldRef`        | client | one world   | `WorldRef` + `&ClientServices`                                                       |
| `ClientWorldMut`        | client | one world   | `WorldMut` + `&mut ClientServices` + `&mut {pending, next_request_id}` + `&{scheduled_mutations, scheduled_power_topology}` |
| `ObservationRef`        | client | one world   | `&Universe` + `&ClientServices`                                                      |
| `ObservationMut`        | client | one world   | `&mut Universe` + `&mut ClientServices`                                              |
| `WorldMutationClient`   | client | one world   | `&Universe` + `&mut {pending, next_request_id}` + `&{scheduled_mutations, scheduled_power_topology}` |
| `ClientView`            | client | universe    | `&mut Universe` + `&mut ClientSubsystem` (disjoint-borrow bundle)                    |

`WorldMutationClient` is reached via
`ClientWorldMut::mutations()`. Both the segment-mutation and
power-topology wire families share a single process-global `u64`
`request_id` space (one `pending` table + one `next_request_id`), so the
facade holds reborrows of those universe-wide fields while still scoping
each submitted request to the enclosing world.

`ClientView` is an internal `pub(crate)` disjoint-borrow bundle used by
`NetworkedClient::process` and `factory-host::ListenHost` for the tick
pump. Game clients never construct it.

## When to use which

| I want to...                                               | Use                                  |
|-----------------------------------------------------------:|:-------------------------------------|
| Read a segment's state in one world                        | `client.world(w)?.*`                 |
| Mutate a segment in one world (with auto cache sync)       | `client.world_mut(w)?.*`             |
| Tell the renderer which entities to keep warm              | `client.observation_mut(w)?.*`       |
| Read observation state                                     | `client.observation(w)?.*`           |
| Submit a segment mutation to the server                    | `client.world_mut(w)?.mutations().request_segment(...)` |
| Submit a power-topology request to the server              | `client.world_mut(w)?.mutations().request_power_topology(...)` |
| Track pending / scheduled wire requests                    | `client.world_mut(w)?.mutations().pending_count()` etc.  |
| Configure universe-wide settings (stack size, slot limits) | `client` directly (flat methods)     |
| Accumulate or cap research                                 | `client` directly (flat methods)     |
| Manage drone networks / transport cost configs             | `client` directly (flat methods)     |
| Query `Universe` state not covered by a facade             | `client.universe()` (read-only)      |
| Work against `Universe` without cache sync (server/host)   | core tier: `universe.world(w)?`      |

## Maintenance convention

Any change that **adds, renames, or alters the borrow shape** of a facade
(`WorldRef`/`WorldMut`/`ClientWorld*`/`Observation*`/`WorldMutationClient`/
`ClientView` — or new ones) must update this doc in the same commit.
Diagrams, the scope+borrows table, and the "when to use which" table all
drift silently if not updated alongside the code.
