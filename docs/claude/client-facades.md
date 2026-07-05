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
├── host:      SimHost             (sole owner of Universe)
│   └── Universe                   (contains N worlds)
│       └── World { segments, power, ... }   × N
├── sim_state: SimState            (sim-only state; no render caches)
│   ├── state:    ClientState
│   ├── pending_requests          ┐
│   ├── scheduled_mutations       ├─ back WorldMutator<'_>
│   ├── scheduled_power_topology  │  (reached via ClientWorldMut::mutations)
│   ├── next_request_id           ┘
│   ├── pending_segments
│   ├── awaiting_resync
│   └── world_sync_scratch        (reusable cache-sync scratch)
├── services:  ClientServices     (render caches: factory/belt/buffer/fluid/APB,
│                                   + the spatial_render addon render half)
└── spatial:   SpatialSim         (factory-drone; the client-addon SIM half —
                                    paired mirror driver, scheduler off)
```

The four top-level fields are deliberately disjoint so the tick
phases can hold the borrows they need without aliasing:

| Phase                    | Borrows                                              |
|--------------------------|------------------------------------------------------|
| 1. `tick_sim`            | `&mut Universe + &mut SimState + &mut ClientServices + &mut SpatialSim` |
| 2. `sync_render_caches`       | `&Universe + &mut SimState + &mut ClientServices`    |
| 3. `render_view` (read)  | `&ClientServices`                                    |

## Facades handed out by `NetworkedClient`

```
NetworkedClient::
  worlds() -> impl Iterator<WorldId>                      ─ enumeration
  assigned_worlds() -> &[WorldId]                         ─ enumeration
  universe() -> &Universe                                 ─ escape hatch
  host() / host_mut()                                     ─ escape hatch
  services() / services_mut() -> &[mut] ClientServices    ─ sync-path access; renderers should prefer render_view()

  world(id)           -> Option<ClientWorldRef<'_>>       ┐ per-world,
  world_mut(id)       -> Option<ClientWorldMut<'_>>       │ client tier
  observation(id)     -> Option<ObservationRef<'_>>       │
  observation_mut(id) -> Option<ObservationMut<'_>>       ┘

  tick_sim()          -> Vec<ClientOutput>                ─ Phase 1 (sim advance)
  sync_render_caches()                                    ─ Phase 2 (cache sync)
  render_view()       -> RenderView<'_>                   ─ Phase 3 (read-only)
  split_mut()         -> (&mut SimHost, &mut SimState, &mut ClientServices)

  view_mut()          -> ClientView<'_>                   ─ single-segment cache-sync paths
```

`ClientWorldMut::mutations()` returns the `WorldMutator<'_>`
wire-submission sub-view (see below) — the unified entry point for
both segment and power-topology wire families, scoped to the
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
                                                         WorldMutator<'a>  (client-only, from ClientWorldMut::mutations)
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
| `WorldMutator`   | client | one world   | `&Universe` + `&mut {pending, next_request_id}` + `&{scheduled_mutations, scheduled_power_topology}` |
| `RenderView<'a>`        | client | universe    | `&ClientServices` (Phase 3 — pure `&self`)                                           |
| `ClientView`            | client | universe    | `&mut Universe` + `&mut ClientServices` (single-segment sync paths)                  |

`WorldMutator` is reached via
`ClientWorldMut::mutations()`. Both the segment-mutation and
power-topology wire families share a single process-global `u64`
`request_id` space (one `pending` table + one `next_request_id`), so the
facade holds reborrows of those universe-wide fields while still scoping
each submitted request to the enclosing world.

`RenderView` is the renderer-side facade — `&self` everywhere — produced
by `client.render_view()` and `host.render_view()`. It is the entry point
Phase 3 (render reads) uses; it is disjoint from the `&mut self` borrows
held by `tick_sim` / `sync_render_caches`, so the borrow checker statically
prevents rendering from racing with sim advance or cache sync.

`ClientView` is now used only by single-segment cache-sync paths
(`commit_segment_batch`; same-frame cache sync flows through the free
`apply_commit_cache_effects_impl` in `mutation_pump`). The full
three-phase tick path bypasses it.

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
| Render — read interpolated cache state                     | `client.render_view().*`              |
| Configure universe-wide settings (stack size, slot limits) | `client` directly (flat methods)     |
| Accumulate or cap research                                 | `client` directly (flat methods)     |
| Manage drone networks / transport cost configs             | `client` directly (flat methods)     |
| Query `Universe` state not covered by a facade             | `client.universe()` (read-only)      |
| Work against `Universe` without cache sync (server/host)   | core tier: `universe.world(w)?`      |
| Drive sim+render concurrently across threads               | `ConcurrentNetworkedClient` / `ConcurrentListenHost` |

## Concurrent wrappers

`factory-client::concurrent::ConcurrentNetworkedClient` and
`factory-host::concurrent::ConcurrentListenHost` wrap their bare
counterparts with two locks (no feature flag; always available):

- `parking_lot::Mutex<SimSlot>` — sim-side state. Held by the sim thread
  for the duration of [`tick_sim`]. Render reads are unaffected because
  they don't touch sim state.
- `parking_lot::RwLock<ClientServices>` — render caches **and the addon
  render projection** (drone flights / construction flights / ghosts, on
  `ClientServices::spatial_render`). Render threads hold read guards for each
  frame. On the listen-host wrapper the sim thread takes the write guard only
  for overlay dispatch + the render-cache sync; on the networked wrapper the
  guard is acquired **before the sim phase** and held through sync, post-sync,
  and the addon late-publish (see below).

**Lock order**: always **sim before services**. Every method that takes
both locks acquires sim first.

| Phase | Wrapper method | Locks held | Render impact |
|---|---|---|---|
| 1. tick_sim (listen-host) | `ConcurrentListenHost::tick_sim()` | sim | none — the long server tick runs sim-only |
| 1. tick_sim (networked) | `ConcurrentNetworkedClient::tick_sim()` | sim + services-write | blocked for the phase — `UniverseOp::RemoveWorld` may scrub services mid-phase, so the write guard is held (unused in steady state) |
| 2. sync | `sync_render_caches()` | sim + services-write | brief block (µs) |
| 3. render | `render_view()` | services-read | concurrent reads OK |
| 3. render (addon) | `render_view().active_flights()` / `construction_flights()` / `ghost_render(seg)` | services-read | concurrent reads OK — the drone / ghost / construction render projection lives on `ClientServices`, so these never take the sim lock |
| obs | `with_observation(w, &#124;obs&#124; …)` | sim + services-write | brief block |
| wire | `process(ClientInput)` (NetworkedClient only) | per-variant | see below |

`ConcurrentNetworkedClient::process` dispatches a `ClientInput` under
per-variant lock cadence:

- `ReceiveTick`: sim mutex held continuously across the sim phase, the
  services-write window, and the post-sync wire bookkeeping (id-mapping drift,
  `SegmentMutationApplied` / `WorldMutationApplied` emission, checksum desync,
  `SendTickAck`). The services-write guard is acquired **once, up front —
  before the sim phase** (`UniverseOp::RemoveWorld` applies during the sim
  phase and must scrub services in lockstep; the `ReceiveTick` arm's own
  comment records this) and held across sim → deferred-bundle install →
  render sync → post-sync → the addon render late-publish. It is **not**
  released and reacquired anywhere in that chain — a release between the sync
  and the late-publish would open a reader window for a ghost+entity
  double-draw at the born-config teardown. Render reads therefore block for
  the full `ReceiveTick` processing (one write acquisition per tick; the
  pre-sync span mutates services only on a `RemoveWorld` apply).
- Resync-stream variants: `ReceiveUniverseContext` / `ReceiveWorldSnapshot`
  hold both locks for their brief allocation + REPLACE. `ReceiveResyncComplete`
  is NOT one held acquisition — it drains the buffered inputs under the **sim
  lock only**, then recursively `process`es each buffered input **re-acquiring
  locks per entry** (fine on the cold post-resync path), and takes both locks
  only briefly at the tail for the deferred-bundle apply.
- All other variants (`ReceiveWelcome`, `LoadSegment`,
  `ReceiveSegmentMutationScheduled` / `Rejected` / `Cancelled`,
  `ReceiveWorldMutationScheduled` / `Rejected`,
  `ReceiveUniverseMutationScheduled` / `Applied`,
  `ReceiveWorldSubscribed` / `WorldUnsubscribed` / `SubscribeRejected`,
  `Disconnected`): sim mutex only.

Setup-time mutations stay on the bare type — build a `NetworkedClient` /
`ListenHost`, configure it, then `ConcurrentX::from_inner(bare)` to wrap.
Mid-run direct-universe mutation isn't supported on the wrapper;
`into_inner` for the round-trip if a test really needs it.

## Maintenance convention

Any change that **adds, renames, or alters the borrow shape** of a facade
(`WorldRef`/`WorldMut`/`ClientWorld*`/`Observation*`/`WorldMutator`/
`ClientView` — or new ones) must update this doc in the same commit.
Diagrams, the scope+borrows table, and the "when to use which" table all
drift silently if not updated alongside the code.
