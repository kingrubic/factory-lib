# Spatial boundary — the `factory-core` ⊥ `factory-spatial` crate cut

**Status: landed at 5c-ii (`93075fa`).** This is the canonical
crate-boundary / ownership reference for the factory-spatial extraction.
Promoted from `step5c-design-woolly-zebra.md` §7 per the
persist-design-diagrams discipline. **Maintenance clause:** when the
spatial/core boundary, the `SpatialSim` driver shape, the dev-dep
posture, or the §7.4 segment-spatial lifecycle changes (5d repositions,
5e test-move + the `cargo tree` CI assertion, or any later work), update
this file in the same commit. It must stay true to the as-built tree.

## Ownership / dependency diagram

```
                         factory-types  factory-spatial-types
                              │   ┌───────────┘  │  (leaf: geometry
                              │   │   ┌──────────┘   + messages enums)
                              ▼   ▼   ▼
   ┌──────────────────── factory-core ───────────────────────┐
   │  CLOSED DETERMINISTIC SIM (no drone/scheduler):          │
   │  Universe{worlds,segments,power,research}; the closed     │
   │  tick seams run_closed_tick_core_pre/_core_wave/          │
   │  advance_tick/prepare_sync_bitmaps_all (pub); Segment     │
   │  {port_state} + port_power_parts_mut (pub port seam);     │
   │  CoreEffect/CancelOp/EnqueuedEffect/StructuralEvent       │
   │  (drone/effect.rs — generic two-lane seam vocab);         │
   │  structural_log + drain_structural_log (pub producer);    │
   │  UniverseSnapshot/UniverseContext + snapshot/from_snapshot │
   │  (drone-free). `Universe::run` is DELETED.                 │
   └───────▲───────────────────────────────▲──────────────────┘
           │ spatial→core (NORMAL, allowed) │ spatial→core (NORMAL)
   ┌───────┴───────────────┐        ┌───────┴───────────────────┐
   │  factory-spatial      │        │  factory-spatial-protocol  │
   │  SpatialSim driver     │        │  Spatial* re-export (now   │
   │  (::tick = the ex-     │        │  factory_spatial::*);      │
   │  Universe::run body);  │        │  DroneSegmentOutputs/      │
   │  DroneNetwork/Flight   │        │  SpatialTick. NO           │
   │  Arrays/SupplierCache/ │        │  factory-protocol edge.    │
   │  DroneQueues/scheduler; │       └────────────▲───────────────┘
   │  segment_spatial(+§7.4 │                     │
   │  lazy reconcile);      │        factory-server / factory-client
   │  active_flights;       │        / factory-host (compose core ⊕
   │  cancel-lane;          │        SpatialSim, PAIRED; SpatialSim
   │  consume_structural    │        drives the scheduler via core's
   │  consumer; Spatial*/   │        PUBLIC seams; spatial()/
   │  SaveBlob/state_hash/  │        spatial_mut()/universe_and_
   │  to_save_bytes         │        spatial_mut() accessors)
   └───────────────────────┘
            ▲  (factory-core  →  factory-spatial  is DEV-ONLY:
            └─  [dev-dependencies] only — Option A, see below)

   cargo tree -e normal -p factory-core  ⊅  factory-spatial
       (the closed-core compile-time proof; the #[test]/CI
        assertion of this is 5e)
```

## The dependency posture (as-built, after the 5c-ii AskUserQuestions)

- **The only NORMAL edges are `factory-spatial → factory-core` and
  `factory-spatial-protocol → factory-spatial`/`→ factory-core`.** No
  `factory-core` *library/build* code ever names `factory_spatial::*`.
  The closed-core proof is **`cargo tree -e normal -p factory-core ⊅
  factory-spatial`** (not the plain `cargo tree`, which includes
  dev-deps).
- **`factory-core` has a `[dev-dependencies] factory-spatial`**
  (Option A, AskUserQuestion 2026-05-17). Cargo permits the dev-dep
  cycle; dev-deps do not ship in the lib ⇒ "closed core" is intact.
  It exists because the 17 `factory-core/tests/**` integration files +
  the relocated parity oracle drive ticks/drone API via
  `factory_spatial::SpatialSim`. A crate's own **in-`src`
  `#[cfg(test)]`** modules CANNOT use this dev-dep (the cfg(test)
  self-build links a different `factory_core` instance — "multiple
  different versions of crate factory_core"); so (Option-1,
  AskUserQuestion 2026-05-18) the ~15 pure-core in-`src` sidecar
  modules round-trip via the drone-free CORE
  `Universe::snapshot()`/`from_snapshot()` (byte-faithful for the
  core-sidecar invariant they assert) and stay in-`src`, and only the
  ~4 genuinely-spatial in-`src` modules relocated to
  `factory-spatial/tests/`.
- `factory-spatial` deps: `factory-core` + `factory-types` +
  `factory-spatial-types` + rkyv/tracing/xxhash/flate2, plus a
  `[features]` table forwarding `sanity-check`/`wake-trace` to
  `factory-core`. **NO `factory-spatial-protocol` dep** (it produces the
  in-core transient `NetworkOutputs`, never the wire envelopes ⇒ the
  edge is one-way `factory-spatial-protocol → factory-spatial`, no
  cycle).

## The `SpatialSim` driver

`factory_spatial::SpatialSim` owns the moved runtime state
(drone_networks, network_config_ids, segment_spatial,
transport_cost_registry, drone_apply_delay,
pending_drone_demand_expirations, pending_demand_expired_applies,
active_flights, + its own `is_client_mirror` mode). `SpatialSim::tick(
&mut self, core: &mut Universe)` is the **verbatim relocated**
ex-`Universe::run` body: it calls core's pub closed-tick seams
(`run_closed_tick_core_pre`/`_core_wave`/`advance_tick`/
`prepare_sync_bitmaps_all`/`drain_structural_log`) in the exact prior
interleave, and runs the scheduler / cancel-lane / consume_structural /
drone pre-drain+post-gen / sync on its own moved state. The embedders
compose `core ⊕ SpatialSim` paired (`spatial()`/`spatial_mut()`/
`universe_and_spatial_mut()` accessors parallel to `universe()`;
`apply_universe_op` threads `&mut SpatialSim`); `Universe::run` is gone;
the ex-site-#6 `is_client_mirror` run-gate dissolved into
`SpatialSim::tick`'s scheduler gate.

## §7.4 segment-spatial lifecycle (lazy reconcile)

`segment_spatial` must stay in lockstep with `core`'s live segment set
at every add/remove. Two mechanisms (AskUserQuestion 2026-05-18):
1. **Explicit paired hooks** — `SpatialSim::{add,insert,remove}_segment`
   + the embedder owner-level `seed_segment_spatial`/`drop_segment_spatial`
   (e.g. `ListenHost::{add,insert,remove}_segment`) keep the
   byte-faithful §7.3 construction-time-id seed for the explicit/oracle
   path.
2. **Lazy reconcile (safety net)** — `SpatialSim::reconcile_segment_spatial`
   (tick step 0) + the `&self` `segment_spatial_clone_or_seeded` used by
   the capture surfaces (`spatial_snapshot`/`segment_spatial_touching_world`)
   handle the *bare* embedder paths that cannot reach `SpatialSim`
   (`Universe::add_segment` before `DedicatedServer::new`;
   `ClientWorldMut`-direct on client mirrors). **Common-path cost is
   O(1)** — `segment_spatial.len() == core.segment_count()` ⇒ early
   return, zero per-segment work (the explicit perf constraint). The
   slow path seeds with the registered `seg_id`: lockstep-safe (server
   & client reconcile identically from their own `core`), and the
   determinism parity oracle is unaffected (it uses the explicit
   construction-id path so its entries pre-exist).

## Byte-identity contract

5c-ii is byte-identical by construction: NO `SAVE_VERSION`(6)/
`PROTOCOL_VERSION`(26)/`SPATIAL_PROTOCOL_VERSION`(2) bump; BOTH
`wake_traj` AND `state_traj` byte-identical to the `1a2b5f4` goldens
for all 5 parity scenarios — asserted, NOT re-recorded (the goldens
`git mv`'d at git-`R100` = pure rename). The relocated parity oracle in
`crates/factory-spatial/tests/parity/` is the authoritative
byte-identity proof; `crates/factory-core/src/utils/wake_trace.rs`
stays `factory-core` (a pub API the relocated harness calls).
