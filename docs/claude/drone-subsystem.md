# Drone subsystem

Design-of-record for the cross-segment / cross-world drone scheduler and its server / client responsibility split. Companion to [`server-roadmap.md`](server-roadmap.md) (the wire-protocol and phasing context) and [`networking.md`](networking.md) (the per-tick wire envelope inventory).

**Date drafted:** 2026-05-08. Phase 1.5 (drone server-authority) is the implementation phase that brings the code into line with this design; until Phase 1.5 lands the implementation differs (see §"Implementation status" at the bottom).

## 1. Purpose

Drones move items between stations. A station is part of exactly one segment; segments belong to worlds; drone networks span segments and (potentially) span worlds. A drone flight is therefore a cross-segment (and possibly cross-world) coordination event: the source station, the destination station, and the owner station (the one whose drone makes the trip) can each be in different segments.

The simulation has to keep all three sides — source's outbound, destination's inbound, owner's drone count — coherent across server and clients regardless of which worlds each client subscribes to. This is the only sub-system that *cannot* be expressed as same-world-only state, which is why drones get a dedicated treatment.

## 2. Replication model

**Drone-network state is server-authoritative.** Clients are mirrors. Specifically:

- The **scheduler** (`DroneNetwork::schedule_trips`, `expire_old_demands`, `advance_flights`, `handle_dispatch_failures`, `ingest_capacity_updates`, `ingest_demand_requests`) runs **only on the server**. Clients never advance drone-network state via local simulation.
- **Per-tick segment-targeted outputs** (cargo deliveries, drone returns, dispatch notifications, supplier pickups, demand expirations) flow on the wire as `ServerTick.drone_outputs`, filtered to each client's owned segments.
- The client **applies** received outputs to its segment queues (`DroneQueues`) before the segment-tick phase consumes them.
- **Snapshot policy:** drone networks ship in the universe-level snapshot for state continuity (so a client can survive resync without re-bootstrapping the network catalog), but the client's `Universe::run` does not advance them.

The model matches the existing companion-doc statements — `multiplayer.md:12` ("payload a client cannot derive locally"), `networking.md:11` ("the only traffic the server streams per-tick is the payload a client cannot compute locally"), `networking.md:221` ("drone state is Universe-level and excluded from per-World checksums; server broadcasts drone arrivals explicitly"). This doc names the architecture those statements implied but the implementation never fully expressed.

## 3. Why server-authoritative (not deterministic-shared)

Three structural reasons rule out the alternative — all clients independently running the same scheduler.

1. **Inputs aren't local.** The scheduler consumes `pending_demands` and `supplier_cache` updates produced by every station in the network. A partial-world client doesn't have the full station set, so its scheduler inputs diverge from the server's.
2. **Outputs cross subscription boundaries.** A scheduling decision can produce a `DispatchNotification` for a station the client doesn't own, or a `CargoDelivery` for a destination it does. Either way the locally-computed answer needs cross-subscription information to be correct.
3. **Listen-host historically masked the issue.** When server and client share one in-process `Universe`, the scheduler runs once and "the client" sees its outputs trivially. That's the configuration the implementation was originally tested against; multi-client deploy revealed the shared-`Universe` had been hiding a divergence the deterministic-shared model can't escape.

## 4. State inventory

### Server-only (canonical scheduler state)

`Universe::drone_networks: DenseMap<DroneNetworkId, Arc<Mutex<DroneNetwork>>>` — universe-scoped (cross-world by design). Each `DroneNetwork` owns:

- `pending_demands: BTreeMap<RequestId, DemandRequest>` — open requests awaiting dispatch.
- `pending_dispatches: BTreeMap<RequestId, DispatchInfo>` — dispatched but not-yet-delivered.
- `supplier_cache: SupplierCache` — capacity tracking for routing decisions.
- `flight_arrays: FlightArrays` — SoA storage of in-flight drones (outbound + returning).
- `transport_cost_config_id: TransportCostConfigId` — routing parameters.

The scheduler reads / writes all of these every tick.

### Per-segment (mirrored on both server and client)

`SegmentDroneState` lives on each `Segment`. The mirrored sub-state is:

- `station_arrays: StationArrays` — per-station: drone counts (`available_drones_*`, `in_flight_*_drones`), pending-request reservations, network membership (`network_id`).
- `drone_queues: DroneQueues` — per-segment inbox/outbox: `incoming_cargo_{read,write}`, `incoming_returns`, `incoming_dispatches`, `incoming_pickups`, `incoming_demand_expirations`, `outgoing_capacity`.

Server's local sim populates the inbox via `sync_drone_queues` after the scheduler runs. Client's wire-output ingest populates the same inbox from `ServerTick.drone_outputs`. Either path produces the same byte-level state for the same input — that's the determinism guarantee.

### Server-only handoff structures

`NetworkOutputs` (the type returned by `run_drone_networks_with_pending`) is a transient container holding the segment-targeted vectors before `sync_drone_queues` distributes them. After Phase 1.5, server filters per-client copies of these vectors into `DroneSegmentOutputs` for each `ServerTick`.

## 5. Wire envelope (`DroneSegmentOutputs`)

Replaces the legacy `ServerTick.incoming_drone_flights: Vec<DroneFlightSchedule>`.

```rust
// factory-protocol
pub struct DroneSegmentOutputs {
    pub pickups:            Vec<(SegmentId, CargoPickup)>,
    pub cargo:              Vec<(SegmentId, CargoDelivery)>,
    pub returns:            Vec<(SegmentId, DroneReturn)>,
    pub dispatches:         Vec<(SegmentId, DispatchNotification)>,
    pub demand_expirations: Vec<(SegmentId, DemandExpired)>,
}

// ServerTick
pub struct ServerTick {
    // ...
    pub drone_outputs: DroneSegmentOutputs,
}
```

**Per-client filter:** each `(SegmentId, msg)` pair survives iff `SegmentId ∈ client.assigned_segments`. Symmetric to §6.2's per-client filter for applied mutations.

**Why the segment-targeted bundle, not a higher-level event.** Segment-targeted is the natural shape of `NetworkOutputs` already (the scheduler buckets by `SegmentId` for `sync_drone_queues`). Filtering by segment id is one predicate and one set membership; reusing the already-bucketed Vecs avoids re-deriving anything. No semantic narrowing — every message that the server's local `sync_drone_queues` would push to `segment.drone_queues` is exactly what the wire delivers to the client owning that segment.

**RequestId is the per-message dedupe key.** `RequestId = (segment_index: u16, segment_generation: u16, sequence: u32)` — globally unique within the universe, monotonic within a (segment_index, generation) pair, validated on ingest. See [`id-generation.md`](id-generation.md) and [`wire-aba-validation.md`](wire-aba-validation.md).

## 6. Defense in depth at wire ingest

Two cheap client-side validators guard against contract violations the architecture rules out by design but should still be defended against (server emission bugs, wire replay, late-arriving stale events).

### Per-segment monotonic sequence check

```rust
// SimState
pub(crate) last_applied_seq: HashMap<(u16, u16), u32>,  // (segment_index, segment_generation) -> max sequence applied
```

On each wire-applied `RequestId`-carrying message: drop if `request_id.sequence <= last_applied_seq[(segment_index, segment_generation)]`. Otherwise apply and update.

**On snapshot rehydrate** the cursor rebuilds from the snapshot's per-segment max-applied-sequence metadata (so a wire event with `sequence` predating the snapshot is rejected even if it slips through transport ordering).

### Pending-request revalidation

Before applying a `CargoDelivery`, verify the destination station and its pending-request entry are still present. Catches the post-cancel phantom: server cancels a request, but a wire event for the pre-cancel cargo arrives anyway (server bug or transport replay).

```rust
let drone_state = dest_seg.drone_state();
if drone_state.station_arrays().station_slots(dest_station.local).is_none() {
    warn!("destination station tombstoned; dropping wire cargo");
    continue;
}
if !drone_state.has_pending_request(request_id) {
    warn!("request_id no longer pending; dropping wire cargo");
    continue;
}
```

### Threat / coverage table

| Threat | Monotonic seq | Pending revalidation |
|---|---|---|
| Wire replay (transport / server resends already-delivered) | catches | catches |
| Server emission bug (re-emits within session) | catches | catches |
| Cancellation phantom (request cancelled, server's wire shouldn't have fired but did) | misses (sequence is fresh) | catches (pending cleared by cancel) |
| Snapshot+wire duplicate | catches (cursor rebuilt from snapshot) | catches (local delivery cleared pending) |
| Legitimate late delivery (the request really did happen) | clean | clean |

Two defenses, complementary false-positive profiles. ~15 LOC + ~12 bytes per active source segment.

## 7. Snapshot policy

`UniverseSnapshot` is uniform across clients (no per-client filtering). Drone networks are included. On rehydrate:

- **Server**: `Universe::from_snapshot` constructs a server-mode universe; `Universe::run` advances networks normally.
- **Client**: `Universe::from_snapshot` constructs a client-mode universe; `Universe::run` skips `run_drone_networks_with_pending`. The drone-network state is present (for station→network grouping in UI, for resync continuity, for state-hash matching at checksums) but not advanced.

**Why uniform, not per-client filtered.** Per-client snapshot filtering was attempted in Phase 1 close-out v2 and produced a flawed plan — the right boundary turned out to be "who runs the scheduler", not "what's in the snapshot." Uniform snapshot is simpler at the wire layer, and the client-mode `Universe::run` is the load-bearing flag.

**Mode flag placement.** A single `Universe::is_client_mirror: bool` set at construction and never mutated. `Universe::new()` defaults to false (server). `Universe::new_client()` constructs with the flag set. `run_drone_networks_with_pending` early-returns when the flag is set; `from_snapshot` preserves the construction-time mode.

## 8. Determinism contract

- `Universe::state_hash()` per-world is computed against the canonical `Universe`, never against a filtered projection.
- Drone-network state is **not** hashed into per-world checksums (it's universe-level; including it would couple per-world drift detection to cross-world events). Server drift detection for drone-network state, if needed, lands as a separate universe-level checksum.
- Server's local sim and client's wire-applied sim must produce **byte-identical `SegmentDroneState`** at every checksum boundary. The `DroneSegmentOutputs` filter must be lossless: every `(SegmentId, msg)` the server pushes to `segment.drone_queues` via local `sync_drone_queues` must reach the corresponding client (where the segment is owned) via the wire envelope. Any predicate divergence between the local-push filter (server-side: always push everything to local segments) and the wire-emit filter (server-side: emit per-client) is a determinism bug.

## 9. Lifecycle ops (deferred)

Network creation, destruction, membership changes (station joins/leaves a network) are mutation-style ops. Today they go through internal `Universe` API only (no wire coverage). After Phase 1.5 they become natural candidates for the `UniverseOp` family (per the §6.4 universe-mutation audit). Scoped post-Phase-1.5 because:

- The universe-mutation audit ([`universe-mutation-audit.md`](universe-mutation-audit.md)) is the right place for the per-op design.
- Phase 1.5's surface (the `DroneSegmentOutputs` envelope) is per-tick; lifecycle is per-mutation. Different wire family.

## 10. Related docs

- [`server-roadmap.md`](server-roadmap.md) §2, §6.5, §6.6 — drone subsystem references.
- [`networking.md`](networking.md) — `ServerTick.drone_outputs` row in the protocol-message table.
- [`multiplayer.md`](multiplayer.md) §"Replication model recap" — the "payload a client cannot derive locally" framing.
- [`id-generation.md`](id-generation.md) — `RequestId` structure.
- [`wire-aba-validation.md`](wire-aba-validation.md) — apply-time validation pipeline; same-tier dedupe pattern.
- [`universe-mutation-audit.md`](universe-mutation-audit.md) — drone-network lifecycle ops (post-Phase-1.5).

## Implementation status

As of 2026-05-08 the implementation has not yet caught up with this design:

- `Universe::run_drone_networks_with_pending` runs unconditionally on both server and client ([`crates/factory-core/src/world/drone_coord.rs:104-166`](../../crates/factory-core/src/world/drone_coord.rs#L104)).
- `ServerTick.incoming_drone_flights: Vec<DroneFlightSchedule>` ([`crates/factory-protocol/src/lib.rs:135`](../../crates/factory-protocol/src/lib.rs#L135)) is a per-tick projection of in-flight drones, not the per-tick segment-output bundle described above.
- Client's `apply_incoming_flights` ([`crates/factory-client/src/lib.rs:1356-1418`](../../crates/factory-client/src/lib.rs#L1356)) buffers the projection by `FlightId` and synthesizes `CargoDelivery` at arrival tick — duplicates the local sim's already-running scheduler.
- Defense-in-depth (sequence cursor + pending revalidation) is not implemented.

Phase 1.5 closes the gap. Working notes at [`.tmp/server-impl/phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md). Until then, partial-world subscriptions are rejected at the server's subscribe handler (Phase 1 close-out Step 0).
