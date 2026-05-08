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
pub struct EnvelopedMessage<T> {
    pub segment_id: SegmentId,   // routing target
    pub wire_seq:   u32,         // monotonic per universe; replay-rejection only (§6)
    pub payload:    T,
}

pub struct DroneSegmentOutputs {
    pub pickups:            Vec<EnvelopedMessage<CargoPickup>>,
    pub cargo:              Vec<EnvelopedMessage<CargoDelivery>>,
    pub returns:            Vec<EnvelopedMessage<DroneReturn>>,
    pub dispatches:         Vec<EnvelopedMessage<DispatchNotification>>,
    pub demand_expirations: Vec<EnvelopedMessage<DemandExpired>>,
}

// ServerTick
pub struct ServerTick {
    // ...
    pub drone_outputs: DroneSegmentOutputs,
}
```

**Per-client filter:** each `EnvelopedMessage` survives iff `segment_id ∈ client.assigned_segments`. Symmetric to §6.2's per-client filter for applied mutations.

**Why the segment-targeted bundle, not a higher-level event.** Segment-targeted is the natural shape of `NetworkOutputs` already (the scheduler buckets by `SegmentId` for `sync_drone_queues`). Filtering by segment id is one predicate and one set membership; reusing the already-bucketed Vecs avoids re-deriving anything. No semantic narrowing — every message that the server's local `sync_drone_queues` would push to `segment.drone_queues` is exactly what the wire delivers to the client owning that segment.

**Two distinct identifiers.** A wire message carries two integer ids that must not be confused:

- **`payload.request_id: RequestId`** — the demand identifier. Allocated on the *demander* segment when a `DemandRequest` is first emitted; reused across every wire message that fulfills or cancels that demand (DispatchNotification → CargoPickup → CargoDelivery → DroneReturn, or DispatchNotification → DemandExpired). Same `RequestId` appears in multiple messages for one demand. `RequestId = { segment_index: u16, segment_generation: u16, sequence: u32 }` — see [`id-generation.md`](id-generation.md).
- **`wire_seq: u32`** — a per-universe monotonic emission counter on the `EnvelopedMessage` wrapper. Stamped at server-side wire emission, increments by one per `EnvelopedMessage` emitted. **Used for replay rejection only** — not for routing, not for message identity, not for ordering. See §6.

`RequestId` is uniformly present on all 5 message types (CargoPickup and DroneReturn carry it for traceability and uniform pending-request revalidation, even though the action itself isn't keyed off the demand).

## 5a. Tick math: when wire outputs apply

Drone wire messages traverse the same double-buffer the server has used for in-process drone delivery since day one (`DroneQueues::incoming_*_write` ↔ `incoming_*_read`, swapped at end-of-tick by `swap_buffers`). That gives a built-in **1-tick delay between emit and apply** — the design absorbs cross-segment scheduler latency by separating "this tick's writes" from "this tick's reads".

**Server tick N (in-process flow, unchanged):**

1. Pre-phase drains `incoming_*_read` (← previous tick's writes via the end-of-N-1 swap), applies items to inventory **at tick N**.
2. Parallel segment ticks.
3. `run_drone_networks_with_pending` produces tick N's `NetworkOutputs`.
4. `sync_drone_queues(outputs)` pushes new messages into `incoming_*_write`.
5. End-of-tick `swap_buffers`: write → read for tick N+1.

So a `CargoDelivery` produced by the network at tick N **applies at tick N+1's** segment pre-phase. Same for the other 4 message kinds. This is the standard double-buffer; it predates Phase 1.5.

**Client tick N under server-authoritative drones:**

1. Receive `ServerTick { tick: N, drone_outputs }`.
2. Apply drone outputs **before** `Universe::run`: iterate the envelope, drop any `EnvelopedMessage` with stale `wire_seq` (§6 defense-1), call `Universe::ingest_*` siblings to push surviving messages into `incoming_*_write`.
3. `Universe::run`: scheduler is no-op (client mode), `sync_drone_queues(empty)` is a no-op append, `swap_buffers` runs as normal — the wire-pushed messages move write → read.
4. End of client's tick N. `incoming_*_read` matches server's `incoming_*_read`.
5. Client tick N+1 pre-phase drains and applies. State hash matches server's at tick N+1's checksum boundary.

**Lockstep, not "later".** "Tick N" is a logical step. Both sides advance through it; the wire envelope from server's tick N is the input to client's tick N. Wall-clock latency is the embedder's transport concern — at the logical-tick level both sides converge at the same moment. There is no client-side delay buffer beyond the existing 1-tick double-buffer that *both sides already have*.

**Latency floors apply elsewhere.** Mutation requests have a `min_apply_latency` floor (default 1 tick); drone outputs do not — they ride the existing double-buffer. The two latency mechanisms are independent and both load-bearing.

## 6. Defense in depth at wire ingest

Two cheap client-side validators guard against contract violations the architecture rules out by design but should still be defended against (server emission bugs, wire replay, late-arriving stale events).

### Defense-1: per-universe monotonic `wire_seq` cursor

```rust
// SimState
pub(crate) last_applied_wire_seq: u32,
```

On each `EnvelopedMessage` arriving via `apply_drone_outputs`: drop if `msg.wire_seq <= last_applied_wire_seq`. Otherwise apply and update.

**Single global counter, single client cursor.** The server stamps `wire_seq` from one universe-scoped monotonic counter at emission time. Strict monotonicity is the only property defense-1 relies on — and that's all it needs to do.

**Scope: replay rejection only.** This counter is *not* a message identifier (the existing `RequestId` is the demand identifier), *not* a routing key (`SegmentId` is), *not* a reordering buffer (the embedder's transport must provide in-order delivery). Treating it as anything other than "drop messages whose seq ≤ cursor" introduces design pressure the cursor wasn't built for and breaks under partial-world subscription (where the client sees a sparse subset of the server's emission stream).

**ABA on segment slots is a separate concern.** A stale message targeting a tombstoned-then-reused (`segment_index`, `generation`) is caught by the routing layer at `Universe::ingest_*` time — when the (index, generation) doesn't match a live segment, ingest returns `false` and the message is dropped without advancing the cursor. The two defenses are independent; per-segment cursor bookkeeping would duplicate what the routing layer already does.

**On snapshot rehydrate** the cursor rebuilds from `snapshot.wire_seq` (server's counter at snapshot time). Future wire envelopes must have `seq > snapshot.wire_seq`. Catches stale post-snapshot wire emissions even if they slip through transport ordering.

**Counter overflow.** `u32` gives 4.3B emissions before wraparound — at sustained 100 messages/tick × 32 TPS, ~15 days. Acceptable for now. If a deployment runs longer than that without snapshot-rehydrate, escalate to `u64` (+4 bytes per envelope message).

### Defense-2: pending-request revalidation

Before applying any `RequestId`-carrying wire message, verify the destination station and its pending-request entry are still present. Catches the post-cancel phantom: server cancels a request, but a wire event for the pre-cancel cargo arrives anyway (server bug or transport replay) — defense-1 misses this case (the wire_seq is fresh, the message *is* a legitimate new emission, the cancel happened later); defense-2 catches it (the pending entry is gone post-cancel).

```rust
let drone_state = dest_seg.drone_state();
if drone_state.station_arrays().station_slots(dest_station.local).is_none() {
    warn!("destination station tombstoned; dropping wire {kind}");
    continue;
}
if !drone_state.has_pending_request(msg.request_id) {
    warn!("request_id no longer pending; dropping wire {kind}");
    continue;
}
```

Applies uniformly to all 5 message types since `CargoPickup` and `DroneReturn` carry `request_id` (§5).

### Threat / coverage table

| Threat | Defense-1 (`wire_seq`) | Defense-2 (pending revalidation) |
|---|---|---|
| Wire replay (transport / server resends already-delivered) | catches | catches |
| Server emission bug (re-emits within session) | catches | catches |
| Cancellation phantom (request cancelled, server's wire shouldn't have fired but did) | misses (seq is fresh) | catches (pending cleared by cancel) |
| Snapshot+wire duplicate (stale wire arrives after snapshot rehydrate) | catches (cursor reset to snapshot's seq) | catches (local delivery cleared pending) |
| ABA on segment slot (message targets tombstoned-then-reused index) | n/a — routing layer handles via generation mismatch | n/a — routing layer handles |
| Legitimate late delivery (the request really did happen) | clean | clean |

Two defenses, complementary false-positive profiles. ~15 LOC + 4 bytes universe-wide for the cursor + 4 bytes per envelope message for `wire_seq`.

## 7. Snapshot policy

`UniverseSnapshot` is uniform across clients (no per-client filtering). Drone networks are included. On rehydrate:

- **Server**: `Universe::from_snapshot` constructs a server-mode universe; `Universe::run` advances networks normally.
- **Client**: `Universe::from_snapshot` constructs a client-mode universe; `Universe::run` skips `run_drone_networks_with_pending`. The drone-network state is present (for station→network grouping in UI, for resync continuity) but not advanced.

**Why uniform, not per-client filtered.** Per-client snapshot filtering was attempted in Phase 1 close-out v2 and produced a flawed plan — the right boundary turned out to be "who runs the scheduler", not "what's in the snapshot." Uniform snapshot is simpler at the wire layer, and the client-mode `Universe::run` is the load-bearing flag.

**Mode flag placement.** A single `Universe::is_client_mirror: bool` set at construction and never mutated. `Universe::new()` defaults to false (server). `Universe::new_client()` constructs with the flag set. `run_drone_networks_with_pending` early-returns when the flag is set; `from_snapshot` preserves the construction-time mode.

**Client-side opacity contract.** Once a client rehydrates a `DroneNetwork` from snapshot, the network's internal scheduler state immediately drifts from server (server keeps running the scheduler; client doesn't). The client may read **only** `network_id` (for station→network grouping in UI). Internal fields — `pending_demands`, `pending_dispatches`, `supplier_cache`, `flight_arrays` — are post-snapshot stale on the client and reading them is a desync footgun.

Enforced by demoting the relevant `pub` fields on `DroneNetwork` to `pub(crate)` (or `pub(in factory_core::drone)`) so factory-client code physically can't reach them. Network-level UI features that need internal state ("total demand on network X", "active flight count across network") become explicit wire emissions in a later phase, out of scope for the per-tick `DroneSegmentOutputs` envelope.

**`wire_seq` cursor on snapshot.** `UniverseSnapshot` includes the server's current `wire_seq` value. Client-mode `from_snapshot` populates `SimState::last_applied_wire_seq` from it. See §6.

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

Phase 1.5 (drone server-authority) landed across sub-steps 1.5A–1.5H
(2026-05-08). The implementation now matches the design:

- `Universe::is_client_mirror` gates `run_drone_networks_with_pending`
  off on the client (1.5B). Server runs the scheduler authoritatively.
- `ServerTick.drone_outputs: DroneSegmentOutputs` carries the five
  per-tick segment-targeted output kinds in `EnvelopedMessage<T>`
  wrappers (1.5A wire shape, 1.5C server emit, 1.5D legacy wire
  break — `incoming_drone_flights` / `DroneFlightSchedule` /
  `apply_incoming_flights` / `incoming_flight_buffer` deleted,
  `PROTOCOL_VERSION` 4 → 5).
- `CargoPickup` and `DroneReturn` carry `request_id` (1.5A); five
  `Universe::ingest_*` siblings handle the wire-applied messages
  (1.5C).
- `SimState::last_applied_wire_seq` cursor + per-message defense-1
  (`wire_seq` monotonicity) and best-effort defense-2 (pending-request
  revalidation against the demander segment derived from
  `RequestId::originating_segment()`) live in
  `apply_drone_outputs` (1.5E).
- `Universe::from_snapshot_client` rehydrates the client universe
  in client-mirror mode; `UniverseSnapshot.wire_seq` carries the
  server's emission cursor across resync (1.5G). The opacity
  contract is enforced by removing the public observation API for
  `DroneNetwork`'s scheduler-internal `flight_arrays` /
  `supplier_cache` (1.5G); the fields stay private and
  `pending_demands` / `pending_dispatches` were already
  module-private.
- Phase 1 close-out 0A's partial-world rejection guard is removed
  (1.5H); partial-world subscriptions work end-to-end.

Working notes archived at [`.tmp/server-impl/phase-1.5-drone-server-authority.md`](../../.tmp/server-impl/phase-1.5-drone-server-authority.md).
