//! Spatial-tier network protocol messages for factory-lib.
//!
//! Sibling of `factory-protocol`: both crates re-export
//! inherent-method-bearing types from lower crates and add their own
//! wire envelopes; **neither depends on the
//! other**. `factory-protocol` carries the topology/power/mutation
//! wire surface; `factory-drone-protocol` carries the drone/spatial
//! wire + resync surface.
//!
//! The embedder composes both envelopes side-by-side, paired by `tick`
//! / `world_id` (the server emits the spatial half **before** its core
//! counterpart so the client ingests drone outputs before the paired
//! core tick advances the sim — `docs/claude/drone-subsystem.md` §5a
//! apply-ordering contract; the spatial layer is never injected into
//! the core run loop).
//!
//! The `Spatial*` re-exports are inherent-method-bearing
//! `factory-drone` types (same rationale as `factory-protocol`'s
//! `UniverseContext` re-export: a
//! `factory-drone → factory-drone-protocol` dependency would
//! cycle, so the types live in `factory-drone` and are re-exported
//! here; the wire byte-shape is crate-path-independent).

// The wire-envelope `mutation` module lives in `factory-drone` so
// [`SpatialWorldBundle`]'s
// `pending_spatial_segment_mutations` field can reference
// `SpatialSegmentMutationScheduled` without cycling
// `factory-drone → factory-drone-protocol`. Re-exported here for
// API parity — consumers see `factory_drone_protocol::mutation::*`.
pub use factory_drone::mutation;

pub use factory_drone::WithdrawBounceSweep;
pub use factory_drone::{BouncedRedeposit, CancelFlightRef, CancelOp, CargoDropped};
pub use factory_drone::{CapacityUpdate, ConstructionEvent, DemandExpired, FlightInfo};
pub use factory_drone::{SpatialSnapshot, SpatialUniverseContext, SpatialWorldBundle};

use factory_drone::mutation::{AppliedGhostMutation, AppliedSpatialSegmentMutation};
use factory_types::{SlotBankRef, Ticks, WorldId};
use rkyv::{Archive, Deserialize, Serialize};
use std::sync::Arc;

/// Per-tick drone outputs, filtered server-side per client by
/// `assigned_worlds`. Two broadcast-per-flight kinds, both routed via
/// the same per-flight broadcast filter (`assigned_worlds` covers
/// `flight.src.world` or `flight.dst.world`).
///
/// Server-local segments source per-segment effects from `flights` via
/// `SpatialSim::enqueue_flight_events`; clients consume through the same
/// entry-point in `apply_drone_outputs`. Cancellations apply through
/// `SpatialSim::queue_cancel` at `cancel.apply_at_tick`, stamped by the
/// server at emit time with `T_decide + drone_pipeline_delay`.
///
/// Replay rejection runs at the bundle level via [`SpatialTick::tick`].
#[derive(Archive, Deserialize, Serialize, Debug, Clone, Default, PartialEq)]
pub struct DroneSegmentOutputs {
    /// One entry per scheduled flight; delivered to every client
    /// whose `assigned_worlds` covers either `flight.src.world` or
    /// `flight.dst.world`. Server-local segments source per-segment
    /// effects from this list via `SpatialSim::enqueue_flight_events`.
    pub flights: Vec<FlightInfo>,
    /// Self-contained cancellation / conversion / age-out ops. Sourced
    /// from the scheduler's `expire_old_demands` (AgedOut, `flight:
    /// None`) and from mutation-driven cleanup
    /// (`DroneNetwork::cleanup_for_removed_station` —
    /// OwnerKilledOutbound / OwnerKilledReturning / Converted, `flight:
    /// Some` composed at emission from `FlightArrays`). Broadcast
    /// per-flight: each entry reaches clients whose `assigned_worlds`
    /// covers either endpoint world (resolved GC-independently from the
    /// op's own `flight` ref), with AgedOut entries falling back to
    /// `demander_segment.world`. Clients dedupe by `(network_id,
    /// flight_id, disposition)` and apply via `SpatialSim::queue_cancel`
    /// — `SpatialSim::cancel` reads only the op, never `active_flights`,
    /// so server and client sweep identically at every
    /// `drone_pipeline_delay`.
    pub demand_expirations: Vec<CancelOp>,
    /// Server-authoritative cargo carry-home redirects, the
    /// reaction to a PUSH deposit bounce (mid-flight demander retype).
    /// Each entry is delivered to every client whose `assigned_worlds`
    /// covers `origin_seg`'s world; that peer enqueues the
    /// **byte-identical** redirect `PortDeposit` on `origin_seg` (if held)
    /// via `SpatialSim::apply_bounced_redeposit`. The op is fully
    /// self-contained (carries the ABA `station_generation` + `at_tick`),
    /// so the peer needs no flight row — the `CancelOp` precedent on the
    /// same lane. Empty on ticks with no bounce. See [`BouncedRedeposit`].
    pub bounced_redeposits: Vec<BouncedRedeposit>,
    /// Server-authoritative withdraw-bounce sweeps, the reaction
    /// to a supplier-side withdraw bounce (mid-flight supplier retype under
    /// distance-based pickup). Each entry is delivered to every client
    /// whose `assigned_worlds` covers `demander_seg`'s world; that peer
    /// **immediately** sweeps the paired (future-keyed) pending
    /// `PortDeposit` on `demander_seg` (if held) via
    /// `SpatialSim::apply_withdraw_bounce_sweep`, so it cannot fabricate
    /// phantom cargo. Empty on ticks with no withdraw bounce. See
    /// [`WithdrawBounceSweep`].
    pub withdraw_sweeps: Vec<WithdrawBounceSweep>,
}

/// Per-tick spatial envelope — the
/// drone/spatial half of the per-tick wire, shipped alongside
/// `factory_protocol::ServerTick`. The server emits it **before** the
/// paired `ServerTick`
/// so the client ingests `drone_outputs` (enqueue flight events /
/// queue demand-expired applies) before the paired core
/// `ReceiveTick` advances the sim — drone outputs apply before the
/// core tick runs.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
pub struct SpatialTick {
    /// Simulation tick this spatial payload pairs with. Equals the
    /// paired `ServerTick::tick`. Doubles as the replay-rejection
    /// cursor for [`Self::drone_outputs`] — the client drops the
    /// bundle if `tick <= last_drone_apply_tick` (with reliable
    /// in-order transport and one `SpatialTick` per simulation tick
    /// this is sufficient replay protection).
    pub tick: Ticks,
    /// Per-tick drone outputs filtered to the client's
    /// `assigned_worlds`. See [`DroneSegmentOutputs`].
    pub drone_outputs: DroneSegmentOutputs,
    // Test convenience: most tests only
    // care about `tick` + `drone_outputs`. See
    // [`SpatialTick::new_drone_only`] for the constructor
    // that defaults the remaining fields to empty `Arc<[_]>`s.
    /// Spatial-segment mutations applied this
    /// tick. The server's authoritative result; clients use it to
    /// verify their local apply (lockstep determinism) and to ack
    /// originating requests. Filtered server-side per client by
    /// `assigned_worlds` (same per-world bucket filter as
    /// `drone_outputs` and the
    /// `factory_protocol::ServerTick.segment_mutations_applied`
    /// companion). `Arc<[_]>` for the same broadcast fan-out reason
    /// `ServerTick.segment_mutations_applied` uses — the per-world
    /// bucket is shared across every subscriber of that world without
    /// re-cloning the inner `AppliedSpatialSegmentMutation` payloads.
    pub spatial_segment_mutations_applied: Arc<[AppliedSpatialSegmentMutation]>,
    /// Per-world spatial-side checksums, the
    /// spatial sibling of `factory_protocol::ServerTick.world_checksums`.
    /// Hashed via [`factory_drone::SpatialSim::world_state_hash`]
    /// (one rkyv serialize of the canonical per-world repr → xxh3).
    /// Non-empty only on `CHECKSUM_INTERVAL_TICKS`-cadenced ticks,
    /// **paired with `ServerTick.world_checksums` on the same
    /// simulation tick** (the server emits `SpatialTick` immediately
    /// before the matching `ServerTick` per the spatial-before-core
    /// emit-order contract). Filtered server-side per client by
    /// `assigned_worlds` (same per-world filter shape as
    /// `world_checksums`). Empty `Arc<[_]>` on off-cadence ticks.
    ///
    /// Without this field there is a per-world desync-detection
    /// coverage gap: `Universe::world_state_hash`
    /// (→ `World::state_hash`) hashes core-only state, so spatial-
    /// owned per-station drone counts would silently escape the
    /// checksum loop. The client compares this field against its
    /// local `SpatialSim::world_state_hash(host.universe(), world_id)`
    /// in `handle_tick_post_sync_phase_inner`'s desync-detection loop
    /// (alongside the core-side `world_checksums` comparison) and
    /// emits a single `RequestResync` if either mismatches.
    pub spatial_world_checksums: Arc<[(WorldId, u64)]>,
    /// Per-tick supplier-capacity updates the client cannot regenerate
    /// locally. The server ships the **complement**
    /// of what each client can reproduce: capacity whose supplier world is
    /// NOT materialized on the client AND whose `network_id` has a live
    /// member station on a held segment. The client merges these into its
    /// per-segment per-network supplier sub-caches during the paired
    /// `N → N+1` run (`local ⧺ wire` scatter), so a demander-world-only
    /// mirror's demand-gen reproduces the server's and its per-world spatial
    /// hash converges. Empty `Arc<[_]>` for a fully-subscribed client (it
    /// regenerates every supplier locally) and for clients with no
    /// cross-world drone coupling. Filtered server-side per client like
    /// `drone_outputs`; gated by the same replay cursor (`tick`).
    pub capacity_updates: Arc<[CapacityUpdate]>,
    /// Suppliers removed this tick whose eviction the client cannot derive
    /// locally: the dual of [`Self::capacity_updates`]. When a
    /// supplier station is removed, a client that does NOT hold the supplier's
    /// world never applies the structural removal, so its `consume_structural`
    /// eviction (`drop_supplier_entries`) never fires and the carrier-fed
    /// phantom supplier strands in its per-segment supplier sub-cache — its
    /// demand-gen keeps reserving against a gone supplier and its per-world
    /// hash diverges. Capacity `available = 0` cannot evict it (that clears the
    /// slot row but leaves the per-station meta scope), so removal rides this
    /// station-keyed channel instead: the client calls the SAME
    /// `drop_supplier_entries(station)` the server's removal path runs, so the
    /// eviction is byte-identical by construction. Shipped server-side to the
    /// same complement of clients as `capacity_updates` (supplier world unheld
    /// or still materializing); empty `Arc<[_]>` otherwise. Gated by the same
    /// replay cursor (`tick`).
    pub evicted_suppliers: Arc<[SlotBankRef]>,
    /// Per-tick construction-ghost lifecycle events: replicated
    /// [`ConstructionEvent`]s decided by the server this tick — ghost
    /// placements and build-start (`GhostCommitting`) notifications. The
    /// client applies `GhostPlaced` to its mirror `ConstructionSubsystem`
    /// and records `GhostCommitting`'s `add_handle → ghost` link for
    /// handle-match teardown when the born-config `Add` applies. Filtered
    /// server-side per client by the affected world (same per-world bucket
    /// as `drone_outputs`); gated by the same replay cursor (`tick`). Empty
    /// `Arc<[_]>` on ticks with no construction activity for the client.
    pub construction_events: Arc<[ConstructionEvent]>,
    /// Per-tick client-originated ghost mutations applied this tick: the
    /// ghost-family sibling of [`Self::spatial_segment_mutations_applied`].
    /// The server's authoritative result; clients use it to verify their local
    /// apply (lockstep determinism), to ack originating requests, to tear down
    /// the eager `PendingConstructions` placeholder by handle-match, and to
    /// cross-check the allocated `GhostId`s. Filtered server-side per client by
    /// the affected world (same per-world bucket as `drone_outputs`). Empty
    /// `Arc<[_]>` on ticks with no client-origin ghost apply for the client.
    pub ghost_mutations_applied: Arc<[AppliedGhostMutation]>,
    /// Per-tick **observational** cargo-drop notifications: cargo
    /// that left the sim deterministically because no redirect was
    /// possible (a PULL deposit bounce, or a PUSH redirect re-bounce).
    /// **No hashed effect** — the drop itself is deterministic by
    /// omission on every peer (neither re-issues); only this notification
    /// rides the wire, surfaced as `ClientOutput::CargoDropped` (the
    /// `ConstructionEvent::GhostBuildFailed` precedent). Filtered
    /// server-side per client by the affected world (same per-world bucket
    /// as `drone_outputs`); gated by the same replay cursor (`tick`).
    /// Empty `Arc<[_]>` on ticks with no drop for the client.
    pub cargo_dropped: Arc<[CargoDropped]>,
}

impl SpatialTick {
    /// Test convenience: build a
    /// `SpatialTick` with no spatial-segment mutations applied
    /// **and no per-world spatial checksums** (both empty `Arc<[_]>`).
    /// Use for tests that only exercise the drone-outputs path;
    /// production / wire-end-to-end paths construct the struct
    /// directly so the `spatial_segment_mutations_applied` /
    /// `spatial_world_checksums` fields are explicit at the call
    /// site.
    pub fn new_drone_only(tick: Ticks, drone_outputs: DroneSegmentOutputs) -> Self {
        Self {
            tick,
            drone_outputs,
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(Vec::new()),
            capacity_updates: Arc::from(Vec::new()),
            evicted_suppliers: Arc::from(Vec::new()),
            construction_events: Arc::from(Vec::new()),
            ghost_mutations_applied: Arc::from(Vec::new()),
            cargo_dropped: Arc::from(Vec::new()),
        }
    }
}

/// Current spatial-tier wire protocol version.
///
/// Versions the spatial client/server message format defined in this
/// crate, independent from `factory_protocol::PROTOCOL_VERSION` and
/// `factory_core::world::SAVE_VERSION`. Bumped whenever an
/// archived-enum-shape change lands in the spatial wire family so
/// mismatched builds are rejected at the connect-time `BuildCompat`
/// handshake.
///
/// Changelog:
/// - `1`: `SpatialSegmentOp::SetStationNetwork` — re-home a placed
///   station across drone networks (adds a third variant to the
///   `SpatialSegmentOp` archived enum).
pub const SPATIAL_PROTOCOL_VERSION: u32 = 1;

/// The spatial addon's **build-compat entry** — the `(tag, wire_version)`
/// pair the connect-time handshake folds into
/// [`factory_addon_types::BuildCompat`].
///
/// Pairs the addon's section tag ([`factory_drone::SPATIAL_ADDON_TAG`])
/// with its wire version ([`SPATIAL_PROTOCOL_VERSION`]) at their single
/// source of truth — this `-protocol` crate is the one place that can name
/// both (it depends on `factory-drone` for the tag and owns the version
/// constant). The embedder assembles
/// `factory_protocol::local_build_compat(vec![SPATIAL_BUILD_COMPAT_ENTRY])`
/// without re-deriving (and risking mis-pairing) either half. This makes
/// both constants load-bearing — each was a dead marker before P3.
pub const SPATIAL_BUILD_COMPAT_ENTRY: (factory_addon_types::AddonTag, u32) =
    (factory_drone::SPATIAL_ADDON_TAG, SPATIAL_PROTOCOL_VERSION);

#[cfg(test)]
mod tests {
    use super::*;

    /// Wire round-trip for the `DroneSegmentOutputs` bundle.
    /// Validates that the
    /// FlightInfo payload survives rkyv serialize/deserialize
    /// byte-for-byte. Catches schema regressions on the wire shape.
    #[test]
    fn drone_segment_outputs_rkyv_roundtrip() {
        use factory_drone::{FlightDirection, FlightInfo};
        use factory_spatial::GlobalPosition;
        use factory_types::{
            DroneNetworkId, FlightId, PowerBufferGeneration, PowerBufferId, RequestId, SegmentId,
            SlotBankId, SlotBankRef, SlotId, TransportMode,
        };

        let src = SlotBankRef::new(SegmentId::new(7, 3), SlotBankId(11));
        let dst = SlotBankRef::new(SegmentId::new(8, 3), SlotBankId(12));
        let flight = FlightInfo {
            flight_id: FlightId(99),
            request_id: RequestId::new(2, 5, 99),
            network_id: DroneNetworkId(0),
            src,
            dst,
            direction: FlightDirection::Push,
            transport_mode: TransportMode::Local,
            item_type: 42,
            quantity: 13,
            src_slot: SlotId(0),
            dst_slot: SlotId(1),
            src_pos: GlobalPosition::at_origin(0, 0),
            dst_pos: GlobalPosition::at_origin(50, 0),
            energy_cost: 100,
            dispatch_tick: 5,
            dst_arrival_tick: 10,
            return_tick: 20,
            power_source: PowerBufferId::new(3),
            power_source_generation: PowerBufferGeneration::from_raw(1),
        };
        let outputs = DroneSegmentOutputs {
            flights: vec![flight],
            demand_expirations: vec![],
            bounced_redeposits: vec![BouncedRedeposit {
                correlation: RequestId::new(2, 5, 99),
                origin_seg: SegmentId::new(7, 3),
                station: SlotBankId(11),
                slot: SlotId(0),
                item: 42,
                qty: 13,
                station_generation: factory_types::SlotBankGeneration::ZERO,
                at_tick: 20,
            }],
            withdraw_sweeps: vec![WithdrawBounceSweep {
                correlation: RequestId::new(2, 5, 77),
                demander_seg: SegmentId::new(8, 3),
                demander_station: factory_types::SlotBankId::new(4),
                deliver_tick: 25,
            }],
        };

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&outputs).unwrap();
        let rt = rkyv::from_bytes::<DroneSegmentOutputs, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.flights.len(), 1);
        assert_eq!(rt.demand_expirations.len(), 0);
        assert_eq!(rt.flights[0], flight);
        assert_eq!(rt.bounced_redeposits.len(), 1);
        assert_eq!(rt.bounced_redeposits[0], outputs.bounced_redeposits[0]);
        assert_eq!(rt.withdraw_sweeps.len(), 1);
        assert_eq!(rt.withdraw_sweeps[0], outputs.withdraw_sweeps[0]);
    }

    #[test]
    fn spatial_tick_rkyv_roundtrip() {
        let st = SpatialTick {
            tick: 100,
            drone_outputs: DroneSegmentOutputs::default(),
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(Vec::new()),
            capacity_updates: Arc::from(Vec::new()),
            evicted_suppliers: Arc::from(Vec::new()),
            construction_events: Arc::from(Vec::new()),
            ghost_mutations_applied: Arc::from(Vec::new()),
            cargo_dropped: Arc::from(Vec::new()),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&st).unwrap();
        let archived = rkyv::access::<ArchivedSpatialTick, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(archived.tick, 100);
        assert!(archived.drone_outputs.flights.is_empty());
        assert!(archived.spatial_segment_mutations_applied.is_empty());
        assert!(archived.spatial_world_checksums.is_empty());
        assert!(archived.capacity_updates.is_empty());
        assert!(archived.evicted_suppliers.is_empty());
        assert!(archived.construction_events.is_empty());
        assert!(archived.ghost_mutations_applied.is_empty());
        assert!(archived.cargo_dropped.is_empty());
    }

    /// Round-trip with a non-empty
    /// `spatial_world_checksums` payload. Catches schema regressions
    /// on the wire field shape (`(WorldId, u64)` tuples on the
    /// `Arc<[_]>` carrier). Native-side deserialize verifies the full
    /// tuple values survive byte-for-byte.
    #[test]
    fn spatial_tick_rkyv_roundtrip_with_world_checksums() {
        use factory_core::world::ConstructionSpec;
        use factory_drone::mutation::{
            AppliedGhostMutation, GhostIdMappings, GhostOp, GhostOperationFailureInfo,
        };
        use factory_drone::{ConstructionEvent, GhostId};
        use factory_spatial::GlobalPosition;
        use factory_types::WorldId;
        use factory_types::{
            DroneNetworkId, FlightId, ScheduledMutationHandle, SegmentId, SlotBankId, SlotBankRef,
            SlotId,
        };
        let st = SpatialTick {
            tick: 64,
            drone_outputs: DroneSegmentOutputs::default(),
            spatial_segment_mutations_applied: Arc::from(Vec::new()),
            spatial_world_checksums: Arc::from(vec![
                (WorldId(0), 0xDEAD_BEEF_FEED_FACEu64),
                (WorldId(2), 0x0123_4567_89AB_CDEFu64),
            ]),
            // Capacity-update carrier — a non-empty payload pins the new wire
            // field's round-trip.
            capacity_updates: Arc::from(vec![CapacityUpdate {
                supplier: SlotBankRef::new(SegmentId::new(3, 0), SlotBankId::new(1)),
                slot_id: SlotId(0),
                item_type: 7,
                available: 42,
                network_id: DroneNetworkId(1),
                tick: 63,
                push_enabled: true,
                available_local_drones: 2,
                available_global_drones: 0,
                available_energy: 1000,
            }]),
            // Eviction carrier — a non-empty payload pins the new
            // station-keyed wire field's round-trip.
            evicted_suppliers: Arc::from(vec![
                SlotBankRef::new(SegmentId::new(4, 1), SlotBankId::new(2)),
                SlotBankRef::new(SegmentId::new(5, 0), SlotBankId::new(9)),
            ]),
            // Construction carrier — a non-empty payload (all three
            // variants) pins the new wire field's round-trip.
            construction_events: Arc::from(vec![
                ConstructionEvent::GhostPlaced {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    coords: GlobalPosition::at_origin(12, 34),
                    target_segment: SegmentId::new(3, 0),
                },
                ConstructionEvent::GhostDispatched {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    flight: FlightId(4),
                    origin: GlobalPosition::at_origin(1, 2),
                    reserved_energy: 250,
                    dispatch_tick: 64,
                    arrival_tick: 74,
                    return_tick: 84,
                    // Non-empty: pins the per-line correlation carrier.
                    material_correlations: vec![factory_types::RequestId::new(3, 0, 11)],
                },
                ConstructionEvent::DispatchAborted {
                    ghost_id: GhostId::new(3, 0, 7),
                    world: WorldId(0),
                    flight: FlightId(4),
                    return_tick: 66,
                    material_segment: SegmentId::new(9, 1),
                    material_station: SlotBankId::new(6),
                    material_station_generation: factory_types::SlotBankGeneration::ZERO,
                    deposit_at_tick: 66,
                    deposit_backs: vec![factory_drone::MaterialDepositBack {
                        correlation: factory_types::RequestId::new(3, 0, 11),
                        slot: factory_types::SlotId(2),
                        item: 42,
                        qty: 5,
                    }],
                },
                ConstructionEvent::GhostCommitting {
                    ghost_id: GhostId::new(3, 0, 7),
                    add_handle: ScheduledMutationHandle(99),
                    add_apply_tick: 80,
                },
            ]),
            // Ghost-apply carrier — a non-empty payload pins the new
            // wire field's round-trip (echoed op + per-op failure + id_mapping).
            ghost_mutations_applied: Arc::from(vec![AppliedGhostMutation {
                request_id: 5,
                handle: ScheduledMutationHandle(7),
                world_id: WorldId(0),
                operations: vec![GhostOp::PlaceGhost {
                    spec: Box::new(ConstructionSpec::FluidNode.into()),
                    segment: SegmentId::new(3, 0),
                    coords: GlobalPosition::at_origin(12, 34),
                }],
                operation_failures: vec![(
                    9,
                    GhostOperationFailureInfo {
                        reason: "UnknownSegment(SegmentId { index: 9, generation: 0 })".to_string(),
                        is_dependency_failure: false,
                    },
                )],
                id_mappings: GhostIdMappings {
                    placements: vec![(0, GhostId::new(3, 0, 0), 0)],
                },
            }]),
            // Cargo-drop carrier — a non-empty payload pins the new
            // observational wire field's round-trip.
            cargo_dropped: Arc::from(vec![CargoDropped {
                correlation: factory_types::RequestId::new(3, 0, 17),
                world: WorldId(0),
                station: SlotBankRef::new(SegmentId::new(3, 0), SlotBankId::new(1)),
                item: 7,
                qty: 5,
            }]),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&st).unwrap();
        let rt = rkyv::from_bytes::<SpatialTick, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(rt.tick, 64);
        assert_eq!(rt.cargo_dropped.len(), 1);
        assert_eq!(rt.cargo_dropped[0].item, 7);
        assert_eq!(rt.cargo_dropped[0].qty, 5);
        assert_eq!(rt.cargo_dropped[0].world, WorldId(0));
        assert_eq!(rt.construction_events.len(), 4);
        assert_eq!(rt.ghost_mutations_applied.len(), 1);
        assert_eq!(rt.ghost_mutations_applied[0].request_id, 5);
        assert_eq!(
            rt.ghost_mutations_applied[0].id_mappings.placements,
            vec![(0, GhostId::new(3, 0, 0), 0)]
        );
        assert_eq!(rt.ghost_mutations_applied[0].operation_failures.len(), 1);
        assert_eq!(
            rt.construction_events[1],
            ConstructionEvent::GhostDispatched {
                ghost_id: GhostId::new(3, 0, 7),
                world: WorldId(0),
                flight: FlightId(4),
                origin: GlobalPosition::at_origin(1, 2),
                reserved_energy: 250,
                dispatch_tick: 64,
                arrival_tick: 74,
                return_tick: 84,
                material_correlations: vec![factory_types::RequestId::new(3, 0, 11)],
            }
        );
        assert_eq!(
            rt.construction_events[2],
            ConstructionEvent::DispatchAborted {
                ghost_id: GhostId::new(3, 0, 7),
                world: WorldId(0),
                flight: FlightId(4),
                return_tick: 66,
                material_segment: SegmentId::new(9, 1),
                material_station: SlotBankId::new(6),
                material_station_generation: factory_types::SlotBankGeneration::ZERO,
                deposit_at_tick: 66,
                deposit_backs: vec![factory_drone::MaterialDepositBack {
                    correlation: factory_types::RequestId::new(3, 0, 11),
                    slot: factory_types::SlotId(2),
                    item: 42,
                    qty: 5,
                }],
            }
        );
        assert_eq!(
            rt.construction_events[3],
            ConstructionEvent::GhostCommitting {
                ghost_id: GhostId::new(3, 0, 7),
                add_handle: ScheduledMutationHandle(99),
                add_apply_tick: 80,
            }
        );
        assert_eq!(rt.spatial_world_checksums.len(), 2);
        assert_eq!(
            rt.spatial_world_checksums[0],
            (WorldId(0), 0xDEAD_BEEF_FEED_FACEu64)
        );
        assert_eq!(
            rt.spatial_world_checksums[1],
            (WorldId(2), 0x0123_4567_89AB_CDEFu64)
        );
        assert_eq!(rt.capacity_updates.len(), 1);
        assert_eq!(rt.capacity_updates[0].item_type, 7);
        assert_eq!(rt.capacity_updates[0].available, 42);
        assert_eq!(rt.capacity_updates[0].network_id, DroneNetworkId(1));
        assert_eq!(rt.capacity_updates[0].tick, 63);
        assert_eq!(rt.evicted_suppliers.len(), 2);
        assert_eq!(
            rt.evicted_suppliers[0],
            SlotBankRef::new(SegmentId::new(4, 1), SlotBankId::new(2))
        );
        assert_eq!(
            rt.evicted_suppliers[1],
            SlotBankRef::new(SegmentId::new(5, 0), SlotBankId::new(9))
        );
    }
}
