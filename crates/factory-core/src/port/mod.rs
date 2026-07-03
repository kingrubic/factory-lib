//! The **port substrate** — a belt-coupled bank of typed single-stack
//! slots with reserve/push/pull semantics, plus the generic two-lane
//! effect seam a consumer drives to move items through it.
//!
//! This module is pure `factory-core` substrate: it owns the container
//! and the seam, but **not** the agent that decides what to move. Which
//! items flow, to where, on whose schedule is a **consumer** concern —
//! a subsystem that runs beside core's tick, reads core's observable
//! projection, and writes back through this seam. Today's consumer is
//! the transport subsystem (point-to-point item delivery between slot
//! banks); the seam is agent-agnostic by design so other consumers can
//! drive it too. The consumer side — the scheduler, its multi-phase
//! tick, queue double-buffering, and cache staleness — lives entirely
//! on the driver side; see `docs/claude/spatial-boundary.md`.
//!
//! # The container
//!
//! A [`SlotBank`](crate::port::slot_bank::SlotBank) is a segment-local
//! bank of slots; [`SlotBankArrays`](crate::port::slot_bank::SlotBankArrays)
//! is the tombstoned SoA of banks. Each slot is a single-stack cell
//! locked to one item type by config, carrying `reserved_incoming` /
//! `reserved_outgoing` flow reservations, belt coupling (input/output
//! connection buffers), and empty↔non-empty / full↔non-full
//! wake-transition flags. The bank is the atomic lifecycle +
//! ABA-generation + `slot_limit_config_id` grouping; a slot is the
//! belt-edge logistics endpoint, addressed by a
//! [`PortId`](factory_types::PortId) `{ bank, slot }`.
//!
//! # Submodules
//!
//! - [`slot_bank`](crate::port::slot_bank) — the per-bank SoA
//!   ([`SlotBankArrays`](crate::port::slot_bank::SlotBankArrays) /
//!   [`SlotBank`](crate::port::slot_bank::SlotBank)) and the query views
//!   ([`SlotBankInfo`](crate::port::slot_bank::SlotBankInfo) /
//!   [`SlotInfo`](crate::port::slot_bank::SlotInfo)).
//! - [`config`](crate::port::config) — per-bank / per-slot configuration
//!   ([`SlotBankConfig`](crate::port::config::SlotBankConfig) /
//!   [`SlotConfig`](crate::port::config::SlotConfig) /
//!   [`SlotMode`](crate::port::config::SlotMode)).
//! - [`effect`](crate::port::effect) — the generic two-lane effect seam:
//!   the agent-agnostic [`CoreEffect`](crate::port::effect::CoreEffect)
//!   (`PortWithdraw` / `PortDeposit` / `PowerBufferDrain`), the
//!   [`CorePort`](crate::port::effect::CorePort) endpoint, the observable
//!   projection ([`PortObservable`](crate::port::effect::PortObservable)),
//!   and carrier-clean
//!   [`StructuralEvent`](crate::port::effect::StructuralEvent)s.
//! - [`state`](crate::port::state) —
//!   [`SegmentPortState`](crate::port::state::SegmentPortState): the
//!   container plus the tick-keyed generic effect-apply queue.
//!
//! # Seam contract
//!
//! A consumer never mutates a slot directly. It enqueues a
//! generation-gated [`CoreEffect`](crate::port::effect::CoreEffect) on
//! the tick-keyed queue via
//! [`SegmentPortState::enqueue_effect`](crate::port::state::SegmentPortState::enqueue_effect);
//! core drains and applies it at the scheduled tick via
//! [`SegmentPortState::drain_effects_at`](crate::port::state::SegmentPortState::drain_effects_at),
//! reporting a best-effort / bounced outcome through the observable
//! projection. The two-lane latency split, the substrate↔consumer state
//! partition, and the classification litmus are specified in
//! `docs/claude/closed-core-boundary.md`.

// The scheduler-side modules (`cache`, `flight`, `network`, `queues`,
// `segment_spatial_state`, `transport`, `transport_cost`) live in the
// consumer (driver) crate. The generic two-lane seam vocab (`effect`) +
// the belt-coupled core port endpoint (`config`, `state`, `slot_bank`)
// live here; the consumer names them via `factory_core::port::*`
// (consumer→core, allowed). No `factory-core →` consumer Cargo edge
// (the closed-core proof).
pub mod config;
pub mod effect;
pub mod slot_bank;
pub mod state;

pub use slot_bank::{SlotBankInfo, SlotInfo};

// Consumer-domain config types (e.g. the transport mode-config that is
// the conservation-invariant RHS) live in `factory-spatial` and are
// imported from there directly; core's `port` module intentionally does
// not re-export them, keeping the substrate↔consumer boundary explicit
// at the import line.
pub use config::{DisplacedItems, SlotBankConfig, SlotConfig, SlotConfigParams, SlotMode};
pub use effect::{
    CoreCorrelationId, CoreEffect, CorePort, DepositBounce, EffectKind, EnqueuedEffect,
    PortObservable, StructuralEvent,
};
pub use slot_bank::SlotBankArrays;
pub use state::SegmentPortState;
// The scheduler-side types (`SlotCapacity` / `SupplierCandidate` /
// `SupplierCache`, the per-bank meta, the flight arrays + cleanup +
// request types, the network matcher, the double-buffered queues,
// `CAPACITY_BROADCAST_INTERVAL` / `PendingRequest`,
// `SegmentSpatialState`, `TransportDistance` / `TransportCostConfig` /
// `TransportCostConfigRegistry` / `TripCost`) are re-exported from the
// consumer crate's modules — they live there, not here. Scheduler
// timing policy (demand-expiry horizon, the pending-request deadline +
// slack, the pipeline-delay clamp, flight-leg bounds) likewise lives on
// the driver side, with no core reader.
