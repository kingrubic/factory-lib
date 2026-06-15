//! Drone-scheduler timing policy: the demand-expiry horizon, the
//! pending-request message-loss deadline (+ flight-commit slack), the
//! `drone_pipeline_delay` clamp, the flight-leg horizon bound, and the
//! sub-threshold demand retry interval.
//!
//! One module because the values form a single invariant cluster (the
//! const-asserts below tie them together): a cancel stamped
//! `tick + delay` must apply before the deadline of the request it
//! releases, and every flight-derived deadline must stay inside the
//! serial-comparison half-range of [`factory_types::tick_is_after`].
//! Consumer-side policy, deliberately OUTSIDE `factory-core` — the
//! closed core names no scheduler timing.

use factory_types::Ticks;

/// Network-side expiry for un-schedulable `pending_demands`. After this many
/// ticks without being matched to a supplier, the network drops the demand
/// and emits a `DemandExpired` notification back to the originating segment.
///
/// Sized to ~10 × `factory_spatial::CAPACITY_BROADCAST_INTERVAL` (10
/// ticks), so the network sees ~10 capacity-broadcast cycles from every
/// supplier before declaring a demand un-matchable.
///
/// Strictly less than [`DEMAND_REQUEST_TIMEOUT`]: the segment-side sweep is
/// the safety net for true pipeline message loss, while this network-driven
/// path handles the common "no supplier with capacity" case.
pub const NETWORK_DEMAND_EXPIRY_TICKS: Ticks = 100;

/// Base timeout for pending demand requests with no committed flight:
/// the per-entry deadline starts at `submitted_at +
/// DEMAND_REQUEST_TIMEOUT`, and the segment-side sweep clears the
/// reservation (surfacing message loss in debug builds) once the
/// deadline passes.
///
/// Under normal operation [`NETWORK_DEMAND_EXPIRY_TICKS`] fires earlier and
/// the network → segment cancel path clears the reservation. A request
/// with a committed flight has its deadline EXTENDED at flight commit
/// to the flight's demander-delivery tick plus
/// [`DEMAND_REQUEST_SLACK`], so legitimately long flights never trip
/// the sweep — the sweep stays a pure message-loss detector.
///
/// Invariant: `DEMAND_REQUEST_TIMEOUT > NETWORK_DEMAND_EXPIRY_TICKS +
/// MAX_DRONE_PIPELINE_DELAY + 2` — a cancel stamped `tick +
/// drone_pipeline_delay` always applies before the base deadline of the
/// request it releases (const-asserted below).
pub const DEMAND_REQUEST_TIMEOUT: Ticks = 256;

/// Upper bound for `drone_pipeline_delay`, tied to
/// [`NETWORK_DEMAND_EXPIRY_TICKS`] (a wire-propagation budget beyond
/// the demand-expiry horizon would let cancels outlive the requests
/// they release). Every `drone_pipeline_delay` ingress clamps to
/// `1..=MAX_DRONE_PIPELINE_DELAY`.
pub const MAX_DRONE_PIPELINE_DELAY: Ticks = NETWORK_DEMAND_EXPIRY_TICKS;

/// Default `drone_pipeline_delay` for a freshly-constructed
/// [`SpatialSim`](crate::SpatialSim) (server or mirror). A one-tick
/// pipeline (`scheduler_pipeline_depth = 1`): a scheduler decision at
/// tick N enqueues at N+1 and the withdraw fires at N+1. Restart-only
/// config — pick a different value at construction via
/// [`SpatialSim::with_pipeline_delay`](crate::SpatialSim::with_pipeline_delay);
/// there is no runtime setter. The mutation-lead-time floor
/// (`min_apply_latency ≥ drone_pipeline_delay + 2`, GH #172) is derived
/// from this at the server/spatial pairing ctor.
pub const DEFAULT_DRONE_PIPELINE_DELAY: Ticks = 1;

/// Slack added to a flight's demander-delivery tick when extending the
/// pending request's deadline at flight commit. Covers the worst-case
/// cleanup-cancel latency: a removal at any pre-delivery tick applies
/// its cancel at `removal + delay ≤ delivery + MAX_DRONE_PIPELINE_DELAY`,
/// strictly inside the slack.
pub const DEMAND_REQUEST_SLACK: Ticks = MAX_DRONE_PIPELINE_DELAY + 4;

const _: () = assert!(
    DEMAND_REQUEST_TIMEOUT > NETWORK_DEMAND_EXPIRY_TICKS + MAX_DRONE_PIPELINE_DELAY + 2,
    "cancels stamped tick+delay must apply before the base pending-request deadline"
);

/// Normalizes a wire/save/API-supplied `drone_pipeline_delay` to the
/// valid `1..=`[`MAX_DRONE_PIPELINE_DELAY`] range. The single shared
/// clamp for EVERY ingress (construction, snapshot restore,
/// universe-context restore) — a 0-tick budget would strand events at the tick the
/// scheduler ran; an over-max budget would let cancels outlive the
/// requests they release.
#[inline]
pub fn clamp_drone_pipeline_delay(ticks: Ticks) -> Ticks {
    ticks.clamp(1, MAX_DRONE_PIPELINE_DELAY)
}

/// Upper bound on a single flight leg's travel ticks, enforced at the
/// trip-cost computation site (`TransportCostConfig::{local,global}_cost`
/// clamp their computed `travel_ticks` to this). Keeps every
/// deadline horizon derived from flight ticks inside the `2^31`
/// half-range that [`factory_types::tick_is_after`]'s serial
/// comparison requires: worst case `delay + 2·leg + slack` stays
/// below `2^31` (const-asserted below). ~1 year of travel @ 32 TPS —
/// unreachable by any sane config; clamping at the computation site
/// (rather than mutating configs at ingress) leaves all real trips
/// byte-identical and covers save/context-restored configs
/// automatically.
pub const MAX_FLIGHT_LEG_TICKS: Ticks = (1 << 30) - 256;

const _: () = assert!(
    2 * (MAX_FLIGHT_LEG_TICKS as u64)
        + (MAX_DRONE_PIPELINE_DELAY as u64)
        + (DEMAND_REQUEST_SLACK as u64)
        + 2
        < (1 << 31),
    "flight-derived deadline horizons must stay inside the serial-comparison half-range"
);

/// Ticks between timed retries for sub-threshold demand (space > 0 but < min_batch).
pub const SUB_THRESHOLD_DEMAND_RETRY_TICKS: Ticks = 16;
