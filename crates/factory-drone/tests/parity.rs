//! Determinism parity harness: replays committed `(state_traj,
//! wake_traj)` goldens (originally recorded from pristine `8070e16`)
//! against the current sim to catch unintended behavior drift:
//!
//! * **`wake_traj`** — a representation-independent rolling hash of every
//!   `(entity_kind, entity, tick)` wake (see
//!   `factory_core::utils::wake_trace`). This is the byte-identical-*behavior*
//!   oracle; a missed/extra/mistimed wake (the silent-stall class) changes
//!   it even when `state_hash` would mask it. A mismatch means behavior
//!   changed — re-baseline only with explicit motivation.
//! * **`state_traj`** — the per-tick `state_hash()` sequence
//!   (rkyv-representation dependent). Re-baselined ONLY on intentional rkyv
//!   layout changes, documented in the commit that re-records.
//!
//! Run `PARITY_RECORD=1 cargo nextest run -p factory-drone --features \
//! wake-trace parity::` to (re)generate goldens.

#[path = "common/mod.rs"]
mod common;

mod parity {
    mod compiled;
    mod drone_seam;
    mod harness;
}
