//! Determinism parity harness for the `factory-spatial` extraction.
//!
//! Records `(state_traj, wake_traj)` goldens from pristine `8070e16` and
//! replays them after each extraction step:
//!
//! * **`wake_traj`** — a representation-independent rolling hash of every
//!   `(entity_kind, entity, tick)` wake (see
//!   `factory_core::utils::wake_trace`). This is the byte-identical-*behavior*
//!   oracle and MUST NOT change through Step 5; a missed/extra/mistimed wake
//!   (the silent-stall class) changes it even when `state_hash` would mask it.
//! * **`state_traj`** — the per-tick `Universe::state_hash()` sequence
//!   (rkyv-representation dependent). Re-baselined ONLY on intentional rkyv
//!   layout changes, documented in the step's commit.
//!
//! Run `PARITY_RECORD=1 cargo nextest run -p factory-core --features \
//! wake-trace parity::` to (re)generate goldens.

#[path = "common/mod.rs"]
mod common;

mod parity {
    mod drone_seam;
    mod harness;
}
