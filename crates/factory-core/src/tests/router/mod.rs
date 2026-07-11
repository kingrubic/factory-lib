//! Router integration tests requiring `pub(crate)` access to
//! `SegmentMutation::buffer_stack_put` (seeding stack buffers) and
//! `wake_router` (forcing the router back onto the schedule after a
//! sleep).

mod buffer_loss_on_remove;
mod disconnect_belt_loss;
mod reassign_buffer_preservation;
mod self_wake;
mod sleeping_wake;
