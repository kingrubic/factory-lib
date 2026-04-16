//! Metrics printing utilities for batch execution analysis.
//!
//! Provides formatted output of batch execution metrics for benchmarking
//! and batch viability analysis.

use crate::world::Universe;
use factory_types::SegmentId;

/// Prints aggregated batch execution metrics from all segments.
///
/// Outputs detailed metrics including:
/// - Batch path selection statistics
/// - Factory processing and classification
/// - Belt batch viability analysis
/// - Wake source distribution
pub fn print_batch_metrics(universe: &Universe, segment_ids: &[SegmentId]) {
    // Aggregate metrics across all segments
    let mut total_batch_uniform = 0u64;
    let mut total_batch_variable = 0u64;
    let mut total_scalar_small = 0u64;
    let mut total_batch_factories = 0u64;
    let mut total_scalar_factories = 0u64;
    let mut total_factories_mid_cycle = 0u64;
    let mut total_factories_emitted = 0u64;
    let mut total_factories_starting = 0u64;
    let mut total_factories_no_power = 0u64;
    let mut total_factories_io_blocked = 0u64;
    let mut total_batches_executed = 0u64;
    let mut total_batch_size = 0u64;
    let mut max_batch_size = 0usize;
    let mut total_wake_events = 0u64;

    // Belt batch metrics (for SIMD viability analysis)
    let mut total_belts_can_advance = 0u64;
    let mut total_belts_can_advance_batch_sum = 0u64;
    let mut total_belts_can_advance_invocations = 0u64;
    let mut max_belts_can_advance_batch = 0u64;
    let mut total_belts_timed_wakes = 0u64;
    let mut total_belts_event_wakes = 0u64;
    let mut total_belts_empty = 0u64;
    let mut total_belts_endpoint_run = 0u64;
    let mut total_belts_needs_output = 0u64;
    let mut total_belts_stalled = 0u64;
    let mut total_belts_freely_flowing = 0u64;
    let mut total_belts_group_colliding = 0u64;

    for &seg_id in segment_ids {
        if let Some(seg) = universe.segment(seg_id) {
            let guard = seg.lock().unwrap();
            let m = guard.batch_metrics();

            total_batch_uniform += m.batch_uniform_count;
            total_batch_variable += m.batch_variable_count;
            total_scalar_small += m.scalar_small_batches;
            total_batch_factories += m.batch_factories_processed;
            total_scalar_factories += m.scalar_factories_processed;
            total_factories_mid_cycle += m.factories_mid_cycle;
            total_factories_emitted += m.factories_emitted;
            total_factories_starting += m.factories_starting;
            total_factories_no_power += m.factories_no_power;
            total_factories_io_blocked += m.factories_io_blocked;
            total_batches_executed += m.batches_executed;
            total_batch_size += m.total_batch_size;
            max_batch_size = max_batch_size.max(m.max_batch_size);
            total_wake_events += m.wake_events_emitted;

            // Belt metrics
            total_belts_can_advance += m.belts_can_advance;
            total_belts_can_advance_batch_sum += m.belts_can_advance_batch_size_sum;
            total_belts_can_advance_invocations += m.belts_can_advance_batch_invocations;
            max_belts_can_advance_batch =
                max_belts_can_advance_batch.max(m.belts_can_advance_max_batch);
            total_belts_timed_wakes += m.belts_timed_wakes;
            total_belts_event_wakes += m.belts_event_wakes;
            total_belts_empty += m.belts_empty;
            total_belts_endpoint_run += m.belts_endpoint_run;
            total_belts_needs_output += m.belts_needs_output;
            total_belts_stalled += m.belts_stalled;
            total_belts_freely_flowing += m.belts_freely_flowing;
            total_belts_group_colliding += m.belts_group_colliding;
        }
    }

    let avg_batch_size = if total_batches_executed > 0 {
        total_batch_size as f64 / total_batches_executed as f64
    } else {
        0.0
    };

    let total_mid_cycle_batches = total_batch_uniform + total_batch_variable + total_scalar_small;
    let batch_rate = if total_mid_cycle_batches > 0 {
        ((total_batch_uniform + total_batch_variable) as f64 / total_mid_cycle_batches as f64)
            * 100.0
    } else {
        0.0
    };

    eprintln!();
    eprintln!(
        "Batch Execution Metrics (aggregated across {} segments):",
        segment_ids.len()
    );
    eprintln!("  Batch Path Selection:");
    eprintln!(
        "    Uniform batches: {} (same power satisfaction)",
        total_batch_uniform
    );
    eprintln!(
        "    Variable batches: {} (mixed power)",
        total_batch_variable
    );
    eprintln!("    Scalar batches: {} (<8 factories)", total_scalar_small);
    eprintln!("    Batch utilization: {:.1}%", batch_rate);
    eprintln!("  Factory Processing:");
    eprintln!("    Via batch: {} factories", total_batch_factories);
    eprintln!("    Via scalar: {} factories", total_scalar_factories);
    eprintln!("  Factory Classification:");
    eprintln!("    Mid-cycle: {}", total_factories_mid_cycle);
    eprintln!("    Emitted: {}", total_factories_emitted);
    eprintln!("    Starting: {}", total_factories_starting);
    eprintln!("    No power: {}", total_factories_no_power);
    eprintln!("    I/O blocked: {}", total_factories_io_blocked);
    eprintln!("  Batching:");
    eprintln!("    Total batches: {}", total_batches_executed);
    eprintln!("    Avg batch size: {:.1}", avg_batch_size);
    eprintln!("    Max batch size: {}", max_batch_size);
    eprintln!("  Wake Events: {}", total_wake_events);

    // Belt batch metrics (for SIMD viability analysis)
    let avg_belts_can_advance_batch = if total_belts_can_advance_invocations > 0 {
        total_belts_can_advance_batch_sum as f64 / total_belts_can_advance_invocations as f64
    } else {
        0.0
    };
    let total_belt_classifications = total_belts_can_advance
        + total_belts_empty
        + total_belts_endpoint_run
        + total_belts_needs_output
        + total_belts_stalled;
    let can_advance_pct = if total_belt_classifications > 0 {
        (total_belts_can_advance as f64 / total_belt_classifications as f64) * 100.0
    } else {
        0.0
    };

    // Active belt executions (excluding sleeping/stalled)
    let total_active_belts =
        total_belts_can_advance + total_belts_endpoint_run + total_belts_needs_output;

    eprintln!();
    eprintln!("Belt Execution Metrics:");
    eprintln!("  Total belt executions: {}", total_active_belts);
    eprintln!("  Classification Distribution:");
    eprintln!(
        "    CanAdvanceInternal (no endpoints): {} ({:.1}%)",
        total_belts_can_advance, can_advance_pct
    );
    eprintln!(
        "    NeedsEndpointRun (has endpoints): {}",
        total_belts_endpoint_run
    );
    eprintln!(
        "    NeedsOutputDrain (item at front): {}",
        total_belts_needs_output
    );
    eprintln!("    Empty (sleeping): {}", total_belts_empty);
    eprintln!("    Stalled (no output): {}", total_belts_stalled);
    eprintln!("  SIMD Viability (CanAdvanceInternal only):");
    eprintln!(
        "    Batch invocations: {}",
        total_belts_can_advance_invocations
    );
    eprintln!(
        "    Avg batch size: {:.2} (need >= 8 for SIMD)",
        avg_belts_can_advance_batch
    );
    eprintln!(
        "    Max batch size: {} (burst potential)",
        max_belts_can_advance_batch
    );
    eprintln!("  Wake Sources:");
    eprintln!("    Timed wakes: {}", total_belts_timed_wakes);
    eprintln!("    Event wakes: {}", total_belts_event_wakes);
    let total_advance_belts = total_belts_freely_flowing + total_belts_group_colliding;
    if total_advance_belts > 0 {
        let freely_flowing_pct =
            (total_belts_freely_flowing as f64 / total_advance_belts as f64) * 100.0;
        eprintln!("  Advance Path Distribution:");
        eprintln!(
            "    Freely flowing: {} ({:.1}%) - SIMD-batchable",
            total_belts_freely_flowing, freely_flowing_pct
        );
        eprintln!(
            "    Group colliding: {} ({:.1}%) - scalar only",
            total_belts_group_colliding,
            100.0 - freely_flowing_pct
        );
    }
}
