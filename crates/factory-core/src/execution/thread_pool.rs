//! Persistent thread pool with work-stealing for parallel simulation execution.
//!
//! This module provides a thread pool that persists across simulation ticks,
//! avoiding the overhead of creating/destroying threads each tick. Workers use
//! local deques with work-stealing from other workers when idle.
//!
//! # Design
//!
//! - Each worker has a local FIFO deque for cache-friendly execution
//! - Workers steal from a global injector when local deque is empty
//! - If injector is empty, workers steal from other workers' deques
//! - Batch stealing amortizes synchronization overhead
//!
//! # Safety
//!
//! Work items contain raw pointers to segments/networks. Safety is guaranteed by:
//! - Wave structure ensures no two workers access the same segment
//! - Main thread blocks until all work completes before returning
//! - Pointers are valid for the duration of the parallel execution

use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::power::PowerNetwork;
use crate::world::segment::Segment;
use factory_types::Ticks;

/// A unit of work for the thread pool.
pub enum WorkItem {
    /// Run a segment with the given power satisfaction ratios.
    RunSegment {
        segment_ptr: *mut Segment,
        satisfactions: Arc<Vec<u64>>,
    },
    /// Generate power for a network.
    GeneratePower { network_ptr: *mut PowerNetwork },
    /// Process a drone network (requests + flights).
    RunDroneNetwork {
        network_ptr: *mut crate::drone::DroneNetwork,
        current_tick: Ticks,
        pending_requests: Arc<Vec<crate::drone::LogisticsRequest>>,
        pending_capacity: Arc<Vec<crate::drone::CapacityUpdate>>,
    },
}

// SAFETY: Work items contain raw pointers, but:
// - Each segment/network is accessed by exactly one worker at a time
// - Wave structure and submission order guarantee exclusive access
// - Main thread blocks until all work completes
unsafe impl Send for WorkItem {}

/// A persistent thread pool with work-stealing.
///
/// Workers pull from their local deque first, then steal from the global
/// injector, then steal from other workers. This provides good cache locality
/// while balancing load across workers.
pub struct ThreadPool {
    /// Number of worker threads.
    thread_count: usize,
    /// Worker thread handles.
    workers: Vec<JoinHandle<()>>,
    /// Global work injector - main thread pushes work here.
    injector: Arc<Injector<WorkItem>>,
    /// Stealers for work-stealing between workers.
    /// Note: Not read directly by ThreadPool, but shared via Arc with worker threads.
    #[allow(dead_code)]
    stealers: Arc<Vec<Stealer<WorkItem>>>,
    /// Shutdown signal.
    shutdown: Arc<AtomicBool>,
    /// Number of pending work items.
    pending_count: Arc<AtomicUsize>,
    /// Completion signal (mutex + condvar).
    completion: Arc<(Mutex<()>, Condvar)>,
    /// Signal to wake workers when new work is available.
    work_available: Arc<(Mutex<bool>, Condvar)>,
}

impl ThreadPool {
    /// Creates a new thread pool with the specified number of workers.
    ///
    /// Workers are spawned immediately and begin waiting for work.
    pub fn new(thread_count: usize) -> Self {
        assert!(thread_count > 0, "thread_count must be at least 1");

        let injector = Arc::new(Injector::new());
        let shutdown = Arc::new(AtomicBool::new(false));
        let pending_count = Arc::new(AtomicUsize::new(0));
        let completion = Arc::new((Mutex::new(()), Condvar::new()));
        let work_available = Arc::new((Mutex::new(false), Condvar::new()));

        // Create local workers and collect their stealers
        let mut local_workers = Vec::with_capacity(thread_count);
        let mut stealers = Vec::with_capacity(thread_count);

        for _ in 0..thread_count {
            let worker = Worker::new_fifo();
            stealers.push(worker.stealer());
            local_workers.push(worker);
        }

        let stealers = Arc::new(stealers);

        // Spawn worker threads
        let workers: Vec<_> = local_workers
            .into_iter()
            .enumerate()
            .map(|(id, local_worker)| {
                let injector = Arc::clone(&injector);
                let stealers = Arc::clone(&stealers);
                let shutdown = Arc::clone(&shutdown);
                let pending_count = Arc::clone(&pending_count);
                let completion = Arc::clone(&completion);
                let work_available = Arc::clone(&work_available);

                std::thread::Builder::new()
                    .name(format!("factory-worker-{}", id))
                    .spawn(move || {
                        worker_loop(
                            id,
                            local_worker,
                            injector,
                            stealers,
                            shutdown,
                            pending_count,
                            completion,
                            work_available,
                        )
                    })
                    .expect("failed to spawn worker thread")
            })
            .collect();

        Self {
            thread_count,
            workers,
            injector,
            stealers,
            shutdown,
            pending_count,
            completion,
            work_available,
        }
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.thread_count
    }

    /// Submits a work item to the pool.
    ///
    /// The item is pushed to the global injector where workers can steal it.
    pub fn submit(&self, item: WorkItem) {
        self.pending_count.fetch_add(1, Ordering::SeqCst);
        self.injector.push(item);
    }

    /// Signals workers that new work is available.
    ///
    /// Call this after submitting all work items for a batch.
    pub fn signal_work_ready(&self) {
        let (lock, cvar) = &*self.work_available;
        let mut ready = lock.lock().unwrap();
        *ready = true;
        cvar.notify_all();
    }

    /// Waits for all pending work to complete.
    ///
    /// Blocks until all submitted work items have been processed.
    pub fn wait_completion(&self) {
        // First signal that work is ready
        self.signal_work_ready();

        // Wait until pending count reaches zero
        let (lock, cvar) = &*self.completion;
        let mut guard = lock.lock().unwrap();
        while self.pending_count.load(Ordering::SeqCst) > 0 {
            guard = cvar.wait(guard).unwrap();
        }
    }

    /// Submits work items and waits for all to complete.
    ///
    /// Convenience method that combines submit + wait_completion.
    pub fn execute_all(&self, items: impl IntoIterator<Item = WorkItem>) {
        for item in items {
            self.submit(item);
        }
        self.wait_completion();
    }

    /// Shuts down the thread pool gracefully.
    fn shutdown(&mut self) {
        // Signal shutdown
        self.shutdown.store(true, Ordering::SeqCst);

        // Wake all workers to see shutdown signal
        {
            let (lock, cvar) = &*self.work_available;
            let mut ready = lock.lock().unwrap();
            *ready = true;
            cvar.notify_all();
        }

        // Wait for all workers to exit
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        if !self.workers.is_empty() {
            self.shutdown();
        }
    }
}

/// Worker thread main loop.
///
/// Each worker:
/// 1. Pops from local deque (cache-friendly)
/// 2. Steals from global injector if local empty
/// 3. Steals from other workers if injector empty
/// 4. Parks when no work available
#[allow(clippy::too_many_arguments)]
fn worker_loop(
    id: usize,
    local: Worker<WorkItem>,
    injector: Arc<Injector<WorkItem>>,
    stealers: Arc<Vec<Stealer<WorkItem>>>,
    shutdown: Arc<AtomicBool>,
    pending_count: Arc<AtomicUsize>,
    completion: Arc<(Mutex<()>, Condvar)>,
    work_available: Arc<(Mutex<bool>, Condvar)>,
) {
    loop {
        // Check shutdown
        if shutdown.load(Ordering::Relaxed) {
            break;
        }

        // Try to get work (priority: local > injector > steal from others)
        let work = find_work(id, &local, &injector, &stealers);

        match work {
            Some(item) => {
                execute_work_item(item);

                // Decrement pending count and signal if done
                let prev = pending_count.fetch_sub(1, Ordering::SeqCst);
                if prev == 1 {
                    // Was last item, signal completion
                    let (lock, cvar) = &*completion;
                    let _guard = lock.lock().unwrap();
                    cvar.notify_all();
                }
            }
            None => {
                // No work available, wait for signal
                let (lock, cvar) = &*work_available;
                let mut ready = lock.lock().unwrap();
                while !*ready && !shutdown.load(Ordering::Relaxed) {
                    ready = cvar.wait(ready).unwrap();
                }
                // Reset for next batch (only one worker needs to do this)
                *ready = false;
            }
        }
    }
}

/// Finds work by trying local deque, then injector, then stealing from others.
fn find_work(
    id: usize,
    local: &Worker<WorkItem>,
    injector: &Injector<WorkItem>,
    stealers: &[Stealer<WorkItem>],
) -> Option<WorkItem> {
    // Try local deque first (cache-friendly)
    if let Some(item) = local.pop() {
        return Some(item);
    }

    // Try global injector
    loop {
        match injector.steal_batch_and_pop(local) {
            Steal::Success(item) => return Some(item),
            Steal::Empty => break,
            Steal::Retry => continue,
        }
    }

    // Steal from other workers (randomized starting point)
    let num_stealers = stealers.len();
    if num_stealers == 0 {
        return None;
    }

    // Simple hash to randomize victim selection
    let start = id.wrapping_mul(7);
    for i in 0..num_stealers {
        let victim = (start + i) % num_stealers;
        if victim == id {
            continue;
        }

        loop {
            match stealers[victim].steal_batch_and_pop(local) {
                Steal::Success(item) => return Some(item),
                Steal::Empty => break,
                Steal::Retry => continue,
            }
        }
    }

    None
}

/// Executes a single work item.
fn execute_work_item(item: WorkItem) {
    match item {
        WorkItem::RunSegment {
            segment_ptr,
            satisfactions,
        } => {
            // SAFETY: Wave structure guarantees exclusive access
            let segment = unsafe { &mut *segment_ptr };
            crate::world::World::prepare_and_run_segment(segment, &satisfactions);
        }
        WorkItem::GeneratePower { network_ptr } => {
            // SAFETY: Each network is processed by exactly one worker
            let network = unsafe { &mut *network_ptr };
            network.generate(1);
        }
        WorkItem::RunDroneNetwork {
            network_ptr,
            current_tick,
            pending_requests,
            pending_capacity,
        } => {
            // SAFETY: Each network is processed by exactly one worker
            let network = unsafe { &mut *network_ptr };

            // Filter messages for this network
            let network_id = network.id();

            let network_capacity: Vec<_> = pending_capacity
                .iter()
                .filter(|u| u.network_id == network_id)
                .cloned()
                .collect();
            let network_requests: Vec<_> = pending_requests
                .iter()
                .filter(|r| r.network_id == network_id)
                .cloned()
                .collect();

            // Ingest capacity updates
            network.ingest_capacity_updates(&network_capacity);

            // Process requests (creates flights)
            let _results = network.process_requests(&network_requests);

            // Advance flights
            network.advance_flights(current_tick);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn pool_creation_and_shutdown() {
        let pool = ThreadPool::new(4);
        assert_eq!(pool.thread_count(), 4);
        drop(pool); // Should shut down gracefully
    }

    #[test]
    fn pool_with_one_thread() {
        let pool = ThreadPool::new(1);
        assert_eq!(pool.thread_count(), 1);
        drop(pool);
    }

    #[test]
    #[should_panic(expected = "thread_count must be at least 1")]
    fn pool_with_zero_threads_panics() {
        let _ = ThreadPool::new(0);
    }

    #[test]
    fn work_completion_signaling() {
        // Test that wait_completion works with a simple counter
        let pool = ThreadPool::new(2);
        let counter = Arc::new(AtomicUsize::new(0));

        // We can't easily test with actual WorkItems without segments,
        // but we can verify the pool mechanics work
        pool.wait_completion(); // Should return immediately when nothing pending
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }
}
