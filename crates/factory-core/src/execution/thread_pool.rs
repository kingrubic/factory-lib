//! Thread pool for parallel simulation execution.
//!
//! Exposes the [`SimulationPool`] trait — a narrow contract the orchestrator
//! uses to dispatch one closure per worker — and [`ThreadPool`], the default
//! per-worker-queue backend shipped with the library.
//!
//! # Why a custom pool
//!
//! The simulation is memory-bandwidth-bound: each tick loads and stores large
//! SoA arrays, and throughput is dominated by L1/L2 residency rather than ALU
//! work. That makes **sticky segment→thread mapping** (segment X executed by
//! the same OS thread every tick) a first-class requirement. A shared
//! MPMC queue — the pattern used by `rayon::spawn` and most general thread
//! pools — loses affinity because the first idle worker wins. The default
//! backend here uses per-worker dispatch so worker index `i` always runs on
//! a fixed OS thread for the pool's lifetime.
//!
//! # Caller-provided pools
//!
//! Any pool that can broadcast one closure per worker can implement
//! [`SimulationPool`]. In particular, [`rayon::ThreadPool::broadcast`] is a
//! direct fit: worker index → OS thread is stable within a rayon pool, so
//! affinity is preserved. Pools that only expose work-stealing `spawn` cannot
//! supply affinity and should continue to use [`ThreadPool`].
//!
//! # The single `unsafe`
//!
//! [`ThreadPool::run_per_worker`] transmutes the non-`'static` closure
//! reference it accepts to `'static` so it can be handed to persistent worker
//! threads. This is the **only** `unsafe` in `factory-core`. See the SAFETY
//! comment on [`ThreadPool::run_per_worker`] for the invariant and
//! [`CLAUDE.md`] for the single-unsafe policy.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
#[cfg(feature = "sanity-check")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

/// A closure that can be invoked by each worker of a [`SimulationPool`].
///
/// The pool invokes `f(i)` on worker `i`, concurrently across all workers,
/// and blocks until every invocation returns. This is a narrower contract
/// than a general "submit N jobs" pool: callers must pre-partition their
/// work into one task per worker (e.g. segment bins) so that each worker
/// has an unambiguous, stable set of inputs. In exchange, callers get
/// affinity (segment X → worker i → fixed OS thread).
pub trait SimulationPool: Send + Sync {
    /// Number of worker slots exposed by the pool. Stable for the pool's
    /// lifetime — must not change between [`run_per_worker`] calls.
    ///
    /// [`run_per_worker`]: SimulationPool::run_per_worker
    fn worker_count(&self) -> usize;

    /// Invokes `f(i)` on worker `i` for each `i` in `0..worker_count()`,
    /// concurrently. Blocks until every invocation has returned.
    ///
    /// # Scoped dispatch
    ///
    /// Because this method blocks until all workers finish, `f` may borrow
    /// non-`'static` data — borrows only need to outlive the call, not the
    /// pool. Same contract as [`std::thread::scope`] and
    /// [`rayon::ThreadPool::broadcast`]. This eliminates the need for
    /// `Arc` / `Arc<Mutex<_>>` plumbing when sharing state with workers.
    ///
    /// # Worker–thread mapping
    ///
    /// Worker index `i` must map to a fixed OS thread for the pool's
    /// lifetime. This is the affinity contract — callers rely on it to
    /// keep per-segment cache state warm across ticks.
    ///
    /// # Panics
    ///
    /// If `f` panics on any worker, the panic is caught, all other workers
    /// still complete, and exactly one of the captured panics is propagated
    /// to the caller after the barrier. Implementations must never leave
    /// a worker running past the return of this method, even on panic.
    fn run_per_worker<'a>(&self, f: &'a (dyn Fn(usize) + Sync + 'a));
}

/// Default [`SimulationPool`] backend: persistent worker threads, per-worker
/// dispatch slot, no work-stealing.
///
/// Each call to [`run_per_worker`] bumps a generation counter and wakes all
/// workers; each worker observes the new generation, runs the closure once
/// with its own index, and signals completion. Because the closure pointer
/// is read exactly once per generation and every worker returns before the
/// call returns, affinity is preserved and the blocking contract is
/// unambiguous.
///
/// [`run_per_worker`]: SimulationPool::run_per_worker
pub struct ThreadPool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    worker_count: usize,
}

struct Shared {
    state: Mutex<State>,
    workers_cv: Condvar,
    main_cv: Condvar,
    panic_slots: Vec<Mutex<Option<Box<dyn Any + Send + 'static>>>>,
    /// Per-worker last-completed generation. Bumped to the current generation
    /// after a worker finishes calling `f`. Sanity-check only; unused
    /// otherwise.
    #[cfg(feature = "sanity-check")]
    last_completed: Vec<AtomicU64>,
}

struct State {
    /// Bumped on every `run_per_worker` entry. Workers compare against their
    /// last-seen generation to detect a fresh dispatch.
    generation: u64,
    /// The closure for the current generation. `Some` between dispatch and
    /// the final worker completing. `None` otherwise.
    ///
    /// Stored as `&'static` after a lifetime transmute in
    /// [`ThreadPool::run_per_worker`]; the surrounding barrier keeps the
    /// reference valid for the actual (non-static) lifetime.
    closure: Option<&'static (dyn Fn(usize) + Sync)>,
    /// Number of workers still to complete the current generation. When this
    /// reaches zero, the main thread is woken via `main_cv`.
    remaining: usize,
    shutdown: bool,
}

impl ThreadPool {
    /// Creates a new pool with `worker_count` persistent worker threads.
    ///
    /// # Panics
    /// Panics if `worker_count` is 0.
    pub fn new(worker_count: usize) -> Self {
        assert!(worker_count > 0, "worker_count must be at least 1");

        let mut panic_slots = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            panic_slots.push(Mutex::new(None));
        }

        #[cfg(feature = "sanity-check")]
        let last_completed = (0..worker_count).map(|_| AtomicU64::new(0)).collect();

        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                generation: 0,
                closure: None,
                remaining: 0,
                shutdown: false,
            }),
            workers_cv: Condvar::new(),
            main_cv: Condvar::new(),
            panic_slots,
            #[cfg(feature = "sanity-check")]
            last_completed,
        });

        let mut workers = Vec::with_capacity(worker_count);
        for idx in 0..worker_count {
            let shared = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name(format!("pool-worker-{}", idx))
                .spawn(move || worker_main(shared, idx))
                .expect("failed to spawn pool worker thread");
            workers.push(handle);
        }

        Self {
            shared,
            workers,
            worker_count,
        }
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.worker_count
    }
}

impl SimulationPool for ThreadPool {
    fn worker_count(&self) -> usize {
        self.worker_count
    }

    fn run_per_worker<'a>(&self, f: &'a (dyn Fn(usize) + Sync + 'a)) {
        // SAFETY: Transmute the closure's lifetime from `'a` to `'static` so
        // it can be stored in `State` (which is held by the `'static` worker
        // threads via `Arc<Shared>`). This is sound because:
        //
        //  1. The pointer is only stored in `State::closure` while workers
        //     may read it.
        //  2. We do not return from `run_per_worker` until every worker has
        //     observed the current generation, called `f(i)`, and decremented
        //     `remaining`. Only then do we overwrite `State::closure = None`.
        //  3. `catch_unwind` guarantees the decrement happens even if `f`
        //     panics, so a panicking worker cannot strand the reference.
        //  4. Dropping the pool blocks on worker join (see `Drop`), so the
        //     reference is released before the pool itself vanishes, and
        //     therefore before anything the closure borrowed can drop.
        //
        // This is the single `unsafe` site in `factory-core`; see the
        // module-level doc and the crate-level `#![deny(unsafe_code)]`.
        #[allow(unsafe_code)]
        let f_static: &'static (dyn Fn(usize) + Sync) = unsafe {
            std::mem::transmute::<&'a (dyn Fn(usize) + Sync + 'a), &'static (dyn Fn(usize) + Sync)>(
                f,
            )
        };

        let expected_gen;

        {
            let mut state = self.shared.state.lock().expect("pool state poisoned");
            debug_assert_eq!(
                state.remaining, 0,
                "previous dispatch did not drain before new one began"
            );
            debug_assert!(
                state.closure.is_none(),
                "previous closure was not cleared before new dispatch"
            );

            state.generation = state.generation.wrapping_add(1);
            state.closure = Some(f_static);
            state.remaining = self.worker_count;
            expected_gen = state.generation;
        }
        self.shared.workers_cv.notify_all();

        // Wait for all workers to complete.
        {
            let mut state = self.shared.state.lock().expect("pool state poisoned");
            while state.remaining > 0 {
                state = self
                    .shared
                    .main_cv
                    .wait(state)
                    .expect("pool state poisoned");
            }
            // Clear the closure slot *while holding the lock* so workers
            // observing a future generation cannot race against a stale
            // reference. The SAFETY argument above relies on this.
            state.closure = None;
        }

        #[cfg(feature = "sanity-check")]
        {
            for (i, slot) in self.shared.last_completed.iter().enumerate() {
                let g = slot.load(Ordering::Acquire);
                debug_assert_eq!(
                    g, expected_gen,
                    "worker {} did not complete generation {} (saw {})",
                    i, expected_gen, g
                );
            }
        }
        #[cfg(not(feature = "sanity-check"))]
        let _ = expected_gen;

        // Propagate any captured panic. If multiple workers panicked we
        // propagate the lowest-indexed one; the rest are dropped. This
        // matches `std::thread::scope` behaviour.
        //
        // Note: we take() the panic out under the lock and then drop the
        // guard BEFORE calling resume_unwind — otherwise the panic would
        // unwind past the live MutexGuard and poison the mutex, breaking
        // future dispatches on this pool.
        for slot in &self.shared.panic_slots {
            let panic_opt = slot.lock().expect("panic slot poisoned").take();
            if let Some(panic) = panic_opt {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

fn worker_main(shared: Arc<Shared>, worker_idx: usize) {
    let mut last_seen: u64 = 0;
    loop {
        // Wait for a new generation or shutdown.
        let f_static: &'static (dyn Fn(usize) + Sync) = {
            let mut state = shared.state.lock().expect("pool state poisoned");
            while !state.shutdown && state.generation == last_seen {
                state = shared.workers_cv.wait(state).expect("pool state poisoned");
            }
            if state.shutdown {
                return;
            }
            last_seen = state.generation;
            state
                .closure
                .expect("closure must be set when generation advances")
        };

        // Run the closure with panic safety. `AssertUnwindSafe` is used
        // because the trait object may capture state that is not formally
        // `UnwindSafe`; the panic is caught and stored regardless, and we
        // do not observe any partially-modified state across the catch
        // (the caller re-raises after the barrier).
        let result = catch_unwind(AssertUnwindSafe(|| f_static(worker_idx)));

        if let Err(panic) = result {
            *shared.panic_slots[worker_idx]
                .lock()
                .expect("panic slot poisoned") = Some(panic);
        }

        #[cfg(feature = "sanity-check")]
        shared.last_completed[worker_idx].store(last_seen, Ordering::Release);

        // Signal completion. Must happen even if `f` panicked, otherwise
        // `run_per_worker` would hang forever.
        {
            let mut state = shared.state.lock().expect("pool state poisoned");
            state.remaining -= 1;
            if state.remaining == 0 {
                shared.main_cv.notify_one();
            }
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        // Signal shutdown and wake all workers.
        {
            let mut state = self.shared.state.lock().expect("pool state poisoned");
            debug_assert_eq!(
                state.remaining, 0,
                "pool dropped while a dispatch is still in flight"
            );
            state.shutdown = true;
        }
        self.shared.workers_cv.notify_all();

        for handle in self.workers.drain(..) {
            handle
                .join()
                .expect("worker thread panicked during shutdown");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::SeqCst;

    #[test]
    fn pool_creation() {
        let pool = ThreadPool::new(4);
        assert_eq!(pool.thread_count(), 4);
        assert_eq!(<ThreadPool as SimulationPool>::worker_count(&pool), 4);
    }

    #[test]
    fn pool_with_one_thread() {
        let pool = ThreadPool::new(1);
        assert_eq!(pool.thread_count(), 1);
    }

    #[test]
    #[should_panic(expected = "worker_count must be at least 1")]
    fn pool_with_zero_threads_panics() {
        let _ = ThreadPool::new(0);
    }

    #[test]
    fn each_worker_runs_once_per_call() {
        let pool = ThreadPool::new(4);
        let counts: Vec<AtomicUsize> = (0..4).map(|_| AtomicUsize::new(0)).collect();

        pool.run_per_worker(&|i| {
            counts[i].fetch_add(1, SeqCst);
        });

        for c in &counts {
            assert_eq!(c.load(SeqCst), 1);
        }
    }

    #[test]
    fn sticky_worker_affinity() {
        // Each "task" is uniquely assigned to one worker; over many calls the
        // assignment must stay constant (bin-based affinity). We simulate the
        // orchestrator's segment→worker mapping and verify tasks never migrate.
        let pool = ThreadPool::new(4);
        let worker_count = 4;
        let task_count = 32;
        let bins: Vec<Vec<usize>> = (0..worker_count)
            .map(|w| (0..task_count).filter(|t| t % worker_count == w).collect())
            .collect();

        // Record which thread ran which task on each call.
        let observed: Vec<Mutex<Vec<thread::ThreadId>>> =
            (0..task_count).map(|_| Mutex::new(Vec::new())).collect();

        for _ in 0..16 {
            pool.run_per_worker(&|worker_idx| {
                let tid = thread::current().id();
                for &task in &bins[worker_idx] {
                    observed[task].lock().unwrap().push(tid);
                }
            });
        }

        // Every task must have seen exactly one thread id across all calls.
        for (task, slot) in observed.iter().enumerate() {
            let history = slot.lock().unwrap();
            assert_eq!(history.len(), 16, "task {task}: missing samples");
            let first = history[0];
            assert!(
                history.iter().all(|&t| t == first),
                "task {task} migrated threads: {:?}",
                *history
            );
        }
    }

    #[test]
    fn scoped_borrow_non_static() {
        // Prove the scoped-dispatch contract: the closure can borrow a
        // stack-local `Vec` that does not outlive the call.
        let pool = ThreadPool::new(4);
        let data: Vec<u32> = vec![10, 20, 30, 40];
        let sums: Vec<AtomicUsize> = (0..4).map(|_| AtomicUsize::new(0)).collect();

        pool.run_per_worker(&|i| {
            sums[i].store(data[i] as usize, SeqCst);
        });

        for (i, s) in sums.iter().enumerate() {
            assert_eq!(s.load(SeqCst), data[i] as usize);
        }
    }

    #[test]
    fn multiple_calls_reuse_workers() {
        let pool = ThreadPool::new(4);
        let total = AtomicUsize::new(0);

        for _ in 0..5 {
            pool.run_per_worker(&|_i| {
                total.fetch_add(1, SeqCst);
            });
        }

        assert_eq!(total.load(SeqCst), 20);
    }

    #[test]
    fn single_worker_pool_works() {
        let pool = ThreadPool::new(1);
        let touched = AtomicUsize::new(0);

        pool.run_per_worker(&|i| {
            assert_eq!(i, 0);
            touched.fetch_add(1, SeqCst);
        });

        assert_eq!(touched.load(SeqCst), 1);
    }

    #[test]
    #[should_panic(expected = "workerboom")]
    fn panic_in_worker_propagates() {
        let pool = ThreadPool::new(3);

        pool.run_per_worker(&|i| {
            if i == 1 {
                panic!("workerboom");
            }
        });
    }

    #[test]
    fn panic_in_one_worker_still_completes_others() {
        let pool = ThreadPool::new(3);
        let completions: Vec<AtomicUsize> = (0..3).map(|_| AtomicUsize::new(0)).collect();

        let caught = catch_unwind(AssertUnwindSafe(|| {
            pool.run_per_worker(&|i| {
                completions[i].fetch_add(1, SeqCst);
                if i == 0 {
                    panic!("workerboom");
                }
            });
        }));

        assert!(caught.is_err());
        // All workers must have started and recorded their completion before
        // the panic was propagated — otherwise the pool would hang.
        for c in &completions {
            assert_eq!(c.load(SeqCst), 1);
        }

        // Pool must still be usable after a panic.
        let seen = AtomicUsize::new(0);
        pool.run_per_worker(&|_i| {
            seen.fetch_add(1, SeqCst);
        });
        assert_eq!(seen.load(SeqCst), 3);
    }

    #[test]
    fn pool_shutdown_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));

        {
            let pool = ThreadPool::new(4);
            let c = Arc::clone(&counter);
            pool.run_per_worker(&|_i| {
                c.fetch_add(1, SeqCst);
            });
        }
        // Pool is dropped here, workers should exit cleanly.

        assert_eq!(counter.load(SeqCst), 4);
    }
}
