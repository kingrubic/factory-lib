//! Thread pool for parallel simulation execution.
//!
//! Provides a persistent thread pool that avoids thread creation/deletion
//! overhead on every tick. Workers stay alive between batches of work.

use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

/// A job is a boxed closure that can be sent across threads.
type Job = Box<dyn FnOnce() + Send + 'static>;

/// Barrier for waiting on batch completion.
///
/// Tracks how many jobs remain in the current batch and allows
/// the main thread to block until all jobs complete.
struct CompletionBarrier {
    state: Mutex<BarrierState>,
    condvar: Condvar,
}

struct BarrierState {
    /// Number of jobs remaining in current batch.
    remaining: usize,
    /// Generation counter to distinguish between batches.
    generation: u64,
}

impl CompletionBarrier {
    fn new() -> Self {
        Self {
            state: Mutex::new(BarrierState {
                remaining: 0,
                generation: 0,
            }),
            condvar: Condvar::new(),
        }
    }

    /// Set the number of jobs to wait for in a new batch.
    fn set_count(&self, count: usize) {
        let mut state = self.state.lock().unwrap();
        state.remaining = count;
        state.generation = state.generation.wrapping_add(1);
    }

    /// Signal that one job has completed.
    fn signal_one(&self) {
        let mut state = self.state.lock().unwrap();
        if state.remaining > 0 {
            state.remaining -= 1;
            if state.remaining == 0 {
                self.condvar.notify_all();
            }
        }
    }

    /// Block until all jobs in the current batch complete.
    fn wait_all(&self) {
        let mut state = self.state.lock().unwrap();
        let target_gen = state.generation;
        while state.remaining > 0 && state.generation == target_gen {
            state = self.condvar.wait(state).unwrap();
        }
    }
}

/// A worker thread in the pool.
struct Worker {
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    /// Spawn a new worker that pulls jobs from the shared receiver.
    fn new(
        id: usize,
        receiver: Arc<Mutex<Receiver<Job>>>,
        completion: Arc<CompletionBarrier>,
    ) -> Self {
        let thread = thread::Builder::new()
            .name(format!("pool-worker-{}", id))
            .spawn(move || {
                loop {
                    // Lock the receiver only long enough to get a job
                    let job = {
                        let lock = receiver.lock().unwrap();
                        lock.recv()
                    };

                    match job {
                        Ok(job) => {
                            job();
                            completion.signal_one();
                        }
                        Err(_) => {
                            // Channel closed, exit worker
                            break;
                        }
                    }
                }
            })
            .expect("failed to spawn pool worker thread");

        Self {
            thread: Some(thread),
        }
    }
}

/// Thread pool for parallel task execution.
///
/// Maintains a fixed set of worker threads that persist between batches.
/// Jobs are distributed via a channel and completion is tracked via a barrier.
pub struct ThreadPool {
    workers: Vec<Worker>,
    sender: Option<Sender<Job>>,
    completion: Arc<CompletionBarrier>,
    thread_count: usize,
}

impl ThreadPool {
    /// Creates a new thread pool with the specified number of workers.
    ///
    /// # Panics
    /// Panics if `thread_count` is 0.
    pub fn new(thread_count: usize) -> Self {
        assert!(thread_count > 0, "thread_count must be at least 1");

        let (sender, receiver) = mpsc::channel();
        let receiver = Arc::new(Mutex::new(receiver));
        let completion = Arc::new(CompletionBarrier::new());

        let mut workers = Vec::with_capacity(thread_count);
        for id in 0..thread_count {
            workers.push(Worker::new(
                id,
                Arc::clone(&receiver),
                Arc::clone(&completion),
            ));
        }

        Self {
            workers,
            sender: Some(sender),
            completion,
            thread_count,
        }
    }

    /// Returns the number of worker threads.
    pub fn thread_count(&self) -> usize {
        self.thread_count
    }

    /// Execute a batch of jobs and wait for all to complete.
    ///
    /// Jobs are distributed across workers and this method blocks
    /// until all jobs have finished executing.
    ///
    /// # Panics
    /// Panics if any job panics (the panic will propagate).
    pub fn execute_batch<I, F>(&self, jobs: I)
    where
        I: IntoIterator<Item = F>,
        F: FnOnce() + Send + 'static,
    {
        let jobs: Vec<F> = jobs.into_iter().collect();
        let count = jobs.len();

        if count == 0 {
            return;
        }

        // Set up the barrier for this batch
        self.completion.set_count(count);

        // Send all jobs to workers
        let sender = self.sender.as_ref().expect("pool is shut down");
        for job in jobs {
            sender.send(Box::new(job)).expect("failed to send job");
        }

        // Wait for all jobs to complete
        self.completion.wait_all();
    }

    /// Execute a batch of jobs and collect their results.
    ///
    /// Results are returned in the same order as the input jobs.
    /// This method blocks until all jobs have finished executing.
    pub fn execute_batch_with_results<I, F, T>(&self, jobs: I) -> Vec<T>
    where
        I: IntoIterator<Item = F>,
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let jobs: Vec<F> = jobs.into_iter().collect();
        let count = jobs.len();

        if count == 0 {
            return Vec::new();
        }

        // Create result slots
        let results: Arc<Mutex<Vec<Option<T>>>> =
            Arc::new(Mutex::new((0..count).map(|_| None).collect()));

        // Set up the barrier for this batch
        self.completion.set_count(count);

        // Send all jobs to workers
        let sender = self.sender.as_ref().expect("pool is shut down");
        for (idx, job) in jobs.into_iter().enumerate() {
            let results = Arc::clone(&results);
            let wrapped: Job = Box::new(move || {
                let result = job();
                results.lock().unwrap()[idx] = Some(result);
            });
            sender.send(wrapped).expect("failed to send job");
        }

        // Wait for all jobs to complete
        self.completion.wait_all();

        // Extract results - unwrap is safe because we waited for all workers
        let results = Arc::try_unwrap(results)
            .ok()
            .expect("all workers should have finished");
        results
            .into_inner()
            .unwrap()
            .into_iter()
            .map(|opt| opt.expect("all results should be set"))
            .collect()
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        // Drop the sender to close the channel, signaling workers to exit
        drop(self.sender.take());

        // Wait for all workers to finish
        for worker in &mut self.workers {
            if let Some(thread) = worker.thread.take() {
                thread.join().expect("worker thread panicked");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn pool_creation() {
        let pool = ThreadPool::new(4);
        assert_eq!(pool.thread_count(), 4);
    }

    #[test]
    fn pool_with_one_thread() {
        let pool = ThreadPool::new(1);
        assert_eq!(pool.thread_count(), 1);
    }

    #[test]
    #[should_panic(expected = "thread_count must be at least 1")]
    fn pool_with_zero_threads_panics() {
        let _ = ThreadPool::new(0);
    }

    #[test]
    fn execute_batch_runs_all_jobs() {
        let pool = ThreadPool::new(4);
        let counter = Arc::new(AtomicUsize::new(0));

        let jobs: Vec<_> = (0..100)
            .map(|_| {
                let counter = Arc::clone(&counter);
                move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            })
            .collect();

        pool.execute_batch(jobs);

        assert_eq!(counter.load(Ordering::SeqCst), 100);
    }

    #[test]
    fn execute_batch_with_empty_jobs() {
        let pool = ThreadPool::new(4);
        pool.execute_batch(Vec::<fn()>::new());
        // Should not hang or panic
    }

    #[test]
    fn execute_batch_with_results() {
        let pool = ThreadPool::new(4);

        let jobs: Vec<_> = (0..10).map(|i| move || i * 2).collect();

        let results = pool.execute_batch_with_results(jobs);

        assert_eq!(results.len(), 10);
        for (i, &result) in results.iter().enumerate() {
            assert_eq!(result, i * 2);
        }
    }

    #[test]
    fn execute_multiple_batches() {
        let pool = ThreadPool::new(4);
        let counter = Arc::new(AtomicUsize::new(0));

        for _ in 0..5 {
            let jobs: Vec<_> = (0..20)
                .map(|_| {
                    let counter = Arc::clone(&counter);
                    move || {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .collect();

            pool.execute_batch(jobs);
        }

        assert_eq!(counter.load(Ordering::SeqCst), 100);
    }

    #[test]
    fn pool_shutdown_on_drop() {
        let counter = Arc::new(AtomicUsize::new(0));

        {
            let pool = ThreadPool::new(4);
            let jobs: Vec<_> = (0..10)
                .map(|_| {
                    let counter = Arc::clone(&counter);
                    move || {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                })
                .collect();

            pool.execute_batch(jobs);
        }
        // Pool is dropped here, workers should exit cleanly

        assert_eq!(counter.load(Ordering::SeqCst), 10);
    }

    #[test]
    fn single_thread_pool_works() {
        let pool = ThreadPool::new(1);
        let counter = Arc::new(AtomicUsize::new(0));

        let jobs: Vec<_> = (0..50)
            .map(|_| {
                let counter = Arc::clone(&counter);
                move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            })
            .collect();

        pool.execute_batch(jobs);

        assert_eq!(counter.load(Ordering::SeqCst), 50);
    }
}
