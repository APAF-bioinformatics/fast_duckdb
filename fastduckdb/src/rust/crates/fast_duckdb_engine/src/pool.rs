//! Process-wide worker thread pool and a fork-safe hand-off queue.
//!
//! On macOS, `std::thread::park` (used by `std::sync::mpsc` and `std::thread::scope`) is
//! backed by a libdispatch semaphore that is created the first time a thread parks.
//! libdispatch aborts a forked child that reuses such a semaphore, so code running on the
//! R main thread must never park that way: it waits on pthread mutexes/condvars instead
//! (rayon's `in_place_scope` and [`Handoff`]).

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use rayon::{ThreadPool, ThreadPoolBuilder};

/// The pool and the process that created it. A forked child inherits the handle but not
/// the threads, so a new pool is built whenever the process id changes.
static POOL: Mutex<Option<(u32, Arc<ThreadPool>)>> = Mutex::new(None);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Returns the shared pool for this process, sized to the number of available cores.
pub fn thread_pool() -> Arc<ThreadPool> {
    let pid = std::process::id();
    let mut guard = lock(&POOL);
    if let Some((owner, pool)) = guard.as_ref() {
        if *owner == pid {
            return pool.clone();
        }
    }
    if let Some((_, stale)) = guard.take() {
        // The threads behind a pool inherited across fork() do not exist; never drop it.
        std::mem::forget(stale);
    }
    let threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let pool = Arc::new(
        ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("fastduckdb-{}", i))
            .build()
            .expect("failed to start worker threads"),
    );
    *guard = Some((pid, pool.clone()));
    pool
}

/// Runs `body` on the calling thread while `tasks` copies of `task` run on the pool,
/// then waits (on a condvar) for all of them.
pub fn run_parallel<T, B, R>(tasks: usize, task: &T, body: B) -> R
where
    T: Fn() + Sync,
    B: FnOnce() -> R,
{
    thread_pool().in_place_scope(|scope| {
        (0..tasks).for_each(|_| scope.spawn(|_| task()));
        body()
    })
}

struct HandoffState<T> {
    items: VecDeque<T>,
    producers: usize,
    closed: bool,
}

/// A bounded multi-producer, single-consumer queue built on a mutex and condvars.
pub struct Handoff<T> {
    state: Mutex<HandoffState<T>>,
    not_empty: Condvar,
    not_full: Condvar,
    capacity: usize,
}

impl<T> Handoff<T> {
    pub fn new(capacity: usize, producers: usize) -> Self {
        Handoff {
            state: Mutex::new(HandoffState { items: VecDeque::new(), producers, closed: false }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            capacity: capacity.max(1),
        }
    }

    /// Blocks while the queue is full; returns the item back if the consumer has closed it.
    pub fn send(&self, item: T) -> Result<(), T> {
        let mut s = lock(&self.state);
        while s.items.len() >= self.capacity && !s.closed {
            s = self.not_full.wait(s).unwrap_or_else(|e| e.into_inner());
        }
        if s.closed {
            return Err(item);
        }
        s.items.push_back(item);
        self.not_empty.notify_one();
        Ok(())
    }

    /// Marks one producer as finished (call exactly once per producer, see [`ProducerGuard`]).
    pub fn producer_done(&self) {
        let mut s = lock(&self.state);
        s.producers = s.producers.saturating_sub(1);
        self.not_empty.notify_all();
    }

    /// Next item, or `None` once the queue is empty and every producer has finished.
    pub fn recv(&self) -> Option<T> {
        let mut s = lock(&self.state);
        loop {
            if let Some(item) = s.items.pop_front() {
                self.not_full.notify_one();
                return Some(item);
            }
            if s.producers == 0 {
                return None;
            }
            s = self.not_empty.wait(s).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Stops accepting items and wakes blocked producers.
    pub fn close(&self) {
        let mut s = lock(&self.state);
        s.closed = true;
        s.items.clear();
        self.not_full.notify_all();
    }
}

/// Calls [`Handoff::close`] when dropped, so producers are released even if the consumer
/// unwinds (otherwise a producer blocked on a full queue would never finish).
pub struct CloseGuard<'a, T>(pub &'a Handoff<T>);

impl<T> Drop for CloseGuard<'_, T> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Calls [`Handoff::producer_done`] when dropped, including during unwinding.
pub struct ProducerGuard<'a, T>(pub &'a Handoff<T>);

impl<T> Drop for ProducerGuard<'_, T> {
    fn drop(&mut self) {
        self.0.producer_done();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn handoff_delivers_everything_from_many_producers() {
        let queue = Handoff::new(2, 4);
        let next = AtomicUsize::new(0);
        let task = || {
            let _done = ProducerGuard(&queue);
            let id = next.fetch_add(1, Ordering::Relaxed);
            (0..100).for_each(|i| queue.send(id * 1000 + i).unwrap());
        };
        let mut got = run_parallel(4, &task, || {
            let mut v = Vec::new();
            while let Some(x) = queue.recv() {
                v.push(x);
            }
            v
        });
        got.sort_unstable();
        let mut want: Vec<usize> = (0..4).flat_map(|id| (0..100).map(move |i| id * 1000 + i)).collect();
        want.sort_unstable();
        assert_eq!(got, want);
    }

    #[test]
    fn consumer_panic_does_not_deadlock() {
        let queue = Handoff::new(1, 2);
        let task = || {
            let _done = ProducerGuard(&queue);
            let _ = (0..1000).try_for_each(|i| queue.send(i));
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_parallel(2, &task, || {
                let _close = CloseGuard(&queue);
                let _ = queue.recv();
                panic!("consumer failed");
            })
        }));
        assert!(result.is_err());
    }

    #[test]
    fn handoff_close_unblocks_producers() {
        let queue = Handoff::new(1, 2);
        let task = || {
            let _done = ProducerGuard(&queue);
            let _ = (0..50).try_for_each(|i| queue.send(i));
        };
        run_parallel(2, &task, || {
            let _ = queue.recv();
            queue.close();
        });
    }
}
