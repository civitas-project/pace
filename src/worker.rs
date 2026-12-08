//! Bounded cooperative worker pool.
//!
//! Uses `PageRoot`-charged `SlotTable<RawOwned<JobEntry>>` storage for all queued
//! jobs and closures. Idle workers park with only `Weak<SharedPace>`;
//! the inline registry holds the standard thread handles used to wake them.

use crate::sync_adapter::atomic::{AtomicUsize, Ordering};
use crate::sync_adapter::thread::{self, JoinHandle, ThreadId};
use crate::sync_adapter::{Arc, Condvar, Mutex, Weak};

use crate::Error;
use crate::backend::{RawJob, RawOwned, StagedRawOwned};
use crate::resource::PageRoot;
use crate::shared::SharedPace;
use crate::slab::{SlotKey, SlotTable};

pub(crate) type JobFn = RawJob<SharedPace>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerRole {
    Executor,
    Scanner,
}

struct JobEntry {
    next: Option<SlotKey>,
    job: Option<JobFn>,
}

struct JobQueueState {
    jobs: SlotTable<RawOwned<JobEntry>>,
    ready: [(Option<SlotKey>, Option<SlotKey>); MAX_WORKERS],
    pending_count: usize,
    active_jobs: usize,
    batch_reserved: bool,
    scan_requested: bool,
    phase: Phase,
    handles: [Option<JoinHandle<()>>; MAX_WORKERS],
    poll_joiner: Option<JoinHandle<()>>,
}

const MAX_WORKERS: usize = 16;

crate::sync_adapter::thread_local! {
    static ON_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
type StartupGate = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

// Shuttle's ThreadId is larger than std's, which trips
// large_enum_variant in shuttle-mode clippy only.
#[allow(clippy::large_enum_variant)]
enum Phase {
    Dormant,
    Starting,
    RollingBack,
    Running(Weak<SharedPace>),
    Stopping {
        owner: ThreadId,
        workers: [Option<ThreadId>; MAX_WORKERS],
    },
    Stopped,
}

impl JobQueueState {
    fn push_ready(&mut self, shard: usize, key: SlotKey) {
        let (head, tail) = &mut self.ready[shard];
        if let Some(previous) = tail.replace(key) {
            self.jobs.get_mut(previous).unwrap().get_mut().next = Some(key);
        } else {
            *head = Some(key);
        }
        self.pending_count += 1;
    }

    fn take_ready(&mut self, root: &PageRoot, shard: usize) -> Option<JobFn> {
        let (head, tail) = &mut self.ready[shard];
        let mut entry = self.jobs.remove((*head)?).expect("linked job exists");
        *head = entry.get().next;
        if head.is_none() {
            *tail = None;
        }
        let job = entry.get_mut().job.take();
        entry.drop_and_free(root.backend(), root.ledger());
        self.pending_count -= 1;
        job
    }

    fn wake_workers(&self) {
        for handle in self.handles.iter().flatten() {
            handle.thread().unpark();
        }
    }
}

pub(crate) struct WorkerPool {
    queue: Mutex<JobQueueState>,
    phase_changed: Condvar,
    configured_workers: usize,
    panicked_jobs: AtomicUsize,
    #[cfg(test)]
    fail_spawn_at: AtomicUsize,
    #[cfg(test)]
    startup_gate: Mutex<Option<StartupGate>>,
    #[cfg(test)]
    rollback_gate: Mutex<Option<StartupGate>>,
    #[cfg(test)]
    scan_handover_gate: Mutex<Option<StartupGate>>,
    #[cfg(test)]
    idle_observer: Mutex<Option<crate::sync_adapter::mpsc::Sender<()>>>,
    #[cfg(test)]
    shutdown_wait_observer: Mutex<Option<crate::sync_adapter::mpsc::Sender<()>>>,
    #[cfg(test)]
    joiner_exit_gate: Mutex<Option<StartupGate>>,
}

pub(crate) struct BatchReservation<'a>(&'a WorkerPool);

impl Drop for BatchReservation<'_> {
    fn drop(&mut self) {
        let mut queue = self.0.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue.batch_reserved = false;
        queue.wake_workers();
    }
}

impl WorkerPool {
    pub(crate) fn start_batch(
        &self,
        pace: &Arc<SharedPace>,
        max_threads: usize,
    ) -> Result<(BatchReservation<'_>, usize), Error> {
        if ON_WORKER.with(std::cell::Cell::get) {
            return Err(Error::Conflict);
        }
        self.ensure_started(pace)?;
        let mut queue = self.queue.lock().map_err(|_| Error::Closed)?;
        if !matches!(queue.phase, Phase::Running(_)) {
            return Err(Error::Closed);
        }
        if queue.batch_reserved || queue.active_jobs != 0 {
            return Err(Error::Conflict);
        }
        queue.batch_reserved = true;
        Ok((
            BatchReservation(self),
            max_threads.clamp(1, self.effective_worker_count()),
        ))
    }

    pub(crate) fn wake_batch_workers(&self) {
        self.queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .wake_workers();
    }

    pub(crate) fn new(configured_workers: usize) -> Self {
        Self {
            queue: Mutex::new(JobQueueState {
                jobs: SlotTable::new(),
                ready: [(None, None); MAX_WORKERS],
                pending_count: 0,
                active_jobs: 0,
                batch_reserved: false,
                scan_requested: false,
                phase: Phase::Dormant,
                handles: Default::default(),
                poll_joiner: None,
            }),
            phase_changed: Condvar::new(),
            configured_workers,
            panicked_jobs: AtomicUsize::new(0),
            #[cfg(test)]
            fail_spawn_at: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            startup_gate: Mutex::new(None),
            #[cfg(test)]
            rollback_gate: Mutex::new(None),
            #[cfg(test)]
            scan_handover_gate: Mutex::new(None),
            #[cfg(test)]
            idle_observer: Mutex::new(None),
            #[cfg(test)]
            shutdown_wait_observer: Mutex::new(None),
            #[cfg(test)]
            joiner_exit_gate: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn panicked_job_count(&self) -> usize {
        self.panicked_jobs.load(Ordering::SeqCst)
    }

    fn isolate_job_panic(&self, run: impl FnOnce()) {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        if let Err(payload) = catch_unwind(AssertUnwindSafe(run)) {
            self.panicked_jobs.fetch_add(1, Ordering::SeqCst);
            crate::object::dispose_panic_payload(payload);
        }
    }

    pub(crate) fn effective_worker_count(&self) -> usize {
        if self.configured_workers == 0 {
            let fallback = if cfg!(miri) { 2 } else { 4 };
            thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(2)
                .clamp(1, fallback)
        } else {
            self.configured_workers.clamp(1, MAX_WORKERS)
        }
    }

    pub(crate) fn ensure_started(&self, root_arc: &Arc<SharedPace>) -> Result<(), Error> {
        let mut q = self.queue.lock().map_err(|_| Error::Closed)?;
        loop {
            match q.phase {
                Phase::Running(_) => return Ok(()),
                Phase::Dormant => break,
                Phase::RollingBack => q = self.phase_changed.wait(q).map_err(|_| Error::Closed)?,
                _ => return Err(Error::Closed),
            }
        }

        let count = self.effective_worker_count();
        q.phase = Phase::Starting;
        #[cfg(test)]
        if let Some((entered, resume)) = self.startup_gate.lock().unwrap().take() {
            entered.send(()).unwrap();
            resume
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        }
        for id in 0..count {
            let role = if count == 1 || id % 2 == 0 {
                WorkerRole::Executor
            } else {
                WorkerRole::Scanner
            };
            let weak = Arc::downgrade(root_arc);
            #[cfg(test)]
            let inject_failure = self.fail_spawn_at.load(Ordering::SeqCst) == id;
            #[cfg(not(test))]
            let inject_failure = false;
            let spawn_result = if inject_failure {
                Err(std::io::Error::other("injected spawn failure"))
            } else {
                thread::Builder::new().spawn(move || worker_loop(id, count, role, weak))
            };
            match spawn_result {
                Ok(h) => q.handles[id] = Some(h),
                Err(_) => {
                    // Starting holds the queue lock, so none of the partial
                    // workers can observe Running or park before rollback.
                    q.phase = Phase::RollingBack;
                    let handles = std::mem::take(&mut q.handles);
                    drop(q);
                    #[cfg(test)]
                    if let Some((entered, resume)) = self.rollback_gate.lock().unwrap().take() {
                        entered.send(()).unwrap();
                        resume
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .unwrap();
                    }
                    for h in handles.into_iter().flatten() {
                        let _ = h.join();
                    }
                    self.queue.lock().unwrap().phase = Phase::Dormant;
                    self.phase_changed.notify_all();
                    return Err(Error::BackendFailure);
                }
            }
        }
        q.phase = Phase::Running(Arc::downgrade(root_arc));
        Ok(())
    }

    pub(crate) fn enqueue<F: FnOnce(&SharedPace) + Send + 'static>(
        &self,
        root_arc: &Arc<SharedPace>,
        root: &PageRoot,
        affinity_hint: usize,
        func: F,
    ) -> Result<(), Error> {
        self.ensure_started(root_arc)?;

        let raw_job = RawJob::allocate(root, affinity_hint, func).map_err(|(e, _)| e)?;

        let mut q = match self.queue.lock() {
            Ok(g) => g,
            Err(_) => {
                raw_job.drop_and_free(root.backend(), root.ledger());
                return Err(Error::Closed);
            }
        };
        if !matches!(q.phase, Phase::Running(_)) {
            drop(q);
            raw_job.drop_and_free(root.backend(), root.ledger());
            return Err(Error::Closed);
        }

        let mut staged_slot = match q.jobs.prepare(root, 1) {
            Ok(s) => s,
            Err(e) => {
                drop(q);
                raw_job.drop_and_free(root.backend(), root.ledger());
                return Err(e);
            }
        };

        let staged_entry = match StagedRawOwned::allocate_on(
            root,
            affinity_hint,
            JobEntry {
                next: None,
                job: Some(raw_job),
            },
        ) {
            Ok(s) => s,
            Err((e, mut entry)) => {
                drop(staged_slot);
                drop(q);
                if let Some(j) = entry.job.take() {
                    j.drop_and_free(root.backend(), root.ledger());
                }
                return Err(e);
            }
        };

        let key = q.jobs.commit_one(&mut staged_slot, staged_entry.commit());
        let count = q.handles.iter().flatten().count();
        q.push_ready(affinity_hint % count, key);
        q.wake_workers();
        Ok(())
    }

    pub(crate) fn request_scan(&self) {
        self.request_scan_with_consumer();
    }

    pub(crate) fn request_scan_with_consumer(&self) -> bool {
        if let Ok(mut q) = self.queue.lock()
            && matches!(
                q.phase,
                Phase::Dormant | Phase::RollingBack | Phase::Running(_)
            )
        {
            q.scan_requested = true;
            q.wake_workers();
            matches!(q.phase, Phase::Running(_))
        } else {
            false
        }
    }

    /// Pops one pending job prioritizing locality (`affinity_hint % n == id`)
    /// before stealing from any peer shard.
    fn pop_job_for(
        q: &mut JobQueueState,
        worker_id: usize,
        num_workers: usize,
        root: &PageRoot,
    ) -> Option<JobFn> {
        let shard = if q.ready[worker_id].0.is_some() {
            worker_id
        } else {
            (0..num_workers).find(|&peer| q.ready[peer].0.is_some())?
        };
        let job = q.take_ready(root, shard)?;
        q.active_jobs += 1;
        if q.jobs.len() == 0 {
            q.jobs.teardown(root);
        }
        Some(job)
    }

    fn finish_active_job(&self) {
        if let Ok(mut q) = self.queue.lock() {
            q.active_jobs -= 1;
        }
    }

    pub(crate) fn has_live_jobs(&self) -> bool {
        if let Ok(q) = self.queue.lock() {
            q.pending_count > 0 || q.active_jobs > 0 || q.batch_reserved
        } else {
            false
        }
    }

    pub(crate) fn poll_shutdown(&self) -> Result<bool, Error> {
        let mut q = self.queue.lock().map_err(|_| Error::IncompleteClose)?;
        match &q.phase {
            Phase::Stopped => {
                if q.poll_joiner
                    .as_ref()
                    .is_some_and(|joiner| !thread::join_handle_is_finished(joiner))
                {
                    return Ok(false);
                }
                let joiner = q.poll_joiner.take();
                drop(q);
                if let Some(joiner) = joiner
                    && let Err(payload) = joiner.join()
                {
                    crate::object::dispose_panic_payload(payload);
                }
                Ok(true)
            }
            Phase::Dormant => {
                q.phase = Phase::Stopped;
                Ok(true)
            }
            Phase::Running(weak)
                if q.pending_count == 0 && q.active_jobs == 0 && !q.batch_reserved =>
            {
                let pace = weak.upgrade().ok_or(Error::IncompleteClose)?;
                let joiner = thread::Builder::new()
                    .spawn(move || {
                        let pool = pace.workers();
                        let handles = std::mem::take(&mut pool.queue.lock().unwrap().handles);
                        pool.finish_shutdown(handles, thread::current().id());
                        #[cfg(test)]
                        if let Some((entered, resume)) =
                            pool.joiner_exit_gate.lock().unwrap().take()
                        {
                            entered.send(()).unwrap();
                            resume
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap();
                        }
                    })
                    .map_err(|_| Error::BackendFailure)?;
                let workers = std::array::from_fn(|i| {
                    q.handles[i].as_ref().map(|handle| handle.thread().id())
                });
                q.phase = Phase::Stopping {
                    owner: joiner.thread().id(),
                    workers,
                };
                q.poll_joiner = Some(joiner);
                q.wake_workers();
                Ok(false)
            }
            _ => Ok(false),
        }
    }

    /// Cancels unclaimed jobs and joins workers. Returns false if waiting would
    /// deadlock on a worker callback or a reentrant cancellation destructor.
    pub(crate) fn shutdown(&self, root: &PageRoot) -> bool {
        let current = thread::current().id();
        let mut q = self.queue.lock().unwrap();
        loop {
            match &q.phase {
                Phase::Stopped => return true,
                Phase::Stopping { owner, workers } => {
                    if *owner == current || workers.contains(&Some(current)) {
                        return false;
                    }
                    #[cfg(test)]
                    if let Some(observer) = self.shutdown_wait_observer.lock().unwrap().take() {
                        let _ = observer.send(());
                    }
                }
                Phase::RollingBack => {}
                Phase::Dormant | Phase::Running(_) => break,
                Phase::Starting => unreachable!("startup owns the queue lock"),
            }
            q = self.phase_changed.wait(q).unwrap();
        }
        let workers = std::array::from_fn(|i| q.handles[i].as_ref().map(|h| h.thread().id()));
        if q.batch_reserved {
            return false;
        }
        if workers.contains(&Some(current)) && q.active_jobs != 0 {
            return false;
        }
        q.phase = Phase::Stopping {
            owner: current,
            workers,
        };
        q.wake_workers();
        let handles = std::mem::take(&mut q.handles);
        drop(q);

        loop {
            let job = {
                let mut q = self.queue.lock().unwrap();
                let Some(shard) = q.ready.iter().position(|(head, _)| head.is_some()) else {
                    q.jobs.teardown(root);
                    break;
                };
                q.take_ready(root, shard)
            };
            if let Some(job) = job {
                self.isolate_job_panic(|| job.drop_and_free(root.backend(), root.ledger()));
            }
        }
        self.finish_shutdown(handles, current);
        true
    }

    fn finish_shutdown(&self, handles: [Option<JoinHandle<()>>; MAX_WORKERS], current: ThreadId) {
        for h in handles.into_iter().flatten() {
            // In final Arc destruction, this worker is past its last root
            // access after Drop returns. Weak upgrades already fail.
            if h.thread().id() != current
                && let Err(payload) = h.join()
            {
                crate::object::dispose_panic_payload(payload);
            }
        }
        self.queue.lock().unwrap().phase = Phase::Stopped;
        self.phase_changed.notify_all();
    }
}

fn worker_loop(worker_id: usize, num_workers: usize, role: WorkerRole, weak: Weak<SharedPace>) {
    ON_WORKER.with(|c| c.set(true));
    loop {
        let Some(pace) = weak.upgrade() else {
            return;
        };
        let pool = pace.workers();
        let root = pace.root();
        if pace.run_batch_step() {
            continue;
        }
        let (job, scan) = {
            let Ok(mut q) = pool.queue.lock() else {
                return;
            };
            if !matches!(q.phase, Phase::Running(_)) {
                return;
            }
            let job = if q.batch_reserved {
                None
            } else {
                WorkerPool::pop_job_for(&mut q, worker_id, num_workers, root)
            };
            let scan = (role == WorkerRole::Scanner || job.is_none())
                && std::mem::take(&mut q.scan_requested);
            (job, scan)
        };
        let mut scanned = scan;
        if scan || job.is_none() || role == WorkerRole::Scanner {
            let budget = if role == WorkerRole::Scanner { 16 } else { 8 };
            let remaining = pace.cooperative_scan_step(budget);
            #[cfg(test)]
            if scan && let Some((entered, resume)) = pool.scan_handover_gate.lock().unwrap().take()
            {
                entered.send(()).unwrap();
                resume
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            }
            if remaining {
                pool.request_scan();
                scanned = true;
            }
        }
        if let Some(job) = job {
            pool.isolate_job_panic(|| job.run_and_free(root.backend(), root.ledger(), &pace));
            pool.finish_active_job();
        } else if !scanned {
            #[cfg(test)]
            let idle = pool.idle_observer.lock().unwrap().take();
            // Queue publishers unpark under the same lock as the idle check.
            // Drop may run finalizers and consume the park token, but only if
            // this was the final strong reference, in which case we exit.
            drop(pace);
            #[cfg(test)]
            if let Some(observer) = idle {
                let _ = observer.send(());
            }
            if weak.strong_count() == 0 {
                return;
            }
            thread::park();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn unrelated_job_does_not_restart_a_completed_scan() {
        use std::{sync::mpsc, time::Duration};

        let pace =
            Arc::new(SharedPace::new(crate::Config::new(256 * 1024).with_workers(1)).unwrap());
        let object = pace.insert(7u64).unwrap();
        let _lease = pace.write(object).unwrap();
        pace.submit_read(object).unwrap();
        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.workers().ensure_started(&pace).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();

        let (scanned, observed_scan) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        resume.send(()).unwrap();
        *pace.workers().scan_handover_gate.lock().unwrap() = Some((scanned, gate));
        let (ran, observed_job) = mpsc::channel();
        let (idle, observed_idle) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.submit_job(0, move |_| ran.send(()).unwrap()).unwrap();
        observed_job.recv_timeout(Duration::from_secs(5)).unwrap();
        observed_idle.recv_timeout(Duration::from_secs(5)).unwrap();
        let armed = pace.workers().scan_handover_gate.lock().unwrap().take();
        assert!(armed.is_some());
        assert!(observed_scan.try_recv().is_err());
    }

    #[test]
    #[ignore = "run in release with --ignored --nocapture for comparative timings"]
    fn compare_intrusive_ready_queue_and_reference_traversal() {
        // Single-shard FIFO semantics are identical on both sides: the
        // production intrusive linked queue (`push_ready`/`pop_job_for`)
        // versus a test-only slot vector scanned from the front for every
        // claim. Allocation/setup is outside the timed drain.
        const N: usize = 512;
        const SAMPLES: usize = 5;
        let mut timings = [[0u128; 2]; SAMPLES];
        for (sample, times) in timings.iter_mut().enumerate() {
            for mode in [sample % 2, 1 - sample % 2] {
                let root = PageRoot::new(1024 * 1024);
                let mut count = 0usize;
                if mode == 0 {
                    let pool = WorkerPool::new(1);
                    {
                        let mut q = pool.queue.lock().unwrap();
                        for _ in 0..N {
                            let job = RawJob::allocate(&root, 0, |_| {})
                                .unwrap_or_else(|_| panic!("job allocation failed"));
                            let entry = StagedRawOwned::allocate(
                                &root,
                                JobEntry {
                                    next: None,
                                    job: Some(job),
                                },
                            )
                            .unwrap_or_else(|_| panic!("entry allocation failed"));
                            let mut staged = q.jobs.prepare(&root, 1).unwrap();
                            let key = q.jobs.commit_one(&mut staged, entry.commit());
                            q.push_ready(0, key);
                        }
                    }
                    let now = std::time::Instant::now();
                    loop {
                        let job = {
                            let mut q = pool.queue.lock().unwrap();
                            WorkerPool::pop_job_for(&mut q, 0, 1, &root)
                        };
                        match job {
                            Some(job) => {
                                job.drop_and_free(root.backend(), root.ledger());
                                count += 1;
                            }
                            None => break,
                        }
                    }
                    times[mode] = now.elapsed().as_nanos();
                } else {
                    let mut slots: Vec<Option<JobFn>> = (0..N)
                        .map(|_| {
                            Some(
                                RawJob::allocate(&root, 0, |_| {})
                                    .unwrap_or_else(|_| panic!("job allocation failed")),
                            )
                        })
                        .collect();
                    let now = std::time::Instant::now();
                    while let Some(pos) = slots.iter().position(|slot| slot.is_some()) {
                        let job = slots[pos].take().unwrap();
                        job.drop_and_free(root.backend(), root.ledger());
                        count += 1;
                    }
                    times[mode] = now.elapsed().as_nanos();
                }
                assert_eq!(count, N);
            }
        }
        for (mode, label) in [
            (0, "intrusive ready queue (production)"),
            (1, "reference slot traversal (test-only)"),
        ] {
            let mut times = timings.map(|sample| sample[mode]);
            times.sort_unstable();
            println!(
                "{label}: median {} ns/drain of {N} jobs",
                times[SAMPLES / 2]
            );
        }
    }

    #[test]
    fn ready_jobs_keep_fifo_when_a_claimed_slot_is_reused() {
        use crate::Config;
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
        let (ran, events) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let hold = pace.workers().start_batch(&pace, 1).unwrap().0;
        let first = ran.clone();
        pace.submit_job(0, move |_| {
            first.send(1).unwrap();
            gate.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
        let second = ran.clone();
        pace.submit_job(0, move |_| second.send(2).unwrap())
            .unwrap();
        drop(hold);
        assert_eq!(events.recv_timeout(Duration::from_secs(5)), Ok(1));
        pace.submit_job(0, move |_| ran.send(3).unwrap()).unwrap();
        release.send(()).unwrap();
        assert_eq!(events.recv_timeout(Duration::from_secs(5)), Ok(2));
        assert_eq!(events.recv_timeout(Duration::from_secs(5)), Ok(3));
    }

    #[test]
    fn single_scan_event_drains_backlog_then_parks_with_blocked_work() {
        use crate::{Config, RequestStatus};
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
        let value = pace.insert(7u64).unwrap();
        let blocker = pace.insert(0u64).unwrap();
        let lease = pace.write(blocker).unwrap();
        let blocked = pace.submit_write(blocker).unwrap();
        let requests: [_; 20] = std::array::from_fn(|_| pace.submit_read(value).unwrap());

        // Registration coalesced every wakeup while the worker was dormant.
        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.workers().ensure_started(&pace).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(
            pace.help_pending(usize::MAX),
            0,
            "worker left ready requests"
        );
        let granted = pace.try_accept_read(requests[19], value).unwrap();
        assert_eq!(*granted, 7);
        assert_eq!(pace.poll_request(blocked), Ok(RequestStatus::Pending));
        drop(granted);
        drop(lease);
    }

    #[test]
    #[cfg_attr(miri, ignore = "worker park lifecycle threads not emulated to exit")]
    fn release_wakes_scanner_for_ready_request_beyond_inline_budget() {
        use crate::Config;
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
        let prefix = pace.insert(0u64).unwrap();
        let tail = pace.insert(7u64).unwrap();
        let _prefix_lease = pace.write(prefix).unwrap();
        let tail_lease = pace.write(tail).unwrap();
        for _ in 0..20 {
            pace.submit_read(prefix).unwrap();
        }
        let ready = pace.submit_read(tail).unwrap();

        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.workers().ensure_started(&pace).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        drop(tail_lease);
        // The idle observer can fire on a park that precedes the release
        // scan; re-arm it after each park until the worker's grant lands.
        // Check status before waiting as well: the worker may grant and
        // park between iterations, in which case no new park event will
        // ever fire the re-armed observer.
        loop {
            if pace.peek_request_status(ready) == Ok(crate::RequestStatus::Granted) {
                break;
            }
            let (idle, observed) = mpsc::channel();
            *pace.workers().idle_observer.lock().unwrap() = Some(idle);
            if pace.peek_request_status(ready) == Ok(crate::RequestStatus::Granted) {
                break;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "worker did not grant ready request after release"
            );
            match observed.recv_timeout(remaining) {
                Ok(()) => {}
                Err(_) => {
                    if pace.peek_request_status(ready) == Ok(crate::RequestStatus::Granted) {
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "worker did not grant ready request after release"
                    );
                }
            }
        }
        assert_eq!(
            pace.help_pending(usize::MAX),
            0,
            "release stranded ready work"
        );
        assert_eq!(*pace.try_accept_read(ready, tail).unwrap(), 7);
    }

    #[test]
    fn scan_event_published_during_handover_survives() {
        use crate::Config;
        use std::{sync::mpsc, time::Duration};

        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
        let object = pace.insert(7u64).unwrap();
        let first = pace.submit_read(object).unwrap();
        let (entered, handover) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        *pace.workers().scan_handover_gate.lock().unwrap() = Some((entered, gate));
        pace.workers().ensure_started(&pace).unwrap();
        handover.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = pace.submit_read(object).unwrap();
        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        resume.send(()).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(pace.help_pending(usize::MAX), 0);
        for request in [first, second] {
            assert_eq!(*pace.try_accept_read(request, object).unwrap(), 7);
            pace.retire_request(request).unwrap();
        }
    }

    #[test]
    fn dependency_failure_wakes_scanner_for_completion_only_successor() {
        use crate::Config;
        use std::{sync::mpsc, time::Duration};

        let pace = Arc::new(SharedPace::new(Config::new(256 * 1024).with_workers(1)).unwrap());
        let object = pace.insert(7u64).unwrap();
        let held = pace.insert(0u64).unwrap();
        let _lease = pace.write(held).unwrap();
        let failed = pace.submit_read(object).unwrap();
        pace.cancel_request(failed).unwrap();
        let blocked = pace.submit_read(held).unwrap();
        let ready = pace.submit_read_after(object, blocked, false).unwrap();
        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.workers().ensure_started(&pace).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();

        let (idle, observed) = mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        assert_eq!(
            pace.add_request_dependency(failed, blocked, true),
            Err(Error::DependencyFailed)
        );
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(pace.help_pending(usize::MAX), 0);
        assert_eq!(*pace.try_accept_read(ready, object).unwrap(), 7);
    }

    #[test]
    fn batch_reservation_and_job_claim_are_mutually_exclusive() {
        for batch_first in [false, true] {
            let pace =
                Arc::new(SharedPace::new(crate::Config::new(65536).with_workers(1)).unwrap());
            let (entered, started) = std::sync::mpsc::channel();
            let (release, hold) = std::sync::mpsc::channel();
            let reserve = || pace.workers().start_batch(&pace, 1);
            let prior = batch_first.then(|| reserve().unwrap().0);
            pace.submit_job(0, move |_| {
                entered.send(()).unwrap();
                let _ = hold.recv_timeout(std::time::Duration::from_secs(5));
            })
            .unwrap();
            if batch_first {
                // A queued job exists but its claim cannot cross the reservation.
                let queue = pace.workers().queue.lock().unwrap();
                assert_eq!((queue.pending_count, queue.active_jobs), (1, 0));
                drop(queue);
                drop(prior);
            }
            started
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            let rejected = matches!(reserve(), Err(Error::Conflict));
            let _ = release.send(());
            assert!(rejected);
        }
    }

    #[test]
    fn bounded_batch_reservation_close_model() {
        // Extended Task A5 model: two competing batch submitters, one
        // ordinary job, two workers claiming ready batch nodes, one close
        // actor, and (in the failure run) an injected uncertain payload
        // movement for submitter B's node. Steps mirror admission,
        // `start_batch` reservation (owner-tagged, conflicting with ordinary
        // job claims in both directions), batch publication, worker
        // ready-node claim/finalize, reservation release only after the
        // submitter's pending/claimed nodes drain, and close's quiescence
        // decision. An uncertain node is retained outside the reservation:
        // it is neither transferred nor dropped, and close may not complete
        // while it (or any pending/claimed node) remains. Schedule counts
        // are computed over the acyclic program-counter DAG with
        // memoization; invariants still run at every distinct state.
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
        struct State {
            admission: bool,
            closing: bool,
            reserved: bool,
            owner: u8,
            running_job: bool,
            stopped: bool,
            pending: u8,
            claimed: u8,
            claimed_by: [i8; 2],
            finalized: u8,
            transferred: u8,
            uncertain: u8,
            published: u8,
        }

        fn invariants(s: &State) {
            assert_eq!(s.reserved, s.owner != 0);
            assert!(
                !s.reserved || !s.running_job,
                "ordinary job claimed during batch reservation"
            );
            assert_eq!(s.claimed & s.finalized, 0);
            assert_eq!(s.finalized, s.transferred);
            assert_eq!(
                s.transferred & s.uncertain,
                0,
                "payload both transferred and retained"
            );
            assert_eq!(s.claimed & s.pending, 0);
            assert_eq!(s.claimed & s.uncertain, 0);
            assert_eq!(s.pending & s.uncertain, 0);
            for bit in 0..2 {
                assert_eq!(s.claimed_by[bit] >= 0, s.claimed & (1 << bit) != 0);
            }
            if s.stopped {
                assert_eq!(s.owner, 0);
                assert_eq!(s.pending, 0);
                assert_eq!(s.claimed, 0);
                assert_eq!(
                    s.uncertain, 0,
                    "close discarded retained payload obligation"
                );
            }
        }

        fn explore(
            s: State,
            mut pc: [u8; 6],
            fail_injected: bool,
            memo: &mut std::collections::HashMap<(State, [u8; 6], bool), usize>,
        ) -> usize {
            if let Some(cached) = memo.get(&(s, pc, fail_injected)) {
                return *cached;
            }
            const END: [u8; 6] = [4, 4, 2, 2, 2, 2];
            invariants(&s);
            let mut leaves = 0;
            for actor in 0..END.len() {
                if pc[actor] == END[actor] {
                    continue;
                }
                let mut next = s;
                match actor {
                    // Batch submitters A (bit 0) and B (bit 1).
                    0 | 1 => {
                        let me = (actor + 1) as u8;
                        let bit = 1u8 << actor;
                        match pc[actor] {
                            0 => next.admission = !s.closing && !s.stopped,
                            1 => {
                                if s.admission && s.owner == 0 && !s.running_job && !s.stopped {
                                    next.owner = me;
                                    next.reserved = true;
                                }
                            }
                            2 => {
                                if s.owner == me && s.reserved && !s.closing {
                                    next.pending |= bit;
                                    next.published |= bit;
                                }
                            }
                            3 => {
                                if s.owner == me {
                                    if s.pending & bit != 0 || s.claimed & bit != 0 {
                                        continue;
                                    }
                                    next.owner = 0;
                                    next.reserved = false;
                                    next.admission = false;
                                }
                            }
                            _ => unreachable!(),
                        }
                    }
                    // Ordinary job: claim conflicts with a batch reservation.
                    2 => match pc[2] {
                        0 => next.running_job = !s.reserved && !s.stopped,
                        _ => next.running_job = false,
                    },
                    // Workers: claim the lowest ready node available to
                    // them, then finalize exactly that node.
                    3 | 4 => {
                        let worker = (actor - 3) as i8;
                        if pc[actor] == 0 {
                            let mut claimed_bit = None;
                            for bit in 0..2usize {
                                if s.pending & (1 << bit) != 0 && s.claimed_by[bit] < 0 {
                                    claimed_bit = Some(bit);
                                    break;
                                }
                            }
                            match claimed_bit {
                                Some(bit) => {
                                    next.pending &= !(1 << bit);
                                    next.claimed |= 1 << bit;
                                    next.claimed_by[bit] = worker;
                                }
                                None => {
                                    if pc[0] < 3 || pc[1] < 3 {
                                        continue;
                                    }
                                }
                            }
                        } else {
                            let mut mine = None;
                            for (bit, &owner) in s.claimed_by.iter().enumerate() {
                                if owner == worker {
                                    mine = Some(bit);
                                    break;
                                }
                            }
                            if let Some(bit) = mine {
                                next.claimed &= !(1 << bit);
                                next.claimed_by[bit] = -1;
                                if fail_injected && bit == 1 {
                                    next.uncertain |= 1 << bit;
                                } else {
                                    next.finalized |= 1 << bit;
                                    next.transferred |= 1 << bit;
                                }
                            }
                        }
                    }
                    // Close: stopped only at complete quiescence, with no
                    // retained uncertain obligation.
                    5 => match pc[5] {
                        0 => next.closing = true,
                        _ => {
                            next.stopped = !s.admission
                                && s.owner == 0
                                && !s.running_job
                                && s.pending == 0
                                && s.claimed == 0
                                && s.uncertain == 0;
                        }
                    },
                    _ => unreachable!(),
                }
                pc[actor] += 1;
                leaves += explore(next, pc, fail_injected, memo);
                pc[actor] -= 1;
            }
            let result = if leaves == 0 {
                assert_eq!(pc, END, "no schedule may strand a claim: state={s:?}");
                assert_eq!(s.pending, 0);
                assert_eq!(s.claimed, 0);
                assert_eq!(s.published & !(s.transferred | s.uncertain), 0);
                if fail_injected {
                    assert_eq!(s.transferred & 0b10, 0);
                }
                if s.uncertain != 0 {
                    assert!(!s.stopped, "close completed over retained obligation");
                }
                1
            } else {
                leaves
            };
            memo.insert((s, pc, fail_injected), result);
            result
        }

        let initial = State {
            claimed_by: [-1, -1],
            ..Default::default()
        };
        let mut memo = std::collections::HashMap::new();
        let success = explore(initial, [0; 6], false, &mut memo);
        let failure = explore(initial, [0; 6], true, &mut memo);
        assert!(
            success > 500,
            "too few successful batch schedules: {success}"
        );
        assert!(
            failure > 500,
            "too few uncertain batch schedules: {failure}"
        );
    }

    // Bounded worker-lifecycle model (Task A1).
    //
    // Production functions represented: `WorkerPool::ensure_started`
    // (startup publication and partial-startup rollback), `WorkerPool::shutdown`
    // (concurrent callers, handle takeover, pending-job cancellation, join,
    // completion publication), `poll_shutdown`-style completion waiting via the
    // non-owner shutdown caller, `worker_loop` (root upgrade, phase check,
    // job claim/finish, park/drop, exit), and the final-owner `Drop` path in
    // which the last worker-local root reference is dropped at park and the
    // worker finishes root-independent termination without joining itself.
    //
    // Bounds: two workers, two external shutdown callers, one startup actor
    // (which also performs the single enqueue after successful publication),
    // and one job. Both successful startup and second-worker spawn failure
    // are explored. Atomic transitions are the queue-lock-protected phase
    // steps above; worker root upgrade is allowed while startup holds the
    // queue lock, but claim/phase-check waits for the lock, mirroring
    // `worker_loop`. External shutdown actors retain a harness pool/root
    // reference; `root_destroyed` specifically means worker Weak upgrades
    // fail after the last worker-local strong reference is dropped.
    //
    // Assertions: at most one shutdown owner ever claims; a shutdown
    // completion is published only after every taken handle's worker exited;
    // the single job is claimed at most once and disposed at most once;
    // startup never publishes success after stopping begins; rollback joins
    // only exited partial workers; no worker holds root after destruction;
    // a final-owner worker never joins itself. Behaviour outside these
    // bounds (more workers/jobs, batch reservation, panicking jobs, scan
    // work) is covered by the native regressions and Task A5, not here.
    #[test]
    fn bounded_worker_lifecycle_model() {
        #[derive(Clone, Copy, Debug, PartialEq, Default)]
        enum PhaseModel {
            #[default]
            Dormant,
            Starting,
            RollingBack,
            Running,
            Stopping,
            Stopped,
        }

        #[derive(Clone, Copy, Debug, PartialEq, Default)]
        enum Owner {
            #[default]
            None,
            Shutdown(u8),
            FinalWorker(u8),
        }

        #[derive(Clone, Copy, PartialEq, Default)]
        enum Job {
            #[default]
            Absent,
            Queued,
            Claimed(u8),
            Done,
            Cancelled,
            Rejected,
        }

        #[derive(Clone, Copy, Default)]
        struct State {
            phase: PhaseModel,
            owner: Owner,
            owner_claims: u8,
            spawned: u8,
            handles_present: u8,
            taken: u8,
            joined: u8,
            exited: u8,
            holds_root: u8,
            root_destroyed: bool,
            final_owner_exits: u8,
            shutdown_completed: u8,
            job: Job,
            job_disposed: u8,
        }

        fn assert_invariants(s: &State) {
            assert!(s.owner_claims <= 1, "exactly one shutdown owner may claim");
            assert_eq!(s.final_owner_exits & !s.exited, 0);
            assert_eq!(s.joined & !s.spawned, 0);
            assert_eq!(s.taken & !s.spawned, 0);
            assert!(s.job_disposed <= 1, "job disposed more than once");
            if s.phase == PhaseModel::Stopping {
                assert_ne!(s.owner, Owner::None);
            }
            if let Owner::FinalWorker(worker) = s.owner {
                assert_eq!(
                    s.joined & (1 << worker),
                    0,
                    "final-owner worker joined itself"
                );
            }
            if s.root_destroyed {
                assert_eq!(s.holds_root, 0, "worker held root after destruction");
                assert!(matches!(s.owner, Owner::FinalWorker(_)));
            }
            if s.phase == PhaseModel::Stopped {
                assert_eq!(
                    s.exited & s.spawned,
                    s.spawned,
                    "shutdown completed before actual worker termination"
                );
            }
        }

        fn explore(s: State, pc: [u8; 5], fail_second: bool) -> usize {
            assert_invariants(&s);
            let mut leaves = 0;
            for actor in 0..5 {
                let mut next = s;
                let mut next_pc = pc;
                match actor {
                    // Startup actor: enter, create worker 0, create/fail
                    // worker 1, publish or roll back, enqueue or report.
                    0 => match pc[0] {
                        0 => match s.phase {
                            PhaseModel::Dormant => {
                                next.phase = PhaseModel::Starting;
                                next_pc[0] = 1;
                            }
                            PhaseModel::Running => next_pc[0] = 5,
                            PhaseModel::Stopping | PhaseModel::Stopped => {
                                next_pc[0] = 5;
                            }
                            _ => continue,
                        },
                        1 => {
                            if s.phase != PhaseModel::Starting || s.spawned & 1 != 0 {
                                continue;
                            }
                            next.spawned |= 1;
                            next.handles_present |= 1;
                            next_pc[1] = 1;
                            next_pc[0] = 2;
                        }
                        2 => {
                            if s.phase != PhaseModel::Starting {
                                continue;
                            }
                            if fail_second {
                                next.phase = PhaseModel::RollingBack;
                                next.taken = s.handles_present;
                                next.handles_present = 0;
                            } else {
                                next.spawned |= 2;
                                next.handles_present |= 2;
                                next_pc[2] = 1;
                            }
                            next_pc[0] = 3;
                        }
                        3 => {
                            if fail_second {
                                if s.phase != PhaseModel::RollingBack
                                    || s.taken == 0
                                    || (s.exited & s.taken) != s.taken
                                {
                                    continue;
                                }
                                next.joined |= s.taken;
                                next.taken = 0;
                            } else {
                                if s.phase != PhaseModel::Starting {
                                    continue;
                                }
                                next.phase = PhaseModel::Running;
                            }
                            next_pc[0] = 4;
                        }
                        4 => {
                            if fail_second {
                                if s.phase != PhaseModel::RollingBack || s.taken != 0 {
                                    continue;
                                }
                                next.phase = PhaseModel::Dormant;
                            } else {
                                match s.phase {
                                    PhaseModel::Running if !s.root_destroyed => {
                                        next.job = Job::Queued;
                                    }
                                    PhaseModel::Running
                                    | PhaseModel::Stopping
                                    | PhaseModel::Stopped => {
                                        next.job = Job::Rejected;
                                        next.job_disposed += 1;
                                    }
                                    _ => continue,
                                }
                            }
                            next_pc[0] = 5;
                        }
                        _ => continue,
                    },
                    // Workers: 1 upgrade, 2 phase check/claim/park,
                    // 3 finish claimed job, 4 parked, 6 final-owner join,
                    // 7 final-owner publish (via 6), 5 done.
                    1 | 2 => {
                        let worker = (actor - 1) as u8;
                        let bit = 1u8 << worker;
                        match pc[actor] {
                            1 => {
                                if s.spawned & bit == 0 {
                                    continue;
                                }
                                if s.root_destroyed {
                                    next.exited |= bit;
                                    next.final_owner_exits |= bit;
                                    next_pc[actor] = 5;
                                } else {
                                    next.holds_root |= bit;
                                    next_pc[actor] = 2;
                                }
                            }
                            2 => {
                                if s.holds_root & bit == 0 || s.phase == PhaseModel::Starting {
                                    continue;
                                }
                                match s.phase {
                                    PhaseModel::Running => {
                                        if s.job == Job::Queued {
                                            next.job = Job::Claimed(worker);
                                            next_pc[actor] = 3;
                                        } else {
                                            next.holds_root &= !bit;
                                            next_pc[actor] = 4;
                                            if next.holds_root == 0
                                                && !s.root_destroyed
                                                && s.taken == 0
                                            {
                                                next.root_destroyed = true;
                                                next.phase = PhaseModel::Stopping;
                                                next.owner = Owner::FinalWorker(worker);
                                                next.owner_claims += 1;
                                                next.taken = s.handles_present;
                                                next.handles_present = 0;
                                                next_pc[actor] = 6;
                                            }
                                        }
                                    }
                                    _ => {
                                        next.holds_root &= !bit;
                                        next.exited |= bit;
                                        next_pc[actor] = 5;
                                    }
                                }
                            }
                            3 => {
                                if s.holds_root & bit == 0 || s.job != Job::Claimed(worker) {
                                    continue;
                                }
                                next.job = Job::Done;
                                next.holds_root &= !bit;
                                next_pc[actor] = 4;
                                if next.holds_root == 0
                                    && !s.root_destroyed
                                    && s.taken == 0
                                    && s.phase == PhaseModel::Running
                                {
                                    next.root_destroyed = true;
                                    next.phase = PhaseModel::Stopping;
                                    next.owner = Owner::FinalWorker(worker);
                                    next.owner_claims += 1;
                                    next.taken = s.handles_present;
                                    next.handles_present = 0;
                                    next_pc[actor] = 6;
                                }
                            }
                            4 => {
                                if s.spawned & bit == 0 || s.holds_root & bit != 0 {
                                    continue;
                                }
                                if s.phase == PhaseModel::Stopping || s.phase == PhaseModel::Stopped
                                {
                                    next.exited |= bit;
                                    if s.root_destroyed {
                                        next.final_owner_exits |= bit;
                                    }
                                    next_pc[actor] = 5;
                                } else if s.root_destroyed {
                                    next.exited |= bit;
                                    next.final_owner_exits |= bit;
                                    next_pc[actor] = 5;
                                } else if s.phase == PhaseModel::Running && s.job == Job::Queued {
                                    next.job = Job::Claimed(worker);
                                    next.holds_root |= bit;
                                    next_pc[actor] = 3;
                                } else {
                                    continue;
                                }
                            }
                            6 => {
                                if s.owner != Owner::FinalWorker(worker)
                                    || s.phase != PhaseModel::Stopping
                                {
                                    continue;
                                }
                                next_pc[actor] = 7;
                            }
                            7 => {
                                let others = s.taken & !bit;
                                if s.owner != Owner::FinalWorker(worker)
                                    || s.phase != PhaseModel::Stopping
                                    || (s.exited & others) != others
                                {
                                    continue;
                                }
                                if s.job == Job::Queued {
                                    next.job = Job::Cancelled;
                                    next.job_disposed += 1;
                                }
                                next.joined |= others;
                                next.taken = 0;
                                next.exited |= bit;
                                next.final_owner_exits |= bit;
                                next.phase = PhaseModel::Stopped;
                                next_pc[actor] = 5;
                            }
                            _ => continue,
                        }
                    }
                    // External shutdown callers: 0 enter, 1 observe after
                    // rollback wait, 2 wait for stopped, 3 claim,
                    // 4 cancel pending, 5 join taken handles, 6 publish
                    // stopped, 9 done.
                    3 | 4 => {
                        let caller_bit = 1u8 << (actor - 3);
                        match pc[actor] {
                            0 => {
                                if s.phase == PhaseModel::Starting {
                                    continue;
                                }
                                next_pc[actor] = match s.phase {
                                    PhaseModel::Stopped => 9,
                                    PhaseModel::RollingBack => 1,
                                    PhaseModel::Stopping => 2,
                                    _ => 3,
                                };
                                if s.phase == PhaseModel::Stopped {
                                    next.shutdown_completed |= caller_bit;
                                }
                            }
                            1 => {
                                if s.phase == PhaseModel::RollingBack {
                                    continue;
                                }
                                next_pc[actor] = match s.phase {
                                    PhaseModel::Stopped => 9,
                                    PhaseModel::Stopping => 2,
                                    _ => 3,
                                };
                                if s.phase == PhaseModel::Stopped {
                                    next.shutdown_completed |= caller_bit;
                                }
                            }
                            2 => {
                                if s.phase != PhaseModel::Stopped {
                                    continue;
                                }
                                next.shutdown_completed |= caller_bit;
                                next_pc[actor] = 9;
                            }
                            3 => match s.phase {
                                PhaseModel::Dormant | PhaseModel::Running => {
                                    next.phase = PhaseModel::Stopping;
                                    next.owner = Owner::Shutdown(actor as u8);
                                    next.owner_claims += 1;
                                    next.taken = s.handles_present;
                                    next.handles_present = 0;
                                    next_pc[actor] = 4;
                                }
                                PhaseModel::Stopping => next_pc[actor] = 2,
                                PhaseModel::Stopped => {
                                    next.shutdown_completed |= caller_bit;
                                    next_pc[actor] = 9;
                                }
                                PhaseModel::RollingBack => next_pc[actor] = 1,
                                PhaseModel::Starting => continue,
                            },
                            4 => {
                                if s.owner != Owner::Shutdown(actor as u8) {
                                    continue;
                                }
                                if s.job == Job::Queued {
                                    next.job = Job::Cancelled;
                                    next.job_disposed += 1;
                                }
                                next_pc[actor] = 5;
                            }
                            5 => {
                                if s.owner != Owner::Shutdown(actor as u8)
                                    || s.phase != PhaseModel::Stopping
                                    || (s.exited & s.taken) != s.taken
                                {
                                    continue;
                                }
                                next.joined |= s.taken;
                                next.taken = 0;
                                next_pc[actor] = 6;
                            }
                            6 => {
                                if s.owner != Owner::Shutdown(actor as u8)
                                    || s.taken != 0
                                    || (s.exited & s.spawned) != s.spawned
                                {
                                    continue;
                                }
                                next.phase = PhaseModel::Stopped;
                                next.shutdown_completed |= caller_bit;
                                next_pc[actor] = 9;
                            }
                            _ => continue,
                        }
                    }
                    _ => unreachable!(),
                }
                leaves += explore(next, next_pc, fail_second);
            }
            if leaves == 0 {
                assert_eq!(pc[0], 5, "startup actor stranded");
                assert_eq!(s.shutdown_completed, 0b11, "shutdown caller stranded");
                assert_eq!(s.phase, PhaseModel::Stopped);
                assert_eq!(s.owner_claims, 1, "exactly one shutdown owner at leaf");
                assert!(
                    !matches!(s.job, Job::Queued | Job::Claimed(_)),
                    "job stranded at leaf"
                );
                for worker in 0..2 {
                    let bit = 1u8 << worker;
                    if s.spawned & bit != 0 {
                        assert_eq!(pc[1 + worker], 5, "spawned worker stranded");
                    } else {
                        assert_eq!(pc[1 + worker], 0, "unspawned worker started");
                    }
                }
                1
            } else {
                leaves
            }
        }

        let success = explore(State::default(), [0; 5], false);
        let failed = explore(State::default(), [0; 5], true);
        assert!(
            success > 1000,
            "too few successful-startup schedules: {success}"
        );
        assert!(failed > 100, "too few failed-startup schedules: {failed}");
    }

    thread_local! {
        static EXIT_NOTICE: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> = const {
            std::cell::RefCell::new(None)
        };
    }

    #[test]
    fn inline_startup_preserves_backend_failure_for_first_job_allocation() {
        use crate::object::Config;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        pace.root().fail_next();
        pace.workers().ensure_started(&pace).unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        assert_eq!(
            pace.submit_job(0, move |_| flag.store(true, Ordering::SeqCst)),
            Err(Error::BackendFailure)
        );
        assert!(pace.workers().shutdown(pace.root()));
        assert!(!ran.load(Ordering::SeqCst));
        assert_eq!((pace.root().charged(), pace.root().outstanding()), (0, 0));
    }

    fn wait_for_stopping(pool: &WorkerPool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !matches!(pool.queue.lock().unwrap().phase, Phase::Stopping { .. }) {
            assert!(
                std::time::Instant::now() < deadline,
                "shutdown did not claim handles"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn concurrent_shutdown_waits_for_worker_exit() {
        use crate::object::Config;
        use std::time::Duration;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (entered, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let first_pace = pace.clone();
        let first = std::thread::spawn(move || first_pace.workers().shutdown(first_pace.root()));
        wait_for_stopping(pace.workers());
        let (waiting, waiting_observed) = std::sync::mpsc::channel();
        *pace.workers().shutdown_wait_observer.lock().unwrap() = Some(waiting);
        let second_pace = pace.clone();
        let (done, observed) = std::sync::mpsc::channel();
        let second = std::thread::spawn(move || {
            assert!(second_pace.workers().shutdown(second_pace.root()));
            done.send(()).unwrap();
        });
        waiting_observed
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert!(matches!(
            observed.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        assert!(first.join().unwrap());
        second.join().unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn startup_is_rejected_while_shutdown_joins_an_active_worker() {
        use crate::object::Config;
        use std::time::Duration;

        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (entered, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| {
            entered.send(()).unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(5));
        })
        .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();

        let closer = Arc::clone(&pace);
        let join = thread::spawn(move || closer.workers().shutdown(closer.root()));
        wait_for_stopping(pace.workers());
        let result = pace.workers().ensure_started(&pace);
        release.send(()).unwrap();
        assert!(join.join().unwrap());
        assert_eq!(result, Err(Error::Closed));
    }

    #[test]
    fn close_poll_does_not_wait_for_worker_tls() {
        use crate::object::Config;
        use std::time::Duration;

        struct ExitGate(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);
        impl Drop for ExitGate {
            fn drop(&mut self) {
                self.0.send(()).unwrap();
                self.1.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }
        thread_local! {
            static EXIT_GATE: std::cell::RefCell<Option<ExitGate>> = const {
                std::cell::RefCell::new(None)
            };
        }
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (entered, in_tls) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (idle, observed) = std::sync::mpsc::channel();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        pace.submit_job(0, move |_| EXIT_GATE.set(Some(ExitGate(entered, wait))))
            .unwrap();
        // The first observation can precede enqueue, so use the job count too.
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while pace.workers().has_live_jobs() {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        let closer = Arc::clone(&pace);
        let (done, result) = std::sync::mpsc::channel();
        let poller = thread::spawn(move || done.send(closer.close_poll()).unwrap());
        in_tls.recv_timeout(Duration::from_secs(5)).unwrap();
        let during_tls = result.recv_timeout(Duration::from_secs(1));
        release.send(()).unwrap();
        poller.join().unwrap();
        assert_eq!(during_tls, Ok(Err(Error::IncompleteClose)));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while pace.close_poll() == Err(Error::IncompleteClose) {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
    }

    #[test]
    fn successful_close_poll_releases_join_helpers_root_reference() {
        use crate::object::Config;
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        pace.workers().ensure_started(&pace).unwrap();
        let (entered, retained) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        *pace.workers().joiner_exit_gate.lock().unwrap() = Some((entered, resume));
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        retained.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(pace.close_poll(), Err(Error::IncompleteClose));
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match pace.close_poll() {
                Ok(()) => break,
                Err(Error::IncompleteClose) => assert!(Instant::now() < deadline),
                Err(err) => panic!("unexpected close result: {err:?}"),
            }
            thread::yield_now();
        }
        assert!(Arc::try_unwrap(pace).is_ok());
    }

    #[test]
    fn job_receives_same_root_as_submitter() {
        use crate::object::Config;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let expected = Arc::as_ptr(&pace) as usize;
        let (send, recv) = std::sync::mpsc::channel();
        pace.submit_job(0, move |root| {
            send.send(root as *const SharedPace as usize).unwrap();
        })
        .unwrap();
        assert_eq!(
            recv.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap(),
            expected
        );
        assert!(pace.workers().shutdown(pace.root()));
        assert_eq!((pace.root().charged(), pace.root().outstanding()), (0, 0));
    }

    #[test]
    fn last_worker_releases_root_strong_reference() {
        use crate::object::Config;
        use std::time::Duration;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let weak = Arc::downgrade(&pace);
        let (started, ready) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        let (exit, exited) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| {
            EXIT_NOTICE.set(Some(exit));
            started.send(()).unwrap();
            resumed.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(pace);
        resume.send(()).unwrap();
        assert_eq!(
            exited.recv_timeout(Duration::from_secs(5)),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
        );
        assert_eq!(weak.strong_count(), 0);
    }

    #[test]
    fn shutdown_joins_idle_worker_through_tls_teardown() {
        use crate::object::Config;
        use std::time::Duration;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (idle, observed) = std::sync::mpsc::channel();
        let (exit, exited) = std::sync::mpsc::channel();
        let (registered, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| {
            EXIT_NOTICE.set(Some(exit));
            registered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        *pace.workers().idle_observer.lock().unwrap() = Some(idle);
        release.send(()).unwrap();
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(pace.workers().shutdown(pace.root()));
        assert_eq!(
            exited.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn worker_recovers_when_panic_payload_destructor_panics() {
        use crate::object::Config;
        use std::time::Duration;

        struct PanicPayload;
        impl Drop for PanicPayload {
            fn drop(&mut self) {
                std::panic::panic_any(());
            }
        }

        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        pace.submit_job(0, |_| std::panic::panic_any(PanicPayload))
            .unwrap();
        let (done, observed) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| done.send(()).unwrap()).unwrap();
        assert_eq!(observed.recv_timeout(Duration::from_secs(2)), Ok(()));
        assert!(pace.workers().shutdown(pace.root()));
        assert_eq!(pace.workers().panicked_job_count(), 1);
        assert_eq!((pace.root().charged(), pace.root().outstanding()), (0, 0));
    }

    #[test]
    fn pending_job_does_not_keep_root_alive() {
        use crate::object::Config;
        struct Dropped(std::sync::mpsc::Sender<()>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (started, ready) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        let (dropped, observed) = std::sync::mpsc::channel();
        pace.submit_job(0, move |_| {
            started.send(()).unwrap();
            resumed.recv().unwrap();
        })
        .unwrap();
        ready
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let probe = Dropped(dropped);
        pace.submit_job(0, move |_| drop(probe)).unwrap();
        let weak = Arc::downgrade(&pace);
        drop(pace);
        // The blocked worker holds one transient reference; the queued job must
        // not own another reference to its allocator's root.
        assert_eq!(weak.strong_count(), 1);
        resume.send(()).unwrap();
        observed
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
    }

    #[test]
    fn shutdown_cancels_pending_job_before_joining_active_worker() {
        use crate::object::Config;
        use std::sync::mpsc;
        use std::time::Duration;

        struct DropNotice(mpsc::Sender<()>);
        impl Drop for DropNotice {
            fn drop(&mut self) {
                self.0.send(()).unwrap();
            }
        }

        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let (active, entered) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        pace.submit_job(0, move |_| {
            active.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
        entered.recv_timeout(Duration::from_secs(5)).unwrap();

        let (drop_notice, dropped) = mpsc::channel();
        let probe = DropNotice(drop_notice);
        let ran = Arc::new(AtomicBool::new(false));
        let ran_by_job = Arc::clone(&ran);
        pace.submit_job(0, move |_| {
            ran_by_job.store(true, Ordering::SeqCst);
            drop(probe);
        })
        .unwrap();

        let closing = Arc::clone(&pace);
        let closer = thread::spawn(move || closing.workers().shutdown(closing.root()));
        dropped.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(!ran.load(Ordering::SeqCst));
        release.send(()).unwrap();
        assert!(closer.join().unwrap());
        assert_eq!((pace.root().charged(), pace.root().outstanding()), (0, 0));
    }

    #[test]
    fn inline_worker_lifecycle_needs_no_charged_storage() {
        use crate::object::Config;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
        let root = pace.root();
        let calls = root.backend_calls();
        pace.workers().ensure_started(&pace).unwrap();
        assert_eq!(root.backend_calls(), calls);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
        assert!(pace.workers().shutdown(root));
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn failed_startup_joins_partial_workers_and_retries() {
        use crate::object::Config;
        for fail_at in 0..4 {
            let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(4)).unwrap());
            let pool = pace.workers();
            pool.fail_spawn_at.store(fail_at, Ordering::SeqCst);
            assert_eq!(pool.ensure_started(&pace), Err(Error::BackendFailure));
            {
                let q = pool.queue.lock().unwrap();
                assert!(q.handles.iter().all(Option::is_none));
                assert!(matches!(q.phase, Phase::Dormant));
            }
            pool.fail_spawn_at.store(usize::MAX, Ordering::SeqCst);
            pool.ensure_started(&pace).unwrap();
            assert_eq!(
                pool.queue.lock().unwrap().handles.iter().flatten().count(),
                4
            );
            assert!(pool.shutdown(pace.root()));
            assert!(
                pool.queue
                    .lock()
                    .unwrap()
                    .handles
                    .iter()
                    .all(Option::is_none)
            );
        }
    }

    #[test]
    fn scan_request_survives_partial_startup_rollback() {
        use crate::object::Config;
        use std::sync::mpsc;
        use std::time::Duration;

        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(2)).unwrap());
        let pool = pace.workers();
        pool.fail_spawn_at.store(1, Ordering::SeqCst);
        let (entered, rolling_back) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        *pool.rollback_gate.lock().unwrap() = Some((entered, wait));
        thread::scope(|scope| {
            let starter = scope.spawn(|| pool.ensure_started(&pace));
            rolling_back.recv_timeout(Duration::from_secs(5)).unwrap();
            pool.request_scan();
            resume.send(()).unwrap();
            assert_eq!(starter.join().unwrap(), Err(Error::BackendFailure));
        });
        let q = pool.queue.lock().unwrap();
        assert!(matches!(q.phase, Phase::Dormant));
        assert!(q.scan_requested);
    }

    #[test]
    fn shutdown_racing_startup_joins_every_worker() {
        use crate::object::Config;
        use std::time::Duration;
        let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(4)).unwrap());
        let (entered, starting) = std::sync::mpsc::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let (closing, requested) = std::sync::mpsc::channel();
        *pace.workers().startup_gate.lock().unwrap() = Some((entered, wait));
        std::thread::scope(|scope| {
            let starter = scope.spawn(|| pace.workers().ensure_started(&pace));
            starting.recv_timeout(Duration::from_secs(5)).unwrap();
            let pace_ref = &pace;
            let closer = scope.spawn(move || {
                closing.send(()).unwrap();
                pace_ref.workers().shutdown(pace_ref.root())
            });
            requested.recv_timeout(Duration::from_secs(5)).unwrap();
            resume.send(()).unwrap();
            starter.join().unwrap().unwrap();
            assert!(closer.join().unwrap());
        });
        let q = pace.workers().queue.lock().unwrap();
        assert!(q.handles.iter().all(Option::is_none));
        assert!(matches!(q.phase, Phase::Stopped));
    }

    #[test]
    fn shutdown_drops_jobs_outside_queue_lock_and_survives_panic() {
        struct Probe {
            pool: Arc<WorkerPool>,
            observed: Arc<AtomicBool>,
            panic: bool,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                self.observed
                    .store(self.pool.queue.try_lock().is_ok(), Ordering::SeqCst);
                assert!(!self.panic, "test destructor panic");
            }
        }
        let root = PageRoot::new(65536);
        let pool = Arc::new(WorkerPool::new(1));
        let observed = Arc::new(AtomicBool::new(false));
        for panic in [true, false] {
            let probe = Probe {
                pool: pool.clone(),
                observed: observed.clone(),
                panic,
            };
            let job = RawJob::allocate(&root, 0, move |_: &SharedPace| drop(probe))
                .unwrap_or_else(|_| panic!("allocation failed"));
            let entry = StagedRawOwned::allocate(
                &root,
                JobEntry {
                    next: None,
                    job: Some(job),
                },
            )
            .unwrap_or_else(|_| panic!("allocation failed"));
            let mut q = pool.queue.lock().unwrap();
            let mut staged = q.jobs.prepare(&root, 1).unwrap();
            let key = q.jobs.commit_one(&mut staged, entry.commit());
            q.push_ready(0, key);
        }
        assert!(pool.shutdown(&root));
        assert!(observed.load(Ordering::SeqCst));
        assert_eq!(pool.panicked_job_count(), 1);
        assert_eq!((root.charged(), root.outstanding()), (0, 0));
    }

    #[test]
    fn enqueue_allocation_failure_disposes_capture_outside_queue_lock() {
        use crate::object::Config;
        use std::time::Duration;
        struct Probe {
            pace: std::sync::Weak<SharedPace>,
            observed: std::sync::mpsc::Sender<()>,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                let pace = self.pace.upgrade().unwrap();
                let _guard = pace.workers().queue.lock().unwrap();
                self.observed.send(()).unwrap();
            }
        }
        for fail_at in 1..=3 {
            let pace = Arc::new(SharedPace::new(Config::new(65536).with_workers(1)).unwrap());
            let (observed, dropped) = std::sync::mpsc::channel();
            pace.root().fail_after(fail_at);
            let probe = Probe {
                pace: Arc::downgrade(&pace),
                observed,
            };
            let submitter = Arc::clone(&pace);
            let result = thread::spawn(move || submitter.submit_job(0, move |_| drop(probe)));
            dropped.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(result.join().unwrap(), Err(Error::BackendFailure));
            assert!(pace.workers().shutdown(pace.root()));
            assert_eq!((pace.root().charged(), pace.root().outstanding()), (0, 0));
        }
    }
}
#[test]
fn parallel_destroy_startup_failure_leaves_group_unmarked() {
    let pace = Arc::new(SharedPace::new(crate::Config::new(65536).with_workers(2)).unwrap());
    let item = pace.insert(27_u64).unwrap();
    let before = (pace.charged(), pace.outstanding());
    pace.workers().fail_spawn_at.store(1, Ordering::SeqCst);
    assert_eq!(
        pace.group_destroy_parallel(&[item.any()], 2),
        Err(Error::BackendFailure)
    );
    assert_eq!((pace.charged(), pace.outstanding()), before);
    assert_eq!(*pace.read(item).unwrap(), 27);
    pace.workers()
        .fail_spawn_at
        .store(usize::MAX, Ordering::SeqCst);
    assert_eq!(pace.group_destroy_parallel(&[item.any()], 2), Ok(1));
    assert_eq!((pace.charged(), pace.outstanding()), (0, 0));
}
