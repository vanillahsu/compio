//! The jobs which open, close or look up files, change directories, or read or
//! write a whole file. The ones which may take long anyway, such as `fsync`,
//! are not among them.
//!
//! They are short if the data is cached, and then most of their time is the
//! handoff between the threads. It is much cheaper if a few threads take one
//! job after another than if each job wakes up another thread, and the threads
//! compete for the queue and the file system.
//!
//! On the other hand, a few threads are not enough if the jobs have to wait for
//! the disk, and they must not block the others if they are stuck, for example
//! because they open a named pipe. Hence more threads are allowed if the reads
//! are slow, and a thread which is stuck doesn't count.

use std::{
    collections::VecDeque,
    hint, mem,
    sync::atomic::{AtomicBool, Ordering},
};

use super::*;

/// The limits of the threads to start with. These are the fastest ones for
/// small cached files. More threads are better for reads of 64 KiB, but worse
/// for those of 4 KiB, and fewer threads make the writes slower.
const READERS: usize = 4;
const WRITERS: usize = 8;
#[cfg(freebsd)]
const SENDERS: usize = 4;

/// A read which takes longer than this has probably waited for the disk, or the
/// file is so large that the handoff doesn't matter. The metadata of a file may
/// come from a fast disk in less than 100 us.
const SLOW_READ: Duration = Duration::from_micros(20);

/// A slow read adds one thread for each of these intervals it took, and a fast
/// one, which usually takes about as long, removes one. So the limit grows as
/// long as the threads spend more than about half of their time waiting, even
/// if most of the jobs are fast.
const GROW_INTERVAL: Duration = Duration::from_micros(4);
/// The maximum number of threads added by one read.
const MAX_GROW: usize = 64;

/// How often the watcher looks for stuck threads. They are found after one to
/// two intervals.
const WATCH_INTERVAL: Duration = Duration::from_millis(2);
/// The interval if the pool has no more threads.
const MAX_WATCH_INTERVAL: Duration = Duration::from_millis(64);
/// The watcher exits after this number of intervals without a waiting job. It
/// isn't a thread of the pool, so the limit of the pool doesn't apply to it.
const MAX_QUIET: usize = 50;

/// Let the other jobs of the pool run after this number of jobs.
const MAX_JOBS_IN_A_ROW: usize = 64;

/// How long a thread which has done several jobs in a row looks for another one
/// until it leaves. The next job often comes soon, and to wake up a thread for
/// it is more expensive.
const SPIN_TIME: Duration = Duration::from_micros(4);

/// What a job does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileAccess {
    /// It reads a whole file or metadata, or opens (or creates) or closes a
    /// file.
    Read,
    /// It writes a whole file, truncates one, or changes a directory. Many of
    /// these at the same time wait for each other, for example if ZFS renames
    /// files.
    Write,
    /// It sends a part of a file to a socket. It takes long even if the file is
    /// cached, because the kernel does much of the work of the network there,
    /// and more threads would compete for the CPUs and the locks. So only the
    /// jobs which have read from the disk are slow ones, see [`elapsed_of`].
    #[cfg(freebsd)]
    Send,
}

impl FileAccess {
    fn min_limit(self) -> usize {
        match self {
            Self::Read => READERS,
            Self::Write => WRITERS,
            #[cfg(freebsd)]
            Self::Send => SENDERS,
        }
    }
}

/// The threads are the ones which take the jobs of the queue, and the ones
/// which will do so when the pool starts them. If there are jobs in the queue,
/// there is at least one thread.
struct State {
    jobs: VecDeque<Job>,
    /// How many threads are allowed except for the stuck ones.
    limit: usize,
    /// The limit of the pool.
    max_threads: usize,
    /// Incremented by the watcher.
    epoch: u64,
    /// The threads whose current job has started in this epoch.
    current: usize,
    /// The ones whose job has started in the previous epoch.
    previous: usize,
    /// The ones whose job has started before that.
    stuck: usize,
    /// The threads which are about to look at the queue, because they have just
    /// been started, or see [`SPIN_TIME`]. The other counters include them.
    looking: usize,
    /// Whether there's a watcher.
    watched: bool,
}

impl State {
    fn running(&self) -> usize {
        self.current + self.previous
    }

    fn threads(&self) -> usize {
        self.running() + self.stuck
    }

    /// How many threads can be started for the waiting jobs.
    fn startable(&self) -> usize {
        self.limit
            .saturating_sub(self.running())
            .min(self.max_threads.saturating_sub(self.threads()))
            .min(self.jobs.len().saturating_sub(self.looking))
    }

    /// Remove a thread whose job has started in `epoch`.
    fn leave(&mut self, epoch: u64) {
        match self.epoch - epoch {
            0 => self.current -= 1,
            1 => self.previous -= 1,
            _ => self.stuck -= 1,
        }
    }

    /// Adjust the limit to a job which took `elapsed`. Returns whether it was a
    /// slow read.
    fn adjust(&mut self, access: FileAccess, elapsed: Duration) -> bool {
        // If the writes are slow, they compete with each other, and more
        // threads make it worse. Only the watcher replaces the ones which take
        // several milliseconds.
        let slow = access != FileAccess::Write && elapsed > SLOW_READ;
        if !slow {
            self.limit = (self.limit - 1).max(access.min_limit());
        } else if !self.jobs.is_empty() {
            let grow = elapsed.as_nanos() / GROW_INTERVAL.as_nanos();
            let grow = usize::try_from(grow).unwrap_or(MAX_GROW).min(MAX_GROW);
            self.limit = self.limit.saturating_add(grow).min(self.max_threads);
        }
        slow
    }

    fn next_epoch(&mut self) {
        self.epoch += 1;
        self.stuck += self.previous;
        self.previous = self.current;
        self.current = 0;
    }
}

/// The time since the job of this thread was started. It is zero for
/// [`FileAccess::Send`] if the file was cached. The thread may have waited for
/// a lock then, but more threads would make that worse.
fn elapsed_of(access: FileAccess, start: Instant) -> Duration {
    let elapsed = start.elapsed();
    match access {
        #[cfg(freebsd)]
        FileAccess::Send if elapsed > SLOW_READ && !has_read_from_disk() => Duration::ZERO,
        _ => elapsed,
    }
}

/// Whether this thread has read from a disk since the last call. ZFS counts
/// that. On UFS, `sendfile` doesn't wait for the disk.
///
/// Other jobs of the thread count, too, but that is rare enough.
#[cfg(freebsd)]
fn has_read_from_disk() -> bool {
    thread_local! {
        static LAST: std::cell::Cell<libc::c_long> = const { std::cell::Cell::new(0) };
    }
    let mut usage: libc::rusage = unsafe { mem::zeroed() };
    // It can't fail with these arguments.
    unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) };
    LAST.replace(usage.ru_inblock) != usage.ru_inblock
}

struct Queue {
    access: FileAccess,
    pool: Sender<Job>,
    workers: Arc<Workers>,
    /// See [`WATCH_INTERVAL`].
    watch_interval: Duration,
    state: Mutex<State>,
    /// Whether there were jobs in the queue at the last change. It is only a
    /// hint for the spinning threads.
    waiting: AtomicBool,
}

/// The queues of a driver. The limits are not shared with the other drivers
/// which use the same pool.
pub(super) struct FileQueues {
    read: Arc<Queue>,
    write: Arc<Queue>,
    #[cfg(freebsd)]
    send: Arc<Queue>,
}

impl FileQueues {
    /// Returns [`None`] if the pool is so small that the limits are useless.
    pub fn new(pool: &Sender<Job>, workers: &Arc<Workers>) -> Option<Self> {
        Self::with_interval(pool, workers, WATCH_INTERVAL)
    }

    fn with_interval(
        pool: &Sender<Job>,
        workers: &Arc<Workers>,
        watch_interval: Duration,
    ) -> Option<Self> {
        let queue = |access: FileAccess| {
            Arc::new(Queue {
                access,
                pool: pool.clone(),
                workers: workers.clone(),
                watch_interval,
                state: Mutex::new(State {
                    jobs: VecDeque::new(),
                    limit: access.min_limit(),
                    max_threads: workers.limit,
                    epoch: 0,
                    current: 0,
                    previous: 0,
                    stuck: 0,
                    looking: 0,
                    watched: false,
                }),
                waiting: AtomicBool::new(false),
            })
        };
        (workers.limit > 2 * WRITERS).then(|| Self {
            read: queue(FileAccess::Read),
            write: queue(FileAccess::Write),
            #[cfg(freebsd)]
            send: queue(FileAccess::Send),
        })
    }

    fn queue(&self, access: FileAccess) -> &Arc<Queue> {
        match access {
            FileAccess::Read => &self.read,
            FileAccess::Write => &self.write,
            #[cfg(freebsd)]
            FileAccess::Send => &self.send,
        }
    }

    /// Queue a job, which must not panic.
    pub fn submit(
        &self,
        access: FileAccess,
        job: impl FnOnce(Result<(), &io::Error>) + Send + 'static,
    ) {
        self.queue(access).submit(job);
    }
}

impl Queue {
    /// The lock must not be held when a job is run or a thread is started. The
    /// latter runs the jobs of the pool if it fails.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn submit(self: &Arc<Self>, job: impl FnOnce(Result<(), &io::Error>) + Send + 'static) {
        // Don't allocate with the lock held.
        let job: Job = Box::new(job);
        let mut state = self.lock();
        // Don't queue the job twice if there's nobody to take it. Otherwise a
        // running thread may do so before another one wakes up.
        if state.running() == 0 && state.jobs.is_empty() && state.stuck < self.workers.limit {
            state.current += 1;
            let epoch = state.epoch;
            drop(state);
            let this = self.clone();
            self.spawn(Box::new(move |worker| {
                let start = Instant::now();
                job(worker);
                let elapsed = elapsed_of(this.access, start);
                this.run(epoch, worker, Some(elapsed));
            }));
            return;
        }
        state.jobs.push_back(job);
        self.waiting.store(true, Ordering::Relaxed);
        if state.startable() > 0 {
            self.start(state);
        } else if state.looking < state.jobs.len() && !mem::replace(&mut state.watched, true) {
            drop(state);
            self.watch();
        }
    }

    fn spawn(&self, job: Job) {
        queue_job(&self.pool, &self.workers, job);
    }

    /// Start as many threads as possible and useful.
    fn start(self: &Arc<Self>, mut state: MutexGuard<'_, State>) {
        let count = state.startable();
        state.current += count;
        state.looking += count;
        let epoch = state.epoch;
        drop(state);
        for _ in 0..count {
            let this = self.clone();
            self.spawn(Box::new(move |worker| this.run(epoch, worker, None)));
        }
    }

    /// Take the jobs in the queue. The thread has been added in `epoch`, and
    /// may have done a job already which took `elapsed`.
    fn run(
        self: &Arc<Self>,
        mut epoch: u64,
        worker: Result<(), &io::Error>,
        mut elapsed: Option<Duration>,
    ) {
        let mut count = 0;
        loop {
            let mut state = self.lock();
            // It isn't stuck any more, or never was.
            state.leave(epoch);
            epoch = state.epoch;
            if elapsed.is_none() {
                state.looking -= 1;
            }

            let slow = elapsed.is_some_and(|elapsed| state.adjust(self.access, elapsed));
            // All jobs fail if there's no thread for them. If nobody looks for
            // stuck threads, the others have to do the remaining jobs.
            if worker.is_ok()
                && state.running() >= state.limit
                && (state.watched || state.jobs.is_empty())
            {
                return;
            }
            let Some(job) = state.jobs.pop_front() else {
                if elapsed.is_none() || count < 2 || worker.is_err() {
                    return;
                }
                state.current += 1;
                state.looking += 1;
                drop(state);
                let start = Instant::now();
                while !self.waiting.load(Ordering::Relaxed) && start.elapsed() < SPIN_TIME {
                    hint::spin_loop();
                }
                elapsed = None;
                continue;
            };
            state.current += 1;
            self.waiting
                .store(!state.jobs.is_empty(), Ordering::Relaxed);
            if worker.is_ok() && slow {
                self.start(state);
            } else {
                drop(state);
            }

            count += 1;
            if count > MAX_JOBS_IN_A_ROW && worker.is_ok() && !self.workers.receiver.is_empty() {
                let this = self.clone();
                self.spawn(Box::new(move |worker| {
                    let start = Instant::now();
                    job(worker);
                    let elapsed = elapsed_of(this.access, start);
                    this.run(epoch, worker, Some(elapsed));
                }));
                return;
            }
            let start = Instant::now();
            job(worker);
            elapsed = Some(elapsed_of(self.access, start));
        }
    }

    /// Start the watcher, which looks for stuck threads. The caller has set
    /// `watched`.
    fn watch(self: &Arc<Self>) {
        // It must not occupy a thread of the pool. If the watchers of many
        // drivers took all of them, there would be none for the jobs.
        let this = self.clone();
        if spawn_thread(move || this.run_watcher()).is_err() {
            // Nobody will find the stuck threads, so don't limit them for now.
            let mut state = self.lock();
            state.watched = false;
            state.limit = self.workers.limit;
            self.start(state);
        }
    }

    fn run_watcher(self: Arc<Self>) {
        let mut interval = self.watch_interval;
        let mut quiet = 0;
        // The driver and the jobs own a reference, too.
        while Arc::strong_count(&self) > 1 {
            thread::sleep(interval);
            interval = if self.look_for_stuck() {
                self.watch_interval
            } else {
                (interval * 2).min(MAX_WATCH_INTERVAL.max(self.watch_interval))
            };
            let mut state = self.lock();
            quiet = if state.jobs.is_empty() { quiet + 1 } else { 0 };
            if quiet > MAX_QUIET {
                state.watched = false;
                return;
            }
        }
    }

    /// Replace the stuck threads if there are jobs for the new ones. The ones
    /// which the pool can't start for that long count as stuck, too. Returns
    /// `false` if the pool has no more threads.
    fn look_for_stuck(self: &Arc<Self>) -> bool {
        let mut state = self.lock();
        if self.access == FileAccess::Read && !state.jobs.is_empty() {
            // There may be many more of them in the queue.
            state.limit = (state.limit + state.previous).min(state.max_threads);
        }
        state.next_epoch();
        let available = state.threads() < self.workers.limit;
        self.start(state);
        available
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use FileAccess::{Read, Write};

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(10);
    const ALL: &[FileAccess] = &[
        Read,
        Write,
        #[cfg(freebsd)]
        FileAccess::Send,
    ];
    /// The watcher does nothing during the test.
    const NEVER: Duration = Duration::from_secs(3600);

    fn queues(limit: usize, watch_interval: Duration) -> (AsyncifyPool, FileQueues) {
        let pool = AsyncifyPool::new(limit, TIMEOUT, Oneshot);
        let files = FileQueues::with_interval(&pool.sender, &pool.workers, watch_interval).unwrap();
        (pool, files)
    }

    fn wait_until(cond: impl Fn() -> bool) {
        let start = Instant::now();
        while !cond() {
            assert!(start.elapsed() < TIMEOUT);
            thread::sleep(Duration::from_micros(100));
        }
    }

    /// All threads leave, and are not counted any more.
    fn wait_idle(queue: &Queue) {
        wait_until(|| queue.lock().threads() == 0);
        let state = queue.lock();
        let counts = (state.current, state.previous, state.stuck, state.looking);
        assert_eq!(counts, (0, 0, 0, 0));
    }

    /// Submit jobs which wait until the returned sender is dropped.
    fn submit_blocked(
        files: &FileQueues,
        access: FileAccess,
        n: usize,
    ) -> (Sender<()>, Receiver<()>) {
        let (release, blocked) = unbounded::<()>();
        let (started, starts) = unbounded();
        for _ in 0..n {
            let (blocked, started) = (blocked.clone(), started.clone());
            files.submit(access, move |worker| {
                worker.unwrap();
                _ = started.send(());
                _ = blocked.recv();
            });
        }
        (release, starts)
    }

    /// Submit a job and wait for it.
    fn finish_one(files: &FileQueues, access: FileAccess) {
        let (tx, rx) = unbounded();
        files.submit(access, move |_| tx.send(()).unwrap());
        rx.recv_timeout(TIMEOUT).unwrap();
    }

    /// No more threads than allowed are used, and the others are not affected.
    #[test]
    fn limited() {
        for &access in ALL {
            let max = access.min_limit();
            let (_pool, files) = queues(256, NEVER);
            let (release, starts) = submit_blocked(&files, access, 100);
            for _ in 0..max {
                starts.recv_timeout(TIMEOUT).unwrap();
            }
            assert!(starts.recv_timeout(Duration::from_millis(20)).is_err());
            for &other in ALL.iter().filter(|other| **other != access) {
                finish_one(&files, other);
            }

            drop(release);
            for _ in max..100 {
                starts.recv_timeout(TIMEOUT).unwrap();
            }
            wait_idle(files.queue(access));
        }
    }

    /// The watcher finds the stuck jobs.
    #[test]
    fn stuck() {
        for &access in ALL {
            let (_pool, files) = queues(256, WATCH_INTERVAL);
            let (_release, _starts) = submit_blocked(&files, access, 40);
            finish_one(&files, access);
            assert!(files.queue(access).lock().stuck >= access.min_limit());
        }
    }

    /// More of them are replaced each time if there are many.
    #[test]
    fn many_stuck() {
        let (_pool, files) = queues(256, NEVER);
        let (release, starts) = submit_blocked(&files, Read, 200);
        let mut expected = READERS;
        for _ in 0..5 {
            for _ in 0..expected {
                starts.recv_timeout(TIMEOUT).unwrap();
            }
            assert!(starts.recv_timeout(Duration::from_millis(5)).is_err());
            // They are stuck after the second time.
            files.read.look_for_stuck();
            files.read.look_for_stuck();
            expected *= 2;
        }
        drop(release);
        wait_idle(&files.read);
    }

    /// The stuck threads don't slow down the others, and are not kept.
    #[test]
    fn stuck_threads_do_not_count() {
        for &access in ALL {
            let max = access.min_limit();
            let (_pool, files) = queues(256, NEVER);
            let queue = files.queue(access);
            let (release, starts) = submit_blocked(&files, access, max);
            for _ in 0..max {
                starts.recv_timeout(TIMEOUT).unwrap();
            }
            assert!(queue.look_for_stuck());
            assert_eq!(queue.lock().running(), max);
            assert!(queue.look_for_stuck());
            assert_eq!(queue.lock().stuck, max);

            // The watcher isn't needed for these.
            for _ in 0..100 {
                finish_one(&files, access);
            }
            // One of them may have been slow if the CPUs are busy. Then more
            // threads are allowed until there are enough fast ones.
            wait_until(|| {
                finish_one(&files, access);
                wait_until(|| queue.lock().running() == 0);
                queue.lock().limit == max
            });
            let (release2, starts2) = submit_blocked(&files, access, 100);
            for _ in 0..max {
                starts2.recv_timeout(TIMEOUT).unwrap();
            }
            assert!(starts2.recv_timeout(Duration::from_millis(20)).is_err());

            drop((release, release2));
            wait_idle(queue);
        }
    }

    /// The stuck threads are found even if there are always jobs for the pool.
    #[test]
    fn stuck_in_busy_pool() {
        fn next(pool: &AsyncifyPool, stop: Arc<AtomicBool>) {
            let this = pool.clone();
            drop(pool.dispatch(move || {
                thread::sleep(Duration::from_micros(100));
                if !stop.load(Ordering::SeqCst) {
                    next(&this, stop);
                }
            }));
        }

        let (pool, files) = queues(2 * WRITERS + 1, WATCH_INTERVAL);
        let (_release, starts) = submit_blocked(&files, Read, READERS);
        for _ in 0..READERS {
            starts.recv_timeout(TIMEOUT).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        for _ in 0..64 {
            next(&pool, stop.clone());
        }
        let (tx, rx) = unbounded();
        files.submit(Read, move |_| _ = tx.send(()));
        let res = rx.recv_timeout(TIMEOUT);
        stop.store(true, Ordering::SeqCst);
        res.unwrap();
    }

    /// All jobs are done even if no thread can be created for the watcher.
    #[test]
    fn no_watcher() {
        const LIMIT: usize = 2 * WRITERS + 1;
        let (pool, files) = queues(LIMIT, WATCH_INTERVAL);
        // Start all threads of the pool.
        let barrier = Arc::new(std::sync::Barrier::new(LIMIT));
        for _ in 0..LIMIT {
            let barrier = barrier.clone();
            drop(pool.dispatch(move || _ = barrier.wait()));
        }
        let (_release, starts) = submit_blocked(&files, Read, READERS);
        for _ in 0..READERS {
            starts.recv_timeout(TIMEOUT).unwrap();
        }

        super::super::tests::FAIL_TO_SPAWN.set(true);
        let (tx, rx) = unbounded();
        for _ in 0..200 {
            let tx = tx.clone();
            files.submit(Read, move |_| {
                thread::sleep(Duration::from_micros(20));
                _ = tx.send(());
            });
        }
        super::super::tests::FAIL_TO_SPAWN.set(false);
        for _ in 0..200 {
            rx.recv_timeout(TIMEOUT).unwrap();
        }
        assert!(!files.read.lock().watched);
    }

    /// The threads are counted right in whatever epoch their jobs end.
    #[test]
    fn epochs() {
        for epochs in 0..4 {
            let (_pool, files) = queues(256, NEVER);
            let (release, starts) = submit_blocked(&files, Read, READERS);
            for _ in 0..READERS {
                starts.recv_timeout(TIMEOUT).unwrap();
            }
            for _ in 0..epochs {
                files.read.look_for_stuck();
            }
            assert_eq!(files.read.lock().threads(), READERS);
            drop(release);
            wait_idle(&files.read);
        }
    }

    /// The limit grows with slow reads, but not with slow writes. It shrinks
    /// again with fast ones.
    #[test]
    fn slow() {
        for &access in ALL {
            let min = access.min_limit();
            let (_pool, files) = queues(256, NEVER);
            let (open, gate) = unbounded::<()>();
            let running = Arc::new(AtomicUsize::new(0));
            let (tx, rx) = unbounded();
            for _ in 0..200 {
                let (gate, running, tx) = (gate.clone(), running.clone(), tx.clone());
                files.submit(access, move |_| {
                    _ = gate.recv();
                    let n = running.fetch_add(1, Ordering::SeqCst) + 1;
                    thread::sleep(Duration::from_millis(1));
                    running.fetch_sub(1, Ordering::SeqCst);
                    tx.send(n).unwrap();
                });
            }
            drop(open);
            let max = (0..200).map(|_| rx.recv_timeout(TIMEOUT).unwrap()).max();
            match access {
                Read => assert!(max.unwrap() > min * 2),
                _ => assert!(max.unwrap() <= min),
            }
            wait_until(|| {
                finish_one(&files, access);
                files.queue(access).lock().limit == min
            });
        }
    }

    /// Sending a cached file doesn't get more threads, even if it is slow.
    #[cfg(freebsd)]
    #[test]
    fn slow_without_disk() {
        for (access, slow) in [(Read, true), (FileAccess::Send, false)] {
            let start = Instant::now();
            thread::sleep(Duration::from_millis(1));
            assert_eq!(elapsed_of(access, start) > SLOW_READ, slow);
        }
    }

    /// A few slow reads among many fast ones need more threads, too, because
    /// they take most of the time.
    #[test]
    fn mixed() {
        const FAST: Duration = Duration::from_micros(4);
        const SLOW: Duration = Duration::from_micros(120);
        let (_pool, files) = queues(256, NEVER);
        let limit = |access: FileAccess, fast: usize, slow: Duration| {
            let mut state = files.queue(access).lock();
            state.jobs.push_back(Box::new(|_| ()));
            state.limit = access.min_limit();
            for _ in 0..100 {
                assert_eq!(state.adjust(access, slow), access != Write);
                for _ in 0..fast {
                    assert!(!state.adjust(access, FAST));
                }
            }
            state.jobs.clear();
            state.limit
        };
        assert_eq!(limit(Read, 100, SLOW), READERS);
        assert!(limit(Read, 15, SLOW) > 200);
        // A single read which takes very long doesn't matter much.
        assert_eq!(limit(Read, 100, Duration::from_secs(1)), READERS);
        assert_eq!(limit(Write, 0, SLOW), WRITERS);

        // No more threads are needed if nothing waits.
        let mut state = files.read.lock();
        assert!(state.adjust(Read, SLOW));
        assert_eq!(state.limit, READERS);
    }

    /// The threads may be about to leave when a job is submitted.
    #[test]
    fn no_job_is_lost() {
        let (_pool, files) = queues(256, NEVER);
        let (tx, rx) = unbounded();
        for i in 0..3000 {
            let n = i % 13 + 1;
            for _ in 0..n {
                let tx = tx.clone();
                files.submit(Read, move |_| tx.send(()).unwrap());
            }
            for _ in 0..n {
                rx.recv_timeout(TIMEOUT).unwrap();
            }
        }
        wait_idle(&files.read);
    }

    /// Many drivers share a small pool.
    #[test]
    fn shared_pool() {
        const LIMIT: usize = 2 * WRITERS + 1;
        const JOBS: usize = 1000;
        let pool = AsyncifyPool::new(LIMIT, TIMEOUT, Oneshot);
        thread::scope(|s| {
            for _ in 0..LIMIT {
                s.spawn(|| {
                    let files = FileQueues::new(&pool.sender, &pool.workers).unwrap();
                    let (tx, rx) = unbounded();
                    for i in 0..JOBS {
                        if i >= 64 {
                            rx.recv_timeout(TIMEOUT).unwrap();
                        }
                        let tx = tx.clone();
                        files.submit(if i % 2 == 0 { Read } else { Write }, move |_| {
                            let start = Instant::now();
                            while start.elapsed() < Duration::from_micros(5) {}
                            tx.send(()).unwrap();
                        });
                    }
                    for _ in 0..64 {
                        rx.recv_timeout(TIMEOUT).unwrap();
                    }
                });
            }
        });
    }

    /// The jobs of the pool are performed even if there are always more files.
    #[test]
    fn other_jobs() {
        fn next(queue: &Arc<Queue>, stop: Arc<AtomicBool>) {
            let this = queue.clone();
            queue.submit(move |_| {
                if !stop.load(Ordering::SeqCst) {
                    next(&this, stop);
                }
            });
        }

        const LIMIT: usize = 2 * WRITERS + 1;
        let (pool, files) = queues(LIMIT, NEVER);
        // Occupy the threads except for the ones of the queue.
        let (release, blocked) = unbounded::<()>();
        for _ in 0..LIMIT - WRITERS {
            let blocked = blocked.clone();
            drop(pool.dispatch(move || _ = blocked.recv()));
        }
        let stop = Arc::new(AtomicBool::new(false));
        for _ in 0..WRITERS * 4 {
            next(&files.write, stop.clone());
        }
        let (tx, rx) = unbounded();
        drop(pool.dispatch(move || tx.send(()).unwrap()));
        let res = rx.recv_timeout(TIMEOUT);
        stop.store(true, Ordering::SeqCst);
        drop(release);
        res.unwrap();
    }

    /// All jobs fail if there's no thread for them.
    #[test]
    fn no_worker() {
        let (_pool, files) = queues(256, NEVER);
        let (tx, rx) = unbounded();
        let submit = || {
            let tx = tx.clone();
            files.submit(Read, move |worker| tx.send(worker.is_err()).unwrap());
        };
        super::super::tests::FAIL_TO_SPAWN.set(true);
        submit();
        assert!(rx.try_recv().unwrap());

        // The same with jobs in the queue.
        files.read.lock().current = READERS;
        files.read.lock().looking = 1;
        files.read.lock().watched = true;
        for _ in 0..10 {
            submit();
        }
        assert!(rx.is_empty());
        files
            .read
            .run(0, Err(&io::ErrorKind::WouldBlock.into()), None);
        assert_eq!(rx.drain().filter(|failed| *failed).count(), 10);
        files.read.lock().current = 0;
        super::super::tests::FAIL_TO_SPAWN.set(false);

        submit();
        assert!(!rx.recv_timeout(TIMEOUT).unwrap());
    }

    /// The limits are useless for a small pool.
    #[test]
    fn small_pool() {
        for (limit, supported) in [(1, false), (2 * WRITERS, false), (2 * WRITERS + 1, true)] {
            let pool = AsyncifyPool::new(limit, TIMEOUT, Oneshot);
            let files = FileQueues::new(&pool.sender, &pool.workers);
            assert_eq!(files.is_some(), supported);
        }
    }

    /// The watcher doesn't keep the pool alive.
    #[test]
    fn watcher_exits() {
        let (pool, files) = queues(256, WATCH_INTERVAL);
        let (release, _starts) = submit_blocked(&files, Read, 40);
        assert!(files.read.lock().watched);
        let queue = Arc::downgrade(&files.read);
        drop((pool, files, release));
        wait_until(|| queue.strong_count() == 0);
    }
}
