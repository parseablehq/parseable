//! Serializes a stream's staging writes without parking its callers.
//!
//! One caller at a time leads: it holds the stream's writer for a bounded
//! turn and writes what queued up behind it. Callers of `Stream::push` block
//! until their rows are flushed, as before. Callers of `Stream::push_async`
//! await instead, and their turns run on a blocking-pool thread, so a busy
//! stream costs the ingest thread pool nothing but the encoding each caller
//! does for itself before it queues.
//!
//! Admission is one FIFO line for both kinds of caller, bounded by count and
//! by bytes. `pause` closes it for a flush and waits for the admitted pushes,
//! so a flush detaches writers that hold every row accepted before it.
//!
//! No step waits for an async caller's task to be polled: a waiting async
//! job sits in the line itself and is moved on by whichever thread makes
//! room. A blocked thread or a flush therefore never depends on an executor
//! that it may itself be blocking.

use super::*;
use crate::parseable::staging::writer::{DeferredDrop, PreEncodedBatch, is_compressed_batch};
use std::sync::{Condvar, MutexGuard, Weak, mpsc};
use tokio::{runtime::Handle, sync::oneshot};

const MAX_JOBS: usize = 64;
const MAX_BYTES: usize = 64 << 20;
const TURN_JOBS: usize = 8;
const TURN_BYTES: usize = 16 << 20;

const PUSH_QUEUE_MAX_WAITERS_VAR: &str = "P_INGEST_PUSH_QUEUE_MAX_WAITERS";
const PUSH_QUEUE_MAX_WAIT_BYTES_VAR: &str = "P_INGEST_PUSH_QUEUE_MAX_WAIT_BYTES";
/// Default per-stream cap on parked push waiters. Generous enough never to trip
/// under high-concurrency benchmarks (`c4`/`c16`+) while preventing unbounded OOM.
pub const DEFAULT_MAX_WAITERS: usize = 1024;
/// Default per-stream cap on bytes held by parked async waiters (256 MiB).
pub const DEFAULT_MAX_WAIT_BYTES: usize = 256 << 20;

fn resolve_max_waiters() -> usize {
    std::env::var(PUSH_QUEUE_MAX_WAITERS_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_WAITERS)
}

fn resolve_max_wait_bytes() -> usize {
    std::env::var(PUSH_QUEUE_MAX_WAIT_BYTES_VAR)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_WAIT_BYTES)
}

#[derive(Default)]
pub(super) struct PushQueue {
    state: Mutex<State>,
    // Blocked callers waiting in line.
    space: Condvar,
    // Flushes waiting for the admitted pushes to finish.
    idle: Condvar,
}

struct State {
    busy: bool,
    bytes: usize,
    jobs: VecDeque<Job>,
    // Callers the queue has no room for yet, oldest first.
    line: VecDeque<Waiter>,
    // Total bytes held by `Waiter::Async` jobs currently parked in `line`.
    line_bytes: usize,
    max_waiters: usize,
    max_wait_bytes: usize,
    next_waiter: u64,
    // Admitted pushes whose turn has not ended: the leader's own batch and
    // every job queued or being written.
    active: usize,
    // Flushes waiting for `active` to reach zero or detaching writers. No
    // push is admitted meanwhile.
    flushes: usize,
}

impl Default for State {
    fn default() -> Self {
        Self {
            busy: false,
            bytes: 0,
            jobs: VecDeque::new(),
            line: VecDeque::new(),
            line_bytes: 0,
            max_waiters: resolve_max_waiters(),
            max_wait_bytes: resolve_max_wait_bytes(),
            next_waiter: 0,
            active: 0,
            flushes: 0,
        }
    }
}

/// A caller waiting for admission.
enum Waiter {
    /// A thread blocked in `Stream::push`; it admits itself when it reaches
    /// the head of the line.
    Blocking(u64),
    /// The job of a task awaiting `Stream::push_async`, admitted by
    /// `PushQueue::advance`.
    Async(u64, Box<Job>),
}

impl State {
    fn has_capacity(&self, bytes: usize) -> bool {
        self.jobs.len() < MAX_JOBS && bytes <= MAX_BYTES.saturating_sub(self.bytes)
    }

    /// Whether the caller at the head of the line may go ahead. An input
    /// larger than the entire byte budget is admitted once the queue is idle.
    fn admits(&self, bytes: usize) -> bool {
        self.flushes == 0 && ((!self.busy && self.jobs.is_empty()) || self.has_capacity(bytes))
    }

    fn enqueue(&mut self, job: Job) {
        self.active += 1;
        self.bytes += job.bytes;
        self.jobs.push_back(job);
    }

    fn next_waiter(&mut self) -> u64 {
        let id = self.next_waiter;
        self.next_waiter = id.wrapping_add(1);
        id
    }

    /// Whether the blocked caller `id` is at the head of the line.
    fn is_next(&self, id: u64) -> bool {
        matches!(self.line.front(), Some(Waiter::Blocking(head)) if *head == id)
    }

    fn can_wait_blocking(&self) -> bool {
        self.line.len() < self.max_waiters
    }

    fn can_wait_async(&self, bytes: usize) -> bool {
        if self.line.len() >= self.max_waiters {
            return false;
        }
        // Like `admits`, allow a single large batch to park when the wait line
        // is empty so legitimate oversized payloads are not falsely rejected.
        self.line.is_empty() || bytes <= self.max_wait_bytes.saturating_sub(self.line_bytes)
    }

    /// Admits the async jobs at the head of the line while there is room.
    /// Stops at a blocked caller, who admits itself. Whoever calls this
    /// makes sure the queue has a leader afterwards.
    fn advance(&mut self) {
        while let Some(Waiter::Async(_, job)) = self.line.front() {
            if !self.admits(job.bytes) {
                return;
            }
            if let Some(Waiter::Async(_, job)) = self.line.pop_front() {
                self.line_bytes = self.line_bytes.saturating_sub(job.bytes);
                self.enqueue(*job);
            }
        }
    }

    /// Takes the lead of an idle queue for the async job at its head and
    /// returns what its drainer needs. `None` when the queue has a leader
    /// or nothing to write.
    fn take_lead(&mut self, dead: &mut Vec<Job>) -> Option<(Arc<Stream>, Handle)> {
        if self.busy {
            return None;
        }
        while let Some(job) = self.jobs.front() {
            if let Some(lead) = job.reply.lead() {
                self.busy = true;
                return Some(lead);
            }
            dead.extend(self.pop_dead());
            self.advance();
        }
        None
    }

    /// Removes the job at the head of the queue, which nobody can lead for.
    fn pop_dead(&mut self) -> Option<Job> {
        let job = self.jobs.pop_front()?;
        self.bytes -= job.bytes;
        self.active = self.active.saturating_sub(1);
        Some(job)
    }
}

enum Signal {
    Lead,
    Done(Result<(), StagingError>),
}

/// How a queued caller hears about its batch.
enum Reply {
    /// A thread blocked in `Stream::push`. It also leads the turn that
    /// starts with its job.
    Blocking(mpsc::Sender<Signal>),
    /// A task awaiting `Stream::push_async`. Its turn is led by a drainer
    /// on the blocking pool of `lead`'s runtime.
    Async {
        done: oneshot::Sender<Result<(), StagingError>>,
        lead: Lead,
    },
}

impl Reply {
    fn done(self, result: Result<(), StagingError>) {
        match self {
            Reply::Blocking(reply) => {
                let _ = reply.send(Signal::Done(result));
            }
            Reply::Async { done, .. } => {
                let _ = done.send(result);
            }
        }
    }

    /// The stream and runtime of a drainer for this job, when it is async
    /// and its stream is still alive.
    fn lead(&self) -> Option<(Arc<Stream>, Handle)> {
        match self {
            Reply::Blocking(_) => None,
            Reply::Async { lead, .. } => lead
                .stream
                .upgrade()
                .map(|stream| (stream, lead.runtime.clone())),
        }
    }
}

/// What a leader needs to start a drainer for an async job: the queue holds
/// no reference to its own stream.
struct Lead {
    stream: Weak<Stream>,
    runtime: Handle,
}

struct Job {
    disk: Option<String>,
    key: String,
    record: RecordBatch,
    preencoded: Option<PreEncodedBatch>,
    timestamp: NaiveDateTime,
    bytes: usize,
    // Written uncompressed, where the message framing outweighs the rows:
    // such jobs share one message with their neighbours.
    small: bool,
    reply: Reply,
}

impl Job {
    fn new(
        disk: Option<String>,
        key: &str,
        record: &RecordBatch,
        preencoded: Option<PreEncodedBatch>,
        timestamp: NaiveDateTime,
        bytes: usize,
        reply: Reply,
    ) -> Self {
        Self {
            disk,
            key: key.to_owned(),
            small: preencoded.is_none() && !is_compressed_batch(record),
            record: record.clone(),
            preencoded,
            timestamp,
            bytes,
            reply,
        }
    }

    fn compatible(&self, next: &Self) -> bool {
        self.disk == next.disk
            && self.key == next.key
            && self.record.schema_ref() == next.record.schema_ref()
    }

    /// Whether `next` is written in the same message as this job. Only small
    /// batches are copied together; a compressed batch is its own message,
    /// usually encoded by its caller already.
    fn combines_with(&self, next: &Self) -> bool {
        self.small && next.small && self.compatible(next)
    }
}

/// Queue memory held by a job: its arrays and its encoded message.
fn job_bytes(record: &RecordBatch, preencoded: Option<&PreEncodedBatch>) -> usize {
    record
        .get_array_memory_size()
        .saturating_add(preencoded.map_or(0, PreEncodedBatch::len))
}

/// A batch of a turn, as `Stream::write_pushes` takes it.
pub(super) struct PendingPush<'a> {
    pub(super) disk: Option<&'a str>,
    pub(super) key: &'a str,
    pub(super) record: &'a RecordBatch,
    pub(super) preencoded: Option<&'a PreEncodedBatch>,
    pub(super) timestamp: NaiveDateTime,
}

// Hand off to a queued caller after every bounded turn, including on unwind.
struct Turn<'a> {
    queue: &'a PushQueue,
    // Admitted pushes this turn finishes.
    taken: usize,
    released: bool,
}

impl<'a> Turn<'a> {
    fn new(queue: &'a PushQueue, taken: usize) -> Self {
        Self {
            queue,
            taken,
            released: false,
        }
    }

    /// Ends the turn and passes the lead to whoever queued first: a blocked
    /// caller leads its own turn, an async job gets a drainer. Returns `true`
    /// when the caller is a drainer and keeps the lead for the next turn.
    fn release(&mut self, drainer: bool) -> bool {
        enum Next {
            Handed,
            Kept,
            Drainer(Arc<Stream>, Handle),
            Idle,
        }
        if std::mem::replace(&mut self.released, true) {
            return false;
        }
        let queue = self.queue;
        // Jobs nobody can answer or lead for; freed after the lock.
        let mut dead = Vec::new();
        let mut state = queue.lock();
        state.active = state.active.saturating_sub(self.taken);
        let next = loop {
            // An empty queue is idle for the waiter at the head of the line,
            // which lets an input over the byte budget in.
            state.busy = !state.jobs.is_empty();
            state.advance();
            let lead = match state.jobs.front().map(|job| &job.reply) {
                None => break Next::Idle,
                Some(Reply::Blocking(reply)) => {
                    if reply.send(Signal::Lead).is_ok() {
                        break Next::Handed;
                    }
                    None
                }
                Some(Reply::Async { .. }) if drainer => break Next::Kept,
                Some(reply) => reply.lead(),
            };
            if let Some((stream, runtime)) = lead {
                break Next::Drainer(stream, runtime);
            }
            dead.extend(state.pop_dead());
        };
        state.busy = !matches!(next, Next::Idle);
        let idle = state.active == 0;
        drop(state);
        queue.space.notify_all();
        if idle {
            queue.idle.notify_all();
        }
        drop(dead);
        match next {
            Next::Kept => true,
            Next::Drainer(stream, runtime) => {
                spawn_drainer(stream, &runtime);
                false
            }
            Next::Handed | Next::Idle => false,
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.release(false);
    }
}

/// An async caller's place in the line. Dropped while still waiting, when
/// its future is cancelled, it takes its job out of the line: the batch is
/// not written and the callers behind it move up.
struct Parked<'a> {
    queue: &'a PushQueue,
    id: u64,
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        let mut state = self.queue.lock();
        let position = state
            .line
            .iter()
            .position(|waiter| matches!(waiter, Waiter::Async(id, _) if *id == self.id));
        // Already admitted, or answered: nothing to take back.
        let Some(waiter) = position.and_then(|position| state.line.remove(position)) else {
            return;
        };
        if let Waiter::Async(_, ref job) = waiter {
            state.line_bytes = state.line_bytes.saturating_sub(job.bytes);
        }
        self.queue.admit_waiters(state);
        drop(waiter);
    }
}

/// The lead of the queue, on its way to a blocking-pool thread.
struct Drainer(Option<Arc<Stream>>);

impl Drainer {
    fn run(mut self) {
        if let Some(stream) = self.0.take() {
            stream.drain_turns();
        }
    }
}

impl Drop for Drainer {
    fn drop(&mut self) {
        // A runtime that is shutting down drops the task without running it.
        // The lead must not be lost with it: drain on the dropping thread.
        if let Some(stream) = self.0.take() {
            stream.drain_turns();
        }
    }
}

/// Starts leading turns for the async jobs at the head of the queue. The
/// caller must have set `busy` for it and must not hold the queue's state.
fn spawn_drainer(stream: Arc<Stream>, runtime: &Handle) {
    let drainer = Drainer(Some(stream));
    drop(runtime.spawn_blocking(move || drainer.run()));
}

/// Holds admission closed for a flush. See `PushQueue::pause`.
pub(super) struct Paused<'a>(&'a PushQueue);

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.flushes -= 1;
        self.0.admit_waiters(state);
    }
}

impl Stream {
    pub(super) fn combined_push(
        &self,
        disk: Option<String>,
        key: &str,
        record: &RecordBatch,
        preencoded: Option<PreEncodedBatch>,
        timestamp: NaiveDateTime,
    ) -> Result<(), StagingError> {
        let queue = &self.push_queue;
        // Declared before any turn, so that cached batches a write evicts are
        // freed after the turn has passed the writer on.
        let mut deferred = DeferredDrop::default();
        let mut state = queue.lock();
        let waiting = !state.line.is_empty();
        let bytes = if state.busy || waiting || state.flushes > 0 {
            job_bytes(record, preencoded.as_ref())
        } else {
            0
        };
        if waiting || !state.admits(bytes) {
            if !state.can_wait_blocking() {
                let limit = state.max_waiters;
                drop(state);
                return Err(StagingError::Overloaded(format!(
                    "push queue waiter limit reached ({limit} waiters)"
                )));
            }
            // Admit backpressured callers in order. An input larger than the
            // entire byte budget must eventually get an idle, direct turn.
            let id = state.next_waiter();
            state.line.push_back(Waiter::Blocking(id));
            while !(state.is_next(id) && state.admits(bytes)) {
                state = queue
                    .space
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            state.line.pop_front();
        }
        if !state.busy {
            state.busy = true;
            state.active += 1;
            // Whoever waited behind this caller queues behind its turn.
            state.advance();
            drop(state);
            queue.space.notify_all();
            let _turn = Turn::new(queue, 1);
            return self.write_push(
                disk.as_deref(),
                key,
                record,
                preencoded.as_ref(),
                timestamp,
                &mut deferred,
            );
        }
        let (reply, result) = mpsc::channel();
        state.enqueue(Job::new(
            disk,
            key,
            record,
            preencoded,
            timestamp,
            bytes,
            Reply::Blocking(reply),
        ));
        state.advance();
        drop(state);
        queue.space.notify_all();
        loop {
            match result
                .recv()
                .map_err(|_| std::io::Error::other("push worker terminated"))?
            {
                Signal::Done(result) => return result,
                Signal::Lead => {
                    let mut turn = Turn::new(queue, 0);
                    let jobs = queue.take_turn(&mut turn);
                    self.write_turn(jobs, &mut deferred);
                }
            }
        }
    }

    /// `combined_push` for async callers: waits for admission and for the
    /// write without blocking a thread. The batch is always queued, and
    /// written by a drainer on the blocking pool.
    ///
    /// Dropping the future while its job still waits in line takes the job
    /// back: nothing is written. Once admitted to the queue the batch is
    /// written whether or not anyone still awaits it.
    pub(super) async fn combined_push_async(
        self: &Arc<Self>,
        disk: Option<String>,
        key: &str,
        record: &RecordBatch,
        preencoded: Option<PreEncodedBatch>,
        timestamp: NaiveDateTime,
    ) -> Result<(), StagingError> {
        let queue = &self.push_queue;
        let bytes = job_bytes(record, preencoded.as_ref());
        let runtime =
            Handle::try_current().unwrap_or_else(|_| FLUSH_AND_CONVERT_RUNTIME.handle().clone());
        let (reply, result) = oneshot::channel();
        let job = Job::new(
            disk,
            key,
            record,
            preencoded,
            timestamp,
            bytes,
            Reply::Async {
                done: reply,
                lead: Lead {
                    stream: Arc::downgrade(self),
                    runtime: runtime.clone(),
                },
            },
        );
        let parked = {
            let mut state = queue.lock();
            if state.line.is_empty() && state.admits(bytes) {
                // Queueing and taking the lead are one step: from here the
                // batch is written without this task.
                state.enqueue(job);
                let lead = !std::mem::replace(&mut state.busy, true);
                drop(state);
                if lead {
                    spawn_drainer(Arc::clone(self), &runtime);
                }
                None
            } else {
                if !state.can_wait_async(bytes) {
                    let max_waiters = state.max_waiters;
                    let max_wait_bytes = state.max_wait_bytes;
                    let current_waiters = state.line.len();
                    let current_wait_bytes = state.line_bytes;
                    drop(state);
                    return Err(StagingError::Overloaded(format!(
                        "push queue overloaded ({current_waiters}/{max_waiters} waiters, {current_wait_bytes}/{max_wait_bytes} bytes)"
                    )));
                }
                // The job waits in line on its own. Leaders, flushes and
                // other callers move it on; this task only awaits the answer.
                let id = state.next_waiter();
                state.line_bytes = state.line_bytes.saturating_add(bytes);
                state.line.push_back(Waiter::Async(id, Box::new(job)));
                Some(Parked { queue, id })
            }
        };
        let result = result.await;
        // Answered, so no longer in line: nothing to take back.
        std::mem::forget(parked);
        result.map_err(|_| std::io::Error::other("push worker terminated"))?
    }

    /// Leads turns while async jobs head the queue. Runs on a blocking-pool
    /// thread; ends when the queue is empty or a blocked caller takes over.
    fn drain_turns(&self) {
        let queue = &self.push_queue;
        loop {
            let mut deferred = DeferredDrop::default();
            let mut turn = Turn::new(queue, 0);
            let jobs = queue.take_turn(&mut turn);
            self.write_turn(jobs, &mut deferred);
            if !turn.release(true) {
                return;
            }
        }
    }

    /// Writes a turn's jobs under one hold of the writer lock, each staging
    /// file flushed once, and answers every caller after that flush.
    fn write_turn(&self, jobs: Vec<Job>, deferred: &mut DeferredDrop) {
        // Runs of small jobs for the same file and schema become one batch.
        let mut units: Vec<(std::ops::Range<usize>, Option<RecordBatch>)> =
            Vec::with_capacity(jobs.len());
        let mut start = 0;
        for run in jobs.chunk_by(Job::combines_with) {
            let end = start + run.len();
            let combined = (run.len() > 1)
                .then(|| {
                    arrow::compute::concat_batches(
                        run[0].record.schema_ref(),
                        run.iter().map(|job| &job.record),
                    )
                    .ok()
                })
                .flatten();
            if combined.is_some() || run.len() == 1 {
                units.push((start..end, combined));
            } else {
                // Concatenation failed (e.g. dictionary key or offset
                // overflow): write each batch on its own so innocent callers
                // succeed.
                units.extend((start..end).map(|index| (index..index + 1, None)));
            }
            start = end;
        }
        let pushes = units
            .iter()
            .map(|(range, combined)| {
                let first = &jobs[range.start];
                PendingPush {
                    disk: first.disk.as_deref(),
                    key: &first.key,
                    record: combined.as_ref().unwrap_or(&first.record),
                    preencoded: match combined {
                        Some(_) => None,
                        None => first.preencoded.as_ref(),
                    },
                    timestamp: first.timestamp,
                }
            })
            .collect::<Vec<_>>();
        let results = self.write_pushes(&pushes, deferred);
        drop(pushes);
        let mut jobs = jobs.into_iter();
        for ((range, _), result) in units.into_iter().zip(results) {
            if range.len() == 1 {
                if let Some(job) = jobs.next() {
                    job.reply.done(result);
                }
                continue;
            }
            let result = result.map_err(Arc::new);
            for job in jobs.by_ref().take(range.len()) {
                job.reply
                    .done(result.clone().map_err(StagingError::CombinedPush));
            }
        }
    }
}

impl PushQueue {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets the line move after a change that may have made room: admits
    /// async jobs, starts a drainer if the queue was idle, and wakes the
    /// blocked callers to look for themselves.
    fn admit_waiters(&self, mut state: MutexGuard<'_, State>) {
        let mut dead = Vec::new();
        state.advance();
        let lead = state.take_lead(&mut dead);
        let idle = state.active == 0;
        drop(state);
        self.space.notify_all();
        if idle {
            self.idle.notify_all();
        }
        drop(dead);
        if let Some((stream, runtime)) = lead {
            spawn_drainer(stream, &runtime);
        }
    }

    /// Closes admission and waits until every admitted push has been written
    /// and flushed, for a flush to detach writers. Pushes arriving meanwhile
    /// wait in line and are admitted, in order, when the guard is dropped.
    ///
    /// Waiting never depends on a push's own thread or task making progress:
    /// blocked callers lead their turns themselves and async jobs are written
    /// by drainers, so a flush may run on any thread, including one that
    /// polls the futures of pending async pushes.
    pub(super) fn pause(&self) -> Paused<'_> {
        let mut state = self.lock();
        state.flushes += 1;
        while state.active > 0 {
            state = self
                .idle
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        Paused(self)
    }

    fn take_turn(&self, turn: &mut Turn<'_>) -> Vec<Job> {
        let mut state = self.lock();
        let mut jobs = Vec::with_capacity(TURN_JOBS);
        let mut bytes = 0;
        while let Some(next) = state.jobs.front() {
            if !jobs.is_empty() && (jobs.len() == TURN_JOBS || bytes + next.bytes > TURN_BYTES) {
                break;
            }
            let job = state.jobs.pop_front().unwrap();
            bytes += job.bytes;
            jobs.push(job);
        }
        state.bytes -= bytes;
        turn.taken += jobs.len();
        // The turn made room: let the line move up behind it.
        state.advance();
        let has_waiters = !state.line.is_empty();
        drop(state);
        if has_waiters {
            self.space.notify_all();
        }
        jobs
    }
}

#[cfg(test)]
impl PushQueue {
    pub(super) fn queued(&self) -> usize {
        self.lock().jobs.len()
    }

    pub(super) fn set_wait_limits(&self, max_waiters: usize, max_wait_bytes: usize) {
        let mut state = self.lock();
        state.max_waiters = max_waiters;
        state.max_wait_bytes = max_wait_bytes;
    }

    pub(super) fn line_stats(&self) -> (usize, usize) {
        let state = self.lock();
        (state.line.len(), state.line_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parseable::staging::{StagingMemoryBudget, writer::MemWriter};
    use arrow_array::Int32Array;
    use arrow_schema::{DataType, Field};
    use std::{
        future::Future,
        pin::Pin,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    const WAIT: Duration = Duration::from_secs(60);

    fn job(bytes: usize) -> Job {
        Job {
            bytes,
            disk: None,
            key: String::new(),
            record: RecordBatch::new_empty(Arc::new(Schema::empty())),
            preencoded: None,
            small: true,
            timestamp: DateTime::<Utc>::UNIX_EPOCH.naive_utc(),
            reply: Reply::Blocking(mpsc::channel().0),
        }
    }

    /// One turn's jobs, leaving the queue as the turn found it otherwise.
    fn take(queue: &PushQueue) -> Vec<Job> {
        let mut turn = Turn::new(queue, 0);
        let jobs = queue.take_turn(&mut turn);
        turn.released = true;
        jobs
    }

    #[test]
    fn admission_and_turns_bound_count_and_bytes_independently() {
        let queue = PushQueue::default();
        let mut state = queue.state.lock().unwrap();
        assert!(!state.has_capacity(MAX_BYTES + 1));
        for _ in 0..MAX_JOBS {
            state.jobs.push_back(job(1));
            state.bytes += 1;
        }
        assert!(!state.has_capacity(1));
        drop(state);
        assert_eq!(take(&queue).len(), TURN_JOBS);
        let mut state = queue.state.lock().unwrap();
        assert!(state.has_capacity(1));
        assert_eq!(state.bytes, MAX_JOBS - TURN_JOBS);
        state.jobs.clear();
        state.bytes = MAX_BYTES;
        state
            .jobs
            .extend([job(TURN_BYTES - 1), job(2), job(MAX_BYTES - TURN_BYTES - 1)]);
        assert!(!state.has_capacity(1));
        drop(state);
        assert_eq!(take(&queue).len(), 1);
        assert_eq!(take(&queue).len(), 1);
        assert_eq!(take(&queue).len(), 1);
        assert_eq!(queue.state.lock().unwrap().bytes, 0);
    }

    #[test]
    fn admission_is_closed_while_a_flush_waits_and_oversized_input_needs_an_idle_queue() {
        let mut state = State::default();
        assert!(state.admits(MAX_BYTES * 2));
        state.busy = true;
        assert!(state.admits(MAX_BYTES));
        assert!(!state.admits(MAX_BYTES + 1));
        // An oversized job admitted to an idle queue leaves no room, and no
        // underflow, for the next.
        state.bytes = MAX_BYTES * 2;
        assert!(!state.admits(1));
        state.bytes = 0;
        state.flushes = 1;
        assert!(!state.admits(0));
        state.busy = false;
        assert!(!state.admits(0));
    }

    #[test]
    fn the_line_admits_async_jobs_in_order_and_stops_at_a_blocked_caller() {
        let mut state = State {
            busy: true,
            ..Default::default()
        };
        let first = state.next_waiter();
        state.line.push_back(Waiter::Async(first, Box::new(job(1))));
        let second = state.next_waiter();
        state
            .line
            .push_back(Waiter::Async(second, Box::new(job(MAX_BYTES))));
        let blocked = state.next_waiter();
        state.line.push_back(Waiter::Blocking(blocked));
        let last = state.next_waiter();
        state.line.push_back(Waiter::Async(last, Box::new(job(1))));

        // The second job does not fit behind the first: nobody overtakes it.
        state.advance();
        assert_eq!((state.jobs.len(), state.line.len()), (1, 3));
        assert_eq!((state.active, state.bytes), (1, 1));
        assert!(!state.is_next(blocked));
        // Room again: it goes in, and the blocked caller is next.
        state.bytes = 0;
        state.advance();
        assert_eq!((state.jobs.len(), state.line.len()), (2, 2));
        assert!(state.is_next(blocked));
        // Async jobs behind a blocked caller wait for it to admit itself.
        state.bytes = 0;
        state.advance();
        assert_eq!(state.line.len(), 2);
        state.line.pop_front();
        state.advance();
        assert!(state.line.is_empty());
        assert_eq!((state.jobs.len(), state.active), (3, 3));
    }

    fn stream(dir: &tempfile::TempDir, name: &str) -> StreamRef {
        Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_owned(),
                ..Default::default()
            }),
            name,
            LogStreamMetadata::default(),
            None,
            &None,
        )
    }

    /// Gives the stream its own memory staging budget.
    fn budgeted(stream: &Stream, limit: usize) -> Arc<StagingMemoryBudget> {
        let budget = StagingMemoryBudget::new(limit);
        stream.writer.lock().unwrap().mem = Some(MemWriter::with_budget(Arc::clone(&budget)));
        budget
    }

    fn id_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn ids(schema: &Arc<Schema>, ids: std::ops::Range<i32>) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(ids))],
        )
        .unwrap()
    }

    /// One minute for every push, so they share a staging file.
    fn minute() -> NaiveDateTime {
        DateTime::parse_from_rfc3339("2020-01-02T12:34:30Z")
            .unwrap()
            .naive_utc()
    }

    fn ids_of(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(batch.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    /// The record batch messages of the stream's sealed staging files.
    fn sealed_frames(stream: &Stream) -> Vec<RecordBatch> {
        // Oldest first.
        stream
            .arrow_files()
            .into_iter()
            .flat_map(|path| {
                arrow_ipc::reader::StreamReader::try_new(File::open(path).unwrap(), None)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
            .collect()
    }

    fn sealed_ids(stream: &Stream) -> Vec<i32> {
        sealed_frames(stream).iter().flat_map(ids_of).collect()
    }

    fn until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    type Push<'a> = Pin<Box<dyn Future<Output = Result<(), StagingError>> + 'a>>;

    /// An async push of `batch`, encoded ahead as an ingest handler would.
    fn push_async<'a>(stream: &'a StreamRef, batch: &'a RecordBatch) -> Push<'a> {
        static NO_PARTITION: Lazy<HashMap<String, String>> = Lazy::new(HashMap::new);
        let preencoded = stream.preencode_for_push(batch, StreamType::UserDefined);
        Box::pin(stream.push_async(
            "key",
            batch,
            preencoded,
            minute(),
            &NO_PARTITION,
            StreamType::UserDefined,
        ))
    }

    /// Polls a push once, as an executor with nothing else to do would.
    fn is_pending(push: &mut Push<'_>) -> bool {
        let mut context = std::task::Context::from_waker(futures::task::noop_waker_ref());
        push.as_mut().poll(&mut context).is_pending()
    }

    fn push_blocking(stream: &Stream, batch: &RecordBatch) -> Result<(), StagingError> {
        stream.push(
            "key",
            batch,
            minute(),
            &HashMap::new(),
            StreamType::UserDefined,
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_pushes_wait_as_futures_and_large_batches_are_written_as_encoded() {
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "async-queue");
        let schema = id_schema();
        let batches = (0..32)
            .map(|i| ids(&schema, i * 200..(i + 1) * 200))
            .collect::<Vec<_>>();
        // With the writer held, the one drainer blocks on it and every other
        // push is a queued job: 32 callers, one executor thread, none parked.
        let writer = stream.writer.lock().unwrap();
        let mut pushes = batches
            .iter()
            .map(|batch| push_async(&stream, batch))
            .collect::<Vec<_>>();
        for push in &mut pushes {
            assert!(is_pending(push));
        }
        until("the drainer's first turn", || {
            let state = stream.push_queue.lock();
            state.busy && state.active == 32 && state.jobs.len() < 32
        });
        // A second look changes nothing: they are waiting, not spinning.
        for push in &mut pushes {
            assert!(is_pending(push));
        }
        drop(writer);
        for push in pushes {
            tokio::time::timeout(WAIT, push).await.unwrap().unwrap();
        }
        // Answers go out before the last turn ends.
        until("an idle queue", || !stream.push_queue.lock().busy);
        {
            let state = stream.push_queue.lock();
            assert_eq!((state.active, state.bytes, state.jobs.len()), (0, 0, 0));
        }
        // A handful of turns flushed the file, not one flush per push.
        let flushes = stream
            .writer
            .lock()
            .unwrap()
            .disk
            .values()
            .map(|disk| disk.flush_count())
            .sum::<usize>();
        assert!(
            (2..=1 + 32usize.div_ceil(TURN_JOBS)).contains(&flushes),
            "{flushes}"
        );

        stream.flush(true).unwrap();
        // In admission order, and one message per push: batches this size
        // arrive encoded and are never concatenated.
        assert_eq!(sealed_frames(&stream), batches);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_backpressure_is_bounded_and_fifo_and_survives_cancelled_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "async-backpressure");
        let schema = id_schema();
        let batches = (0..200).map(|i| ids(&schema, i..i + 1)).collect::<Vec<_>>();
        let writer = stream.writer.lock().unwrap();
        let mut pushes = batches
            .iter()
            .map(|batch| Some(push_async(&stream, batch)))
            .collect::<Vec<_>>();
        let poll_all = |pushes: &mut Vec<Option<Push<'_>>>| {
            for push in pushes.iter_mut().flatten() {
                assert!(is_pending(push));
                assert!(stream.push_queue.queued() <= MAX_JOBS);
            }
        };
        poll_all(&mut pushes);
        // The drainer takes one turn and blocks on the writer. The queue
        // refills to its bound from the line, with no task polled for it,
        // and everyone else keeps waiting.
        until("a full queue behind the drainer", || {
            let state = stream.push_queue.lock();
            assert!(state.jobs.len() <= MAX_JOBS);
            state.jobs.len() == MAX_JOBS && state.active > MAX_JOBS
        });
        poll_all(&mut pushes);
        let admitted = {
            let state = stream.push_queue.lock();
            assert!(state.active <= MAX_JOBS + TURN_JOBS);
            assert!(state.bytes <= MAX_BYTES);
            assert_eq!(state.line.len(), batches.len() - state.active);
            state.active
        };
        // Cancel every other waiter, including the head of the line.
        let mut expected = Vec::new();
        for (index, push) in pushes.iter_mut().enumerate() {
            if index >= admitted && (index - admitted) % 2 == 0 {
                *push = None;
            } else {
                expected.push(index as i32);
            }
        }
        drop(writer);
        for push in pushes.into_iter().flatten() {
            tokio::time::timeout(WAIT, push).await.unwrap().unwrap();
        }
        until("an idle queue", || !stream.push_queue.lock().busy);
        {
            let state = stream.push_queue.lock();
            assert_eq!((state.active, state.bytes, state.jobs.len()), (0, 0, 0));
            assert!(state.line.is_empty());
        }
        stream.flush(true).unwrap();
        // Every push that stayed was written exactly once, in line order;
        // small batches shared messages along the way.
        assert_eq!(sealed_ids(&stream), expected);
        assert!(sealed_frames(&stream).len() < expected.len());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn flush_waits_for_admitted_pushes_and_holds_back_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "flush-gate");
        let schema = id_schema();
        let (first, second, third) = (
            ids(&schema, 0..300),
            ids(&schema, 300..600),
            ids(&schema, 600..900),
        );
        let writer = stream.writer.lock().unwrap();
        let mut admitted = push_async(&stream, &first);
        assert!(is_pending(&mut admitted));
        until("the drainer", || stream.push_queue.queued() == 0);

        // The flush runs on its own thread and must wait for `first`. This
        // thread, the only one that polls the pushes, polls none of them
        // again until the flush is through.
        let flushed = Arc::new(AtomicBool::new(false));
        let flusher = {
            let (stream, flushed) = (stream.clone(), flushed.clone());
            std::thread::spawn(move || {
                stream.flush(true).unwrap();
                flushed.store(true, Ordering::Release);
                sealed_ids(&stream)
            })
        };
        until("the flush to close admission", || {
            stream.push_queue.lock().flushes == 1
        });
        // Pushes arriving now, async and blocking, line up behind it.
        let mut later = push_async(&stream, &second);
        assert!(is_pending(&mut later));
        let blocked = {
            let (stream, third) = (stream.clone(), third.clone());
            std::thread::spawn(move || push_blocking(&stream, &third))
        };
        until("both later pushes in line", || {
            stream.push_queue.lock().line.len() == 2
        });
        {
            let state = stream.push_queue.lock();
            assert_eq!((state.active, state.jobs.len()), (1, 0));
        }
        assert!(!flushed.load(Ordering::Acquire));

        drop(writer);
        // The detached file holds exactly what was admitted before the flush.
        assert_eq!(flusher.join().unwrap(), (0..300).collect::<Vec<_>>());
        // Both later pushes get through with no task polled: the blocked
        // caller stood behind the async one in line.
        blocked.join().unwrap().unwrap();
        tokio::time::timeout(WAIT, admitted).await.unwrap().unwrap();
        tokio::time::timeout(WAIT, later).await.unwrap().unwrap();
        stream.flush(true).unwrap();
        // Two files now, listed by modification time: compare the rows.
        assert_eq!(stream.arrow_files().len(), 2);
        let mut sealed = sealed_ids(&stream);
        sealed.sort_unstable();
        assert!(sealed == (0..900).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_lead_passes_between_blocked_callers_and_drainers() {
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "handoff");
        let schema = id_schema();
        let batches = (0..5)
            .map(|i| ids(&schema, i * 150..(i + 1) * 150))
            .collect::<Vec<_>>();
        let blocking = |index: usize| {
            let (stream, batch) = (stream.clone(), batches[index].clone());
            std::thread::spawn(move || push_blocking(&stream, &batch))
        };

        // A blocked caller leads with an async job queued behind it: when
        // its turn ends the lead goes to a drainer it starts.
        let writer = stream.writer.lock().unwrap();
        let leader = blocking(0);
        until("the direct leader", || stream.push_queue.lock().busy);
        let mut behind_leader = push_async(&stream, &batches[1]);
        assert!(is_pending(&mut behind_leader));
        assert_eq!(stream.push_queue.queued(), 1);
        drop(writer);
        leader.join().unwrap().unwrap();
        tokio::time::timeout(WAIT, behind_leader)
            .await
            .unwrap()
            .unwrap();
        until("an idle queue", || !stream.push_queue.lock().busy);

        // A drainer leads with a blocked caller queued behind it, and async
        // jobs behind that: the drainer hands over and the blocked caller
        // writes the async jobs of its turn.
        let writer = stream.writer.lock().unwrap();
        let mut ahead = push_async(&stream, &batches[2]);
        assert!(is_pending(&mut ahead));
        until("the drainer's turn", || stream.push_queue.queued() == 0);
        let follower = blocking(3);
        until("the blocked follower", || stream.push_queue.queued() == 1);
        let mut behind_follower = push_async(&stream, &batches[4]);
        assert!(is_pending(&mut behind_follower));
        assert_eq!(stream.push_queue.queued(), 2);
        drop(writer);
        follower.join().unwrap().unwrap();
        tokio::time::timeout(WAIT, ahead).await.unwrap().unwrap();
        tokio::time::timeout(WAIT, behind_follower)
            .await
            .unwrap()
            .unwrap();
        until("an idle queue", || !stream.push_queue.lock().busy);

        stream.flush(true).unwrap();
        assert_eq!(sealed_frames(&stream), batches);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_drainer_dropped_unrun_still_drains() {
        // A runtime that is shutting down drops blocking tasks unrun. The
        // lead they carry must not be lost with them.
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "dropped-drainer");
        let schema = id_schema();
        let batch = ids(&schema, 0..120);
        let (reply, result) = oneshot::channel();
        {
            let mut state = stream.push_queue.lock();
            state.busy = true;
            state.active += 1;
            state.jobs.push_back(Job::new(
                Some(stream.filename_by_partition("key", minute(), &HashMap::new())),
                "key",
                &batch,
                None,
                minute(),
                0,
                Reply::Async {
                    done: reply,
                    lead: Lead {
                        stream: Arc::downgrade(&stream),
                        runtime: Handle::current(),
                    },
                },
            ));
        }
        drop(Drainer(Some(stream.clone())));
        result.await.unwrap().unwrap();
        assert!(!stream.push_queue.lock().busy);
        stream.flush(true).unwrap();
        assert_eq!(sealed_ids(&stream), (0..120).collect::<Vec<_>>());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_async_and_blocking_pushes_with_flushes_keep_every_row_once() {
        const ASYNC_TASKS: i32 = 8;
        const BLOCKING_THREADS: i32 = 6;
        const PUSHES: i32 = 60;
        const SPAN: i32 = 1000;
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "stress");
        // Small enough that the cache keeps evicting under the pushes.
        let budget = budgeted(&stream, 48 * 1024);
        let schema = id_schema();
        // Pusher `p` owns ids [p * PUSHES * SPAN ..): small batches that are
        // combined and large ones that arrive encoded, interleaved.
        let batch = move |schema: &Arc<Schema>, pusher: i32, push: i32| {
            let start = (pusher * PUSHES + push) * SPAN;
            let rows = [1, 150, 7, 900, 99, 100][(push % 6) as usize];
            ids(schema, start..start + rows)
        };
        let mut expected = (0..ASYNC_TASKS + BLOCKING_THREADS)
            .flat_map(|pusher| (0..PUSHES).map(move |push| (pusher, push)))
            .flat_map(|(pusher, push)| ids_of(&batch(&schema, pusher, push)))
            .collect::<Vec<_>>();
        expected.sort_unstable();

        let done = Arc::new(AtomicBool::new(false));
        let flushes = Arc::new(AtomicUsize::new(0));
        let background = [true, false].map(|flusher| {
            let (stream, done, flushes) = (stream.clone(), done.clone(), flushes.clone());
            std::thread::spawn(move || {
                while !done.load(Ordering::Acquire) {
                    if flusher {
                        stream.flush(true).unwrap();
                        flushes.fetch_add(1, Ordering::AcqRel);
                    } else {
                        stream.evict_staging_memory();
                    }
                    std::thread::sleep(Duration::from_micros(300));
                }
            })
        });
        // Spawned tasks: the futures are `Send`, and polled on any worker.
        let tasks = (0..ASYNC_TASKS)
            .map(|pusher| {
                let (stream, schema) = (stream.clone(), schema.clone());
                tokio::spawn(async move {
                    for push in 0..PUSHES {
                        let record = batch(&schema, pusher, push);
                        let preencoded =
                            stream.preencode_for_push(&record, StreamType::UserDefined);
                        stream
                            .push_async(
                                "key",
                                &record,
                                preencoded,
                                minute(),
                                &HashMap::new(),
                                StreamType::UserDefined,
                            )
                            .await
                            .unwrap();
                    }
                })
            })
            .collect::<Vec<_>>();
        let threads = (ASYNC_TASKS..ASYNC_TASKS + BLOCKING_THREADS)
            .map(|pusher| {
                let (stream, schema) = (stream.clone(), schema.clone());
                std::thread::spawn(move || {
                    for push in 0..PUSHES {
                        push_blocking(&stream, &batch(&schema, pusher, push)).unwrap();
                    }
                })
            })
            .collect::<Vec<_>>();
        tokio::time::timeout(WAIT, async {
            for task in tasks {
                task.await.unwrap();
            }
        })
        .await
        .expect("async pushes deadlocked");
        tokio::task::spawn_blocking(move || {
            for thread in threads {
                thread.join().unwrap();
            }
        })
        .await
        .unwrap();
        done.store(true, Ordering::Release);
        for thread in background {
            thread.join().unwrap();
        }
        assert!(flushes.load(Ordering::Acquire) > 0);

        // Queryable before the last flush: cached, evicted and detached rows
        // together are every row, once.
        let mut staged = stream
            .recordbatches_cloned(&schema)
            .unwrap()
            .iter()
            .flat_map(ids_of)
            .collect::<Vec<_>>();
        staged.sort_unstable();
        assert_eq!(staged.len(), expected.len());
        assert!(staged == expected, "staged rows differ from pushed rows");

        stream.flush(true).unwrap();
        let mut sealed = sealed_ids(&stream);
        sealed.sort_unstable();
        assert!(sealed == expected, "sealed rows differ from pushed rows");
        {
            let state = stream.push_queue.lock();
            assert_eq!((state.active, state.bytes, state.flushes), (0, 0, 0));
            assert!(!state.busy && state.jobs.is_empty() && state.line.is_empty());
        }
        // Every writer is detached, so nothing is cached, and the budget
        // agrees to the byte however the evictions interleaved.
        assert_eq!(budget.used(), 0);
        drop(stream);
        assert_eq!(budget.used(), 0);
    }

    /// An Int32 batch whose buffer reports, when freed, whether the stream's
    /// writer lock and queue were free at that moment.
    fn probed_batch(
        stream: &StreamRef,
        schema: &Arc<Schema>,
        ids: std::ops::Range<i32>,
        freed_outside_locks: &Arc<Mutex<Vec<bool>>>,
    ) -> RecordBatch {
        struct Probe {
            values: Vec<i32>,
            stream: std::panic::AssertUnwindSafe<Weak<Stream>>,
            freed_outside_locks: Arc<Mutex<Vec<bool>>>,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                let outside = self.stream.upgrade().is_none_or(|stream| {
                    stream.writer.try_lock().is_ok()
                        && stream
                            .push_queue
                            .state
                            .try_lock()
                            .is_ok_and(|state| !state.busy && state.flushes == 0)
                });
                self.freed_outside_locks.lock().unwrap().push(outside);
            }
        }
        let probe = Arc::new(Probe {
            values: ids.collect(),
            stream: std::panic::AssertUnwindSafe(Arc::downgrade(stream)),
            freed_outside_locks: freed_outside_locks.clone(),
        });
        let rows = probe.values.len();
        let pointer = std::ptr::NonNull::new(probe.values.as_ptr() as *mut u8).unwrap();
        // SAFETY: the buffer covers exactly `probe.values`, which lives,
        // unmoved and unmodified, as long as the buffer's owner `probe`.
        let buffer = unsafe {
            arrow::buffer::Buffer::from_custom_allocation(
                pointer,
                rows * std::mem::size_of::<i32>(),
                probe,
            )
        };
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::new(
                arrow::buffer::ScalarBuffer::new(buffer, 0, rows),
                None,
            ))],
        )
        .unwrap()
    }

    #[test]
    fn evicted_and_rolled_over_caches_are_freed_after_the_locks_are_released() {
        let dir = tempfile::tempdir().unwrap();
        let stream = stream(&dir, "deferred-drop");
        let schema = id_schema();
        let freed = Arc::new(Mutex::new(Vec::new()));
        let probed = |ids| probed_batch(&stream, &schema, ids, &freed);
        let first = probed(0..1000);
        let budget = budgeted(&stream, first.get_array_memory_size() + 16);
        let pushed = |batch: RecordBatch| {
            push_blocking(&stream, &batch).unwrap();
            // The cache now holds the only reference to the data.
            drop(batch);
        };
        let frees = || freed.lock().unwrap().clone();

        // Budget eviction inside a push: the cached batch outlives the write
        // and the turn.
        pushed(first);
        assert!(budget.used() > 0 && frees().is_empty());
        // Not cached itself (the budget is shedding): freed by its caller.
        pushed(probed(1000..2000));
        assert_eq!(budget.used(), 0);
        assert_eq!(frees(), [true, true]);

        // Eviction under memory pressure: roll over the spilled segment first
        // since spill is sticky per segment until flush.
        budget.set_limit(1 << 30);
        stream.flush(true).unwrap();
        pushed(probed(2000..3000));
        assert!(budget.used() > 0);
        assert!(stream.evict_staging_memory() > 0);
        assert_eq!(budget.used(), 0);
        assert_eq!(frees(), [true; 3]);

        // Rollover: the flush detaches the segment under both locks.
        stream.flush(true).unwrap();
        pushed(probed(3000..4000));
        assert!(budget.used() > 0);
        stream.flush(true).unwrap();
        assert_eq!(budget.used(), 0);
        assert_eq!(frees(), [true; 4]);

        // Nothing was lost on the way.
        let mut staged = stream
            .recordbatches_cloned(&schema)
            .unwrap()
            .iter()
            .flat_map(ids_of)
            .collect::<Vec<_>>();
        staged.sort_unstable();
        assert_eq!(staged, (0..4000).collect::<Vec<_>>());
    }
}

#[cfg(test)]
mod track_e {
    use super::*;
    use arrow_array::{builder::StringDictionaryBuilder, types::Int8Type};

    #[test]
    fn dictionary_concat_overflow_falls_back_to_individual_disk_writes() {
        let dir = tempfile::tempdir().unwrap();
        let stream = Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_owned(),
                ..Default::default()
            }),
            "track-e-dictionary-queue",
            LogStreamMetadata::default(),
            None,
            &None,
        );
        stream.writer.lock().unwrap().mem =
            Some(crate::parseable::staging::writer::MemWriter::with_budget(
                crate::parseable::staging::StagingMemoryBudget::new(0),
            ));
        let (jobs, replies): (Vec<_>, Vec<_>) = (0..2)
            .map(|group| {
                let mut builder = StringDictionaryBuilder::<Int8Type>::new();
                for row in 0..80 {
                    builder.append(format!("{group}/{row}")).unwrap();
                }
                let record = RecordBatch::try_from_iter([(
                    "label",
                    Arc::new(builder.finish()) as arrow_array::ArrayRef,
                )])
                .unwrap();
                let (reply, result) = mpsc::channel();
                (
                    Job::new(
                        Some("dict.arrows".into()),
                        "dict",
                        &record,
                        None,
                        Utc::now().naive_utc(),
                        0,
                        Reply::Blocking(reply),
                    ),
                    result,
                )
            })
            .unzip();
        assert!(jobs[0].combines_with(&jobs[1]));
        let schema = jobs[0].record.schema();
        let records = jobs
            .iter()
            .map(|job| job.record.clone())
            .collect::<Vec<_>>();
        assert!(arrow::compute::concat_batches(&schema, &records).is_err());

        stream.write_turn(jobs, &mut DeferredDrop::default());
        for reply in replies {
            assert!(matches!(reply.try_recv().unwrap(), Signal::Done(Ok(()))));
        }
        let (capture, ()) = stream.capture_staging_sources(&schema, |_| ()).unwrap();
        assert_eq!(capture.into_record_batches(&schema).unwrap(), records);
    }

    #[tokio::test]
    async fn push_queue_bounds_async_waiters_by_count_and_bytes_and_reclaims_on_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let stream = Arc::new(Stream::new(
            Arc::new(Options {
                local_staging_path: dir.path().to_owned(),
                ..Default::default()
            }),
            "bounded-wait-line",
            LogStreamMetadata::default(),
            None,
            &None,
        ));
        let make_batch = |n: usize| {
            let values: Vec<i32> = (0..n as i32).collect();
            RecordBatch::try_from_iter([(
                "v",
                Arc::new(arrow_array::Int32Array::from(values)) as arrow_array::ArrayRef,
            )])
            .unwrap()
        };
        let small = make_batch(16);
        let ts = Utc::now().naive_utc();

        // 1. Waiter count bound + cancellation byte reclamation.
        stream.push_queue.set_wait_limits(2, 1 << 20);
        let paused = stream.push_queue.pause();

        let f1 = stream.combined_push_async(None, "k", &small, None, ts);
        let f2 = stream.combined_push_async(None, "k", &small, None, ts);
        tokio::pin!(f1);
        tokio::pin!(f2);
        assert!(futures::poll!(f1.as_mut()).is_pending());
        assert!(futures::poll!(f2.as_mut()).is_pending());
        let (waiters_before, bytes_before) = stream.push_queue.line_stats();
        assert_eq!(waiters_before, 2);
        assert!(bytes_before > 0);

        // 3rd waiter must be rejected immediately with StagingError::Overloaded.
        let err = stream
            .combined_push_async(None, "k", &small, None, ts)
            .await
            .unwrap_err();
        assert!(err.is_overloaded(), "expected Overloaded, got {err:?}");

        // Cancelling a parked future must free its slot and byte count.
        drop(paused);
        f1.await.unwrap();
        f2.await.unwrap();
        assert_eq!(stream.push_queue.line_stats(), (0, 0));

        // 2. Waiter byte bound when line is non-empty.
        let big = make_batch(2048);
        let small_bytes = job_bytes(&small, None);
        let big_bytes = job_bytes(&big, None);
        assert!(big_bytes > small_bytes);
        stream
            .push_queue
            .set_wait_limits(16, small_bytes.saturating_add(1));
        let paused = stream.push_queue.pause();

        {
            let first = stream.combined_push_async(None, "k", &small, None, ts);
            tokio::pin!(first);
            assert!(futures::poll!(first.as_mut()).is_pending());
            assert_eq!(stream.push_queue.line_stats(), (1, small_bytes));

            let err = stream
                .combined_push_async(None, "k", &big, None, ts)
                .await
                .unwrap_err();
            assert!(
                err.is_overloaded(),
                "expected Overloaded on byte cap, got {err:?}"
            );
            // Dropping `first` cancels the parked waiter and reclaims line_bytes.
        }
        assert_eq!(stream.push_queue.line_stats(), (0, 0));
        drop(paused);
    }
}
