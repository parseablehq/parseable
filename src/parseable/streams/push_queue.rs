use super::*;
use std::sync::{Condvar, mpsc};

const MAX_JOBS: usize = 64;
const MAX_BYTES: usize = 64 << 20;
const TURN_JOBS: usize = 8;
const TURN_BYTES: usize = 16 << 20;

#[derive(Default)]
pub(super) struct PushQueue {
    state: Mutex<State>,
    space: Condvar,
    // Flush takes the exclusive guard up through detachment. Existing callers
    // keep a shared guard until their disk and memory publication completes.
    pub(super) lifecycle: RwLock<()>,
}

#[derive(Default)]
struct State {
    busy: bool,
    bytes: usize,
    jobs: VecDeque<Job>,
    next_ticket: u64,
    serving: u64,
}

impl State {
    fn has_capacity(&self, bytes: usize) -> bool {
        self.jobs.len() < MAX_JOBS && bytes <= MAX_BYTES - self.bytes
    }
}

enum Signal {
    Lead,
    Done(Result<(), StagingError>),
}

struct Job {
    disk: Option<String>,
    key: String,
    record: RecordBatch,
    timestamp: NaiveDateTime,
    bytes: usize,
    reply: mpsc::Sender<Signal>,
}

// Hand off to a queued caller after every bounded turn, including on unwind.
struct Turn<'a>(&'a PushQueue);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(PoisonError::into_inner);
        while let Some(next) = state.jobs.front() {
            if next.reply.send(Signal::Lead).is_ok() {
                return;
            }
            state.bytes -= state.jobs.pop_front().unwrap().bytes;
        }
        state.busy = false;
        let has_waiters = state.next_ticket != state.serving;
        drop(state);
        if has_waiters {
            self.0.space.notify_all();
        }
    }
}

impl Stream {
    pub(super) fn combined_push(
        &self,
        disk: Option<String>,
        key: &str,
        record: &RecordBatch,
        timestamp: NaiveDateTime,
    ) -> Result<(), StagingError> {
        let queue = &self.push_queue;
        let _admission = queue
            .lifecycle
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = queue.state.lock().unwrap_or_else(PoisonError::into_inner);
        let waiting = state.next_ticket != state.serving;
        let bytes = if state.busy || waiting {
            record.get_array_memory_size()
        } else {
            0
        };
        if waiting || (state.busy && !state.has_capacity(bytes)) {
            // Admit backpressured callers in order. An input larger than the
            // entire byte budget must eventually get an idle, direct turn.
            let ticket = state.next_ticket;
            state.next_ticket = ticket.wrapping_add(1);
            while ticket != state.serving || (state.busy && !state.has_capacity(bytes)) {
                state = queue
                    .space
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            state.serving = ticket.wrapping_add(1);
            queue.space.notify_all();
        }
        if !state.busy {
            state.busy = true;
            drop(state);
            let _turn = Turn(queue);
            return self.write_push(disk.as_deref(), key, record, timestamp);
        }
        let (reply, result) = mpsc::channel();
        state.jobs.push_back(Job {
            disk,
            key: key.to_owned(),
            record: record.clone(),
            timestamp,
            bytes,
            reply,
        });
        state.bytes += bytes;
        drop(state);
        loop {
            match result
                .recv()
                .map_err(|_| std::io::Error::other("push worker terminated"))?
            {
                Signal::Done(result) => return result,
                Signal::Lead => {
                    let _turn = Turn(queue);
                    let jobs = queue.take_turn();
                    for group in jobs.chunk_by(Job::compatible) {
                        self.write_group(group);
                    }
                }
            }
        }
    }

    fn write_group(&self, group: &[Job]) {
        let first = &group[0];
        let write = |batch: &RecordBatch| {
            self.write_push(first.disk.as_deref(), &first.key, batch, first.timestamp)
        };
        if group.len() == 1 {
            let _ = first.reply.send(Signal::Done(write(&first.record)));
            return;
        }
        let combined = match arrow::compute::concat_batches(
            first.record.schema_ref(),
            group.iter().map(|job| &job.record),
        ) {
            Ok(batch) => batch,
            Err(_) => {
                // Fall back to individual writes if concatenation fails (e.g.
                // dictionary key or offset overflow) so innocent callers succeed.
                for job in group {
                    let res = self.write_push(
                        job.disk.as_deref(),
                        &job.key,
                        &job.record,
                        job.timestamp,
                    );
                    let _ = job.reply.send(Signal::Done(res));
                }
                return;
            }
        };
        let result = write(&combined).map_err(Arc::new);
        for job in group {
            let status = result.clone().map_err(StagingError::CombinedPush);
            let _ = job.reply.send(Signal::Done(status));
        }
    }
}

impl Job {
    fn compatible(&self, next: &Self) -> bool {
        self.disk == next.disk
            && self.key == next.key
            && self.record.schema_ref() == next.record.schema_ref()
    }
}

impl PushQueue {
    fn take_turn(&self) -> Vec<Job> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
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
        let has_waiters = state.next_ticket != state.serving;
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
        self.state.lock().unwrap().jobs.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(bytes: usize) -> Job {
        Job {
            bytes,
            disk: None,
            key: String::new(),
            record: RecordBatch::new_empty(Arc::new(Schema::empty())),
            timestamp: DateTime::<Utc>::UNIX_EPOCH.naive_utc(),
            reply: mpsc::channel().0,
        }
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
        assert_eq!(queue.take_turn().len(), TURN_JOBS);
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
        assert_eq!(queue.take_turn().len(), 1);
        assert_eq!(queue.take_turn().len(), 1);
        assert_eq!(queue.take_turn().len(), 1);
        assert_eq!(queue.state.lock().unwrap().bytes, 0);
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
                    Job {
                        disk: Some("dict.arrows".into()),
                        key: "dict".into(),
                        record,
                        timestamp: Utc::now().naive_utc(),
                        bytes: 0,
                        reply,
                    },
                    result,
                )
            })
            .unzip();
        assert!(jobs[0].compatible(&jobs[1]));
        let schema = jobs[0].record.schema();
        assert!(
            arrow::compute::concat_batches(&schema, jobs.iter().map(|job| &job.record)).is_err()
        );

        stream.write_group(&jobs);
        for reply in replies {
            assert!(matches!(reply.try_recv().unwrap(), Signal::Done(Ok(()))));
        }
        let (capture, ()) = stream.capture_staging_sources(&schema, |_| ()).unwrap();
        assert_eq!(
            capture.into_record_batches(&schema).unwrap(),
            jobs.into_iter().map(|job| job.record).collect::<Vec<_>>()
        );
    }
}
