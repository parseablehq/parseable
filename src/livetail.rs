/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

use std::{
    collections::HashMap,
    sync::{
        Arc, RwLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
};

use futures_util::Stream;
use tokio::sync::mpsc::{self, Receiver, Sender, error::TrySendError};
use tracing::warn;

use arrow_array::RecordBatch;
use once_cell::sync::Lazy;

use crate::parseable::DEFAULT_TENANT;

pub static LIVETAIL: Lazy<LiveTail> = Lazy::new(LiveTail::default);

const LIVETAIL_RECORD_CAPACITY: usize = 1000;
const LIVETAIL_COMMAND_CAPACITY: usize = 64;

/// Tenant-scoped live-tail registry: `tenant_id -> stream_name -> subscribers`.
pub type LiveTailRegistry = RwLock<HashMap<String, HashMap<String, Vec<SenderPipe>>>>;

#[inline]
fn normalize_tenant(tenant_id: Option<&str>) -> &str {
    match tenant_id {
        Some(t) if !t.is_empty() => t,
        _ => DEFAULT_TENANT,
    }
}

pub struct LiveTail {
    pipes: Arc<LiveTailRegistry>,
    /// Number of sender pipes in `pipes`, across all tenants and streams. Only changed
    /// while holding the registry's write lock, so it equals the registry
    /// size whenever no writer is active. Lets the per-row ingest path skip
    /// the registry lock and the tenant/stream hash when nobody is tailing.
    active_pipes: Arc<AtomicUsize>,
}

impl LiveTail {
    pub fn new_pipe(&self, id: String, tenant_id: Option<String>, stream: String) -> ReceiverPipe {
        self.new_pipe_with_capacity(
            id,
            tenant_id,
            stream,
            LIVETAIL_RECORD_CAPACITY,
            LIVETAIL_COMMAND_CAPACITY,
        )
    }

    pub fn new_pipe_with_capacity(
        &self,
        id: String,
        tenant_id: Option<String>,
        stream: String,
        record_capacity: usize,
        command_capacity: usize,
    ) -> ReceiverPipe {
        let tenant = normalize_tenant(tenant_id.as_deref()).to_owned();
        let (sender, revc) = channel(
            id,
            tenant.clone(),
            stream.clone(),
            Arc::downgrade(&self.pipes),
            Arc::clone(&self.active_pipes),
            record_capacity.max(1),
            command_capacity.max(1),
        );
        let mut pipes = self.pipes.write().unwrap();
        pipes
            .entry(tenant)
            .or_default()
            .entry(stream)
            .or_default()
            .push(sender);
        self.active_pipes.fetch_add(1, Ordering::Relaxed);
        revc
    }

    /// Whether any live-tail pipe is registered for any stream.
    #[inline]
    fn any_subscribers(&self) -> bool {
        self.active_pipes.load(Ordering::Relaxed) != 0
    }

    #[cfg(test)]
    pub(crate) fn active_pipes(&self) -> usize {
        self.active_pipes.load(Ordering::Relaxed)
    }

    pub(crate) fn has_subscribers(&self, tenant_id: Option<&str>, stream_name: &str) -> bool {
        if !self.any_subscribers() {
            return false;
        }
        let tenant = normalize_tenant(tenant_id);
        self.pipes
            .read()
            .unwrap()
            .get(tenant)
            .and_then(|streams| streams.get(stream_name))
            .is_some_and(|pipes| !pipes.is_empty())
    }

    pub(crate) fn process_row(
        &self,
        tenant_id: Option<&str>,
        stream_name: &str,
        rb: &RecordBatch,
        offset: usize,
    ) {
        if !self.any_subscribers() {
            return;
        }
        let tenant = normalize_tenant(tenant_id);
        let read = self.pipes.read().unwrap();
        if let Some(pipes) = read
            .get(tenant)
            .and_then(|streams| streams.get(stream_name))
        {
            for pipe in pipes {
                pipe.send(rb.slice(offset, 1));
            }
        }
    }

    pub fn process(&self, tenant_id: Option<&str>, stream_name: &str, rb: &RecordBatch) {
        if !self.any_subscribers() {
            return;
        }
        let tenant = normalize_tenant(tenant_id);
        let read = self.pipes.read().unwrap();
        let Some(pipes) = read
            .get(tenant)
            .and_then(|streams| streams.get(stream_name))
        else {
            return;
        };
        for pipe in pipes {
            pipe.send(rb.clone())
        }
    }
}

impl Default for LiveTail {
    fn default() -> Self {
        Self {
            pipes: Arc::new(RwLock::default()),
            active_pipes: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Message {
    Record(RecordBatch),
    Skipped(usize),
}

// Receiver drains buffered batches and emits a skip notice when full.
pub enum Command {
    Skipping(usize),
}

type Id = String;
pub struct SenderPipe {
    pub id: Id,
    inner: Sender<RecordBatch>,
    command: Sender<Command>,
    disconnected: Arc<AtomicBool>,
}

impl SenderPipe {
    pub fn send(&self, rb: RecordBatch) {
        if self.disconnected.load(Ordering::Acquire) {
            return;
        }
        match self.inner.try_send(rb) {
            Ok(()) => {}
            Err(TrySendError::Closed(_)) => {
                self.disconnected.store(true, Ordering::Release);
            }
            Err(TrySendError::Full(rb)) => {
                match self.command.try_send(Command::Skipping(rb.num_rows())) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        // Slow consumer saturated both the record buffer and the
                        // bounded command channel: disconnect it so it cannot OOM
                        // the server.
                        if !self.disconnected.swap(true, Ordering::AcqRel) {
                            warn!(
                                pipe_id = %self.id,
                                "disconnecting slow livetail subscriber after command queue overflow"
                            );
                        }
                    }
                    Err(TrySendError::Closed(_)) => {
                        self.disconnected.store(true, Ordering::Release);
                    }
                }
            }
        }
    }
}

pub struct ReceiverPipe {
    pub id: Id,
    pub tenant: String,
    pub stream: String,
    inner: Receiver<RecordBatch>,
    command: Receiver<Command>,
    disconnected: Arc<AtomicBool>,
    _ref: Weak<LiveTailRegistry>,
    active_pipes: Arc<AtomicUsize>,
}

fn channel(
    id: String,
    tenant: String,
    stream: String,
    weak_ptr: Weak<LiveTailRegistry>,
    active_pipes: Arc<AtomicUsize>,
    record_capacity: usize,
    command_capacity: usize,
) -> (SenderPipe, ReceiverPipe) {
    let (command_tx, command_rx) = mpsc::channel::<Command>(command_capacity);
    let (rb_tx, rb_rx) = mpsc::channel::<RecordBatch>(record_capacity);
    let disconnected = Arc::new(AtomicBool::new(false));

    (
        SenderPipe {
            id: id.clone(),
            inner: rb_tx,
            command: command_tx,
            disconnected: Arc::clone(&disconnected),
        },
        ReceiverPipe {
            id,
            tenant,
            stream,
            _ref: weak_ptr,
            active_pipes,
            inner: rb_rx,
            command: command_rx,
            disconnected,
        },
    )
}

impl Stream for ReceiverPipe {
    type Item = Message;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.disconnected.load(Ordering::Acquire) {
            return Poll::Ready(None);
        }
        match this.command.poll_recv(cx) {
            Poll::Ready(Some(Command::Skipping(mut row_count))) => {
                while let Poll::Ready(Some(rb)) = this.inner.poll_recv(cx) {
                    row_count += rb.num_rows();
                }
                while let Poll::Ready(Some(Command::Skipping(count))) = this.command.poll_recv(cx) {
                    row_count += count
                }
                Poll::Ready(Some(Message::Skipped(row_count)))
            }
            Poll::Pending => match this.inner.poll_recv(cx) {
                Poll::Ready(Some(rb)) => Poll::Ready(Some(Message::Record(rb))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

// drop sender on map when going out of scope
impl Drop for ReceiverPipe {
    fn drop(&mut self) {
        self.disconnected.store(true, Ordering::Release);
        if let Some(map) = self._ref.upgrade()
            && let Ok(mut guard) = map.write()
            && let Some(tenant_streams) = guard.get_mut(&self.tenant)
            && let Some(pipes) = tenant_streams.get_mut(&self.stream)
        {
            let before = pipes.len();
            pipes.retain(|x| x.id != self.id);
            let removed = before - pipes.len();
            if pipes.is_empty() {
                tenant_streams.remove(&self.stream);
            }
            if tenant_streams.is_empty() {
                guard.remove(&self.tenant);
            }
            // Updated under the write lock, like the insert in `new_pipe`.
            self.active_pipes.fetch_sub(removed, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use futures_util::StreamExt;

    fn batch(values: &[i64]) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        RecordBatch::try_from_iter([("v", column)]).unwrap()
    }

    #[tokio::test]
    async fn active_pipe_counter_tracks_registry_and_gates_delivery() {
        let tail = LiveTail::default();
        assert_eq!(tail.active_pipes(), 0);
        assert!(!tail.has_subscribers(None, "a"));
        // No subscribers: fast exit, nothing to deliver.
        tail.process_row(None, "a", &batch(&[1]), 0);
        tail.process(None, "a", &batch(&[1]));

        let mut first = tail.new_pipe("1".into(), None, "a".into());
        let second = tail.new_pipe("2".into(), None, "a".into());
        let other = tail.new_pipe("3".into(), None, "b".into());
        assert_eq!(tail.active_pipes(), 3);
        assert!(tail.has_subscribers(None, "a"));
        assert!(!tail.has_subscribers(None, "c"));

        let rb = batch(&[10, 20, 30]);
        tail.process_row(None, "a", &rb, 1);
        assert_eq!(first.next().await, Some(Message::Record(rb.slice(1, 1))));

        drop(second);
        assert_eq!(tail.active_pipes(), 2);
        assert!(tail.has_subscribers(None, "a"));
        drop(first);
        assert_eq!(tail.active_pipes(), 1);
        assert!(!tail.has_subscribers(None, "a"));
        assert!(
            tail.pipes
                .read()
                .unwrap()
                .get(DEFAULT_TENANT)
                .and_then(|s| s.get("a"))
                .is_none()
        );
        drop(other);
        assert_eq!(tail.active_pipes(), 0);
        assert!(tail.pipes.read().unwrap().is_empty());

        // A pipe registered after the counter returned to zero still receives.
        let mut again = tail.new_pipe("4".into(), None, "a".into());
        assert_eq!(tail.active_pipes(), 1);
        tail.process(None, "a", &rb);
        assert_eq!(again.next().await, Some(Message::Record(rb.clone())));
    }

    #[test]
    fn dropping_receiver_after_registry_is_gone_does_not_underflow() {
        let tail = LiveTail::default();
        let receiver = tail.new_pipe("1".into(), None, "a".into());
        let counter = Arc::clone(&tail.active_pipes);
        drop(tail);
        drop(receiver);
        // The registry is gone, so nothing was removed and the count is unchanged.
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn livetail_isolates_same_stream_name_across_tenants() {
        let tail = LiveTail::default();
        let mut default_rx = tail.new_pipe("default".into(), None, "logs".into());
        let mut acme_rx = tail.new_pipe("acme".into(), Some("acme".into()), "logs".into());
        let mut beta_rx = tail.new_pipe("beta".into(), Some("beta".into()), "logs".into());

        assert!(tail.has_subscribers(None, "logs"));
        assert!(tail.has_subscribers(Some("acme"), "logs"));
        assert!(tail.has_subscribers(Some("beta"), "logs"));
        assert!(!tail.has_subscribers(Some("gamma"), "logs"));

        let acme_batch = batch(&[100, 101]);
        tail.process(Some("acme"), "logs", &acme_batch);
        assert_eq!(
            acme_rx.next().await,
            Some(Message::Record(acme_batch.clone()))
        );
        // Other tenants subscribed to the same stream name must receive nothing.
        assert!(futures::poll!(default_rx.next()).is_pending());
        assert!(futures::poll!(beta_rx.next()).is_pending());

        let beta_batch = batch(&[200, 201]);
        tail.process_row(Some("beta"), "logs", &beta_batch, 1);
        assert_eq!(
            beta_rx.next().await,
            Some(Message::Record(beta_batch.slice(1, 1)))
        );
        assert!(futures::poll!(default_rx.next()).is_pending());
        assert!(futures::poll!(acme_rx.next()).is_pending());

        drop(acme_rx);
        assert!(!tail.has_subscribers(Some("acme"), "logs"));
        assert!(tail.has_subscribers(Some("beta"), "logs"));
        assert!(tail.has_subscribers(None, "logs"));
    }

    #[tokio::test]
    async fn slow_consumer_overflowing_bounded_command_queue_disconnects_cleanly() {
        let tail = LiveTail::default();
        let mut slow =
            tail.new_pipe_with_capacity("slow".into(), Some("acme".into()), "logs".into(), 2, 2);
        let rb = batch(&[1, 2, 3]);

        // Fill the 2-slot record buffer, fill the 2-slot command buffer, and overflow further.
        // Must never panic or grow unboundedly.
        for _ in 0..32 {
            tail.process(Some("acme"), "logs", &rb);
        }

        // Slow consumer must be disconnected cleanly on poll.
        assert_eq!(slow.next().await, None);
        drop(slow);
        assert_eq!(tail.active_pipes(), 0);
        assert!(!tail.has_subscribers(Some("acme"), "logs"));
    }
}
