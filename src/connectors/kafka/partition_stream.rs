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

use crate::connectors::kafka::{ConsumerRecord, TopicPartition};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

pub(super) const PARTITION_BYTES: usize = 32 * 1024 * 1024;
pub(super) const PARTITION_HIGH_WATERMARK_BYTES: usize = (PARTITION_BYTES * 3) / 4; // 24 MiB
pub(super) const PARTITION_LOW_WATERMARK_BYTES: usize = PARTITION_BYTES / 2; // 16 MiB
pub(super) const PARTITION_HIGH_WATERMARK_RECORDS: usize = 7_500;
pub(super) const PARTITION_LOW_WATERMARK_RECORDS: usize = 5_000;

/// Control messages routed back to the single consumer poll loop so that
/// `pause`/`resume` and failure quarantine have a single owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PartitionControlEvent {
    Resume {
        tp: TopicPartition,
        generation: u64,
    },
    Failed {
        tp: TopicPartition,
        generation: u64,
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EnqueueOutcome {
    Enqueued,
    ShouldPause,
    Revoked,
    StaleOffset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PartitionClosed;

struct PartitionAccounting {
    tp: TopicPartition,
    generation: u64,
    bytes: AtomicUsize,
    records: AtomicUsize,
    last_enqueued_offset: AtomicI64,
    paused: AtomicBool,
    resume_notified: AtomicBool,
    revoked: CancellationToken,
    control_tx: mpsc::UnboundedSender<PartitionControlEvent>,
}

/// RAII accounting permit that follows a record (or merged batch) through
/// queuing, batching, and staging, emitting a single hysteresis `Resume`
/// notification when a paused partition drains below its low watermarks.
pub(super) struct QueuePermit {
    accounting: Arc<PartitionAccounting>,
    bytes: usize,
    records: usize,
}

impl QueuePermit {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn merge(&mut self, mut other: Self) {
        debug_assert!(Arc::ptr_eq(&self.accounting, &other.accounting));
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.records = self.records.saturating_add(other.records);
        other.bytes = 0;
        other.records = 0;
    }

    #[cfg(test)]
    pub(super) fn test_permit(bytes: usize) -> Self {
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let accounting = Arc::new(PartitionAccounting {
            tp: TopicPartition::new("test".into(), 0),
            generation: 0,
            bytes: AtomicUsize::new(bytes),
            records: AtomicUsize::new(1),
            last_enqueued_offset: AtomicI64::new(i64::MIN),
            paused: AtomicBool::new(false),
            resume_notified: AtomicBool::new(false),
            revoked: CancellationToken::new(),
            control_tx,
        });
        Self {
            accounting,
            bytes,
            records: 1,
        }
    }
}

impl Drop for QueuePermit {
    fn drop(&mut self) {
        if self.bytes == 0 && self.records == 0 {
            return;
        }
        self.accounting
            .bytes
            .fetch_sub(self.bytes, Ordering::SeqCst);
        self.accounting
            .records
            .fetch_sub(self.records, Ordering::SeqCst);
        if !self.accounting.revoked.is_cancelled()
            && self.accounting.paused.load(Ordering::SeqCst)
            && self.accounting.bytes.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_BYTES
            && self.accounting.records.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_RECORDS
            && self
                .accounting
                .resume_notified
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            let _ = self
                .accounting
                .control_tx
                .send(PartitionControlEvent::Resume {
                    tp: self.accounting.tp.clone(),
                    generation: self.accounting.generation,
                });
        }
    }
}

/// The byte reservation follows the record through queuing, batching and staging.
pub struct QueuedRecord {
    pub(super) record: ConsumerRecord,
    pub(super) permit: QueuePermit,
}

#[derive(Clone)]
pub struct PartitionStreamSender {
    inner: mpsc::UnboundedSender<QueuedRecord>,
    accounting: Arc<PartitionAccounting>,
    revoked: CancellationToken,
}

impl PartitionStreamSender {
    pub fn terminate(&self) {
        self.revoked.cancel();
    }

    pub(super) fn generation(&self) -> u64 {
        self.accounting.generation
    }

    /// Synchronously enqueues a record without blocking the shared consumer
    /// poll loop.
    ///
    /// Because librdkafka advances `rktp_app_pos` before returning a message
    /// from `consumer.recv()`, `consumer.pause()` will not redeliver this
    /// message on resume; therefore the triggering message is always accepted
    /// and the caller pauses the partition immediately on `ShouldPause`.
    pub(super) fn try_enqueue<M: rdkafka::Message>(
        &self,
        msg: M,
        configured_tenant: Option<&str>,
        multi_tenant: bool,
    ) -> Result<EnqueueOutcome, PartitionClosed> {
        if self.revoked.is_cancelled() {
            return Ok(EnqueueOutcome::Revoked);
        }
        if self.inner.is_closed() {
            return Err(PartitionClosed);
        }

        let offset = msg.offset();
        let prev_offset = self.accounting.last_enqueued_offset.load(Ordering::Relaxed);
        if prev_offset != i64::MIN && offset <= prev_offset {
            warn!(
                topic = %self.accounting.tp.topic,
                partition = self.accounting.tp.partition,
                generation = self.accounting.generation,
                offset,
                last_enqueued_offset = prev_offset,
                "Dropping stale non-monotonic Kafka message"
            );
            return Ok(EnqueueOutcome::StaleOffset);
        }

        let record = ConsumerRecord::from_message(msg, configured_tenant, multi_tenant);
        let charge = record
            .payload
            .as_deref()
            .map_or(0, <[u8]>::len)
            .saturating_add(record.key.as_deref().map_or(0, <[u8]>::len))
            .max(1);

        let new_bytes = self
            .accounting
            .bytes
            .fetch_add(charge, Ordering::SeqCst)
            .saturating_add(charge);
        let new_records = self
            .accounting
            .records
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        let permit = QueuePermit {
            accounting: Arc::clone(&self.accounting),
            bytes: charge,
            records: 1,
        };

        if self.inner.send(QueuedRecord { record, permit }).is_err() {
            return if self.revoked.is_cancelled() {
                Ok(EnqueueOutcome::Revoked)
            } else {
                Err(PartitionClosed)
            };
        }
        self.accounting
            .last_enqueued_offset
            .store(offset, Ordering::Relaxed);

        if (new_bytes >= PARTITION_HIGH_WATERMARK_BYTES
            || new_records >= PARTITION_HIGH_WATERMARK_RECORDS)
            && !self.accounting.paused.load(Ordering::Acquire)
        {
            Ok(EnqueueOutcome::ShouldPause)
        } else {
            Ok(EnqueueOutcome::Enqueued)
        }
    }

    /// Records that the consumer poll loop has paused this partition and checks
    /// whether worker tasks already drained below the low watermarks while the
    /// pause was being applied (Dekker SeqCst handshake).
    ///
    /// Returns `true` if the partition should be resumed immediately.
    pub(super) fn mark_paused_and_check_already_drained(&self) -> bool {
        self.accounting
            .resume_notified
            .store(false, Ordering::SeqCst);
        self.accounting.paused.store(true, Ordering::SeqCst);
        self.accounting.bytes.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_BYTES
            && self.accounting.records.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_RECORDS
    }

    pub(super) fn can_resume(&self) -> bool {
        self.accounting.paused.load(Ordering::SeqCst)
            && self.accounting.bytes.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_BYTES
            && self.accounting.records.load(Ordering::SeqCst) <= PARTITION_LOW_WATERMARK_RECORDS
    }

    pub(super) fn clear_paused(&self) {
        self.accounting.paused.store(false, Ordering::SeqCst);
        self.accounting
            .resume_notified
            .store(false, Ordering::SeqCst);
    }

    pub(super) fn clear_resume_notified(&self) {
        self.accounting
            .resume_notified
            .store(false, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn is_paused(&self) -> bool {
        self.accounting.paused.load(Ordering::SeqCst)
    }
}

pub struct PartitionStreamReceiver {
    inner: UnboundedReceiverStream<QueuedRecord>,
    topic_partition: TopicPartition,
    generation: u64,
    revoked: CancellationToken,
    control_tx: mpsc::UnboundedSender<PartitionControlEvent>,
}

impl PartitionStreamReceiver {
    pub async fn run_drain<Fut, F>(self, f: F)
    where
        F: FnOnce(UnboundedReceiverStream<QueuedRecord>) -> Fut,
        Fut: futures_util::Future<Output = ()>,
    {
        tokio::select! {
            biased;
            _ = self.revoked.cancelled() => {
                info!("Received termination signal for {:?}.", self.topic_partition);
            }
            _ = f(self.inner) => {
                info!("PartitionStreamReceiver completed processing for {:?}.", self.topic_partition);
            }
        }
    }

    pub fn topic_partition(&self) -> &TopicPartition {
        &self.topic_partition
    }

    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn revoked_token(&self) -> CancellationToken {
        self.revoked.clone()
    }

    pub(super) fn control_sender(&self) -> mpsc::UnboundedSender<PartitionControlEvent> {
        self.control_tx.clone()
    }
}

pub(super) fn channel(
    topic_partition: TopicPartition,
    generation: u64,
    control_tx: mpsc::UnboundedSender<PartitionControlEvent>,
) -> (PartitionStreamSender, PartitionStreamReceiver) {
    let (tx, rx) = mpsc::unbounded_channel();
    let revoked = CancellationToken::new();
    let accounting = Arc::new(PartitionAccounting {
        tp: topic_partition.clone(),
        generation,
        bytes: AtomicUsize::new(0),
        records: AtomicUsize::new(0),
        last_enqueued_offset: AtomicI64::new(i64::MIN),
        paused: AtomicBool::new(false),
        resume_notified: AtomicBool::new(false),
        revoked: revoked.clone(),
        control_tx: control_tx.clone(),
    });
    let sender = PartitionStreamSender {
        inner: tx,
        accounting,
        revoked: revoked.clone(),
    };
    let receiver = PartitionStreamReceiver {
        inner: UnboundedReceiverStream::new(rx),
        topic_partition,
        generation,
        revoked,
        control_tx,
    };
    (sender, receiver)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    fn message_with_size(offset: i64, payload_len: usize) -> rdkafka::message::OwnedMessage {
        rdkafka::message::OwnedMessage::new(
            Some(vec![0; payload_len]),
            None,
            "logs".into(),
            rdkafka::message::Timestamp::NotAvailable,
            0,
            offset,
            None,
        )
    }

    #[tokio::test]
    async fn high_and_low_watermarks_trigger_pause_and_resume_with_hysteresis() {
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let tp = TopicPartition::new("logs".into(), 0);
        let (tx, mut rx) = channel(tp.clone(), 7, control_tx);

        // 4 MiB chunks: 6 chunks = 24 MiB == PARTITION_HIGH_WATERMARK_BYTES.
        let chunk_bytes = 4 * 1024 * 1024;
        for i in 0..5 {
            assert_eq!(
                tx.try_enqueue(message_with_size(i, chunk_bytes), None, false),
                Ok(EnqueueOutcome::Enqueued),
                "chunk {i} should stay below high watermark"
            );
        }
        assert_eq!(
            tx.try_enqueue(message_with_size(5, chunk_bytes), None, false),
            Ok(EnqueueOutcome::ShouldPause)
        );
        assert!(!tx.mark_paused_and_check_already_drained());

        // Drain 1 chunk (20 MiB remaining > 16 MiB low watermark): no resume yet.
        let first = rx.inner.next().await.unwrap();
        drop(first);
        assert!(control_rx.try_recv().is_err());

        // Drain 2nd chunk (16 MiB remaining == PARTITION_LOW_WATERMARK_BYTES): single resume emitted.
        let second = rx.inner.next().await.unwrap();
        drop(second);
        assert_eq!(
            control_rx.try_recv().unwrap(),
            PartitionControlEvent::Resume {
                tp: tp.clone(),
                generation: 7,
            }
        );

        // Draining further chunks while still paused does not spam duplicate resumes.
        for _ in 0..4 {
            let item = rx.inner.next().await.unwrap();
            drop(item);
        }
        assert!(control_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn dekker_handshake_resumes_immediately_if_drained_before_mark_paused() {
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let tp = TopicPartition::new("logs".into(), 1);
        let (tx, mut rx) = channel(tp, 3, control_tx);

        assert_eq!(
            tx.try_enqueue(
                message_with_size(0, PARTITION_HIGH_WATERMARK_BYTES),
                None,
                false
            ),
            Ok(EnqueueOutcome::ShouldPause)
        );

        // Worker drains the record BEFORE the poll loop calls mark_paused_and_check_already_drained.
        let item = rx.inner.next().await.unwrap();
        drop(item);

        assert!(tx.mark_paused_and_check_already_drained());
        assert!(control_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn oversized_single_message_enqueues_without_blocking_and_triggers_pause() {
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let tp = TopicPartition::new("logs".into(), 2);
        let (tx, mut rx) = channel(tp.clone(), 5, control_tx);

        let oversized = PARTITION_BYTES + 1024;
        assert_eq!(
            tx.try_enqueue(message_with_size(10, oversized), None, false),
            Ok(EnqueueOutcome::ShouldPause)
        );
        assert!(!tx.mark_paused_and_check_already_drained());

        let delivered = rx.inner.next().await.unwrap();
        assert_eq!(delivered.record.payload.as_ref().unwrap().len(), oversized);
        drop(delivered);

        assert_eq!(
            control_rx.try_recv().unwrap(),
            PartitionControlEvent::Resume { tp, generation: 5 }
        );
    }

    #[tokio::test]
    async fn revoke_cancels_receiver_and_ignores_subsequent_enqueues() {
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let (tx, rx) = channel(TopicPartition::new("logs".into(), 0), 1, control_tx);

        assert_eq!(
            tx.try_enqueue(message_with_size(1, 16), None, false),
            Ok(EnqueueOutcome::Enqueued)
        );
        tx.terminate();
        assert_eq!(
            tx.try_enqueue(message_with_size(2, 16), None, false),
            Ok(EnqueueOutcome::Revoked)
        );
        rx.run_drain(|_| async { panic!("revoked receiver ran") })
            .await;
    }

    #[tokio::test]
    async fn non_monotonic_stale_offsets_are_dropped_within_generation() {
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let (tx, mut rx) = channel(TopicPartition::new("logs".into(), 0), 1, control_tx);

        assert_eq!(
            tx.try_enqueue(message_with_size(10, 8), None, false),
            Ok(EnqueueOutcome::Enqueued)
        );
        assert_eq!(
            tx.try_enqueue(message_with_size(10, 8), None, false),
            Ok(EnqueueOutcome::StaleOffset)
        );
        assert_eq!(
            tx.try_enqueue(message_with_size(9, 8), None, false),
            Ok(EnqueueOutcome::StaleOffset)
        );
        assert_eq!(
            tx.try_enqueue(message_with_size(11, 8), None, false),
            Ok(EnqueueOutcome::Enqueued)
        );

        let first = rx.inner.next().await.unwrap();
        let second = rx.inner.next().await.unwrap();
        assert_eq!(first.record.offset, 10);
        assert_eq!(second.record.offset, 11);
    }

    #[tokio::test]
    async fn revoke_while_paused_discards_parked_messages_without_emitting_resume() {
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let (tx, rx) = channel(TopicPartition::new("logs".into(), 0), 1, control_tx);

        assert_eq!(
            tx.try_enqueue(
                message_with_size(1, PARTITION_HIGH_WATERMARK_BYTES),
                None,
                false
            ),
            Ok(EnqueueOutcome::ShouldPause)
        );
        assert!(!tx.mark_paused_and_check_already_drained());

        // Revoking cancels the drain, discards the parked message, and suppresses Resume.
        tx.terminate();
        rx.run_drain(|_| async { panic!("revoked paused receiver must not drain") })
            .await;
        assert!(control_rx.try_recv().is_err());
    }
}
