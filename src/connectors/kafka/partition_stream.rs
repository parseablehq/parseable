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
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::info;

pub(super) const PARTITION_BYTES: u32 = 32 * 1024 * 1024;

/// The byte reservation follows the record through queuing, batching and staging.
pub struct QueuedRecord {
    pub(super) record: ConsumerRecord,
    pub(super) permit: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub struct PartitionStreamSender {
    inner: mpsc::Sender<QueuedRecord>,
    bytes: Arc<Semaphore>,
    revoked: CancellationToken,
}

impl PartitionStreamSender {
    pub fn terminate(&self) {
        self.revoked.cancel();
    }

    pub(super) async fn send<M: rdkafka::Message>(
        &self,
        msg: M,
        configured_tenant: Option<&str>,
        multi_tenant: bool,
    ) -> anyhow::Result<()> {
        let charge = msg
            .payload()
            .map_or(0, <[u8]>::len)
            .saturating_add(msg.key().map_or(0, <[u8]>::len))
            .clamp(1, PARTITION_BYTES as usize) as u32;
        // Reserve before copying the librdkafka payload. An oversized record
        // takes all permits and runs alone, so it can always make progress.
        let result = tokio::select! {
            biased;
            _ = self.revoked.cancelled() => return Ok(()),
            _ = self.inner.closed() => Err(anyhow::anyhow!("Kafka partition receiver closed")),
            result = async {
                let mut permit = self.bytes.clone().acquire_many_owned(charge).await?;
                let slot = self.inner.reserve().await?;
                let record = ConsumerRecord::from_message(msg, configured_tenant, multi_tenant);
                if record.payload.is_none() && record.key.is_none() && charge > 1 {
                    drop(permit.split((charge - 1) as usize));
                }
                slot.send(QueuedRecord { record, permit });
                Ok(())
            } => result,
        };
        if self.revoked.is_cancelled() {
            Ok(())
        } else {
            result
        }
    }
}

pub struct PartitionStreamReceiver {
    inner: ReceiverStream<QueuedRecord>,
    topic_partition: TopicPartition,
    revoked: CancellationToken,
}

impl PartitionStreamReceiver {
    pub async fn run_drain<Fut, F>(self, f: F)
    where
        F: Fn(ReceiverStream<QueuedRecord>) -> Fut,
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
}

pub fn bounded(
    size: usize,
    topic_partition: TopicPartition,
) -> (PartitionStreamSender, PartitionStreamReceiver) {
    let (tx, rx) = mpsc::channel(size);
    let revoked = CancellationToken::new();
    let sender = PartitionStreamSender {
        inner: tx,
        bytes: Arc::new(Semaphore::new(PARTITION_BYTES as usize)),
        revoked: revoked.clone(),
    };
    let receiver = PartitionStreamReceiver {
        inner: ReceiverStream::new(rx),
        topic_partition,
        revoked,
    };
    (sender, receiver)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    fn message() -> rdkafka::message::OwnedMessage {
        rdkafka::message::OwnedMessage::new(
            Some(vec![0; 3]),
            Some(vec![0; 2]),
            "logs".into(),
            rdkafka::message::Timestamp::NotAvailable,
            0,
            0,
            None,
        )
    }

    #[tokio::test]
    async fn partition_bytes_apply_backpressure_until_processing_releases_the_record() {
        let (tx, mut rx) = bounded(10_000, TopicPartition::new("logs".into(), 0));
        let _other_records = tx
            .bytes
            .clone()
            .acquire_many_owned(PARTITION_BYTES - 5)
            .await
            .unwrap();
        tx.send(message(), None, false).await.unwrap();
        let next = tx.send(message(), None, false);
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        let processing = rx.inner.next().await.unwrap();
        assert!(futures_util::poll!(&mut next).is_pending());
        drop(processing);
        next.await.unwrap();
    }

    #[tokio::test]
    async fn revoke_cancels_queued_receiver_and_blocked_sender() {
        let (tx, rx) = bounded(1, TopicPartition::new("logs".into(), 0));
        tx.send(message(), None, false).await.unwrap();
        let next = tx.send(message(), None, false);
        tokio::pin!(next);
        assert!(futures_util::poll!(&mut next).is_pending());
        tx.terminate();
        next.await.unwrap();
        rx.run_drain(|_| async { panic!("revoked receiver ran") })
            .await;
    }
}
