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

use crate::connectors::common::ConnectorError;
use crate::connectors::common::shutdown::Shutdown;
use crate::connectors::kafka::partition_stream::PartitionStreamReceiver;
use crate::connectors::kafka::state::StreamState;
use crate::connectors::kafka::{KafkaContext, StreamConsumer, TopicPartition, partition_stream};
use futures_util::FutureExt;
use rdkafka::Message;
use rdkafka::Statistics;
use rdkafka::consumer::Consumer;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{error, info, warn};

pub struct KafkaStreams {
    consumer: Arc<StreamConsumer>,
    stream_state: Arc<RwLock<StreamState>>,
    statistics: Arc<std::sync::RwLock<Statistics>>,
    shutdown_handle: Shutdown,
    multi_tenant: bool,
}

impl KafkaStreams {
    pub fn init(
        context: KafkaContext,
        stream_state: Arc<RwLock<StreamState>>,
        shutdown_handle: Shutdown,
    ) -> anyhow::Result<KafkaStreams> {
        info!("Initializing KafkaStreams...");
        let multi_tenant = crate::parseable::PARSEABLE.options.is_multi_tenant();
        context.config.validate_tenant_mode(multi_tenant)?;
        if multi_tenant
            && context
                .config
                .consumer
                .as_ref()
                .and_then(|config| config.tenant_id.as_ref())
                .is_none()
        {
            warn!(
                "Multi-tenant Kafka consumer has no destination tenant; set --consumer-tenant-id / P_KAFKA_CONSUMER_TENANT_ID. Headerless records use the default destination; records carrying tenant headers are dropped"
            );
        }
        let statistics = Arc::clone(&context.statistics);
        let consumer = KafkaStreams::create_consumer(context);
        info!("KafkaStreams initialized successfully.");

        Ok(Self {
            consumer,
            stream_state,
            statistics,
            shutdown_handle,
            multi_tenant,
        })
    }

    pub fn consumer(&self) -> Arc<StreamConsumer> {
        Arc::clone(&self.consumer)
    }

    pub(super) fn shutdown_handle(&self) -> Shutdown {
        self.shutdown_handle.clone()
    }

    pub fn statistics(&self) -> Arc<std::sync::RwLock<Statistics>> {
        Arc::clone(&self.statistics)
    }

    pub fn state(&self) -> Arc<RwLock<StreamState>> {
        Arc::clone(&self.stream_state)
    }

    /// Manages Kafka partition streams manually due to limitations in `rust-rdkafka`'s `split_partition_queue`.
    ///
    /// This method continuously listens incoming Kafka messages, dynamically creating
    /// or updating streams for each partition. It is implemented using a separate standard thread to avoid
    /// potential deadlocks and long-running task issues encountered with `tokio::spawn`.
    ///
    /// Steps:
    /// 1. Consumes Kafka messages in a loop, processes each message to identify the associated partition.
    /// 2. Dynamically creates a new stream for untracked partitions, allowing for isolated processing.
    /// 3. Updates existing streams when new messages arrive for already tracked partitions.
    /// 4. Listens for shutdown signals and gracefully terminates all partition streams, unsubscribing the consumer.
    ///
    /// Limitations and References:
    ///   - Issues with `split_partition_queue` in rust-rdkafka:
    ///   - https://github.com/fede1024/rust-rdkafka/issues/535
    ///   - https://github.com/confluentinc/librdkafka/issues/4059
    ///   - https://github.com/confluentinc/librdkafka/issues/4059
    ///   - https://github.com/fede1024/rust-rdkafka/issues/654
    ///   - https://github.com/fede1024/rust-rdkafka/issues/651
    ///   - https://github.com/fede1024/rust-rdkafka/issues/604
    ///   - https://github.com/fede1024/rust-rdkafka/issues/564
    ///
    /// - Potential deadlocks and long-running task issues with `tokio::spawn`:
    /// - Details on blocking vs. async design choices:
    ///   - https://ryhl.io/blog/async-what-is-blocking/
    ///
    /// Returns:
    /// A `ReceiverStream` that produces `PartitionStreamReceiver` for each active partition.
    pub fn partitioned(&self) -> ReceiverStream<PartitionStreamReceiver> {
        let (stream_tx, stream_rx) = mpsc::channel(100);
        let consumer = self.consumer();
        let multi_tenant = self.multi_tenant;
        let configured_tenant = consumer
            .context()
            .config
            .consumer
            .as_ref()
            .and_then(|config| config.tenant_id.clone());
        let stream_state = self.state();
        let tokio_handle = tokio::runtime::Handle::current();
        let shutdown_handle = self.shutdown_handle.clone();

        std::thread::Builder::new().name("kafka-streams-thread".to_string()).spawn(move || {
            tokio_handle.block_on(async move {
                loop {
                    let result: Result<(), ConnectorError> = tokio::select! {
                        result = async {
                            let msg = consumer.recv().await?;
                            KafkaStreams::handle_message(msg, &stream_state, &stream_tx, configured_tenant.as_deref(), multi_tenant)
                                .await.map_err(|err| ConnectorError::Fatal(err.to_string()))
                        } => result,
                        _ = shutdown_handle.recv() => {
                            KafkaStreams::shutdown(&consumer, &stream_state).await;
                            break;
                        }
                    };

                    match result {
                        Ok(_) => continue,
                        Err(error) => match &error {
                            ConnectorError::Connection(msg) => {
                                error!("Connection error: {}", msg);
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                            ConnectorError::Fatal(msg) => {
                                error!("Fatal error: {}", msg);
                                break;
                            }
                            ConnectorError::Auth(msg) => {
                                error!("Authentication error: {}", msg);
                                break;
                            }
                            error => {
                                warn!("Non-fatal error: {}", error);
                            }
                        },
                    }
                }

                info!("Kafka stream processing terminated");
            });
        }).expect("Failed to spawn Kafka partitioned stream thread");

        ReceiverStream::new(stream_rx)
    }

    /// Handle individual Kafka message and route it to the proper partition stream
    async fn handle_message<M: Message>(
        msg: M,
        stream_state: &RwLock<StreamState>,
        stream_tx: &mpsc::Sender<PartitionStreamReceiver>,
        configured_tenant: Option<&str>,
        multi_tenant: bool,
    ) -> anyhow::Result<()> {
        let tp = TopicPartition::new(msg.topic().to_owned(), msg.partition());
        let (sender, new_receiver) = {
            let mut state = stream_state.write().await;
            if let Some(sender) = state.get_partition_sender(&tp) {
                (sender.clone(), None)
            } else {
                info!("Creating new stream for {:?}", tp);
                let (sender, receiver) = partition_stream::bounded(10_000, tp.clone());
                state.insert_partition_sender(tp, sender.clone());
                (sender, Some(receiver))
            }
        };
        if let Some(receiver) = new_receiver {
            stream_tx
                .send(receiver)
                .await
                .map_err(|_| anyhow::anyhow!("Kafka stream listener closed"))?;
        }
        sender.send(msg, configured_tenant, multi_tenant).await
    }

    async fn shutdown(consumer: &Arc<StreamConsumer>, stream_state: &RwLock<StreamState>) {
        info!("Gracefully stopping kafka partition streams!");
        stream_state.write().await.clear();
        consumer.unsubscribe();
    }

    fn create_consumer(context: KafkaContext) -> Arc<StreamConsumer> {
        let kafka_config = &context.config;
        let consumer_config = kafka_config.to_rdkafka_consumer_config();
        // ClientConfig can contain SASL passwords and OAuth client secrets.
        // Never emit the full configuration into logs.
        info!("Creating Kafka consumer from configured settings");

        let consumer: StreamConsumer = consumer_config
            .create_with_context(context.clone())
            .expect("Consumer creation failed");

        if consumer.recv().now_or_never().is_some() {
            panic!("Consumer should not have any messages");
        }

        let consumer = Arc::new(consumer);
        let topics = kafka_config
            .consumer()
            .expect("Consumer config is missing")
            .topics();

        KafkaStreams::subscribe(&consumer, &topics);

        consumer
    }

    fn subscribe(consumer: &Arc<StreamConsumer>, topics: &[&str]) {
        match consumer.subscribe(topics) {
            Ok(_) => {
                info!("Subscribed to topics: {:?}", topics);
            }
            Err(e) => {
                error!("Error subscribing to topics: {:?} {:?}", topics, e);
            }
        };
    }
}

#[cfg(test)]
mod routing_tests {
    use super::*;
    use crate::connectors::kafka::ConsumerRecord;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn publishing_a_new_receiver_does_not_block_revocation() {
        let state = RwLock::new(StreamState::new(1));
        let (tx, _rx) = mpsc::channel(1);
        let (_sender, first) = partition_stream::bounded(1, TopicPartition::new("first".into(), 0));
        tx.send(first).await.unwrap();
        let routing = KafkaStreams::handle_message(
            crate::connectors::kafka::message_conversion_tests::message("tenant-b"),
            &state,
            &tx,
            Some("tenant-a"),
            true,
        );
        tokio::pin!(routing);
        assert!(futures_util::poll!(&mut routing).is_pending());
        assert!(state.try_write().is_ok());
    }

    #[tokio::test]
    async fn rejected_record_is_delivered_to_partition_stream_receiver() {
        let state = RwLock::new(StreamState::new(1));
        let (tx, mut rx) = mpsc::channel(1);
        KafkaStreams::handle_message(
            crate::connectors::kafka::message_conversion_tests::message("tenant-b"),
            &state,
            &tx,
            Some("tenant-a"),
            true,
        )
        .await
        .unwrap();
        let partition = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("rejected record must create a partition stream")
            .unwrap();
        assert_eq!(
            partition.topic_partition(),
            &TopicPartition::new("trusted-topic".into(), 3)
        );
        partition
            .run_drain(|mut records| async move {
                let record = tokio::time::timeout(Duration::from_secs(1), records.next())
                    .await
                    .expect("marker must be routed to the partition receiver")
                    .unwrap();
                assert_eq!(
                    record.record,
                    ConsumerRecord::new(
                        None,
                        None,
                        "trusted-topic".into(),
                        3,
                        42,
                        Some(123456),
                        Some("tenant-a".into()),
                    )
                );
            })
            .await;
    }
}
