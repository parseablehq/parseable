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
use crate::connectors::kafka::partition_stream::{
    EnqueueOutcome, PartitionClosed, PartitionControlEvent, PartitionStreamReceiver,
};
use crate::connectors::kafka::state::{PartitionEntry, StreamState};
use crate::connectors::kafka::{KafkaContext, StreamConsumer, TopicPartition, partition_stream};
use futures_util::FutureExt;
use rdkafka::Message;
use rdkafka::Statistics;
use rdkafka::consumer::Consumer;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, error, info, warn};

/// Narrow pause/resume abstraction over `StreamConsumer` so per-partition
/// backpressure and failure isolation can be unit tested without a broker.
pub(super) trait PartitionController: Send + Sync {
    fn pause_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()>;
    fn resume_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()>;
}

impl PartitionController for StreamConsumer {
    fn pause_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()> {
        let mut tpl = rdkafka::TopicPartitionList::new();
        tpl.add_partition(&tp.topic, tp.partition);
        self.pause(&tpl)
    }

    fn resume_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()> {
        let mut tpl = rdkafka::TopicPartitionList::new();
        tpl.add_partition(&tp.topic, tp.partition);
        self.resume(&tpl)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RouteError {
    StreamListenerClosed,
    PartitionClosed { tp: TopicPartition, generation: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollErrorAction {
    ContinueDebug,
    ContinueWarn,
    SleepAndContinue,
    Break,
}

fn classify_poll_error(error: &ConnectorError) -> PollErrorAction {
    match error {
        ConnectorError::Kafka(rdkafka::error::KafkaError::PartitionEOF(partition)) => {
            debug!(partition, "Reached end of Kafka partition");
            PollErrorAction::ContinueDebug
        }
        ConnectorError::Connection(msg) => {
            error!("Connection error: {}", msg);
            PollErrorAction::SleepAndContinue
        }
        ConnectorError::Fatal(msg) => {
            error!("Fatal error: {}", msg);
            PollErrorAction::Break
        }
        ConnectorError::Auth(msg) => {
            error!("Authentication error: {}", msg);
            PollErrorAction::Break
        }
        error => {
            warn!("Non-fatal error: {}", error);
            PollErrorAction::ContinueWarn
        }
    }
}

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
    /// 3. Updates existing streams without blocking healthy partitions, pausing individual
    ///    backpressured or failed partitions via librdkafka's per-partition pause/resume.
    /// 4. Listens for shutdown signals and gracefully terminates all partition streams, unsubscribing the consumer.
    ///
    /// Limitations and References:
    ///   - Issues with `split_partition_queue` in rust-rdkafka:
    ///   - https://github.com/fede1024/rust-rdkafka/issues/535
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
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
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

        std::thread::Builder::new()
            .name("kafka-streams-thread".to_string())
            .spawn(move || {
                tokio_handle.block_on(async move {
                    loop {
                        tokio::select! {
                            biased;
                            _ = shutdown_handle.recv() => {
                                KafkaStreams::shutdown(&consumer, &stream_state).await;
                                break;
                            }
                            Some(control_event) = control_rx.recv() => {
                                KafkaStreams::handle_control_event(
                                    control_event,
                                    &stream_state,
                                    consumer.as_ref(),
                                )
                                .await;
                            }
                            recv_result = consumer.recv() => {
                                match recv_result {
                                    Ok(msg) => {
                                        match KafkaStreams::handle_message(
                                            msg,
                                            &stream_state,
                                            &stream_tx,
                                            &control_tx,
                                            consumer.as_ref(),
                                            configured_tenant.as_deref(),
                                            multi_tenant,
                                        )
                                        .await
                                        {
                                            Ok(()) => {}
                                            Err(RouteError::PartitionClosed { tp, generation }) => {
                                                KafkaStreams::handle_control_event(
                                                    PartitionControlEvent::Failed {
                                                        tp,
                                                        generation,
                                                        reason: "Kafka partition receiver closed"
                                                            .to_owned(),
                                                    },
                                                    &stream_state,
                                                    consumer.as_ref(),
                                                )
                                                .await;
                                            }
                                            Err(RouteError::StreamListenerClosed) => {
                                                error!("Fatal error: Kafka stream listener closed");
                                                break;
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        let connector_err = ConnectorError::from(err);
                                        match classify_poll_error(&connector_err) {
                                            PollErrorAction::ContinueDebug
                                            | PollErrorAction::ContinueWarn => {}
                                            PollErrorAction::SleepAndContinue => {
                                                tokio::time::sleep(Duration::from_secs(1)).await;
                                            }
                                            PollErrorAction::Break => break,
                                        }
                                    }
                                }
                            }
                        }
                    }

                    info!("Kafka stream processing terminated");
                });
            })
            .expect("Failed to spawn Kafka partitioned stream thread");

        ReceiverStream::new(stream_rx)
    }

    /// Handle individual Kafka message and route it to the proper partition stream
    /// without blocking healthy partitions when one partition is slow or failed.
    async fn handle_message<M: Message, C: PartitionController>(
        msg: M,
        stream_state: &RwLock<StreamState>,
        stream_tx: &mpsc::Sender<PartitionStreamReceiver>,
        control_tx: &mpsc::UnboundedSender<PartitionControlEvent>,
        controller: &C,
        configured_tenant: Option<&str>,
        multi_tenant: bool,
    ) -> Result<(), RouteError> {
        let tp = TopicPartition::new(msg.topic().to_owned(), msg.partition());
        let (sender, new_receiver) = {
            let mut state = stream_state.write().await;
            match state.get_partition(&tp) {
                Some(PartitionEntry::Active(sender)) => (sender.clone(), None),
                Some(PartitionEntry::Failed { .. }) => {
                    drop(state);
                    if let Err(err) = controller.pause_partition(&tp) {
                        warn!(?tp, %err, "Failed to re-pause isolated Kafka partition");
                    }
                    debug!(?tp, "Ignoring message for isolated failed Kafka partition");
                    return Ok(());
                }
                None => {
                    let generation = state.allocate_generation();
                    info!(?tp, generation, "Creating new stream for partition");
                    let (sender, receiver) =
                        partition_stream::channel(tp.clone(), generation, control_tx.clone());
                    state.insert_partition_sender(tp.clone(), sender.clone());
                    (sender, Some(receiver))
                }
            }
        };
        if let Some(receiver) = new_receiver {
            stream_tx
                .send(receiver)
                .await
                .map_err(|_| RouteError::StreamListenerClosed)?;
        }
        match sender.try_enqueue(msg, configured_tenant, multi_tenant) {
            Ok(
                EnqueueOutcome::Enqueued | EnqueueOutcome::Revoked | EnqueueOutcome::StaleOffset,
            ) => Ok(()),
            Ok(EnqueueOutcome::ShouldPause) => {
                if let Err(err) = controller.pause_partition(&tp) {
                    warn!(?tp, %err, "Failed to pause backpressured Kafka partition");
                } else if sender.mark_paused_and_check_already_drained() {
                    if let Err(err) = controller.resume_partition(&tp) {
                        sender.clear_resume_notified();
                        warn!(
                            ?tp,
                            %err,
                            "Failed to immediately resume drained Kafka partition"
                        );
                    } else {
                        sender.clear_paused();
                    }
                }
                Ok(())
            }
            Err(PartitionClosed) => Err(RouteError::PartitionClosed {
                tp,
                generation: sender.generation(),
            }),
        }
    }

    async fn handle_control_event<C: PartitionController>(
        event: PartitionControlEvent,
        stream_state: &RwLock<StreamState>,
        controller: &C,
    ) {
        match event {
            PartitionControlEvent::Resume { tp, generation } => {
                let sender = {
                    let state = stream_state.read().await;
                    match state.get_partition(&tp) {
                        Some(PartitionEntry::Active(sender))
                            if sender.generation() == generation =>
                        {
                            Some(sender.clone())
                        }
                        _ => None,
                    }
                };
                if let Some(sender) = sender
                    && sender.can_resume()
                {
                    match controller.resume_partition(&tp) {
                        Ok(()) => {
                            sender.clear_paused();
                            debug!(
                                ?tp,
                                generation, "Resumed Kafka partition after backpressure drained"
                            );
                        }
                        Err(err) => {
                            sender.clear_resume_notified();
                            warn!(?tp, generation, %err, "Failed to resume Kafka partition");
                        }
                    }
                }
            }
            PartitionControlEvent::Failed {
                tp,
                generation,
                reason,
            } => {
                if stream_state
                    .write()
                    .await
                    .mark_partition_failed(&tp, generation, reason.clone())
                {
                    if let Err(err) = controller.pause_partition(&tp) {
                        warn!(
                            ?tp,
                            generation,
                            %err,
                            "Failed to pause isolated Kafka partition"
                        );
                    }
                    error!(
                        ?tp,
                        generation,
                        %reason,
                        "Isolated failing Kafka partition; paused consumption while healthy partitions continue"
                    );
                }
            }
        }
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
    use crate::connectors::kafka::partition_stream::PARTITION_HIGH_WATERMARK_BYTES;
    use crate::connectors::kafka::{ConsumerRecord, TopicPartitionList};
    use futures_util::StreamExt;
    use rdkafka::message::{OwnedMessage, Timestamp};
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeController {
        paused: Mutex<Vec<TopicPartition>>,
        resumed: Mutex<Vec<TopicPartition>>,
    }

    impl FakeController {
        fn paused(&self) -> Vec<TopicPartition> {
            self.paused.lock().unwrap().clone()
        }

        fn resumed(&self) -> Vec<TopicPartition> {
            self.resumed.lock().unwrap().clone()
        }
    }

    impl PartitionController for FakeController {
        fn pause_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()> {
            self.paused.lock().unwrap().push(tp.clone());
            Ok(())
        }

        fn resume_partition(&self, tp: &TopicPartition) -> rdkafka::error::KafkaResult<()> {
            self.resumed.lock().unwrap().push(tp.clone());
            Ok(())
        }
    }

    fn owned_message(topic: &str, partition: i32, offset: i64, payload_len: usize) -> OwnedMessage {
        OwnedMessage::new(
            Some(vec![b'a'; payload_len]),
            None,
            topic.to_owned(),
            Timestamp::CreateTime(123456),
            partition,
            offset,
            None,
        )
    }

    #[tokio::test]
    async fn publishing_a_new_receiver_does_not_block_revocation() {
        let state = RwLock::new(StreamState::new(1));
        let (tx, _rx) = mpsc::channel(1);
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let (_sender, first) = partition_stream::channel(
            TopicPartition::new("first".into(), 0),
            1,
            control_tx.clone(),
        );
        tx.send(first).await.unwrap();
        let routing = KafkaStreams::handle_message(
            crate::connectors::kafka::message_conversion_tests::message("tenant-b"),
            &state,
            &tx,
            &control_tx,
            &controller,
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
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        KafkaStreams::handle_message(
            crate::connectors::kafka::message_conversion_tests::message("tenant-b"),
            &state,
            &tx,
            &control_tx,
            &controller,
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

    #[test]
    fn partition_eof_is_non_fatal_and_logged_at_debug_not_warn() {
        #[derive(Clone)]
        struct LogWriter(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let output = Arc::new(Mutex::new(Vec::new()));
        let writer = LogWriter(Arc::clone(&output));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();

        let eof_action = tracing::subscriber::with_default(subscriber, || {
            let err = ConnectorError::from(rdkafka::error::KafkaError::PartitionEOF(3));
            classify_poll_error(&err)
        });
        assert_eq!(eof_action, PollErrorAction::ContinueDebug);
        assert!(
            output.lock().unwrap().is_empty(),
            "PartitionEOF must not emit warn/error logs: {}",
            String::from_utf8_lossy(&output.lock().unwrap())
        );

        let generic_err = ConnectorError::from(rdkafka::error::KafkaError::Canceled);
        assert_eq!(
            classify_poll_error(&generic_err),
            PollErrorAction::ContinueWarn
        );
        assert_eq!(
            classify_poll_error(&ConnectorError::Connection("broker down".into())),
            PollErrorAction::SleepAndContinue
        );
        assert_eq!(
            classify_poll_error(&ConnectorError::Fatal("fatal".into())),
            PollErrorAction::Break
        );
        assert_eq!(
            classify_poll_error(&ConnectorError::Auth("bad creds".into())),
            PollErrorAction::Break
        );
    }

    #[tokio::test]
    async fn slow_partition_pauses_only_itself_while_healthy_partition_keeps_flowing() {
        let state = RwLock::new(StreamState::new(4));
        let (stream_tx, mut stream_rx) = mpsc::channel(8);
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let tp0 = TopicPartition::new("logs".into(), 0);
        let tp1 = TopicPartition::new("logs".into(), 1);

        // Fill partition 0 past the high watermark (24 MiB) in 4 MiB chunks.
        let chunk = 4 * 1024 * 1024;
        for offset in 0..6 {
            KafkaStreams::handle_message(
                owned_message("logs", 0, offset, chunk),
                &state,
                &stream_tx,
                &control_tx,
                &controller,
                None,
                false,
            )
            .await
            .unwrap();
        }
        assert_eq!(controller.paused(), vec![tp0.clone()]);
        assert!(controller.resumed().is_empty());

        // Route 100 messages to healthy partition 1 with zero blocking.
        for offset in 0..100 {
            KafkaStreams::handle_message(
                owned_message("logs", 1, offset, 64),
                &state,
                &stream_tx,
                &control_tx,
                &controller,
                None,
                false,
            )
            .await
            .unwrap();
        }
        assert_eq!(controller.paused(), vec![tp0.clone()]);

        let rx0 = stream_rx.recv().await.unwrap();
        let rx1 = stream_rx.recv().await.unwrap();
        assert_eq!(rx0.topic_partition(), &tp0);
        assert_eq!(rx1.topic_partition(), &tp1);

        // All 100 messages for healthy partition 1 are delivered immediately.
        let p1_received = Arc::new(Mutex::new(Vec::new()));
        let p1_received_clone = Arc::clone(&p1_received);
        let p1_handle = tokio::spawn(async move {
            rx1.run_drain(|mut records| async move {
                while let Some(rec) = records.next().await {
                    p1_received_clone.lock().unwrap().push(rec.record.offset);
                    if p1_received_clone.lock().unwrap().len() == 100 {
                        break;
                    }
                }
            })
            .await;
        });
        tokio::time::timeout(Duration::from_secs(2), p1_handle)
            .await
            .expect("healthy partition must not be stalled")
            .unwrap();
        assert_eq!(p1_received.lock().unwrap().len(), 100);

        // Drain 2 chunks (8 MiB) from partition 0 so remaining bytes == 16 MiB (low watermark).
        let p0_handle = tokio::spawn(async move {
            rx0.run_drain(|mut records| async move {
                for _ in 0..2 {
                    let item = records.next().await.unwrap();
                    drop(item);
                }
            })
            .await;
        });
        tokio::time::timeout(Duration::from_secs(2), p0_handle)
            .await
            .unwrap()
            .unwrap();

        let event = control_rx
            .try_recv()
            .expect("draining below low watermark must emit Resume");
        KafkaStreams::handle_control_event(event, &state, &controller).await;
        assert_eq!(controller.resumed(), vec![tp0]);
    }

    #[tokio::test]
    async fn failing_partition_is_isolated_and_paused_without_killing_other_partitions() {
        let state = RwLock::new(StreamState::new(4));
        let (stream_tx, mut stream_rx) = mpsc::channel(8);
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let tp0 = TopicPartition::new("logs".into(), 0);
        let tp1 = TopicPartition::new("logs".into(), 1);

        // Seed both partitions.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 1, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        KafkaStreams::handle_message(
            owned_message("logs", 1, 1, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();

        let rx0 = stream_rx.recv().await.unwrap();
        let rx1 = stream_rx.recv().await.unwrap();
        let gen0 = rx0.generation();

        // Simulate partition 0 worker crashing/exiting and dropping its receiver.
        drop(rx0);

        let err = KafkaStreams::handle_message(
            owned_message("logs", 0, 2, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .expect_err("dropped receiver must report PartitionClosed");
        assert_eq!(
            err,
            RouteError::PartitionClosed {
                tp: tp0.clone(),
                generation: gen0,
            }
        );

        // Poll loop translates PartitionClosed into Failed isolation (non-fatal).
        KafkaStreams::handle_control_event(
            PartitionControlEvent::Failed {
                tp: tp0.clone(),
                generation: gen0,
                reason: "worker failed".to_owned(),
            },
            &state,
            &controller,
        )
        .await;
        assert_eq!(controller.paused(), vec![tp0.clone()]);
        assert!(matches!(
            state.read().await.get_partition(&tp0),
            Some(PartitionEntry::Failed { .. })
        ));

        // Stray message for quarantined partition 0 is ignored without fatal error or respawn.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 3, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        assert!(stream_rx.try_recv().is_err());

        // Healthy partition 1 continues receiving and processing messages normally.
        KafkaStreams::handle_message(
            owned_message("logs", 1, 2, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let received_clone = Arc::clone(&received);
        rx1.run_drain(|mut records| async move {
            for _ in 0..2 {
                let rec = records.next().await.unwrap();
                received_clone.lock().unwrap().push(rec.record.offset);
            }
        })
        .await;
        assert_eq!(*received.lock().unwrap(), vec![1, 2]);
        assert!(matches!(
            state.read().await.get_partition(&tp1),
            Some(PartitionEntry::Active(_))
        ));
    }

    #[tokio::test]
    async fn stale_generation_resume_or_failure_after_rebalance_revoke_is_ignored() {
        let state = RwLock::new(StreamState::new(2));
        let (stream_tx, mut stream_rx) = mpsc::channel(4);
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let tp = TopicPartition::new("logs".into(), 0);

        // Generation 1.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 1, 16),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let rx_gen1 = stream_rx.recv().await.unwrap();
        let gen1 = rx_gen1.generation();

        // Rebalance revokes generation 1.
        state
            .write()
            .await
            .terminate_partition_streams(TopicPartitionList::new(vec![tp.clone()]))
            .await;

        // Reassigned as generation 2 and paused due to high watermark.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 2, PARTITION_HIGH_WATERMARK_BYTES),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let _rx_gen2 = stream_rx.recv().await.unwrap();
        assert_eq!(controller.paused(), vec![tp.clone()]);

        // Stale Resume from generation 1 must be ignored.
        KafkaStreams::handle_control_event(
            PartitionControlEvent::Resume {
                tp: tp.clone(),
                generation: gen1,
            },
            &state,
            &controller,
        )
        .await;
        assert!(controller.resumed().is_empty());

        // Stale Failed from generation 1 must also be ignored.
        KafkaStreams::handle_control_event(
            PartitionControlEvent::Failed {
                tp: tp.clone(),
                generation: gen1,
                reason: "stale failure".to_owned(),
            },
            &state,
            &controller,
        )
        .await;
        assert_eq!(controller.paused().len(), 1);
        assert!(matches!(
            state.read().await.get_partition(&tp),
            Some(PartitionEntry::Active(sender)) if sender.generation() != gen1 && sender.is_paused()
        ));
    }

    #[tokio::test]
    async fn rebalance_revoke_clears_failed_quarantine_for_future_reassignment() {
        let state = RwLock::new(StreamState::new(2));
        let (stream_tx, mut stream_rx) = mpsc::channel(4);
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let tp = TopicPartition::new("logs".into(), 0);

        KafkaStreams::handle_message(
            owned_message("logs", 0, 10, 16),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let rx1 = stream_rx.recv().await.unwrap();
        let gen1 = rx1.generation();

        KafkaStreams::handle_control_event(
            PartitionControlEvent::Failed {
                tp: tp.clone(),
                generation: gen1,
                reason: "boom".to_owned(),
            },
            &state,
            &controller,
        )
        .await;
        assert!(matches!(
            state.read().await.get_partition(&tp),
            Some(PartitionEntry::Failed { .. })
        ));

        // Revoke clears the quarantine entry.
        state
            .write()
            .await
            .terminate_partition_streams(TopicPartitionList::new(vec![tp.clone()]))
            .await;
        assert!(state.read().await.get_partition(&tp).is_none());

        // Subsequent reassignment creates a fresh Active stream with a new generation.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 11, 16),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let rx2 = stream_rx
            .try_recv()
            .expect("reassigned partition must spawn a fresh receiver");
        assert!(rx2.generation() > gen1);
        assert!(matches!(
            state.read().await.get_partition(&tp),
            Some(PartitionEntry::Active(_))
        ));
    }

    #[tokio::test]
    async fn revoke_while_paused_discards_parked_messages_and_starts_fresh_on_reassign() {
        let state = RwLock::new(StreamState::new(2));
        let (stream_tx, mut stream_rx) = mpsc::channel(4);
        let (control_tx, mut control_rx) = mpsc::unbounded_channel();
        let controller = FakeController::default();
        let tp = TopicPartition::new("logs".into(), 0);

        // Fill generation 1 past high watermark so it becomes paused with parked messages.
        KafkaStreams::handle_message(
            owned_message("logs", 0, 50, PARTITION_HIGH_WATERMARK_BYTES),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let rx1 = stream_rx.recv().await.unwrap();
        let gen1 = rx1.generation();
        assert_eq!(controller.paused(), vec![tp.clone()]);

        // Revoke while paused: old stream is cancelled and parked messages are discarded.
        state
            .write()
            .await
            .terminate_partition_streams(TopicPartitionList::new(vec![tp.clone()]))
            .await;
        rx1.run_drain(|_| async { panic!("revoked paused receiver must not process parked data") })
            .await;
        assert!(control_rx.try_recv().is_err());

        // Reassign and deliver from last committed offset (50 again — valid in new generation!).
        KafkaStreams::handle_message(
            owned_message("logs", 0, 50, 32),
            &state,
            &stream_tx,
            &control_tx,
            &controller,
            None,
            false,
        )
        .await
        .unwrap();
        let rx2 = stream_rx.recv().await.unwrap();
        assert!(rx2.generation() > gen1);
        let got = Arc::new(Mutex::new(Vec::new()));
        let got_clone = Arc::clone(&got);
        rx2.run_drain(|mut records| async move {
            let rec = records.next().await.unwrap();
            got_clone.lock().unwrap().push(rec.record.offset);
        })
        .await;
        assert_eq!(*got.lock().unwrap(), vec![50]);
    }
}
