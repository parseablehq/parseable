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
use crate::connectors::common::build_runtime;
use crate::connectors::common::processor::Processor;
use crate::connectors::common::shutdown::Shutdown;
use crate::connectors::kafka::TopicPartition;
use crate::connectors::kafka::consumer::KafkaStreams;
use crate::connectors::kafka::partition_stream::PartitionControlEvent;
use crate::connectors::kafka::processor::{BatchAttempt, StreamWorker};
use anyhow::Result;
use futures_util::{FutureExt, StreamExt};
use rdkafka::consumer::Consumer;
use std::future::Future;
use std::sync::Arc;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

fn shutdown_is_started(shutdown: &Shutdown) -> bool {
    shutdown.recv().now_or_never().is_some()
}

/// Reports unexpected partition worker termination (including task panics) back
/// to the consumer poll loop so the failing partition is isolated and paused
/// without affecting healthy partitions.
struct FailureReportGuard {
    tp: TopicPartition,
    generation: u64,
    revoked: CancellationToken,
    shutdown: Shutdown,
    control_tx: mpsc::UnboundedSender<PartitionControlEvent>,
    completed_cleanly: bool,
}

impl Drop for FailureReportGuard {
    fn drop(&mut self) {
        if !self.completed_cleanly
            && !self.revoked.is_cancelled()
            && !shutdown_is_started(&self.shutdown)
        {
            let _ = self.control_tx.send(PartitionControlEvent::Failed {
                tp: self.tp.clone(),
                generation: self.generation,
                reason: "partition worker exited unexpectedly or panicked".to_owned(),
            });
        }
    }
}

/// Owns the sink worker runtime and shuts it down without blocking on drop.
///
/// Dropping a `Runtime` directly inside an async context panics ("Cannot drop
/// a runtime in a context where blocking is not allowed") — which is exactly
/// where the connector future is dropped when the server shuts down or a
/// sibling future in `try_join!` fails.
struct WorkerRuntime(Option<Runtime>);

impl WorkerRuntime {
    fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.0
            .as_ref()
            .expect("worker runtime is only taken on drop")
            .spawn(future)
    }
}

impl Drop for WorkerRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

pub struct KafkaSinkConnector<P>
where
    P: Processor<BatchAttempt, ()>,
{
    streams: KafkaStreams,
    stream_processor: Arc<StreamWorker<P>>,
    runtime: WorkerRuntime,
}

impl<P> KafkaSinkConnector<P>
where
    P: Processor<BatchAttempt, ()> + Send + Sync + 'static,
{
    pub fn new(kafka_streams: KafkaStreams, processor: P) -> Self {
        let consumer = kafka_streams.consumer();
        let stream_processor = Arc::new(StreamWorker::new(
            Arc::new(processor),
            Arc::clone(&consumer),
            kafka_streams.shutdown_handle(),
        ));

        let runtime = build_runtime(
            consumer.context().config.partition_listener_concurrency,
            "kafka-sink-worker",
        )
        .expect("Failed to build runtime");

        Self {
            streams: kafka_streams,
            stream_processor,
            runtime: WorkerRuntime(Some(runtime)),
        }
    }

    pub async fn run(self) -> Result<()> {
        let shutdown = self.streams.shutdown_handle();
        self.streams
            .partitioned()
            .map(|partition_stream| {
                let worker = Arc::clone(&self.stream_processor);
                let shutdown = shutdown.clone();
                let tp = partition_stream.topic_partition().clone();
                let generation = partition_stream.generation();
                let revoked = partition_stream.revoked_token();
                let control_tx = partition_stream.control_sender();
                self.runtime.spawn(async move {
                    let mut guard = FailureReportGuard {
                        tp: tp.clone(),
                        generation,
                        revoked: revoked.clone(),
                        shutdown: shutdown.clone(),
                        control_tx: control_tx.clone(),
                        completed_cleanly: false,
                    };
                    let failed_reason = Arc::new(std::sync::Mutex::new(None::<String>));
                    let failed_reason_inner = Arc::clone(&failed_reason);

                    partition_stream
                        .run_drain(|partition_records| {
                            let tp = tp.clone();
                            let worker = Arc::clone(&worker);
                            let failed_reason = Arc::clone(&failed_reason_inner);
                            async move {
                                info!("Starting task for partition: {:?}", tp);

                                if let Err(err) = worker
                                    .process_partition(tp.clone(), partition_records)
                                    .await
                                {
                                    error!(
                                        ?tp,
                                        %err,
                                        "Kafka partition stopped with uncommitted offsets"
                                    );
                                    *failed_reason.lock().unwrap_or_else(|e| e.into_inner()) =
                                        Some(err.to_string());
                                }
                            }
                        })
                        .await;

                    if let Some(reason) = failed_reason
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take()
                        && !revoked.is_cancelled()
                        && !shutdown_is_started(&shutdown)
                    {
                        let _ = control_tx.send(PartitionControlEvent::Failed {
                            tp: tp.clone(),
                            generation,
                            reason,
                        });
                    }
                    guard.completed_cleanly = true;

                    info!("Task completed for partition: {:?}", tp);
                })
            })
            .for_each_concurrent(None, |task| async {
                if let Err(e) = task.await {
                    error!("Task failed: {:?}", e);
                }
            })
            .await;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{FailureReportGuard, WorkerRuntime};
    use crate::connectors::common::build_runtime;
    use crate::connectors::common::shutdown::Shutdown;
    use crate::connectors::kafka::TopicPartition;
    use crate::connectors::kafka::partition_stream::PartitionControlEvent;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn worker_runtime_can_be_dropped_inside_async_context() {
        // A bare `Runtime` dropped here would panic ("Cannot drop a runtime in
        // a context where blocking is not allowed"). This is the failure path
        // hit when the connector future is cancelled by `try_join!`.
        let runtime = WorkerRuntime(Some(build_runtime(1, "test-worker").unwrap()));
        drop(runtime);
    }

    #[tokio::test]
    async fn panicking_worker_task_emits_partition_failed_event_unless_shutdown_or_revoked() {
        let tp = TopicPartition::new("logs".into(), 4);

        // (a) Panic emits Failed.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let tp_clone = tp.clone();
        let handle = tokio::spawn(async move {
            let _guard = FailureReportGuard {
                tp: tp_clone,
                generation: 9,
                revoked: CancellationToken::new(),
                shutdown: Shutdown::default(),
                control_tx: tx,
                completed_cleanly: false,
            };
            panic!("simulated worker panic");
        });
        assert!(handle.await.is_err());
        match rx.try_recv().expect("panic must emit Failed control event") {
            PartitionControlEvent::Failed {
                tp: failed_tp,
                generation,
                reason,
            } => {
                assert_eq!(failed_tp, tp);
                assert_eq!(generation, 9);
                assert!(reason.contains("panicked"));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // (b) Clean completion emits nothing.
        let (tx, mut rx) = mpsc::unbounded_channel();
        {
            let mut guard = FailureReportGuard {
                tp: tp.clone(),
                generation: 9,
                revoked: CancellationToken::new(),
                shutdown: Shutdown::default(),
                control_tx: tx,
                completed_cleanly: false,
            };
            guard.completed_cleanly = true;
        }
        assert!(rx.try_recv().is_err());

        // (c) Shutdown suppresses failure report.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let shutdown = Shutdown::default();
        shutdown.start();
        {
            let _guard = FailureReportGuard {
                tp: tp.clone(),
                generation: 9,
                revoked: CancellationToken::new(),
                shutdown,
                control_tx: tx,
                completed_cleanly: false,
            };
        }
        assert!(rx.try_recv().is_err());

        // (d) Revocation suppresses failure report.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let revoked = CancellationToken::new();
        revoked.cancel();
        {
            let _guard = FailureReportGuard {
                tp,
                generation: 9,
                revoked,
                shutdown: Shutdown::default(),
                control_tx: tx,
                completed_cleanly: false,
            };
        }
        assert!(rx.try_recv().is_err());
    }
}
