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

use crate::connectors::kafka::partition_stream::PartitionStreamSender;
use crate::connectors::kafka::{TopicPartition, TopicPartitionList};
use std::collections::HashMap;
use tracing::info;

pub(super) enum PartitionEntry {
    Active(PartitionStreamSender),
    Failed { generation: u64, reason: String },
}

pub struct StreamState {
    partitions: HashMap<TopicPartition, PartitionEntry>,
    next_generation: u64,
}

impl StreamState {
    pub fn new(capacity: usize) -> Self {
        Self {
            partitions: HashMap::with_capacity(capacity),
            next_generation: 1,
        }
    }

    pub(super) fn allocate_generation(&mut self) -> u64 {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        generation
    }

    pub(super) fn get_partition(&self, tp: &TopicPartition) -> Option<&PartitionEntry> {
        self.partitions.get(tp)
    }

    pub fn insert_partition_sender(
        &mut self,
        tp: TopicPartition,
        sender: PartitionStreamSender,
    ) -> Option<PartitionStreamSender> {
        match self.partitions.insert(tp, PartitionEntry::Active(sender)) {
            Some(PartitionEntry::Active(previous)) => Some(previous),
            _ => None,
        }
    }

    pub fn get_partition_sender(&self, tp: &TopicPartition) -> Option<&PartitionStreamSender> {
        match self.partitions.get(tp) {
            Some(PartitionEntry::Active(sender)) => Some(sender),
            _ => None,
        }
    }

    /// Marks an active partition as failed if its generation matches,
    /// terminating its sender so the partition is quarantined until revoked.
    ///
    /// Returns `true` when the transition occurred and the caller should pause
    /// the partition on the Kafka consumer.
    pub(super) fn mark_partition_failed(
        &mut self,
        tp: &TopicPartition,
        generation: u64,
        reason: String,
    ) -> bool {
        let should_fail = matches!(
            self.partitions.get(tp),
            Some(PartitionEntry::Active(sender)) if sender.generation() == generation
        );
        if !should_fail {
            return false;
        }
        if let Some(PartitionEntry::Active(sender)) = self
            .partitions
            .insert(tp.clone(), PartitionEntry::Failed { generation, reason })
        {
            sender.terminate();
            return true;
        }
        false
    }

    pub async fn terminate_partition_streams(&mut self, tpl: TopicPartitionList) {
        info!("Terminating streams: {:?}", tpl);

        for tp in tpl.tpl {
            match self.partitions.remove(&tp) {
                Some(PartitionEntry::Active(sender)) => {
                    info!("Terminating stream for {:?}", tp);
                    sender.terminate();
                    drop(sender);
                    info!("Stream terminated for {:?}", tp);
                }
                Some(PartitionEntry::Failed { generation, reason }) => {
                    info!(
                        ?tp,
                        generation,
                        %reason,
                        "Cleared quarantined failed partition state on rebalance revoke"
                    );
                }
                None => {
                    info!("Stream already completed for {:?}", tp);
                }
            }
        }

        info!("All streams terminated!");
    }

    pub fn clear(&mut self) {
        info!("Clearing all stream states...");
        for entry in self.partitions.values() {
            if let PartitionEntry::Active(sender) = entry {
                sender.terminate();
            }
        }
        self.partitions.clear();
    }
}
