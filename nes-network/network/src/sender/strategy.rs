/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

//! Sender strategies: the sender-side counterpart of the receiver gateways. A sender strategy applies
//! the fault tolerance strategy of the region a region bridge leaves. Channels that are not region
//! bridges have no strategy at all.

use super::control::{NetworkServiceControlCommand, NetworkServiceController};
use super::sender::parse_barrier_token;
use crate::protocol::{OriginSequenceNumber, TupleBuffer};
use crate::receiver::RegionStrategy;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{trace, warn};

type CheckpointOriginId = u64;
type Epoch = u64;
type EpochTimestamp = u64;

/// The highest checkpoint epoch a sender channel completed, and when it was completed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompletedEpoch {
    pub epoch: u64,
    /// Milliseconds since the unix epoch
    pub completed_at_ms: u64,
}

/// Shared between a channel's strategy, which completes epochs, and the network service, which
/// collects them for the supervisor. Survives reconnects of the channel.
#[derive(Clone, Default)]
pub(super) struct CompletedEpochHandle(Arc<Mutex<Option<CompletedEpoch>>>);

impl CompletedEpochHandle {
    /// Keeps the highest completed epoch; an older epoch completing late does not overwrite it.
    fn complete(&self, epoch: Epoch) {
        let completed_at_ms =
            SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
        let mut latest = self.0.lock().expect("BUG: nothing panics while holding this lock");
        if latest.is_none_or(|latest| epoch > latest.epoch) {
            *latest = Some(CompletedEpoch { epoch, completed_at_ms });
        }
    }

    /// Marks every epoch as completed: a closed or cancelled channel does not hold back any epoch.
    pub fn close(&self) {
        self.complete(Epoch::MAX);
    }

    pub fn latest(&self) -> Option<CompletedEpoch> {
        *self.0.lock().expect("BUG: nothing panics while holding this lock")
    }
}

/// An acknowledgement received from the receiver channel: the acknowledged buffer and the receiver's
/// low watermark sequence number for the buffer's origin.
#[derive(Clone, Copy, Debug)]
pub(super) struct AckMessage {
    pub seq: OriginSequenceNumber,
    pub low_watermark_sn: u64,
}

#[derive(Clone)]
pub(super) enum SenderStrategy {
    NoOp(NoOpStrategy),
    Trimming(TrimmingStrategy),
    StatefulCheckpoint(StatefulCheckpointStrategy),
}

impl SenderStrategy {
    /// Returns `None` if the channel is not a region bridge; such channels skip all strategy calls.
    pub fn new(
        is_region_bridge: bool,
        region_strategy: RegionStrategy,
        own_controller: NetworkServiceController,
        completed_epoch: CompletedEpochHandle,
    ) -> Option<Self> {
        if !is_region_bridge {
            return None;
        }
        Some(match region_strategy {
            RegionStrategy::ZeroStateCheckpointing => Self::Trimming(TrimmingStrategy::new(own_controller)),
            RegionStrategy::StatefulCheckpointing => {
                Self::StatefulCheckpoint(StatefulCheckpointStrategy::new(completed_epoch))
            }
            RegionStrategy::DeduplicateOnly | RegionStrategy::BackupOnly => Self::NoOp(NoOpStrategy),
        })
    }

    /// Called once a buffer was handed to the network socket.
    pub fn on_send(&mut self, buffer: &TupleBuffer) {
        match self {
            Self::NoOp(strategy) => strategy.on_send(buffer),
            Self::Trimming(strategy) => strategy.on_send(buffer),
            Self::StatefulCheckpoint(strategy) => strategy.on_send(buffer),
        }
    }

    /// Called once the receiver acknowledged `buffer`.
    pub async fn on_ack(&mut self, ack: AckMessage, buffer: &TupleBuffer) {
        match self {
            Self::NoOp(strategy) => strategy.on_ack(ack, buffer),
            Self::Trimming(strategy) => strategy.on_ack(ack, buffer).await,
            Self::StatefulCheckpoint(strategy) => strategy.on_ack(ack, buffer),
        }
    }

    /// Called once the receiver channel turned out to be tombstoned: it will never acknowledge a buffer
    /// again. Afterwards, the strategy short circuits, and the tombstone handler acknowledges every
    /// buffer immediately via `on_ack`.
    pub async fn on_tombstone(&mut self) {
        match self {
            Self::NoOp(_) => {}
            Self::Trimming(strategy) => strategy.on_tombstone().await,
            Self::StatefulCheckpoint(strategy) => strategy.on_tombstone(),
        }
    }
}

/// Used for regions that neither trim nor checkpoint.
#[derive(Clone)]
pub(super) struct NoOpStrategy;

impl NoOpStrategy {
    fn on_send(&mut self, _buffer: &TupleBuffer) {}
    fn on_ack(&mut self, _ack: AckMessage, _buffer: &TupleBuffer) {}
}

/// Zero state checkpointing: a barrier is complete once the receiver's low watermark for the barrier's
/// origin passed the sequence number of the buffer that carried it. Completed barriers are confirmed to
/// the barrier's origin, which can then trim its log.
#[derive(Clone)]
pub(super) struct TrimmingStrategy {
    /// Origin id -> list of (sequence number, barrier token)
    pending_barriers: HashMap<u64, Vec<(u64, String)>>,
    own_controller: NetworkServiceController,
    /// Once tombstoned, every barrier is confirmed right away.
    tombstoned: bool,
}

impl TrimmingStrategy {
    fn new(own_controller: NetworkServiceController) -> Self {
        Self { pending_barriers: HashMap::new(), own_controller, tombstoned: false }
    }

    fn on_send(&mut self, _buffer: &TupleBuffer) {}

    /// Confirms all pending barriers; barriers of buffers acknowledged later are confirmed in `on_ack`.
    async fn on_tombstone(&mut self) {
        self.tombstoned = true;
        let pending: Vec<String> =
            self.pending_barriers.drain().flat_map(|(_, barriers)| barriers.into_iter().map(|(_, barrier)| barrier)).collect();
        self.confirm(pending).await;
    }

    async fn on_ack(&mut self, ack: AckMessage, buffer: &TupleBuffer) {
        if self.tombstoned {
            self.confirm(buffer.barriers.iter().cloned()).await;
            return;
        }
        let (origin_id, sequence_number, _) = ack.seq;

        // set barrier as pending
        for barrier in &buffer.barriers {
            self.pending_barriers.entry(origin_id).or_default().push((sequence_number, barrier.clone()));
        }

        // find barriers <= low watermark for current origin
        let mut ready_barriers = Vec::new();
        if let Some(barriers) = self.pending_barriers.get_mut(&origin_id) {
            let mut i = 0;
            while i < barriers.len() {
                if barriers[i].0 <= ack.low_watermark_sn {
                    ready_barriers.push(barriers.swap_remove(i).1);
                } else {
                    i += 1;
                }
            }
        }

        self.confirm(ready_barriers).await;
    }

    /// Sends barrier confirmations
    async fn confirm(&self, barriers: impl IntoIterator<Item = String>) {
        for barrier in barriers {
            let (host, channel_id, origin_id, epoch) = parse_barrier_token(&barrier);
            let _ = self
                .own_controller
                .send(NetworkServiceControlCommand::SendBarrierComplete(host, channel_id, origin_id, epoch, false))
                .await;
        }
    }
}

/// Stateful checkpointing: tracks the checkpoint stamps of acknowledged buffers. An epoch is acknowledged
/// once all of its epoch timestamps, from 0 up to the one marked last in the epoch, were acknowledged
/// without gaps. Mirrors the query engine's `EpochCompletionTracker`.
#[derive(Clone)]
pub(super) struct StatefulCheckpointStrategy {
    /// Assumption: a channel carries the buffers of exactly one parent pipeline, so exactly one checkpoint origin id.
    origin_id: Option<CheckpointOriginId>,
    /// Epochs that are not acknowledged yet. Several can be open at once, as acks lag behind the sends.
    epochs: BTreeMap<Epoch, EpochProgress>,
    completed_epoch: CompletedEpochHandle,
    /// Once tombstoned, all epochs count as completed and acks are ignored.
    tombstoned: bool,
}

impl StatefulCheckpointStrategy {
    fn new(completed_epoch: CompletedEpochHandle) -> Self {
        Self { origin_id: None, epochs: BTreeMap::new(), completed_epoch, tombstoned: false }
    }

    fn on_send(&mut self, _buffer: &TupleBuffer) {}

    fn on_tombstone(&mut self) {
        self.tombstoned = true;
        self.epochs.clear();
        self.completed_epoch.close();
    }

    fn on_ack(&mut self, _ack: AckMessage, buffer: &TupleBuffer) {
        if self.tombstoned {
            return;
        }
        // ACK messages drop the checkpoint stamp, it is taken from the buffer that waited for the ack
        let (origin_id, epoch, timestamp, last_in_epoch) = buffer.checkpoint;
        // closing buffers and buffers that were never stamped (origin id 0) do not belong to an epoch
        if buffer.closing || origin_id == 0 {
            return;
        }
        match self.origin_id {
            None => self.origin_id = Some(origin_id),
            Some(known) if known != origin_id => {
                warn!("Sender channel received checkpoint origin {origin_id}, but already tracks origin {known}");
                debug_assert!(false, "a sender channel must only carry a single checkpoint origin id");
                return;
            }
            Some(_) => {}
        }

        let progress = self.epochs.entry(epoch).or_default();
        progress.insert(timestamp, last_in_epoch);
        if progress.is_complete() {
            self.epochs.remove(&epoch);
            trace!("Checkpoint epoch {epoch} of origin {origin_id} acknowledged");
            // collected by the supervisor via `NetworkService::collect_epochs`
            self.completed_epoch.complete(epoch);
        }
    }
}

/// Gapless progress of the epoch timestamps of one epoch. All timestamps below `low_watermark` were
/// seen, `ranges` holds the seen timestamps above it as compacted, disjoint [start, end) ranges.
#[derive(Clone, Default)]
struct EpochProgress {
    low_watermark: EpochTimestamp,
    ranges: BTreeMap<EpochTimestamp, EpochTimestamp>,
    last_timestamp: Option<EpochTimestamp>,
}

impl EpochProgress {
    fn insert(&mut self, timestamp: EpochTimestamp, last_in_epoch: bool) {
        if last_in_epoch {
            self.last_timestamp = Some(timestamp);
        }
        if timestamp < self.low_watermark {
            return; // duplicate
        }

        let mut start = timestamp;
        let mut end = timestamp + 1;
        // merge with the range ending at or containing the timestamp
        if let Some((&prev_start, &prev_end)) = self.ranges.range(..=timestamp).next_back() {
            if prev_end > timestamp {
                return; // duplicate
            }
            if prev_end == timestamp {
                self.ranges.remove(&prev_start);
                start = prev_start;
            }
        }
        // merge with the range starting right after the timestamp
        if let Some(next_end) = self.ranges.remove(&end) {
            end = next_end;
        }

        if start == self.low_watermark {
            self.low_watermark = end;
        } else {
            self.ranges.insert(start, end);
        }
    }

    fn is_complete(&self) -> bool {
        self.last_timestamp.is_some_and(|last| self.low_watermark > last)
    }
}

#[cfg(test)]
mod tests {
    use super::EpochProgress;

    #[test]
    fn in_order() {
        let mut progress = EpochProgress::default();
        progress.insert(0, false);
        progress.insert(1, false);
        assert!(!progress.is_complete());
        progress.insert(2, true);
        assert!(progress.is_complete());
        assert!(progress.ranges.is_empty());
    }

    #[test]
    fn gap_and_last_first() {
        let mut progress = EpochProgress::default();
        progress.insert(3, true);
        progress.insert(1, false);
        progress.insert(2, false);
        assert!(!progress.is_complete());
        assert_eq!(progress.ranges.len(), 1);
        progress.insert(0, false);
        assert!(progress.is_complete());
        assert!(progress.ranges.is_empty());
    }

    #[test]
    fn duplicates() {
        let mut progress = EpochProgress::default();
        progress.insert(0, false);
        progress.insert(0, false);
        progress.insert(2, false);
        progress.insert(2, false);
        assert_eq!(progress.low_watermark, 1);
        progress.insert(1, false);
        assert!(!progress.is_complete());
        assert_eq!(progress.low_watermark, 3);
        progress.insert(2, true);
        assert!(progress.is_complete());
    }
}
