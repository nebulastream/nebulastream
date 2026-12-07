use super::log_backend::{AttachedLog, LogBackend};
use super::toolkit::{GatewayControlMessage, GenericGateway, ReceiverGatewayHandle};
use super::{Epoch, OriginId, SequenceNumber};
use crate::protocol::TupleBuffer;
use std::collections::HashMap;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::{Instant, Sleep};

/// Epoch metadata of a completed checkpoint: the barrier positions (SND high watermarks per origin)
/// that the epoch's log continues from.
fn encode_epoch_metadata(positions: &HashMap<OriginId, SequenceNumber>) -> Vec<u8> {
    serde_cbor::to_vec(positions).expect("failed to serialize checkpoint metadata")
}

fn decode_epoch_metadata(bytes: &[u8]) -> HashMap<OriginId, SequenceNumber> {
    serde_cbor::from_slice(bytes).expect("corrupt checkpoint metadata")
}

/// Zero-state checkpointing that trims the backup log.
///
/// Logs every received buffer and periodically checkpoints the log:
///
/// 1. the checkpoint timer fires and the current log epoch is ended; the log backend reports the
///    new epoch with a `LogEpochClosed` control message,
/// 2. the SND high watermarks at that point become the checkpoint position; a barrier is injected
///    into the first forwarded buffer of every origin beyond that position,
/// 3. once every barrier has reached the region's sink (`BarrierComplete`), the epoch is completed
///    with the serialized barrier positions as metadata, discarding the previous epoch's log.
pub(crate) struct BackupTrimmingGateway<B> {
    gateway: GenericGateway,
    log: AttachedLog<B>,
    interval: Duration,
    timer: Pin<Box<Sleep>>,
    in_progress: bool,
    /// serialized barrier positions of the current epoch
    checkpoint_metadata: Vec<u8>,
    barriers: Barriers,
}

/// Epoch and barrier bookkeeping of the current checkpoint. Separate from the gateway so that the injection
/// callback can borrow it while the log handle is borrowed as well.
struct Barriers {
    /// "{host} {channel}", used for log output
    label: String,
    /// "{host}|{channel}", barrier tokens are "{prefix}|{origin}|{epoch}"
    token_prefix: String,
    epoch: Epoch,
    to_inject: HashMap<OriginId, SequenceNumber>,
    inflight: HashMap<OriginId, SequenceNumber>,
}

impl Barriers {
    fn inject(&mut self, buffer: &mut TupleBuffer) {
        let oid = buffer.origin_id;
        let Some(&position) = self.to_inject.get(&oid) else { return };
        if buffer.sequence_number <= position {
            return;
        }
        let epoch = self.epoch;
        buffer.barriers.push(format!("{}|{oid}|{epoch}", self.token_prefix));
        println!("{} injected barrier origin={oid} epoch={epoch} seq={}", self.label, buffer.sequence_number);
        self.to_inject.remove(&oid);
        self.inflight.insert(oid, buffer.sequence_number);
    }
}

impl<B: LogBackend> BackupTrimmingGateway<B> {
    pub fn new(
        gateway: GenericGateway,
        backend: B,
        handle: &ReceiverGatewayHandle,
        interval: Duration,
    ) -> Self {
        let (label, token_prefix) = (
            format!("{} {}", gateway.host, gateway.channel_id),
            format!("{}|{}", gateway.host, gateway.channel_id),
        );
        Self {
            gateway,
            log: AttachedLog::new(backend, handle.control_tx.clone()),
            interval,
            timer: Box::pin(tokio::time::sleep(interval)),
            in_progress: false,
            checkpoint_metadata: Vec::new(),
            barriers: Barriers {
                label,
                token_prefix,
                epoch: 0,
                to_inject: HashMap::new(),
                inflight: HashMap::new(),
            },
        }
    }

    /// The log continues in `epoch`: snapshot the checkpoint position and schedule barriers.
    /// Also sent during recovery if the crash interrupted a checkpoint.
    fn on_log_epoch_closed(&mut self, epoch: Epoch) {
        self.in_progress = true;
        // HWM snapshot of the SND is not strictly in sync with the log but always at least as far ahead
        let hwm_snapshot = self.gateway.snd.collect_hwms();
        self.checkpoint_metadata = encode_epoch_metadata(&hwm_snapshot);
        self.barriers.to_inject = hwm_snapshot;
        self.barriers.epoch = epoch;
        println!(
            "{} started checkpoint for epoch {epoch}: log epoch closed, will inject barriers for origins {:?}",
            self.barriers.label, self.barriers.to_inject
        );
        if self.barriers.to_inject.is_empty() {
            self.complete_checkpoint();
        }
    }

    fn complete_checkpoint(&mut self) {
        self.log.handle().complete_epoch(self.checkpoint_metadata.clone());
        self.in_progress = false;
        self.timer.as_mut().reset(Instant::now() + self.interval);
    }

    /// A completed epoch is replayed from its checkpoint: its barrier positions become the SND
    /// watermarks, everything up to them is already reflected downstream.
    fn pre_epoch_replay(gateway: &mut GenericGateway, metadata: Option<&[u8]>) {
        if let Some(metadata) = metadata {
            gateway.snd.restore_watermarks(decode_epoch_metadata(metadata));
        }
    }

    fn post_epoch_replay(_gateway: &mut GenericGateway) {}

    /// Recovers from the log and spawns the gateway. Returns `true` if the channel was already
    /// closed before the restart, in which case nothing is spawned.
    pub async fn start(mut self) -> bool {
        let (pre, post) = (&mut Self::pre_epoch_replay, &mut Self::post_epoch_replay);
        if self.log.start(&mut self.gateway, pre, post).await {
            return true;
        }
        self.timer.as_mut().reset(Instant::now() + self.interval);
        tokio::spawn(self.run());
        false
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                _ = self.gateway.cancellation_token.cancelled() => break,
                _ = self.timer.as_mut(), if !self.in_progress => self.on_timer(),
                message = self.gateway.control_rx.recv() => match message {
                    None => break,
                    Some(GatewayControlMessage::DrainChannels(on_complete)) => {
                        self.gateway.drain(Some(self.log.handle()), on_complete).await;
                    }
                    Some(GatewayControlMessage::LogEpochClosed(epoch)) => self.on_log_epoch_closed(epoch),
                    Some(GatewayControlMessage::BarrierComplete(origin_id, epoch)) => {
                        self.on_barrier_complete(origin_id, epoch)
                    }
                    Some(GatewayControlMessage::RestartBarrier(origin_id, epoch)) => {
                        self.on_restart_barrier(origin_id, epoch)
                    }
                    // checkpoints are started by the timer, not the supervisor
                    Some(GatewayControlMessage::RollEpoch(_)) => {}
                },
                entry = self.gateway.input_rx.recv() => {
                    let Some(entry) = entry else { break };
                    let barriers = &mut self.barriers;
                    let log = Some(self.log.handle());
                    let result = self
                        .gateway
                        .handle_buffer(entry, log, |buffer, _| barriers.inject(buffer), |_| {})
                        .await;
                    if result.is_err() {
                        self.gateway.close();
                        return;
                    }
                }
            }
        }
    }

    fn on_timer(&mut self) {
        self.in_progress = true;
        println!(
            "{} checkpoint timer fired, ending log epoch (last started epoch {}, inflight barriers {:?})",
            self.barriers.label, self.barriers.epoch, self.barriers.inflight
        );
        self.log.handle().end_epoch();
    }

    fn on_barrier_complete(&mut self, origin_id: OriginId, for_epoch: Epoch) {
        // epoch guards against late re-transmission of barriers from a previous epoch
        // TODO right now we assume that there will be at most one network sink for each barrier
        println!(
            "{} received barrier complete for origin={origin_id} epoch={for_epoch} (current epoch {}, inflight barriers {:?})",
            self.barriers.label, self.barriers.epoch, self.barriers.inflight
        );
        if for_epoch != self.barriers.epoch {
            return;
        }
        let was_unfinished = !self.barriers.inflight.is_empty();
        let was_inflight = self.barriers.inflight.remove(&origin_id).is_some();
        if was_unfinished && was_inflight && self.barriers.inflight.is_empty() {
            println!("{} checkpoint complete for epoch {}", self.barriers.label, self.barriers.epoch);
            self.complete_checkpoint();
        }
    }

    fn on_restart_barrier(&mut self, origin_id: OriginId, for_epoch: Epoch) {
        if for_epoch != self.barriers.epoch {
            return;
        }
        if let Some(&sn) = self.barriers.inflight.get(&origin_id) {
            println!(
                "{} restarting barrier origin={origin_id} epoch={for_epoch} from seq={sn}",
                self.barriers.label
            );
            self.barriers.to_inject.insert(origin_id, sn);
        }
    }
}
