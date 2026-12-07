//! Strategy-independent gateway building blocks.
//!
//! A receiver gateway sits between the network channel handler and the engine's data queue. Every
//! gateway strategy shares the same plumbing: the input/control channels, sequence number
//! deduplication (SND), forwarding released buffers to the engine and acknowledging (or logging)
//! received buffers. That plumbing lives here. The gateway implementations (`deduplicating`,
//! `logging`, `checkpointing`) each run their own event loop and only add their fault tolerance
//! specific behaviour on top of these building blocks.

use super::log_backend::LogBackendHandle;
use super::progress::{SNDResult, SNDState};
use super::{Epoch, OriginId, SequenceNumber};
use crate::failpoint;
use crate::protocol::DataChannelResponse::AckData;
use crate::protocol::{ChannelIdentifier, DataChannelResponse, ThisConnectionIdentifier, TupleBuffer};
use crate::receiver::channel::DataQueue;
use crate::sender::sender::send_restart_barrier;
use tokio::sync::mpsc::{Receiver, Sender, UnboundedReceiver, UnboundedSender, channel, unbounded_channel};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const INPUT_CHANNEL_CAPACITY: usize = 10;

pub(crate) type AckSender = UnboundedSender<(DataChannelResponse, bool)>;
/// Tuple Buffer + ack_tx channel
pub(crate) type TupleBufferAndChannel = (TupleBuffer, AckSender);

pub enum GatewayControlMessage {
    DrainChannels(oneshot::Sender<()>),
    BarrierComplete(OriginId, u64),
    RestartBarrier(OriginId, u64),
    /// Sent by the log backend: the previous log epoch was closed, the log continues in this epoch.
    LogEpochClosed(Epoch),
    /// Sent by the supervisor: start the checkpoint of this epoch if it is still the current one.
    RollEpoch(Epoch),
}

#[derive(Clone)]
pub struct ReceiverGatewayHandle {
    pub input_tx: Sender<TupleBufferAndChannel>,
    pub control_tx: UnboundedSender<GatewayControlMessage>,
}

/// The engine-side data queue was closed; the gateway stops.
#[derive(Debug)]
pub(crate) struct GatewayClosed;

/// Strategy-independent gateway state: channel handles, configuration and the SND state.
pub(crate) struct GenericGateway {
    pub host: ThisConnectionIdentifier,
    pub channel_id: ChannelIdentifier,
    /// Region bridges strip incoming barriers; barriers never cross region boundaries.
    pub is_region_bridge: bool,
    /// Without deduplication buffers are forwarded and acknowledged as they arrive.
    pub deduplicate: bool,
    pub snd: SNDState,
    pub data_queue: DataQueue,
    pub input_rx: Receiver<TupleBufferAndChannel>,
    pub control_rx: UnboundedReceiver<GatewayControlMessage>,
    pub cancellation_token: CancellationToken,
}

impl GenericGateway {
    pub fn new(
        host: ThisConnectionIdentifier,
        channel_id: ChannelIdentifier,
        is_region_bridge: bool,
        deduplicate: bool,
        data_queue: DataQueue,
        cancellation_token: CancellationToken,
    ) -> (Self, ReceiverGatewayHandle) {
        let (input_tx, input_rx) = channel(INPUT_CHANNEL_CAPACITY);
        let (control_tx, control_rx) = unbounded_channel();
        let gateway = Self {
            host,
            channel_id,
            is_region_bridge,
            deduplicate,
            snd: SNDState::new(),
            data_queue,
            input_rx,
            control_rx,
            cancellation_token,
        };
        (gateway, ReceiverGatewayHandle { input_tx, control_tx })
    }

    /// Runs one received buffer through the generic gateway pipeline:
    ///
    /// 1. deduplication (SND); duplicates are acknowledged immediately, `on_drop` is invoked on them
    ///    and barriers they carry are restarted at their origin (a dropped barrier would otherwise
    ///    block the epoch upstream),
    /// 2. every buffer that the SND releases to the engine is passed to `on_forward` (which may
    ///    modify it, e.g. inject a barrier) and sent to the data queue,
    /// 3. the received buffer is appended to `log` if given (the log backend acknowledges it once
    ///    durable), otherwise it is acknowledged right away.
    pub async fn handle_buffer(
        &mut self,
        (mut buffer, ack_tx): TupleBufferAndChannel,
        log: Option<&LogBackendHandle>,
        mut on_forward: impl FnMut(&mut TupleBuffer, bool) + Send,
        mut on_drop: impl FnMut(&TupleBuffer) + Send,
    ) -> Result<(), GatewayClosed> {
        buffer.append_trace(&self.host.to_string(), "gateway_receive");
        if !buffer.barriers.is_empty() {
            failpoint!("gateway.before_upstream_barrier_recieve");
        }
        if self.is_region_bridge {
            buffer.barriers.clear();
        }

        let snd_result = if buffer.closing {
            // closing buffers are never forwarded, only persisted and acknowledged
            SNDResult::Buffered(buffer, SequenceNumber::MIN)
        } else if buffer.is_epoch_end_marker() {
            // epoch end markers all share the invalid sequence number, so they bypass the SND like closing buffers.
            // They are forwarded to the engine right away, which tracks them for the epoch completion.
            SNDResult::PassThroughSingle(buffer, SequenceNumber::MIN)
        } else if !self.deduplicate {
            SNDResult::PassThroughSingle(buffer, SequenceNumber::MIN)
        } else {
            self.snd.process(buffer)
        };

        match snd_result {
            SNDResult::Deduplicated(buffer) => {
                on_drop(&buffer);
                for barrier in &buffer.barriers {
                    send_restart_barrier(&self.host, barrier).await;
                }
                // Can't send the current LWM as it may be ahead of the log
                ack(&ack_tx, &buffer, SequenceNumber::MIN);
            }
            SNDResult::Buffered(buffer, lwm) => {
                // persist but don't hand to the engine yet
                persist_or_ack(log, buffer, ack_tx, lwm);
            }
            SNDResult::PassThroughSingle(buffer, lwm) => match log {
                Some(log) => {
                    let logged = buffer.clone();
                    self.forward(buffer, true, &mut on_forward).await?;
                    log.append((logged, ack_tx), lwm);
                }
                None => {
                    let (sequence, closing) = (buffer.sequence(), buffer.closing);
                    self.forward(buffer, true, &mut on_forward).await?;
                    let _ = ack_tx.send((AckData(sequence, lwm), closing));
                }
            },
            SNDResult::PassThroughBuffered(buffer, released, lwm) => {
                for released in released {
                    let released_cn = released.chunk_number;
                    // Important assumption in stateful checkpoint gatway: last chunk is also last in this loop
                    self.forward(released, released_cn == buffer.chunk_number, &mut on_forward).await?;
                }
                persist_or_ack(log, buffer, ack_tx, lwm);
            }
        }
        Ok(())
    }

    async fn forward(
        &mut self,
        mut buffer: TupleBuffer,
        is_last_in_sn: bool,
        on_forward: &mut impl FnMut(&mut TupleBuffer, bool),
    ) -> Result<(), GatewayClosed> {
        on_forward(&mut buffer, is_last_in_sn);
        self.data_queue.send(buffer).await.map_err(|_| GatewayClosed)
    }

    /// Discards buffers from a previous connection and syncs the log (if any) with the gateway, so
    /// that a new connection starts from a consistent state.
    pub async fn drain(&mut self, log: Option<&LogBackendHandle>, on_complete: oneshot::Sender<()>) {
        while self.input_rx.try_recv().is_ok() {}
        if let Some(log) = log {
            log.flush().await;
        }
        let _ = on_complete.send(());
    }

    /// Stops accepting input and control messages after a fatal error (the engine went away), so
    /// that channel handlers notice the gateway is gone.
    pub fn close(&mut self) {
        // TODO how to handle error?
        self.input_rx.close();
        self.control_rx.close();
    }
}

fn ack(ack_tx: &AckSender, buffer: &TupleBuffer, lwm: SequenceNumber) {
    let _ = ack_tx.send((AckData(buffer.sequence(), lwm), buffer.closing));
}

fn persist_or_ack(log: Option<&LogBackendHandle>, buffer: TupleBuffer, ack_tx: AckSender, lwm: SequenceNumber) {
    match log {
        Some(log) => log.append((buffer, ack_tx), lwm),
        None => ack(&ack_tx, &buffer, lwm),
    }
}

/// Gateway-defined hook the log backend calls before replaying an epoch's log, with the epoch
/// metadata the gateway completed that epoch with (`None` if the epoch never completed). The
/// metadata format is up to the gateway implementation.
pub(crate) type PreEpochReplay<'a> = &'a mut (dyn FnMut(&mut GenericGateway, Option<&[u8]>) + Send);
/// Gateway-defined hook the log backend calls after replaying an epoch's log.
pub(crate) type PostEpochReplay<'a> = &'a mut (dyn FnMut(&mut GenericGateway) + Send);

/// Rebuilds the gateway state from a log: logged buffers go through the SND and complete ones are
/// forwarded; epoch boundaries are handed to the gateway implementation's replay hooks.
pub(crate) struct RecoverySink<'a> {
    gateway: &'a mut GenericGateway,
    pre_epoch_replay: PreEpochReplay<'a>,
    post_epoch_replay: PostEpochReplay<'a>,
    closed: bool,
}

impl<'a> RecoverySink<'a> {
    pub fn new(
        gateway: &'a mut GenericGateway,
        pre_epoch_replay: PreEpochReplay<'a>,
        post_epoch_replay: PostEpochReplay<'a>,
    ) -> Self {
        Self { gateway, pre_epoch_replay, post_epoch_replay, closed: false }
    }

    /// To be called before the log of an epoch is replayed.
    pub fn pre_epoch_replay(&mut self, serialized_metadata: Option<&[u8]>) {
        (self.pre_epoch_replay)(self.gateway, serialized_metadata);
    }

    /// To be called after the log of an epoch was replayed.
    pub fn post_epoch_replay(&mut self) {
        (self.post_epoch_replay)(self.gateway);
    }

    /// Replays one logged buffer. Returns `Err` if the engine closed the data queue, in which case
    /// the channel counts as closed and the backend should stop replaying.
    pub async fn replay_buffer(&mut self, buffer: TupleBuffer) -> Result<(), GatewayClosed> {
        if buffer.closing {
            self.closed = true;
            return Ok(());
        }
        let released = match self.gateway.snd.process(buffer) {
            SNDResult::Buffered(..) | SNDResult::Deduplicated(_) => return Ok(()),
            SNDResult::PassThroughSingle(buffer, _) => [buffer].into(),
            SNDResult::PassThroughBuffered(_, buffers, _) => buffers,
        };
        for buffer in released {
            if self.gateway.data_queue.send(buffer).await.is_err() {
                self.closed = true;
                return Err(GatewayClosed);
            }
        }
        Ok(())
    }

    /// Whether the log contained the closing buffer of the channel (or the engine went away).
    pub fn closed(&self) -> bool {
        self.closed
    }
}
