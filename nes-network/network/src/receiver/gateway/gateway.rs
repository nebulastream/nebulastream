use super::backup::{
    LogBackchannelMessage, LogControlMessage, LogManager, WriteRequest,
};
use crate::failpoint;
use crate::fault_testing::fault_ffi::failpoint;
use crate::protocol::DataChannelResponse::AckData;
use crate::protocol::{
    ChannelIdentifier, DataChannelResponse, ThisConnectionIdentifier, TupleBuffer,
};
use crate::receiver::ReceiverChannelFTOptions;
use crate::sender::sender::send_restart_barrier;
use crate::receiver::channel::DataQueue;
use crate::receiver::gateway::LogControlMessage::{CompleteCheckpoint, FlushAll};
use crate::receiver::gateway::progress::{SNDResult, SNDState};
use crate::receiver::gateway::{OriginId, SequenceNumber};
use async_channel::SendError;
use log::{info, trace};
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::sync::mpsc::{
    Receiver, Sender, UnboundedReceiver, UnboundedSender, channel, unbounded_channel,
};
use tokio::sync::oneshot;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

// Tuple Buffer + ack_tx channel
pub(crate) type TupleBufferAndChannel = (TupleBuffer, UnboundedSender<(DataChannelResponse, bool)>);

pub enum GatewayControlMessage {
    DrainChannels(oneshot::Sender<()>),
    BarrierComplete(OriginId, u64),
    RestartBarrier(OriginId, u64),
}

struct CheckpointingState {
    checkpointing_epoch: u64,
    checkpoint_position: HashMap<OriginId, SequenceNumber>,
    barriers_to_inject: HashMap<OriginId, SequenceNumber>,
    inflight_barriers: HashMap<OriginId, SequenceNumber>,
}

impl CheckpointingState {
    fn new() -> Self {
        CheckpointingState {
            checkpointing_epoch: 0,
            checkpoint_position: HashMap::new(),
            barriers_to_inject: HashMap::new(),
            inflight_barriers: HashMap::new(),
        }
    }
}

pub struct ReceiverGateway {
    snd: SNDState,
    checkpointing_state: CheckpointingState,
    host: ThisConnectionIdentifier,
    channel_id: ChannelIdentifier,
    is_region_bridge: bool,
    deduplicate: bool,
    backup_enabled: bool,
    checkpointing_enabled: bool,
    checkpoint_interval: Duration,
    log_base: PathBuf,
    log_manager: Option<LogManager>,
    data_queue: DataQueue,
    input_rx: Receiver<TupleBufferAndChannel>,
    writer_tx: UnboundedSender<WriteRequest>,
    writer_control_tx: UnboundedSender<LogControlMessage>,
    writer_backchannel_rx: UnboundedReceiver<LogBackchannelMessage>,
    control_rx: UnboundedReceiver<GatewayControlMessage>,
    cancellation_token: CancellationToken,
}

#[derive(Clone)]
pub struct ReceiverGatewayHandle {
    pub input_tx: Sender<TupleBufferAndChannel>,
    pub control_tx: UnboundedSender<GatewayControlMessage>,
}

impl ReceiverGateway {
    pub fn new(
        ft_options: ReceiverChannelFTOptions,
        host: ThisConnectionIdentifier,
        channel_id: ChannelIdentifier,
        data_queue: DataQueue,
        cancellation_token: CancellationToken,
    ) -> (Self, ReceiverGatewayHandle) {
        let backup_enabled = ft_options.backup_enabled();
        let checkpointing_enabled = ft_options.checkpointing_enabled();
        let checkpoint_interval = ft_options.checkpoint_interval();
        let base_path = ft_options.backup_path;

        let (input_tx, input_rx) = channel::<TupleBufferAndChannel>(10);
        let (control_tx, control_rx) = unbounded_channel::<GatewayControlMessage>();

        //let (writer_tx, writer_rx) = channel::<WriteRequest>(WRITER_CHANNEL_CAPACITY);
        let (writer_tx, writer_rx) = unbounded_channel::<WriteRequest>();
        let (writer_control_tx, writer_control_rx) = unbounded_channel::<LogControlMessage>();
        let (writer_backchannel_tx, writer_backchannel_rx) =
            unbounded_channel::<LogBackchannelMessage>();

        let manager = if backup_enabled {
            Some(LogManager::new(
                base_path.clone(),
                data_queue.clone(),
                cancellation_token.clone(),
                writer_rx,
                writer_control_rx,
                writer_backchannel_tx,
                ft_options.skip_backup_write,
            ))
        } else {
            None
        };

        let handle = ReceiverGatewayHandle {
            input_tx,
            control_tx,
        };

        let gateway = Self {
            snd: SNDState::new(),
            checkpointing_state: CheckpointingState::new(),
            host,
            channel_id,
            is_region_bridge: ft_options.is_region_bridge,
            deduplicate: ft_options.deduplicate,
            backup_enabled,
            checkpointing_enabled,
            checkpoint_interval,
            log_base: base_path,
            log_manager: manager,
            data_queue,
            input_rx,
            writer_tx,
            writer_control_tx,
            writer_backchannel_rx,
            control_rx,
            cancellation_token,
        };

        (gateway, handle)
    }

    pub async fn start(mut self) -> bool {
        if self.log_manager.is_none() {
            tokio::spawn(async move { self.run_handler(false).await });
            return false;
        }

        let recovery_res = self
            .log_manager
            .as_mut()
            .expect("")
            .recover(&mut self.snd)
            .await;
        match recovery_res {
            Ok((closed, ongoing_checkpoint)) => {
                if closed {
                    true
                } else {
                    self.log_manager.take().expect("start called twice").start();
                    tokio::spawn(async move { self.run_handler(ongoing_checkpoint).await });
                    false
                }
            }
            Err(e) => {
                panic!("figure out what to do here if it ever happens \n {e}")
            }
        }
    }

    async fn send_to_source(
        &mut self,
        mut buffer: TupleBuffer,
    ) -> Result<(), SendError<TupleBuffer>> {
        if self.checkpointing_enabled
            && buffer.sequence_number
                > self
                    .checkpointing_state
                    .barriers_to_inject
                    .get(&buffer.origin_id)
                    .copied()
                    .unwrap_or(SequenceNumber::MAX)
        {
            let host = self.host.clone();
            let channel_id = self.channel_id.clone();
            let oid = buffer.origin_id;
            let epoch = self.checkpointing_state.checkpointing_epoch;
            buffer
                .barriers
                .push(format!("{host}|{channel_id}|{oid}|{epoch}").to_string());
            println!("{host} {channel_id} injected barrier origin={oid} epoch={epoch} seq={}", buffer.sequence_number);
            self.checkpointing_state
                .barriers_to_inject
                .remove(&buffer.origin_id);
            self.checkpointing_state.inflight_barriers.insert(oid, buffer.sequence_number);
        }

        self.data_queue.send(buffer).await
    }

    fn persist_or_ack(&mut self, entry: TupleBufferAndChannel, lwm: SequenceNumber) {
        if self.backup_enabled {
            self.writer_tx.send((entry, lwm));
        } else {
            let (buffer, ack_tx) = entry;
            ack_tx.send((AckData(buffer.sequence(), lwm), buffer.closing));
        }
    }

    async fn run_handler(mut self, ongoing_checkpoint: bool) {
        let checkpoint_timer = tokio::time::sleep(self.checkpoint_interval);
        tokio::pin!(checkpoint_timer);
        let mut checkpoint_in_progress = ongoing_checkpoint;

        loop {
            tokio::select! {
                _ = self.cancellation_token.cancelled() => {
                    break
                },
                _ = &mut checkpoint_timer, if self.checkpointing_enabled && !checkpoint_in_progress => {
                    checkpoint_in_progress = true;
                    println!("{} {} checkpoint timer fired, requesting log rotation (last started epoch {}, inflight barriers {:?})",
                        self.host, self.channel_id, self.checkpointing_state.checkpointing_epoch, self.checkpointing_state.inflight_barriers);

                    let _ = self.writer_control_tx.send(LogControlMessage::StartCheckpoint);
                }
                maybe_backchannel_msg = self.writer_backchannel_rx.recv(), if self.checkpointing_enabled => {
                    let Some(backchannel_msg) = maybe_backchannel_msg else { break };
                    // TODO merge backchannel and control channel. Make LogfileClosed control message
                    match backchannel_msg {
                        LogBackchannelMessage::LogfileClosed(epoch) => {
                            // HWM snapshot of the SND is not strictly in sync with the log but always at least as far ahead
                            let hwm_snapshot = self.snd.collect_hwms();
                            self.checkpointing_state.checkpoint_position = hwm_snapshot.clone();
                            self.checkpointing_state.barriers_to_inject = hwm_snapshot;
                            self.checkpointing_state.checkpointing_epoch = epoch;
                            println!("{} {} started checkpoint for epoch {epoch}: log rotated, will inject barriers for origins {:?}",
                                self.host, self.channel_id, self.checkpointing_state.barriers_to_inject);
                            if self.checkpointing_state.barriers_to_inject.is_empty() {
                                let _ = self.writer_control_tx.send(CompleteCheckpoint(self.checkpointing_state.checkpoint_position.clone()));
                                checkpoint_in_progress = false;
                                checkpoint_timer.as_mut().reset(tokio::time::Instant::now() + self.checkpoint_interval);
                            }
                        },
                    }
                }
                maybe_control_msg = self.control_rx.recv() => {
                    let Some(control_msg) = maybe_control_msg else { break };
                    match control_msg {
                        GatewayControlMessage::DrainChannels(on_complete) => {
                            // drain input data queue from old connection
                            while self.input_rx.try_recv().is_ok() {}

                            if self.backup_enabled {
                                let (tx, rx) = oneshot::channel();
                                self.writer_control_tx.send(FlushAll(tx));
                                rx.await;
                            }

                            on_complete.send(());
                        },
                        GatewayControlMessage::BarrierComplete(origin_id, for_epoch) => {
                            // epoch guards against late re-transmission of barriers from a previous epoch
                            // TODO right now we assume that there will be at most one network sink for each barrier
                            println!("{} {} received barrier complete for origin={origin_id} epoch={for_epoch} (current epoch {}, inflight barriers {:?})",
                                self.host, self.channel_id, self.checkpointing_state.checkpointing_epoch, self.checkpointing_state.inflight_barriers);
                            if for_epoch == self.checkpointing_state.checkpointing_epoch {
                                let was_unfinished = !self.checkpointing_state.inflight_barriers.is_empty();
                                let was_inflight = self.checkpointing_state.inflight_barriers.remove(&origin_id).is_some();
                                if was_unfinished && was_inflight && self.checkpointing_state.inflight_barriers.is_empty(){
                                    // complete checkpoint
                                    println!("{} {} checkpoint complete for epoch {}", self.host, self.channel_id, self.checkpointing_state.checkpointing_epoch);
                                    self.writer_control_tx.send(CompleteCheckpoint(self.checkpointing_state.checkpoint_position.clone()));
                                    checkpoint_in_progress = false;
                                    checkpoint_timer.as_mut().reset(tokio::time::Instant::now() + self.checkpoint_interval);
                                }
                            }
                        }
                        GatewayControlMessage::RestartBarrier(origin_id, for_epoch) => {
                            if for_epoch == self.checkpointing_state.checkpointing_epoch {
                                if let Some(&sn) = self.checkpointing_state.inflight_barriers.get(&origin_id){
                                    println!("{} {} restarting barrier origin={origin_id} epoch={for_epoch} from seq={sn}", self.host, self.channel_id);
                                    self.checkpointing_state.barriers_to_inject.insert(origin_id, sn);
                                }
                            }
                        }
                    };
                }
                maybe_buffer = self.input_rx.recv() => {
                    let Some((mut buffer, ack_tx)) = maybe_buffer else { break };
                    buffer.append_trace(&self.host.to_string(), "gateway_receive");
                    if !buffer.barriers.is_empty(){
                        failpoint!("gateway.before_upstream_barrier_recieve");
                    }
                    if self.is_region_bridge {
                        buffer.barriers = Vec::new();
                    }

                    let ok = if !self.deduplicate && !buffer.closing {
                        let sequence = buffer.sequence();
                        let closing = buffer.closing;
                        match self.send_to_source(buffer).await {
                            Ok(()) => {
                                let _ = ack_tx.send((AckData(sequence, SequenceNumber::MIN), closing));
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    } else {
                        let snd_res = if !buffer.closing {
                            self.snd.process(buffer)
                        } else {
                            SNDResult::Buffered(buffer, SequenceNumber::MIN) // = persist and ACK
                        };

                        match snd_res {
                            SNDResult::Buffered(buffer, lwm) => {
                                // persist to disk but dont hand to engine yet
                                self.persist_or_ack((buffer, ack_tx), lwm);
                                Ok(())
                            },
                            SNDResult::PassThroughSingle(buffer, lwm)  => {
                                let engine_res = self.send_to_source(buffer.clone()).await;
                                match engine_res {
                                    Err(e) => Err(e),
                                    Ok(_) => {
                                        self.persist_or_ack((buffer, ack_tx), lwm);
                                        Ok(())
                                    }
                                }
                            }
                            SNDResult::PassThroughBuffered(buffer, buffers, lwm) =>  {
                                let engine_res: Result<(), _> = async {
                                    for b in buffers {
                                        self.send_to_source(b).await?;
                                    }
                                    Ok(())
                                }.await;
                                if engine_res.is_ok() {
                                    self.persist_or_ack((buffer, ack_tx), lwm);
                                }
                                engine_res
                            }
                            SNDResult::Deduplicated(buffer) => {
                                // dropping buffers that carry barriers blocks the epoch
                                if !self.is_region_bridge {
                                    for barrier in &buffer.barriers {
                                        send_restart_barrier(&self.host, barrier).await;
                                    }
                                }
                                // ACK immediately
                                // Cant send current LWM as it may be ahead of the log
                                ack_tx.send((DataChannelResponse::AckData(buffer.sequence(), SequenceNumber::MIN), buffer.closing));
                                Ok(())
                            }
                        }
                    };
                    if !ok.is_ok(){
                        self.input_rx.close();
                        self.control_rx.close();
                        // TODO how to handle error?
                        return;
                    }
                }
            }
        }
    }
}
