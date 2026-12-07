use super::log_backend::{AttachedLog, LogBackend};
use super::toolkit::{GatewayControlMessage, GenericGateway, ReceiverGatewayHandle};
use super::{Epoch, OriginId};
use crate::protocol::TupleBuffer;
use std::time::Duration;


pub(crate) struct StatefulCheckpointGateway<B> {
    gateway: GenericGateway,
    log: AttachedLog<B>,
    epoch_origin_id: u64,
    checkpoint_init_flag: bool,
    checkpoint_metadata: Vec<u8>,
    epoch: u64,
    in_epoch: u64,
}


impl<B: LogBackend> StatefulCheckpointGateway<B> {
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
            epoch_origin_id: rand::random(),
            checkpoint_init_flag: false,
            checkpoint_metadata: Vec::new(),
            epoch: 0,
            in_epoch: 0,
        }
    }

    fn inject(
        epoch_origin_id: u64,
        checkpoint_init_flag: &mut bool,
        epoch: &mut u64,
        in_epoch: &mut u64,
        buffer: &mut TupleBuffer,
        is_last_in_sn: bool,
    ) {
        let last_in_epoch = is_last_in_sn && *checkpoint_init_flag;
        buffer.checkpoint = (epoch_origin_id, *epoch, *in_epoch, last_in_epoch);
        if last_in_epoch {
            // key observation: due to is_last_in_sn being true, buffer is the top of the log right now
            // TODO capture and store SND state. At this moment, is in sync with the state of the logfile when its being closed
            *checkpoint_init_flag = false;
            *epoch += 1;
            *in_epoch = 0;
            // send flush + roll epoch to log backend queue
        } else {
            *in_epoch += 1;
        }
    }

    /// Starts the checkpoint of `epoch` if it is the current epoch and its checkpoint was not started
    /// yet. Idempotent: rolling an epoch that is already rolling or was rolled before is a no-op, so
    /// the supervisor can safely retry.
    fn on_roll_epoch(&mut self, epoch: Epoch) {
        if epoch != self.epoch || self.checkpoint_init_flag {
            return;
        }
        // TODO the checkpoint only starts once the next tuple buffer arrives, an idle channel never rolls its epoch
        self.checkpoint_init_flag = true;
    }

    fn on_log_epoch_closed(&mut self, _: Epoch) {
        // TODO inform coordinator. This is basically the checkpoint of the log
    }

    fn pre_epoch_replay(gateway: &mut GenericGateway, metadata: Option<&[u8]>) {}

    fn post_epoch_replay(_gateway: &mut GenericGateway) {}

    /// Recovers from the log and spawns the gateway. Returns `true` if the channel was already
    /// closed before the restart, in which case nothing is spawned.
    pub async fn start(mut self) -> bool {
        let (pre, post) = (&mut Self::pre_epoch_replay, &mut Self::post_epoch_replay);
        if self.log.start(&mut self.gateway, pre, post).await {
            return true;
        }
        tokio::spawn(self.run());
        false
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                _ = self.gateway.cancellation_token.cancelled() => break,
                message = self.gateway.control_rx.recv() => match message {
                    None => break,
                    // TODO inform coordinator when log epoch is closed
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
                    Some(GatewayControlMessage::RollEpoch(epoch)) => self.on_roll_epoch(epoch),
                },
                entry = self.gateway.input_rx.recv() => {
                    let Some(entry) = entry else { break };
                    let log = Some(self.log.handle());

                    let epoch_origin_id = self.epoch_origin_id;
                    let (flag, epoch, in_epoch) = (&mut self.checkpoint_init_flag, &mut self.epoch, &mut self.in_epoch);
                    let result = self
                        .gateway
                        .handle_buffer(
                            entry,
                            log,
                            |buffer, is_last_in_sn| Self::inject(epoch_origin_id, flag, epoch, in_epoch, buffer, is_last_in_sn),
                            |_| {},
                        )
                        .await;
                    if result.is_err() {
                        self.gateway.close();
                        return;
                    }
                }
            }
        }
    }

    fn on_barrier_complete(&mut self, origin_id: OriginId, for_epoch: Epoch) {
        panic!("not applicable for this strategy")
    }

    fn on_restart_barrier(&mut self, origin_id: OriginId, for_epoch: Epoch) {
        panic!("not applicable for this strategy")
    }
}
