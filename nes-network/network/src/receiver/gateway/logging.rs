use super::log_backend::{AttachedLog, LogBackend};
use super::toolkit::{GatewayControlMessage, GenericGateway, ReceiverGatewayHandle};

/// Deduplicates and persists every received buffer to a log before acknowledging it. The log is
/// never truncated, so recovery replays everything the channel ever received.
pub(crate) struct LoggingGateway<B> {
    gateway: GenericGateway,
    log: AttachedLog<B>,
}

impl<B: LogBackend> LoggingGateway<B> {
    pub fn new(gateway: GenericGateway, backend: B, handle: &ReceiverGatewayHandle) -> Self {
        Self { gateway, log: AttachedLog::new(backend, handle.control_tx.clone()) }
    }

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

    /// Epochs are never completed, so there is no epoch metadata to restore.
    fn pre_epoch_replay(_gateway: &mut GenericGateway, _metadata: Option<&[u8]>) {}

    fn post_epoch_replay(_gateway: &mut GenericGateway) {}

    async fn run(mut self) {
        loop {
            tokio::select! {
                _ = self.gateway.cancellation_token.cancelled() => break,
                message = self.gateway.control_rx.recv() => match message {
                    None => break,
                    Some(GatewayControlMessage::DrainChannels(on_complete)) => {
                        self.gateway.drain(Some(self.log.handle()), on_complete).await;
                    }
                    // never checkpoints, so there are no barriers or log rotations
                    Some(_) => {}
                },
                entry = self.gateway.input_rx.recv() => {
                    let Some(entry) = entry else { break };
                    let log = Some(self.log.handle());
                    if self.gateway.handle_buffer(entry, log, |_, _| {}, |_| {}).await.is_err() {
                        self.gateway.close();
                        return;
                    }
                }
            }
        }
    }
}
