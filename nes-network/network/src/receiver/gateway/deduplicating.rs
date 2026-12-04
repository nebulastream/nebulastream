use super::toolkit::{GatewayControlMessage, GenericGateway};

/// Deduplicates (if enabled) and forwards buffers; nothing is persisted. Buffers are acknowledged
/// as soon as they were handed to the engine (or buffered by the SND).
pub(crate) struct DeduplicatingGateway {
    gateway: GenericGateway,
}

impl DeduplicatingGateway {
    pub fn new(gateway: GenericGateway) -> Self {
        Self { gateway }
    }

    pub fn start(self) {
        tokio::spawn(self.run());
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                _ = self.gateway.cancellation_token.cancelled() => break,
                message = self.gateway.control_rx.recv() => match message {
                    None => break,
                    Some(GatewayControlMessage::DrainChannels(on_complete)) => {
                        self.gateway.drain(None, on_complete).await;
                    }
                    // no barriers or log to manage
                    Some(_) => {}
                },
                entry = self.gateway.input_rx.recv() => {
                    let Some(entry) = entry else { break };
                    if self.gateway.handle_buffer(entry, None, |_, _| {}, |_| {}).await.is_err() {
                        self.gateway.close();
                        return;
                    }
                }
            }
        }
    }
}
