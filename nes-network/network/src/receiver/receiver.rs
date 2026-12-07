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

use crate::channel::Communication;
use crate::protocol::*;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tracing::{Instrument, error, info_span, warn};
use super::control::*;

/// Timeout for graceful tokio runtime shutdown
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

pub struct ReceiverChannel {
    queue: async_channel::Receiver<TupleBuffer>,
}

pub enum ReceiverChannelResult {
    Ok(TupleBuffer),
    Closed,
    Error(Error),
}
impl ReceiverChannel {
    pub fn close(&self) {
        self.queue.close();
    }
    pub fn receive(&self) -> ReceiverChannelResult {
        let Ok(buffer) = self.queue.recv_blocking() else {
            return ReceiverChannelResult::Closed;
        };
        ReceiverChannelResult::Ok(buffer)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RegionStrategy {
    DeduplicateOnly,
    BackupOnly,
    ZeroStateCheckpointing,
    StatefulCheckpointing,
}

#[derive(Clone)]
pub struct ReceiverChannelFTOptions {
    pub is_region_bridge: bool,
    pub deduplicate: bool,
    pub region_strategy: RegionStrategy,
    pub backup_path: PathBuf,
    pub checkpoint_interval_ms: u64,
    pub skip_backup_write: bool,
}

impl ReceiverChannelFTOptions {
    pub fn checkpoint_interval(&self) -> Duration {
        Duration::from_millis(self.checkpoint_interval_ms)
    }
}

pub struct NetworkService<C: Communication> {
    sender: NetworkingServiceController,
    runtime: Mutex<Option<Runtime>>,
    listener: PhantomData<C>,
}

pub type Result<T> = std::result::Result<T, Error>;
pub type Error = Box<dyn std::error::Error + Send + Sync>;

impl<C: Communication + 'static> NetworkService<C> {
    pub fn start(
        runtime: Runtime,
        connection_addr: ThisConnectionIdentifier,
        communication: C,
    ) -> Arc<NetworkService<C>> {
        let (tx, rx) = async_channel::bounded(10);
        let service = Arc::new(NetworkService {
            sender: tx.clone(),
            runtime: Mutex::new(Some(runtime)),
            listener: Default::default(),
        });

        service
            .runtime
            .lock()
            .expect("BUG: No one should panic while holding this lock")
            .as_ref()
            .expect("BUG: The service was just started")
            .spawn(
                {
                    let listener = rx;
                    let controller = tx;
                    let connection_id = connection_addr.clone();
                    let communication = communication;
                    async move {
                        let control_socket_result = create_control_socket_handler(
                            listener,
                            controller,
                            connection_id,
                            communication,
                        )
                        .await;
                        match control_socket_result {
                            Ok(_) => {
                                warn!("Control stopped")
                            }
                            Err(e) => {
                                error!("Control stopped with error: {:?}", e);
                            }
                        }
                    }
                }
                .instrument(info_span!("receiver", this = %connection_addr)),
            );

        service
    }

    pub fn register_channel(
        self: &Arc<NetworkService<C>>,
        channel: ChannelIdentifier,
        data_queue_size: usize,
        ft_options: ReceiverChannelFTOptions
    ) -> Result<ReceiverChannel> {
        let (data_queue_sender, data_queue_receiver) = async_channel::bounded(data_queue_size);
        let (tx, rx) = oneshot::channel();
        let Ok(_) = self
            .sender
            .send_blocking(NetworkServiceControlCommand::RegisterChannel(
                channel,
                data_queue_sender,
                tx,
                ft_options
            ))
        else {
            return Err("Networking Service was stopped".into());
        };
        rx.blocking_recv()
            .map_err(|_| "Networking Service was stopped")?;
        Ok(ReceiverChannel {
            queue: data_queue_receiver,
        })
    }

    pub fn reset_channels(self: &Arc<NetworkService<C>>, channels: Vec<ChannelIdentifier>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send_blocking(NetworkServiceControlCommand::ResetChannels(channels, tx))
            .map_err(|_| "Networking Service was stopped");
        rx.blocking_recv()
            .map_err(|_| "Networking Service was stopped")?;
        Ok(())
    }

    /// Rolls the epoch of each given channel, see `StatefulCheckpointGateway::on_roll_epoch`.
    /// Channels without a stateful checkpointing gateway ignore this.
    pub fn roll_epochs(self: &Arc<NetworkService<C>>, channels: Vec<(ChannelIdentifier, u64)>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender
            .send_blocking(NetworkServiceControlCommand::RollEpochs(channels, tx))
            .map_err(|_| "Networking Service was stopped")?;
        rx.blocking_recv().map_err(|_| "Networking Service was stopped")?;
        Ok(())
    }

    pub fn shutdown(self: Arc<NetworkService<C>>) -> Result<()> {
        self.sender.close();
        let runtime = self
            .runtime
            .lock()
            .expect("BUG: No one should panic while holding this lock")
            .take()
            .ok_or("Networking Service was stopped")?;
        runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
        Ok(())
    }
}
