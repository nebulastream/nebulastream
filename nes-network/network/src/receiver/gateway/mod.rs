//! Receiver gateways: the per-channel component between the network and the engine that applies
//! the channel's fault tolerance strategy.
//!
//! - `toolkit`: strategy independent building blocks (`GenericGateway`, `handle_buffer`, `drain`, ...)
//! - `log_backend`: the `LogBackend` abstraction and its implementations
//! - `deduplicating`, `logging`, `backup_trimming`, `stateful_checkpoint`: the gateway
//!   implementations, each with its own
//!   event loop

mod backup_trimming;
mod deduplicating;
pub(crate) mod log_backend;
mod logging;
mod progress;
mod stateful_checkpoint;
mod toolkit;
#[cfg(test)]
mod tests;

type OriginId = u64;
type SequenceNumber = u64;
type ChunkNumber = u64;
type Epoch = u64;

pub use toolkit::{GatewayControlMessage, ReceiverGatewayHandle};

use crate::protocol::{ChannelIdentifier, ThisConnectionIdentifier};
use crate::receiver::channel::DataQueue;
use crate::receiver::{ReceiverChannelFTOptions, RegionStrategy};
use backup_trimming::BackupTrimmingGateway;
use deduplicating::DeduplicatingGateway;
use log_backend::GenericDiskBasedLogWriter;
use logging::LoggingGateway;
use stateful_checkpoint::StatefulCheckpointGateway;
use tokio_util::sync::CancellationToken;
use toolkit::GenericGateway;

/// A gateway that was created but not started yet.
pub enum ReceiverGateway {
    Deduplicating(DeduplicatingGateway),
    Logging(LoggingGateway<GenericDiskBasedLogWriter>),
    BackupTrimming(BackupTrimmingGateway<GenericDiskBasedLogWriter>),
    StatefulCheckpoint(StatefulCheckpointGateway<GenericDiskBasedLogWriter>),
}

impl ReceiverGateway {
    pub fn new(
        ft_options: ReceiverChannelFTOptions,
        host: ThisConnectionIdentifier,
        channel_id: ChannelIdentifier,
        data_queue: DataQueue,
        cancellation_token: CancellationToken,
    ) -> (Self, ReceiverGatewayHandle) {
        let (gateway, handle) = GenericGateway::new(
            host,
            channel_id,
            ft_options.is_region_bridge,
            ft_options.deduplicate,
            data_queue,
            cancellation_token,
        );

        let log_writer =
            || GenericDiskBasedLogWriter::new(ft_options.backup_path.clone(), ft_options.skip_backup_write);
        // only region bridges persist anything, inside a region buffers are only deduplicated
        let gateway = match (ft_options.is_region_bridge, ft_options.region_strategy) {
            (true, RegionStrategy::BackupOnly) => {
                Self::Logging(LoggingGateway::new(gateway, log_writer(), &handle))
            }
            (true, RegionStrategy::ZeroStateCheckpointing) => Self::BackupTrimming(BackupTrimmingGateway::new(
                gateway,
                log_writer(),
                &handle,
                ft_options.checkpoint_interval(),
            )),
            (true, RegionStrategy::StatefulCheckpointing) => {
                Self::StatefulCheckpoint(StatefulCheckpointGateway::new(
                    gateway,
                    log_writer(),
                    &handle,
                    ft_options.checkpoint_interval(),
                ))
            }
            _ => Self::Deduplicating(DeduplicatingGateway::new(gateway)),
        };

        (gateway, handle)
    }

    /// Recovers (if the gateway has a log) and spawns the gateway. Returns `true` if the channel
    /// was already closed before the restart, in which case the gateway is not started.
    pub async fn start(self) -> bool {
        match self {
            Self::Deduplicating(gateway) => {
                gateway.start();
                false
            }
            Self::Logging(gateway) => gateway.start().await,
            Self::BackupTrimming(gateway) => gateway.start().await,
            Self::StatefulCheckpoint(gateway) => gateway.start().await,
        }
    }
}
