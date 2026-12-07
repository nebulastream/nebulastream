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

use super::control::*;
use crate::channel::Communication;
use crate::protocol::*;
use crate::receiver::RegionStrategy;
use crate::sender::channel::{ChannelCommand, ChannelCommandQueue};
use crate::sender::strategy::{CompletedEpoch, CompletedEpochHandle};
use async_channel::TrySendError;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tracing::{Instrument, debug, info_span};

/// Timeout for graceful tokio runtime shutdown
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Configuration for sender-side network channels.
#[derive(Clone, Debug)]
pub struct SenderConfig {
    /// Size of the software queue between C++ and the Rust channel handler.
    pub sender_queue_size: usize,
    /// Maximum number of buffers that can be in-flight (sent but not yet acknowledged).
    pub max_pending_acks: usize,
    /// True if this is the sender side of a bridge between FT regions 
    pub is_region_bridge: bool,
    /// Strategy of the region this channel leaves. Only used if `is_region_bridge` is set.
    pub region_strategy: RegionStrategy,
}

impl Default for SenderConfig {
    fn default() -> Self {
        Self {
            sender_queue_size: 1024,
            max_pending_acks: 64,
            is_region_bridge: false,
            region_strategy: RegionStrategy::DeduplicateOnly,
        }
    }
}

/// A handle to a registered network channel for sending tuple buffers.
///
/// `SenderChannel` represents an active data channel to a specific `ReceiverChannel`.
/// Each channel maintains its own dedicated network connection with independent
/// backpressure and flow control. It provides non-blocking send operations and
/// explicit flush control with acknowledgment-based reliability.
///
/// # Backpressure Handling
///
/// The channel has a bounded internal queue. When the queue is full, `try_send_data`
/// returns `TrySendDataResult::Full`, allowing the caller to apply backpressure or
/// buffer data locally.
///
/// # Example
///
/// ```ignore
/// let channel = network_service.register_channel(
///     connection_id,
///     channel_id,
/// )?;
///
/// match channel.try_send_data(buffer) {
///     TrySendDataResult::Ok => {},
///     TrySendDataResult::Full(buffer) => {
///         // Apply backpressure
///     },
///     TrySendDataResult::Closed(buffer) => {
///         // Channel was closed
///     },
/// }
///
/// // Ensure all data is sent and acknowledged
/// channel.flush()?;
/// ```
pub struct SenderChannel {
    queue: ChannelCommandQueue,
    pending_flush: Mutex<Option<oneshot::Receiver<bool>>>,
}

/// Result of a non-blocking send operation on a `SenderChannel`.
pub enum TrySendDataResult {
    /// The buffer was successfully queued for sending.
    Ok,
    /// The channel's internal queue is full. The buffer is returned to the caller.
    Full(TupleBuffer),
    /// The channel is closed. The buffer is returned to the caller.
    Closed(TupleBuffer),
}
impl SenderChannel {
    /// Attempts to send a tuple buffer through this channel without blocking.
    ///
    /// This method will immediately return with one of three results:
    /// - `Ok`: The buffer was successfully queued for sending
    /// - `Full(buffer)`: The internal queue is full, buffer returned to caller
    /// - `Closed(buffer)`: The channel is closed, buffer returned to caller
    ///
    /// # Backpressure
    ///
    /// When `Full` is returned, the caller should apply backpressure to avoid
    /// unbounded memory growth. The buffer is returned so it can be retried later
    /// or handled appropriately.
    pub fn try_send_data(&self, buffer: TupleBuffer) -> TrySendDataResult {
        let result = self.queue.try_send(ChannelCommand::Data(buffer));
        match result {
            Ok(()) => TrySendDataResult::Ok,
            // Cannot send more data, return the buffer back to the caller for retry
            Err(async_channel::TrySendError::Full(ChannelCommand::Data(buffer))) => {
                TrySendDataResult::Full(buffer)
            }
            // Channel was closed (e.g., receiver disconnected, network service shutdown, or explicit close).
            // The buffer is returned so the caller can handle it appropriately.
            Err(async_channel::TrySendError::Closed(ChannelCommand::Data(buffer))) => {
                TrySendDataResult::Closed(buffer)
            }
            _ => unreachable!(),
        }
    }
    /// Requests a flush and checks whether all queued data has been acknowledged.
    ///
    /// This method is non-blocking with respect to network I/O. It submits at most
    /// one flush request to the channel handler and polls that request on subsequent
    /// calls. Callers should retry when `Ok(false)` is returned.
    ///
    /// # Returns
    ///
    /// - `Ok(true)` if all pending data has been sent and acknowledged.
    /// - `Ok(false)` if the flush request is still pending, the command queue is
    ///   currently full, or data is still awaiting transmission or acknowledgment.
    /// - `Err(_)` if the network service or channel has closed.
    ///
    /// Concurrent calls are serialized internally to ensure that only one flush
    /// request is outstanding at a time.
    pub fn flush(&self) -> Result<bool> {
        let mut pending_flush = self.pending_flush.lock().expect("BUG: IO-Thread Crashed");
        if let Some(mut pending_flush_rx) = pending_flush.take() {
            return match pending_flush_rx.try_recv() {
                Ok(r) => Ok(r),
                Err(TryRecvError::Empty) => {
                    *pending_flush = Some(pending_flush_rx);
                    Ok(false)
                }
                Err(TryRecvError::Closed) => Err("Network Service Closed".into()),
            };
        }

        let (tx, mut rx) = oneshot::channel();
        if let Err(e) = self.queue.try_send(ChannelCommand::Flush(tx)) {
            return match e {
                TrySendError::Full(_) => Ok(false),
                TrySendError::Closed(_) => Err("Network Service Closed".into()),
            };
        }

        match rx.try_recv() {
            Ok(r) => Ok(r),
            Err(TryRecvError::Empty) => {
                *pending_flush = Some(rx);
                Ok(false)
            }
            Err(TryRecvError::Closed) => Err("Network Service Closed".into()),
        }
    }

    /// Propagates a query stop signal to the `ReceiverChannel` by sending an empty buffer with a closing flag.
    ///
    /// This method provides the functionality for graceful query shutdowns and allows downstream
    /// queries to stop.
    /// This method should not be called when the downstream query should keep running
    ///
    /// This method will immediately return with one of three results:
    /// - `Ok`: The close message was successfully queued for sending
    /// - `Full(buffer)`: The internal queue is full
    /// - `Closed(buffer)`: The channel is closed
    ///
    pub fn propagate_stop(&self) -> TrySendDataResult {
        let buffer = TupleBuffer {
            sequence_number: u64::MAX,
            predecessor: u64::MAX - 1,
            origin_id: u64::MAX,
            chunk_number: u64::MAX,
            origin_epoch: u64::MAX,
            number_of_tuples: 0,
            watermark: u64::MAX,
            last_chunk: true,
            checkpoint: (0, 0, 0, false),
            closing: true,
            data: Vec::new(),
            child_buffers: Vec::new(),
            barriers: Vec::new(),
            trace: Vec::new(),
        };

        self.try_send_data(buffer)
    }

    /// Initiates a hard shutdown on this channel
    /// Graceful shutdowns should call flush and propagate_stop beforehand
    ///
    /// # Returns
    ///
    /// - `true`: The channel was successfully closed
    /// - `false`: The channel was already closed
    pub fn close(self) -> bool {
        self.queue.close()
    }
}

pub type Result<T> = std::result::Result<T, Error>;
pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn parse_barrier_token(token: &str) -> (ConnectionIdentifier, ChannelIdentifier, u64, u64) {
    let mut parts = token.splitn(4, '|');
    let host = ConnectionIdentifier::from_str(parts.next().expect("")).ok().expect("");
    let channel_id = parts.next().expect("").to_string();
    let origin_id = parts.next().expect("").parse().ok().expect("");
    let epoch = parts.next().expect("").parse().ok().expect("");
    (host, channel_id, origin_id, epoch)
}

/// bad workaround to send from the receiver service. Control messages should better be moved somewhere else
static CONTROLLERS: LazyLock<Mutex<HashMap<ThisConnectionIdentifier, NetworkServiceController>>> =
    LazyLock::new(Default::default);

pub(crate) async fn send_restart_barrier(this_connection: &ThisConnectionIdentifier, token: &str) {
    let controller = CONTROLLERS.lock().expect("").get(this_connection).cloned().expect("");
    let (host, channel_id, origin_id, epoch) = parse_barrier_token(token);
    controller.send(NetworkServiceControlCommand::SendBarrierComplete(host, channel_id, origin_id, epoch, true)).await;
}

/// The main network service for managing sender channels.
///
/// `NetworkService` manages the lifecycle of network connections and channels.
/// It owns a Tokio runtime that handles all async networking operations in the
/// background. Channels are registered on-demand, and each maintains its own
/// dedicated connection with independent flow control.
///
/// # Lifecycle
///
/// 1. Create with `start()`, providing a runtime and connection identifier
/// 2. Register channels using `register_channel()`
/// 3. Send data through the returned `SenderChannel` handles
/// 4. Call `shutdown()` to gracefully stop the service
///
/// # Threading Model
///
/// The service takes ownership of the provided Tokio runtime and spawns async
/// tasks for connection management and data transmission. All send operations
/// on `SenderChannel` communicate with these background tasks via bounded queues.
///
/// # Ownership and Cancellation Model
///
/// The service uses a hierarchical ownership model with layered cancellation:
///
/// ```text
/// NetworkService
///   └─► Connection Handlers (one per target connection)
///         ├─► Control Channel (connection establishment/retry)
///         └─► Data Channels (one per registered channel)
///               └─► Channel Handler (data transmission)
/// ```
///
/// ## Ownership Hierarchy
///
/// A **connection handler owns its data channels** via `ActiveTokens`, which holds
/// the cancellation tokens for all channels on that connection. When a connection
/// handler is dropped, it automatically cancels all its data channels.
///
/// ## Layered Cancellation Strategy
///
/// Different layers use different cancellation mechanisms, designed to cascade
/// gracefully from outer-to-inner layers:
///
/// ### Layer 1: Connection Handlers - Preemptive Cancellation
///
/// Connection handlers use `ScopedTask`, which enables **preemptive cancellation**
/// (via `abort()`). When a connection handler is dropped:
///
/// 1. The control channel task is aborted at its next await point
/// 2. `ActiveTokens` is dropped
/// 3. All data channel cancellation tokens are canceled
///
/// **Why preemptive?** Connection handlers manage metadata and retry logic,
/// not user data. Immediate cancellation is safe and enables fast cleanup.
///
/// ### Layer 2: Data Channel Handlers - Cooperative Cancellation
///
/// Data channel handlers use `CancellationToken` for **cooperative cancellation**.
/// They check the token at well-defined points:
///
/// - Reading from network (waiting for Ack/Nack from receiver)
/// - Reading from software queue (waiting for Data/Flush commands)
/// - Sending data to the network
/// - Flushing the network writer
///
/// **Why cooperative?** Data channels transmit user buffers and must maintain
/// protocol consistency. Cooperative cancellation ensures:
///
/// - Buffers are properly cleaned up (moved from `wait_for_ack` to `pending_writes`)
/// - A `Close` message can be sent to the receiver
/// - No partial writes or inconsistent protocol state
///
/// ## Shutdown Sequence
///
/// When `NetworkService::shutdown()` is called:
///
/// 1. Runtime shutdown begins (1-second timeout)
/// 2. Main dispatcher task stops
/// 3. Connection handlers are dropped → preemptive cancellation
/// 4. `ActiveTokens::drop()` cancels all channel tokens
/// 5. Data channels detect cancellation cooperatively
/// 6. Channels clean up and attempt to send `Close` to receivers
/// 7. After timeout, any stuck tasks are forcefully terminated
///
/// ## Channel Closure via SenderChannel
///
/// When a `SenderChannel` is closed (explicitly or via drop):
///
/// - The command queue is closed
/// - Channel handler detects closed queue at next receive
/// - Handler sends `Close` message to receiver
/// - Handler terminates with `ClosedBySoftware` status
///
/// # Example
///
/// ```ignore
/// let runtime = Runtime::new()?;
/// let service = NetworkService::start(
///     runtime,
///     "localhost:8080".parse()?,
///     TcpCommunication::default(),
/// );
///
/// let channel = service.register_channel(
///     "localhost:9090".parse()?,
///     "my-channel".to_string(),
/// )?;
///
/// channel.try_send_data(buffer)?;
/// service.shutdown()?;
/// ```
pub struct NetworkService<C: Communication> {
    runtime: Mutex<Option<Runtime>>,
    controller: NetworkServiceController,
    /// Completed checkpoint epochs of every registered channel, collected by the supervisor.
    /// Entries outlive their channel, so the last completed epoch can still be collected after a channel closed.
    completed_epochs: Mutex<HashMap<ChannelIdentifier, CompletedEpochHandle>>,
    communication: PhantomData<C>,
}
impl<C: Communication + 'static> NetworkService<C> {
    /// Starts the network service with the provided runtime and configuration.
    ///
    /// This method takes ownership of the Tokio runtime and spawns the main
    /// network dispatcher task. The service runs in the background, handling
    /// connection establishment, channel registration, and data transmission.
    ///
    /// # Parameters
    ///
    /// - `runtime`: The Tokio runtime that will execute all async networking tasks
    /// - `this_connection`: The identifier for this service instance
    /// - `communication`: The communication layer (e.g., TCP, in-memory) to use
    /// # Returns
    ///
    /// An `Arc<NetworkService>` that can be shared across threads and used to
    /// register channels.
    pub fn start(
        runtime: Runtime,
        this_connection: ThisConnectionIdentifier,
        communication: C,
    ) -> Arc<NetworkService<C>> {
        let (controller, listener) = async_channel::bounded(20);
        CONTROLLERS.lock().expect("").insert(this_connection.clone(), controller.clone());
        runtime.spawn(
            {
                let this_connection = this_connection.clone();
                let communication = communication.clone();
                let own_controller = controller.clone();
                async move {
                    debug!("Starting sender network service");
                    debug!(
                        "sender network service stopped: {:?}",
                        network_sender_dispatcher(this_connection, own_controller, listener, communication).await
                    );
                }
            }
            .instrument(info_span!("sender", this = %this_connection)),
        );

        Arc::new(NetworkService {
            runtime: Mutex::new(Some(runtime)),
            controller,
            completed_epochs: Default::default(),
            communication: Default::default(),
        })
    }

    /// Registers a new channel to the specified connection.
    ///
    /// This method creates a new `SenderChannel` that will establish its own
    /// dedicated network connection to the target. The connection is established
    /// asynchronously in the background with automatic retry on failure.
    ///
    /// # Parameters
    ///
    /// - `connection`: The target connection identifier (e.g., "localhost:9090")
    /// - `channel`: A unique identifier for this channel
    ///
    /// # Returns
    ///
    /// Register a new communication channel to the remote peer with address `connection`.
    ///
    /// This function returns a `SenderChannel` immediately, regardless of whether the network
    /// connection has been established. Network messages are buffered if the connection has not
    /// yet been established. Reconnects are handled transparently by the network service.
    ///
    /// The returned `SenderChannel` can be used to write tuple buffer data to the corresponding
    /// `ReceiverChannel` on the target connection.
    ///
    /// # Errors
    ///
    /// Returns an error if the network service has been shut down.
    pub fn register_channel(
        self: &Arc<NetworkService<C>>,
        connection: ConnectionIdentifier,
        channel: ChannelIdentifier,
        channel_config: SenderConfig,
    ) -> Result<SenderChannel> {
        // Use a Rust oneshot channel (internal communication primitive) to receive
        // the data channel handle from the network service
        let (tx, rx) = oneshot::channel();
        // a re-registered channel (e.g. after a redeployment) starts without completed epochs
        let completed_epoch = CompletedEpochHandle::default();
        self.completed_epochs
            .lock()
            .expect("BUG: Nothing should panic while holding the lock")
            .insert(channel.clone(), completed_epoch.clone());
        let Ok(_) = self
            .controller
            .send_blocking(NetworkServiceControlCommand::RegisterChannel(
                connection,
                channel,
                tx,
                channel_config,
                completed_epoch,
            ))
        else {
            return Err("Network Service Closed".into());
        };

        // Receive the internal queue handle for the data channel
        let internal = rx.blocking_recv().map_err(|_| "Network Service Closed")?;
        Ok(SenderChannel {
            queue: internal,
            pending_flush: Default::default(),
        })
    }

    /// Returns the highest completed checkpoint epoch of each given channel, in the same order.
    /// `None` if the channel is unknown or has not completed an epoch yet; channels that do not use
    /// stateful checkpointing never complete one.
    pub fn collect_epochs(&self, channels: &[ChannelIdentifier]) -> Vec<Option<CompletedEpoch>> {
        let completed_epochs =
            self.completed_epochs.lock().expect("BUG: Nothing should panic while holding the lock");
        channels
            .iter()
            .map(|channel| completed_epochs.get(channel).and_then(CompletedEpochHandle::latest))
            .collect()
    }

    /// Shuts down the network service and all active channels.
    ///
    /// This method initiates graceful shutdown of the service by stopping the
    /// runtime. All spawned tasks (connection handlers, channel handlers) will
    /// be terminated. The method will wait up to 1 second for tasks to complete
    /// before forcefully shutting down.
    ///
    /// # Blocking
    ///
    /// This method blocks the calling thread for up to 1 second during shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error if the service was already shut down.
    pub fn shutdown(self: Arc<NetworkService<C>>) -> Result<()> {
        let runtime = self
            .runtime
            .lock()
            .expect("BUG: Nothing should panic while holding the lock")
            .take()
            .ok_or("Networking Service was stopped")?;
        // Shutdown the runtime with a 1-second timeout. All spawned tasks (connection handlers,
        // channel handlers) are given up to 1 second to complete gracefully. After the timeout,
        // any remaining tasks are forcibly dropped/aborted.
        runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
        Ok(())
    }
}
