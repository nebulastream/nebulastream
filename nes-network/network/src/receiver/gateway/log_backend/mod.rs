//! Log backends persist received buffers so that a gateway can recover its SND state (and the
//! buffers that were in flight) after a crash.
//!
//! A gateway talks to its backend exclusively through a [`LogBackendHandle`]; the backend owns the
//! matching [`LogBackendEndpoint`] and runs as its own task. That keeps the gateway independent of
//! how and where the log is written. The backend reports back to the gateway by posting
//! [`GatewayControlMessage`]s into the gateway's regular control channel.

mod disk;

pub use disk::GenericDiskBasedLogWriter;

use super::toolkit::{
    GatewayControlMessage, GenericGateway, PostEpochReplay, PreEpochReplay, RecoverySink, TupleBufferAndChannel,
};
use super::{Epoch, SequenceNumber};
use crate::receiver::channel::Result;
use std::future::Future;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

// note: it is critical that WriteRequests are never re-ordered, so that the low watermarks in the ACK messages are never ahead of the log
pub(crate) type WriteRequest = (TupleBufferAndChannel, SequenceNumber); // TupleBuffer + ACK channel + SND low-watermark

pub enum LogControlMessage {
    /// Close the current log epoch and continue appending to a new one. Answered with
    /// [`GatewayControlMessage::LogEpochClosed`] on the gateway's control channel.
    EndLogEpoch,
    /// Complete the current epoch: persist its (already serialized, opaque) metadata and discard
    /// all earlier epochs. Recovery starts at the last completed epoch and hands its metadata to
    /// the gateway's pre epoch replay hook (see [`RecoverySink::pre_epoch_replay`]).
    CompleteEpoch(Vec<u8>),
    /// Persist and acknowledge everything that was appended so far.
    Flush(oneshot::Sender<()>),
}

pub(crate) trait LogBackend: Send + 'static {
    /// Replays the persisted log into `sink` and prepares the backend for appending. A checkpoint
    /// that was interrupted by the crash is re-announced through `endpoint` so the gateway resumes it.
    fn recover(
        &mut self,
        endpoint: &LogBackendEndpoint,
        sink: &mut RecoverySink<'_>,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Serves `endpoint` until `cancellation_token` is cancelled.
    fn run(self, endpoint: LogBackendEndpoint, cancellation_token: CancellationToken) -> impl Future<Output = ()> + Send;
}

/// Gateway side of a log backend (only senders, so it can be shared freely).
pub(crate) struct LogBackendHandle {
    writer_tx: UnboundedSender<WriteRequest>,
    control_tx: UnboundedSender<LogControlMessage>,
}

/// Backend side of a log backend.
pub(crate) struct LogBackendEndpoint {
    pub writes: UnboundedReceiver<WriteRequest>,
    pub control: UnboundedReceiver<LogControlMessage>,
    /// The gateway's control channel.
    gateway: UnboundedSender<GatewayControlMessage>,
}

impl LogBackendEndpoint {
    /// Tells the gateway that the previous log epoch was closed and the log continues in `epoch`.
    pub fn log_epoch_closed(&self, epoch: Epoch) {
        let _ = self.gateway.send(GatewayControlMessage::LogEpochClosed(epoch));
    }
}

fn log_channel(gateway: UnboundedSender<GatewayControlMessage>) -> (LogBackendHandle, LogBackendEndpoint) {
    let (writer_tx, writes) = unbounded_channel();
    let (control_tx, control) = unbounded_channel();
    (LogBackendHandle { writer_tx, control_tx }, LogBackendEndpoint { writes, control, gateway })
}

impl LogBackendHandle {
    /// Appends `buffer`; the backend acknowledges it with `lwm` once it is durable.
    pub fn append(&self, entry: TupleBufferAndChannel, lwm: SequenceNumber) {
        let _ = self.writer_tx.send((entry, lwm));
    }

    pub fn end_epoch(&self) {
        let _ = self.control_tx.send(LogControlMessage::EndLogEpoch);
    }

    pub fn complete_epoch(&self, serialized_metadata: Vec<u8>) {
        let _ = self.control_tx.send(LogControlMessage::CompleteEpoch(serialized_metadata));
    }

    pub async fn flush(&self) {
        let (tx, rx) = oneshot::channel();
        if self.control_tx.send(LogControlMessage::Flush(tx)).is_ok() {
            let _ = rx.await;
        }
    }
}

/// A log backend attached to a gateway: holds the gateway's handle and, until the gateway starts,
/// the backend itself. Shared by all log-based gateway strategies.
pub(crate) struct AttachedLog<B> {
    handle: LogBackendHandle,
    pending: Option<(B, LogBackendEndpoint)>,
}

impl<B: LogBackend> AttachedLog<B> {
    /// `gateway` is the control channel of the gateway the log is attached to.
    pub fn new(backend: B, gateway: UnboundedSender<GatewayControlMessage>) -> Self {
        let (handle, endpoint) = log_channel(gateway);
        Self { handle, pending: Some((backend, endpoint)) }
    }

    pub fn handle(&self) -> &LogBackendHandle {
        &self.handle
    }

    /// Recovers the gateway state from the log, calling the gateway's epoch replay hooks around
    /// every replayed epoch, and, unless the channel was closed, starts the backend. Returns
    /// whether the channel was closed.
    pub async fn start(
        &mut self,
        gateway: &mut GenericGateway,
        pre_epoch_replay: PreEpochReplay<'_>,
        post_epoch_replay: PostEpochReplay<'_>,
    ) -> bool {
        let (mut backend, endpoint) = self.pending.take().expect("log started twice");
        let cancellation_token = gateway.cancellation_token.clone();
        let mut sink = RecoverySink::new(gateway, pre_epoch_replay, post_epoch_replay);
        if let Err(e) = backend.recover(&endpoint, &mut sink).await {
            panic!("figure out what to do here if it ever happens \n {e}");
        }
        let closed = sink.closed();
        if !closed {
            tokio::spawn(backend.run(endpoint, cancellation_token));
        }
        closed
    }
}

/// Hook for benchmarking the disk log writer outside of a gateway (see `examples/disk_log_bench.rs`).
/// Not part of the public API.
#[doc(hidden)]
pub mod bench {
    use super::{GenericDiskBasedLogWriter, LogBackend, LogBackendHandle, log_channel};
    use crate::protocol::{DataChannelResponse, TupleBuffer};
    use std::future::Future;
    use std::path::PathBuf;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
    use tokio_util::sync::CancellationToken;

    /// Feeds buffers into a real [`GenericDiskBasedLogWriter`] the same way a gateway does.
    pub struct BenchLogWriter {
        handle: LogBackendHandle,
        ack_tx: UnboundedSender<(DataChannelResponse, bool)>,
    }

    impl BenchLogWriter {
        /// Returns the writer handle, the writer's event loop (to be polled by the caller) and the
        /// receiver of the acknowledgements the writer sends once buffers are durable.
        pub fn new(
            base_path: PathBuf,
            cancellation_token: CancellationToken,
        ) -> (Self, impl Future<Output = ()> + Send, UnboundedReceiver<(DataChannelResponse, bool)>) {
            // the gateway control channel is unused by the benchmark (epochs are never ended)
            let (gateway_tx, _) = unbounded_channel();
            let (handle, endpoint) = log_channel(gateway_tx);
            let (ack_tx, ack_rx) = unbounded_channel();
            let run = GenericDiskBasedLogWriter::new(base_path, false).run(endpoint, cancellation_token);
            (Self { handle, ack_tx }, run, ack_rx)
        }

        pub fn append(&self, buffer: TupleBuffer) {
            self.handle.append((buffer, self.ack_tx.clone()), 0);
        }

        /// Simulates a completed checkpoint: starts a new log epoch and deletes the previous one.
        pub fn rotate_epoch(&self) {
            self.handle.end_epoch();
            self.handle.complete_epoch(Vec::new());
        }
    }
}
