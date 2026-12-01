//! Disk based log backend: one directory per epoch containing an append-only `log.bin` of
//! CBOR-encoded buffers and, once the epoch completed, a `metadata.bin` holding the epoch's opaque
//! metadata. The metadata is stored as a CBOR byte string, whose length prefix lets recovery tell a
//! torn write apart from complete metadata.

use super::{LogBackend, LogBackendEndpoint, LogControlMessage};
use crate::fault_testing::FaultAction;
use crate::protocol::{DataChannelResponse, OriginSequenceNumber, TupleBuffer};
use crate::receiver::channel::Result;
use crate::receiver::gateway::toolkit::{AckSender, RecoverySink};
use crate::receiver::gateway::SequenceNumber;
use crate::{apply_fault_action, check_disk_fault, deferred_failpoint, failpoint};
use log::warn;
use serde::Deserialize;
use serde_bytes::ByteBuf;
use std::collections::VecDeque;
use std::fs;
use std::fs::OpenOptions;
use std::io::BufReader;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::fs::File as TokioFile;
use tokio::fs::OpenOptions as TokioOpenOptions;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

const LOG_FILE: &str = "log.bin";
const METADATA_FILE: &str = "metadata.bin";

const FLUSH_INTERVAL: Duration = Duration::from_millis(100);

// Time-based backpressure mechanism for pacing the writer
// Prevents a writer that is faster than the disk from accumulating dirty writes in OS buffer, which could cause up to multi-second fsync blocks
const DISK_REQUEST_MAX_SIZE: u64 = 1024 * 1024;
const MAX_DISK_REQUEST_AGE: Duration = Duration::from_millis(10);

pub struct GenericDiskBasedLogWriter {
    base_path: PathBuf,
    current_epoch: u64,
    file: Option<TokioFile>,
    pending_acks: Vec<(OriginSequenceNumber, AckSender, SequenceNumber, bool)>,
    skip_backup_write: bool,
    current_logfile_offset: u64,
    current_disk_request_start: u64,
    pending_disk_requests: VecDeque<(u64, u64, Instant)>,
}

impl LogBackend for GenericDiskBasedLogWriter {
    async fn recover(&mut self, endpoint: &LogBackendEndpoint, sink: &mut RecoverySink<'_>) -> Result<()> {
        fs::create_dir_all(&self.base_path)?;

        // Collect all epochs on disk (should currently only be 2)
        let mut epochs = Vec::new();
        for entry in fs::read_dir(&self.base_path)? {
            let entry = entry?;

            if !entry.file_type()?.is_dir() {
                continue;
            }

            let Some(epoch) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u64>().ok())
            else {
                continue;
            };

            // incomplete (torn) metadata counts as missing: the epoch never completed
            let metadata = fs::read(entry.path().join(METADATA_FILE))
                .ok()
                .and_then(|bytes| serde_cbor::from_slice::<ByteBuf>(&bytes).ok())
                .map(ByteBuf::into_vec);

            epochs.push((epoch, entry.path(), metadata));
        }

        epochs.sort_unstable_by_key(|(epoch, _, _)| *epoch);
        assert!(epochs.len() <= 2);

        // Delete epochs that can be discarded (all epochs before the last completed epoch)
        if let Some(start) = epochs
            .iter()
            .rposition(|(_, _, metadata)| metadata.is_some())
        {
            for (_, path, _) in epochs.drain(..start) {
                fs::remove_dir_all(path)?;
            }
        }

        // Restart uncompleted checkpoint immediately
        if let Some((epoch, _, None)) = epochs.last()
            && epochs.len() > 1
        {
            endpoint.log_epoch_closed(*epoch);
        }

        // Replay epochs in order
        for (epoch, path, metadata) in epochs {
            self.current_epoch = epoch;

            sink.pre_epoch_replay(metadata.as_deref());
            let log_file = path.join(LOG_FILE);
            if log_file.is_file() {
                self.recover_epoch(log_file, sink).await?;
            }
            sink.post_epoch_replay();
        }

        Ok(())
    }

    async fn run(mut self, mut endpoint: LogBackendEndpoint, cancellation_token: CancellationToken) {
        fs::create_dir_all(&self.base_path).expect("failed to create parent dirs");
        self.get_current_logfile().await;

        let mut flush_interval = tokio::time::interval(FLUSH_INTERVAL);
        flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        flush_interval.tick().await;

        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    break;
                }
                Some(((buffer, ack_tx), lwm)) = endpoint.writes.recv() => {
                    let sequence = buffer.sequence();

                    // Push write to OS without forcing to disk immediately
                    if let Err(e) = write_buffer_to_disk(&buffer, self.file.as_mut().unwrap(), &mut self.current_logfile_offset).await {
                        warn!("failed to write buffer {e}");
                        return;
                    }
                    self.pending_acks.push((sequence, ack_tx, lwm, buffer.closing));
                    self.pace_writer().await;
                }

                _ = flush_interval.tick() => {
                    // flush_interval many milliseconds elapsed since last flush
                    self.sync_and_ack().await;
                }

                // process control messages from gateway
                Some(message) = endpoint.control.recv() => {
                    match message {
                        LogControlMessage::EndLogEpoch => {
                            self.sync_and_ack().await;
                            self.current_epoch += 1;
                            self.get_current_logfile().await;
                            endpoint.log_epoch_closed(self.current_epoch);
                        }
                        LogControlMessage::CompleteEpoch(metadata) => {
                            if self.skip_backup_write{
                                continue
                            }
                            failpoint!("backup.before_checkpoint_complete");
                            let mut bytes = serde_cbor::to_vec(&ByteBuf::from(metadata)).expect("failed to encode epoch metadata");
                            let metadata_path = self.base_path.join(self.current_epoch.to_string()).join(METADATA_FILE);
                            if check_disk_fault!() {
                                break;
                            }

                            if let (Some(action)) = deferred_failpoint!("backup.during_checkpoint_complete") {
                                bytes.truncate(bytes.len() / 2);
                                tokio::fs::write(&metadata_path, bytes).await;
                                assert_eq!(action, FaultAction::Crash);
                                apply_fault_action!(action);
                                break;
                            }

                            if let Err(e) = tokio::fs::write(&metadata_path, bytes).await {
                                panic!("failed to write epoch metadata file {e}");
                            }

                            if self.current_epoch > 0 {
                                let previous_epoch_path = self.base_path.join((self.current_epoch - 1).to_string());
                                failpoint!("backup.before_epoch_delete");
                                if check_disk_fault!() {
                                    break;
                                }
                                if let Err(e) = fs::remove_dir_all(previous_epoch_path) {
                                    warn!("failed to delete old epoch {e}");
                                }
                            }
                            failpoint!("backup.after_checkpoint_complete");

                        }
                        LogControlMessage::Flush(on_complete) => {
                            // drain queue to sync log with gateway state
                            while let Ok(((buffer, _), _)) = endpoint.writes.try_recv() {
                                if let Err(e) = write_buffer_to_disk(&buffer,self.file.as_mut().unwrap(), &mut self.current_logfile_offset).await {
                                    warn!("failed to write buffer {e}");
                                    return;
                                }
                            }
                            self.sync_and_ack().await;
                            let _ = on_complete.send(());
                        }
                    }
                }
            }
        }
    }
}

impl GenericDiskBasedLogWriter {
    pub fn new(base_path: PathBuf, skip_backup_write: bool) -> Self {
        Self {
            base_path,
            current_epoch: 0,
            file: None,
            pending_acks: Vec::new(),
            skip_backup_write,
            current_disk_request_start: 0,
            current_logfile_offset: 0,
            pending_disk_requests: VecDeque::new(),
        }
    }

    async fn recover_epoch(&mut self, file: PathBuf, sink: &mut RecoverySink<'_>) -> Result<()> {
        let file = match OpenOptions::new().read(true).write(true).open(file) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };

        let last_valid_offset = {
            let reader = BufReader::with_capacity(1024 * 1024, &file);
            let mut deserializer = serde_cbor::Deserializer::from_reader(reader);
            let mut last_valid_offset = 0;

            // Loop through logfile and deserialize buffers
            loop {
                match TupleBuffer::deserialize(&mut deserializer) {
                    Ok(buffer) => {
                        last_valid_offset = deserializer.byte_offset();
                        // We need to reconstruct the SND state from the log
                        if sink.replay_buffer(buffer).await.is_err() {
                            // engine is gone, the sink reports the channel as closed
                            return Ok(());
                        }
                    }

                    Err(e) if e.is_eof() => {
                        break;
                    }

                    Err(e) => {
                        panic!("error trying to read backup log \n {e}")
                    }
                }
            }
            last_valid_offset
        };

        // trim file to last *complete* TupleBuffer, truncating possible incomplete writes from a previous crash
        if let Err(e) = file.set_len(last_valid_offset as u64) {
            panic!("error trying to read trim backup log \n {e}")
        }

        Ok(())
    }

    async fn get_current_logfile(&mut self) {
        if self.skip_backup_write {
            let devnull = match TokioOpenOptions::new().write(true).open("/dev/null").await {
                Ok(file) => file,
                Err(e) => {
                    panic!("");
                }
            };
            self.file = Some(devnull);
            return;
        }

        let dir = self.base_path.join(self.current_epoch.to_string());
        fs::create_dir_all(&dir).expect("failed to create parent dirs");

        let file = match TokioOpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(LOG_FILE))
            .await
        {
            Ok(file) => file,
            Err(e) => {
                panic!("failed to create file");
            }
        };

        self.current_logfile_offset = file.metadata().await.map(|m| m.len()).expect("???");
        self.current_disk_request_start = self.current_logfile_offset;
        self.pending_disk_requests.clear();

        self.file = Some(file);
    }

    // Backpressure mechanism to stay roughly in sync with disk
    async fn pace_writer(&mut self) {
        if self.current_logfile_offset - self.current_disk_request_start < DISK_REQUEST_MAX_SIZE {
            // disk request ready?
            return;
        }
        if self.skip_backup_write {
            self.current_disk_request_start = self.current_logfile_offset;
            return;
        }

        let file = self.file.as_mut().unwrap();
        if let Err(e) = file.flush().await {
            panic!("failed to flush {e}");
        }

        let fd = file.as_raw_fd();
        let now = Instant::now();

        // create new pending disk request
        let (req_start, req_end) = (
            self.current_disk_request_start,
            self.current_logfile_offset - 1,
        );
        tokio::task::spawn_blocking(move || {
            Self::sync_file_range(
                fd,
                req_start,
                req_end - req_start + 1,
                libc::SYNC_FILE_RANGE_WRITE,
            )
        })
        .await
        .expect("???");

        self.pending_disk_requests
            .push_back((req_start, req_end, now));
        self.current_disk_request_start = self.current_logfile_offset;

        // collect the combined range of disk requests that are now too old
        let mut range: Option<(u64, u64)> = None;
        while let Some(&(start, end, timestamp)) = self.pending_disk_requests.front() {
            if now.duration_since(timestamp) < MAX_DISK_REQUEST_AGE {
                break;
            }
            match range {
                Some((current_start, _)) => range = Some((current_start, end)),
                None => range = Some((start, end)),
            }
            self.pending_disk_requests.pop_front();
        }

        // block until the range of old requests has been written to disk
        if let Some((start, end)) = range {
            tokio::task::spawn_blocking(move || {
                Self::sync_file_range(
                    fd,
                    start,
                    end - start + 1,
                    libc::SYNC_FILE_RANGE_WAIT_BEFORE
                        | libc::SYNC_FILE_RANGE_WRITE
                        | libc::SYNC_FILE_RANGE_WAIT_AFTER,
                )
            })
            .await
            .expect("???");
        }
    }

    fn sync_file_range(fd: i32, offset: u64, len: u64, flags: libc::c_uint) {
        loop {
            if unsafe { libc::sync_file_range(fd, offset as i64, len as i64, flags) } == 0 {
                return;
            }

            let err = std::io::Error::last_os_error();
            if err.kind() != std::io::ErrorKind::Interrupted {
                panic!("{err}");
            }
        }
    }
    async fn sync_and_ack(&mut self) {
        let file = self.file.as_mut().unwrap();
        if let Err(e) = file.flush().await {
            panic!("failed to flush");
        }

        if let Err(e) = file.sync_data().await {
            if !self.skip_backup_write {
                panic!("failed to sync file");
            }
        }
        self.pending_disk_requests.clear();
        self.current_disk_request_start = self.current_logfile_offset;

        for (sequence, ack_tx, lwm, closing) in self.pending_acks.drain(..) {
            if let Err(e) = ack_tx.send((DataChannelResponse::AckData(sequence, lwm), closing)) {
                //println!("failed to send ack");
            }
        }
    }
}

async fn write_buffer_to_disk(
    buffer: &TupleBuffer,
    file: &mut TokioFile,
    current_logfile_offset: &mut u64,
) -> crate::receiver::channel::Result<()> {
    let mut encoded = serde_cbor::to_vec(buffer)?;

    failpoint!("backup.before_disk_write");
    if buffer.closing {
        failpoint!("backup.before_stop_write");
    }

    if let (Some(action)) = deferred_failpoint!("backup.during_disk_write") {
        encoded.truncate(encoded.len() / 2);
        file.write_all(&encoded).await?;
        file.flush().await;
        file.sync_data().await;
        assert_eq!(action, FaultAction::Crash);
        apply_fault_action!(action);
    }

    if check_disk_fault!() {
        return Err("".into());
    }

    file.write_all(&encoded).await?;
    *current_logfile_offset += encoded.len() as u64;
    Ok(())
}
