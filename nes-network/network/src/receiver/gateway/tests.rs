use super::toolkit::{GatewayControlMessage, GenericGateway, ReceiverGatewayHandle};
use super::ReceiverGateway;
use crate::protocol::{DataChannelResponse, TupleBuffer};
use crate::receiver::{ReceiverChannelFTOptions, RegionStrategy};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const ORIGIN: u64 = 7;
/// Both checkpointing gateways must pass the checkpointing tests.
const CHECKPOINTING_STRATEGIES: [RegionStrategy; 2] =
    [RegionStrategy::ZeroStateCheckpointing, RegionStrategy::StatefulCheckpointing];

fn buffer(sequence_number: u64) -> TupleBuffer {
    chunk(sequence_number, 1, true)
}

fn chunk(sequence_number: u64, chunk_number: u64, last_chunk: bool) -> TupleBuffer {
    TupleBuffer {
        sequence_number,
        predecessor: sequence_number - 1,
        origin_id: ORIGIN,
        watermark: 0,
        chunk_number,
        origin_epoch: 0,
        number_of_tuples: 0,
        last_chunk,
        checkpoint: (0, 0, 0, false),
        data: vec![sequence_number as u8],
        child_buffers: vec![],
        closing: false,
        barriers: vec![],
        trace: vec![],
    }
}

fn generic(deduplicate: bool) -> (GenericGateway, async_channel::Receiver<TupleBuffer>) {
    let (data_tx, data_rx) = async_channel::unbounded();
    let (gateway, _handle) = GenericGateway::new(
        "localhost:9000".parse().unwrap(),
        "channel".to_string(),
        false,
        deduplicate,
        data_tx,
        CancellationToken::new(),
    );
    (gateway, data_rx)
}

fn forwarded(data_rx: &async_channel::Receiver<TupleBuffer>) -> Vec<(u64, u64)> {
    std::iter::from_fn(|| data_rx.try_recv().ok())
        .map(|b| (b.sequence_number, b.chunk_number))
        .collect()
}

fn acks(ack_rx: &mut UnboundedReceiver<(DataChannelResponse, bool)>) -> Vec<(u64, u64)> {
    std::iter::from_fn(|| ack_rx.try_recv().ok())
        .map(|(response, _)| match response {
            DataChannelResponse::AckData((_, sequence, _), lwm) => (sequence, lwm),
            _ => panic!("unexpected response"),
        })
        .collect()
}

#[tokio::test]
async fn handle_buffer_deduplicates_and_acks() {
    let (mut gateway, data_rx) = generic(true);
    let (ack_tx, mut ack_rx) = unbounded_channel();
    let (mut seen, mut dropped) = (vec![], vec![]);

    for sequence in [1, 1, 2] {
        gateway
            .handle_buffer(
                (buffer(sequence), ack_tx.clone()),
                None,
                |b, _| seen.push(b.sequence_number),
                |b| dropped.push(b.sequence_number),
            )
            .await
            .unwrap();
    }

    assert_eq!(forwarded(&data_rx), vec![(1, 1), (2, 1)]);
    assert_eq!(seen, vec![1, 2]);
    assert_eq!(dropped, vec![1]);
    // duplicates are acknowledged without a low watermark
    assert_eq!(acks(&mut ack_rx), vec![(1, 1), (1, 0), (2, 2)]);
}

#[tokio::test]
async fn handle_buffer_without_deduplication_passes_everything() {
    let (mut gateway, data_rx) = generic(false);
    let (ack_tx, mut ack_rx) = unbounded_channel();
    for sequence in [1, 1] {
        gateway.handle_buffer((buffer(sequence), ack_tx.clone()), None, |_, _| {}, |_| {}).await.unwrap();
    }
    assert_eq!(forwarded(&data_rx), vec![(1, 1), (1, 1)]);
    assert_eq!(acks(&mut ack_rx), vec![(1, 0), (1, 0)]);
}

#[tokio::test]
async fn handle_buffer_holds_back_incomplete_chunks() {
    let (mut gateway, data_rx) = generic(true);
    let (ack_tx, mut ack_rx) = unbounded_channel();

    gateway.handle_buffer((chunk(1, 2, true), ack_tx.clone()), None, |_, _| {}, |_| {}).await.unwrap();
    assert_eq!(forwarded(&data_rx), vec![]);
    gateway.handle_buffer((chunk(1, 1, false), ack_tx.clone()), None, |_, _| {}, |_| {}).await.unwrap();
    assert_eq!(forwarded(&data_rx), vec![(1, 2), (1, 1)]);
    assert_eq!(acks(&mut ack_rx), vec![(1, 0), (1, 1)]);
}

fn ft_options(region_strategy: RegionStrategy, path: PathBuf) -> ReceiverChannelFTOptions {
    ReceiverChannelFTOptions {
        is_region_bridge: true,
        deduplicate: true,
        region_strategy,
        backup_path: path,
        checkpoint_interval_ms: 20,
        skip_backup_write: false,
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nes-gateway-test-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct Running {
    handle: ReceiverGatewayHandle,
    data_rx: async_channel::Receiver<TupleBuffer>,
    token: CancellationToken,
}

async fn start(options: ReceiverChannelFTOptions) -> Option<Running> {
    let (data_tx, data_rx) = async_channel::unbounded();
    let token = CancellationToken::new();
    let (gateway, handle) = ReceiverGateway::new(
        options,
        "localhost:9000".parse().unwrap(),
        "channel".to_string(),
        data_tx,
        token.clone(),
    );
    (!gateway.start().await).then_some(Running { handle, data_rx, token })
}

/// Flushes the log. Lets the gateway process queued input first: draining discards unprocessed
/// input, since it belongs to the previous connection.
async fn drain(handle: &ReceiverGatewayHandle) {
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (tx, rx) = oneshot::channel();
    handle.control_tx.send(GatewayControlMessage::DrainChannels(tx)).ok().unwrap();
    rx.await.unwrap();
}

#[tokio::test]
async fn logging_gateway_recovers_from_log() {
    let dir = temp_dir("logging");
    let options = ft_options(RegionStrategy::BackupOnly, dir.clone());

    let gateway = start(options.clone()).await.unwrap();
    let (ack_tx, mut ack_rx) = unbounded_channel();
    for sequence in [1, 2] {
        gateway.handle.input_tx.send((buffer(sequence), ack_tx.clone())).await.ok().unwrap();
    }
    // the second chunk of sequence 3 never arrives
    gateway.handle.input_tx.send((chunk(3, 1, false), ack_tx.clone())).await.ok().unwrap();
    drain(&gateway.handle).await;
    assert_eq!(forwarded(&gateway.data_rx), vec![(1, 1), (2, 1)]);
    // acknowledged only after the log was flushed
    assert_eq!(acks(&mut ack_rx), vec![(1, 1), (2, 2), (3, 2)]);
    gateway.token.cancel();

    // a restarted gateway replays complete sequences and keeps deduplicating against the log
    let gateway = start(options.clone()).await.unwrap();
    assert_eq!(forwarded(&gateway.data_rx), vec![(1, 1), (2, 1)]);
    gateway.handle.input_tx.send((buffer(2), ack_tx.clone())).await.ok().unwrap();
    gateway.handle.input_tx.send((chunk(3, 2, true), ack_tx.clone())).await.ok().unwrap();
    drain(&gateway.handle).await;
    // chunk 1 of sequence 3 came from the log
    assert_eq!(forwarded(&gateway.data_rx), vec![(3, 1), (3, 2)]);
    gateway.token.cancel();

    // a logged closing buffer marks the channel as closed for good
    let gateway = start(options.clone()).await.unwrap();
    let mut closing = buffer(4);
    closing.closing = true;
    gateway.handle.input_tx.send((closing, ack_tx.clone())).await.ok().unwrap();
    drain(&gateway.handle).await;
    gateway.token.cancel();
    assert!(start(options).await.is_none());

    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn checkpointing_gateway_injects_barrier_and_completes_checkpoint() {
    for strategy in CHECKPOINTING_STRATEGIES {
        let dir = temp_dir(&format!("checkpointing-{strategy:?}"));
        let gateway = start(ft_options(strategy, dir.clone())).await.unwrap();
        let (ack_tx, _ack_rx) = unbounded_channel();

        gateway.handle.input_tx.send((buffer(1), ack_tx.clone())).await.ok().unwrap();
        // checkpoint timer fires, log rotates to epoch 1 with checkpoint position {ORIGIN: 1}
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(dir.join("1").is_dir());

        gateway.handle.input_tx.send((buffer(2), ack_tx.clone())).await.ok().unwrap();
        drain(&gateway.handle).await;
        let forwarded: Vec<_> = std::iter::from_fn(|| gateway.data_rx.try_recv().ok()).collect();
        assert_eq!(forwarded.len(), 2);
        assert!(forwarded[0].barriers.is_empty());
        assert_eq!(forwarded[1].barriers, vec![format!("nes://localhost:9000|channel|{ORIGIN}|1")]);

        // the barrier reached the sink: checkpoint position is persisted, epoch 0 discarded
        gateway.handle.control_tx.send(GatewayControlMessage::BarrierComplete(ORIGIN, 1)).ok().unwrap();
        // control messages are ordered, the drain's flush reaches the log after the checkpoint completion
        drain(&gateway.handle).await;
        assert!(dir.join("1").join("metadata.bin").is_file());
        assert!(!dir.join("0").exists());

        gateway.token.cancel();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn checkpointing_gateway_resumes_interrupted_checkpoint_after_restart() {
    for strategy in CHECKPOINTING_STRATEGIES {
        let dir = temp_dir(&format!("checkpointing-restart-{strategy:?}"));
        let options = ft_options(strategy, dir.clone());
        let (ack_tx, _ack_rx) = unbounded_channel();

        // crash after the log was rotated into epoch 1 but before the checkpoint completed
        let gateway = start(options.clone()).await.unwrap();
        gateway.handle.input_tx.send((buffer(1), ack_tx.clone())).await.ok().unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        drain(&gateway.handle).await;
        gateway.token.cancel();
        assert!(dir.join("1").is_dir() && !dir.join("1").join("metadata.bin").exists());

        // recovery re-announces epoch 1 on the control channel, the barrier goes into the next buffer
        let gateway = start(options).await.unwrap();
        // let the gateway handle the re-announcement first; otherwise buffer 2 is part of the checkpoint
        tokio::time::sleep(Duration::from_millis(50)).await;
        gateway.handle.input_tx.send((buffer(2), ack_tx.clone())).await.ok().unwrap();
        drain(&gateway.handle).await;
        let forwarded: Vec<_> = std::iter::from_fn(|| gateway.data_rx.try_recv().ok()).collect();
        assert_eq!(forwarded.iter().map(|b| b.sequence_number).collect::<Vec<_>>(), vec![1, 2]);
        assert!(forwarded[0].barriers.is_empty());
        assert_eq!(forwarded[1].barriers, vec![format!("nes://localhost:9000|channel|{ORIGIN}|1")]);

        gateway.token.cancel();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn epoch_metadata_is_replayed_and_torn_metadata_ignored() {
    for strategy in CHECKPOINTING_STRATEGIES {
        let dir = temp_dir(&format!("epoch-metadata-{strategy:?}"));
        let options = ft_options(strategy, dir.clone());
        let (ack_tx, _ack_rx) = unbounded_channel();
        let sequences = |data_rx: &async_channel::Receiver<TupleBuffer>| -> Vec<u64> {
            std::iter::from_fn(|| data_rx.try_recv().ok()).map(|b| b.sequence_number).collect()
        };

        // complete epoch 1 with barrier position {ORIGIN: 1}
        let gateway = start(options.clone()).await.unwrap();
        gateway.handle.input_tx.send((buffer(1), ack_tx.clone())).await.ok().unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        gateway.handle.input_tx.send((buffer(2), ack_tx.clone())).await.ok().unwrap();
        drain(&gateway.handle).await;
        gateway.handle.control_tx.send(GatewayControlMessage::BarrierComplete(ORIGIN, 1)).ok().unwrap();
        drain(&gateway.handle).await;
        gateway.token.cancel();
        let metadata = dir.join("1").join("metadata.bin");
        assert!(metadata.is_file() && !dir.join("0").exists());

        // the pre epoch replay hook restores the position: sequence 1 is a duplicate after the restart
        let gateway = start(options.clone()).await.unwrap();
        gateway.handle.input_tx.send((buffer(1), ack_tx.clone())).await.ok().unwrap();
        drain(&gateway.handle).await;
        assert_eq!(sequences(&gateway.data_rx), vec![2]);
        gateway.token.cancel();

        // torn metadata means the epoch never completed: nothing is restored, sequence 1 passes again
        let bytes = std::fs::read(&metadata).unwrap();
        std::fs::write(&metadata, &bytes[..bytes.len() / 2]).unwrap();
        let gateway = start(options).await.unwrap();
        gateway.handle.input_tx.send((buffer(1), ack_tx.clone())).await.ok().unwrap();
        drain(&gateway.handle).await;
        assert_eq!(sequences(&gateway.data_rx), vec![2, 1]);

        gateway.token.cancel();
        let _ = std::fs::remove_dir_all(dir);
    }
}
