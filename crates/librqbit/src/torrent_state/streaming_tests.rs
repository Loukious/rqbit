use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Wake, Waker},
    time::Duration,
};

use bencode::{BencodeValueOwned as Value, bencode_serialize_to_writer};
use buffers::ByteBufOwned;
use librqbit_core::constants::CHUNK_SIZE;
use peer_binary_protocol::Piece;
use sha1w::{ISha1, ISha256, Sha1, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncSeekExt, ReadBuf};

use super::*;
use crate::{
    AddTorrent, AddTorrentOptions, ManagedTorrentState, Session, SessionOptions, file_ops::FileOps,
};

const PIECE_LEN: usize = CHUNK_SIZE as usize * 2;
const FILE_LEN: usize = PIECE_LEN * 2;
const FILE_NAME: &str = "stream.bin";

fn dict(entries: impl IntoIterator<Item = (ByteBufOwned, Value)>) -> Value {
    Value::Dict(entries.into_iter().collect::<HashMap<_, _>>())
}

fn bytes(value: &[u8]) -> Value {
    Value::Bytes(value.into())
}

// A complete BEP 52 hybrid metainfo: v2 file tree and SHA-256 piece layers,
// with the v1 compatibility hashes used by the current streaming engine.
fn hybrid_torrent(content: &[u8]) -> Vec<u8> {
    let mut v1_pieces = Vec::new();
    let mut piece_layers = Vec::new();
    for piece in content.as_chunks::<PIECE_LEN>().0 {
        let mut v1_hash = Sha1::new();
        v1_hash.update(piece);
        v1_pieces.extend_from_slice(&v1_hash.finish());

        let mut piece_hash = Sha256::new();
        for block in piece.as_chunks::<{ CHUNK_SIZE as usize }>().0 {
            let mut block_hash = Sha256::new();
            block_hash.update(block);
            piece_hash.update(&block_hash.finish());
        }
        piece_layers.extend_from_slice(&piece_hash.finish());
    }
    let mut root_hash = Sha256::new();
    root_hash.update(&piece_layers);
    let root = root_hash.finish();
    let file_properties = dict([
        (b"length".as_slice().into(), Value::Integer(FILE_LEN as i64)),
        (b"pieces root".as_slice().into(), bytes(&root)),
    ]);
    let file_tree = dict([(
        FILE_NAME.as_bytes().into(),
        dict([(b"".as_slice().into(), file_properties)]),
    )]);
    let info = dict([
        (b"file tree".as_slice().into(), file_tree),
        (b"length".as_slice().into(), Value::Integer(FILE_LEN as i64)),
        (b"meta version".as_slice().into(), Value::Integer(2)),
        (b"name".as_slice().into(), bytes(FILE_NAME.as_bytes())),
        (
            b"piece length".as_slice().into(),
            Value::Integer(PIECE_LEN as i64),
        ),
        (b"pieces".as_slice().into(), bytes(&v1_pieces)),
    ]);
    let torrent = dict([
        (b"info".as_slice().into(), info),
        (
            b"piece layers".as_slice().into(),
            dict([(root.as_slice().into(), bytes(&piece_layers))]),
        ),
    ]);
    let mut encoded = Vec::new();
    bencode_serialize_to_writer(torrent, &mut encoded).unwrap();
    encoded
}

struct Fixture {
    session: Arc<Session>,
    handle: ManagedTorrentHandle,
    content: Vec<u8>,
    dir: TempDir,
}

impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let dir = TempDir::with_prefix("rqbit_stream_verification")?;
        let content: Vec<u8> = (0..FILE_LEN)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        let session = Session::new_with_opts(
            dir.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                ..Default::default()
            },
        )
        .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(hybrid_torrent(&content)),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .expect("torrent handle");
        handle.wait_until_initialized().await?;
        Ok(Self {
            session,
            handle,
            content,
            dir,
        })
    }

    fn write_content(&self, content: &[u8]) {
        std::fs::write(self.dir.path().join(FILE_NAME), content).unwrap();
    }

    fn complete_piece(&self, piece_index: u32) {
        self.handle.with_state_mut(|state| {
            let ManagedTorrentState::Paused(paused) = state else {
                panic!("expected paused fixture");
            };
            let piece = paused
                .metadata
                .lengths()
                .validate_piece_index(piece_index)
                .unwrap();
            assert!(
                FileOps::new(
                    &paused.metadata.info,
                    &*paused.files,
                    &paused.metadata.file_infos
                )
                .check_piece(piece)
                .unwrap(),
                "fixture piece must verify before publishing HAVE"
            );
            paused.chunk_tracker.mark_piece_downloaded(piece);
            paused
                .streams
                .wake_streams_on_piece_completed(piece, paused.metadata.lengths());
        });
    }
}

#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn poll_stream(stream: &mut FileStream, waker: &Waker) -> (Poll<std::io::Result<()>>, Vec<u8>) {
    let mut buffer = vec![0; CHUNK_SIZE as usize];
    let mut read_buf = ReadBuf::new(&mut buffer);
    let result = Pin::new(stream).poll_read(&mut Context::from_waker(waker), &mut read_buf);
    (result, read_buf.filled().to_vec())
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_never_returns_written_chunks_before_piece_verification() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let corrupt = vec![0xff; FILE_LEN];
    fixture.write_content(&corrupt);
    fixture.handle.with_state_mut(|state| {
        let ManagedTorrentState::Paused(paused) = state else {
            panic!("expected paused fixture");
        };
        for (i, block) in corrupt[..PIECE_LEN]
            .as_chunks::<{ CHUNK_SIZE as usize }>()
            .0
            .iter()
            .enumerate()
        {
            paused
                .chunk_tracker
                .mark_chunk_downloaded(&Piece::from_data(
                    0,
                    u32::try_from(i).unwrap() * CHUNK_SIZE,
                    block,
                ));
        }
        assert!(paused.chunk_tracker.is_chunk_written_at_torrent_offset(0));
        assert!(
            !paused
                .chunk_tracker
                .is_piece_have(paused.metadata.lengths().validate_piece_index(0).unwrap())
        );
        assert!(
            !FileOps::new(
                &paused.metadata.info,
                &*paused.files,
                &paused.metadata.file_infos
            )
            .check_piece(paused.metadata.lengths().validate_piece_index(0).unwrap())
            .unwrap()
        );
    });
    let mut stream = fixture.handle.clone().stream(0).await?;
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let (result, output) = poll_stream(&mut stream, &waker);
    assert!(result.is_pending());
    assert!(output.is_empty());
    assert_eq!(stream.position(), 0);

    stream.streams.wake_streams_on_chunk_written(0);
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    let (result, output) = poll_stream(&mut stream, &waker);
    assert!(
        result.is_pending(),
        "chunk notifications cannot bypass verification"
    );
    assert!(output.is_empty());

    fixture.write_content(&fixture.content);
    fixture.complete_piece(0);
    assert_eq!(counter.0.load(Ordering::Relaxed), 2);
    let (result, output) = poll_stream(&mut stream, &waker);
    assert!(matches!(result, Poll::Ready(Ok(()))));
    assert_eq!(output, fixture.content[..CHUNK_SIZE as usize]);
    drop(stream);
    fixture.session.stop().await;
    Ok(())
}

// Replacing an old waker drops this gate while registration is in progress.
// This exposes that interval deterministically without production hooks.
struct RegistrationGate {
    entered: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<()>>,
}

// Waker::noop() has no owned Drop hook; this waker exposes registration via Drop.
#[allow(clippy::manual_noop_waker)]
impl Wake for RegistrationGate {
    fn wake(self: Arc<Self>) {}
}

impl Drop for RegistrationGate {
    fn drop(&mut self) {
        let _ = self.entered.send(());
        let _ = self
            .release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_registration_holds_tracker_lock_until_waker_is_installed() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    fixture.write_content(&fixture.content);
    let mut stream = fixture.handle.clone().stream(0).await?;
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    stream.streams.register_waker(
        stream.stream_id,
        Waker::from(Arc::new(RegistrationGate {
            entered: entered_tx,
            release: Mutex::new(release_rx),
        })),
    );
    let counter = Arc::new(WakeCounter::default());
    let waker = Waker::from(counter.clone());
    let poller = std::thread::spawn(move || {
        let result = poll_stream(&mut stream, &waker);
        (stream, result)
    });
    entered_rx.recv_timeout(Duration::from_secs(5))?;
    let tracker_is_locked = fixture.handle.locked.try_write().is_none();
    release_tx.send(())?;
    let (mut stream, (result, output)) = poller.join().expect("stream poll thread");
    assert!(
        tracker_is_locked,
        "completion must wait for waker registration"
    );
    assert!(result.is_pending());
    assert!(output.is_empty());

    fixture.complete_piece(0);
    assert_eq!(
        counter.0.load(Ordering::Relaxed),
        1,
        "completion wakes the pending read"
    );
    let (result, output) = poll_stream(&mut stream, &Waker::from(counter));
    assert!(matches!(result, Poll::Ready(Ok(()))));
    assert_eq!(output, fixture.content[..CHUNK_SIZE as usize]);
    drop(stream);
    fixture.session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_reads_completed_piece_without_waiting_and_respects_chunk_boundaries()
-> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    fixture.write_content(&fixture.content);
    fixture.complete_piece(1);
    let mut stream = fixture.handle.clone().stream(0).await?;
    let offset = PIECE_LEN + CHUNK_SIZE as usize - 3;
    stream.seek(SeekFrom::Start(offset as u64)).await?;
    let mut buffer = [0; 16];
    let read = stream.read(&mut buffer).await?;
    assert_eq!(read, 3);
    assert_eq!(&buffer[..read], &fixture.content[offset..offset + read]);
    let read = stream.read(&mut buffer).await?;
    assert_eq!(read, buffer.len());
    assert_eq!(&buffer, &fixture.content[offset + 3..offset + 3 + read]);
    drop(stream);
    fixture.session.stop().await;
    Ok(())
}

const MIB: u64 = 1024 * 1024;

fn queued(position: u64, last: &[Range<u32>]) -> Vec<u32> {
    // 1 MiB pieces, so that a piece index is a position in MiB.
    let len = 200 * MIB;
    let lengths = Lengths::new(len, MIB as u32).unwrap();
    let stream = StreamState {
        file_id: 0,
        file_len: len,
        file_abs_offset: 0,
        position,
        waker: None,
    };
    stream.queue(&lengths, last).map(|p| p.get()).collect()
}

#[test]
fn a_stream_looks_past_what_is_wanted_last() {
    let plain: Vec<u32> = (10..42).chain(198..200).collect();
    assert_eq!(queued(10 * MIB, &[]), plain);
    // Behind the stream or out of its reach.
    assert_eq!(queued(10 * MIB, &[0..10, 60..90]), plain);
    // As much as before, but after the part, and nothing of the part.
    let past: Vec<u32> = (10..20).chain(50..72).chain(198..200).collect();
    assert_eq!(queued(10 * MIB, &[20..50]), past);
    // The next part comes into reach by it.
    let both: Vec<u32> = (10..20)
        .chain(50..55)
        .chain(65..82)
        .chain(198..200)
        .collect();
    assert_eq!(queued(10 * MIB, &[20..50, 55..65]), both);
    // Waiting inside the part: what comes after it, then a bit of the part.
    let inside: Vec<u32> = (50..82).chain(198..200).chain(30..38).collect();
    assert_eq!(queued(30 * MIB, &[20..50]), inside);
    // Up to the end. The container's index is still needed.
    let end: Vec<u32> = (170..180).chain(198..200).collect();
    assert_eq!(queued(170 * MIB, &[180..200]), end);
}

#[test]
fn only_whole_pieces_are_wanted_last() {
    let pieces = |parts: &[Range<u64>]| whole_pieces(parts.iter().cloned(), 100);
    assert_eq!(pieces(&[50..450]), vec![1..4]);
    assert_eq!(pieces(&[100..200, 101..299]), vec![1..2]);
    assert_eq!(pieces(&[500..900, 0..300, 200..400]), vec![0..4, 5..9]);
    assert_eq!(
        pieces(&[Range {
            start: 300,
            end: 100
        }]),
        vec![]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parts_wanted_last_are_replaced_and_expire() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    let file = FILE_LEN as u64;
    let piece = PIECE_LEN as u64;
    let hour = Duration::from_secs(3600);
    let last = || fixture.handle.streams().unwrap().wanted_last();
    assert_eq!(
        fixture.handle.download_last(0, &[piece..file * 9], hour)?,
        1
    );
    assert_eq!(last(), vec![1..2]);
    assert_eq!(fixture.handle.download_last(0, &[0..piece], hour)?, 1);
    assert_eq!(last(), vec![0..1]);
    assert_eq!(fixture.handle.download_last(0, &[], hour)?, 0);
    assert_eq!(last(), vec![]);
    fixture
        .handle
        .download_last(0, &[0..piece], Duration::ZERO)?;
    assert_eq!(last(), vec![]);
    assert!(fixture.handle.download_last(1, &[0..piece], hour).is_err());
    fixture.session.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_waits_until_its_window_is_there() -> anyhow::Result<()> {
    let fixture = Fixture::new().await?;
    fixture.write_content(&fixture.content);
    let waiting = || fixture.handle.is_stream_waiting();
    assert!(!waiting());
    let stream = fixture.handle.clone().stream(0).await?;
    assert!(waiting());
    fixture.complete_piece(0);
    assert!(waiting());
    drop(stream);
    assert!(!waiting());
    let stream = fixture.handle.clone().stream(0).await?;
    fixture.complete_piece(1);
    assert!(!waiting());
    drop(stream);
    fixture.session.stop().await;
    Ok(())
}
