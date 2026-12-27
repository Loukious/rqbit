use std::{
    collections::{HashMap, VecDeque},
    io::SeekFrom,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use anyhow::Context;
use dashmap::DashMap;
use parking_lot::RwLock;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::io::{AsyncRead, AsyncSeek};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;

/// A stream that waits inside a part that is wanted last still gets this much of it, once
/// everything else in its window is there. So a wrong guess delays it, but never stops it.
const LAST_BUT_NEXT: u64 = 8 * 1024 * 1024;

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    /// `last` has the pieces wanted last, sorted. The window reaches as much further as they
    /// take of it, so what comes after them is there in time.
    fn queue<'a>(
        &self,
        lengths: &'a Lengths,
        last: &'a [Range<u32>],
    ) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let file_end = self.file_abs_offset + self.file_len;
        let start = self.file_abs_offset + self.position.min(self.file_len);
        let urgent_end = start.saturating_add(PER_STREAM_BUF_DEFAULT).min(file_end);

        let dpl = lengths.default_piece_length() as u64;
        let start_id: u32 = (start / dpl).try_into().unwrap();
        let mut urgent_end_id: u32 = urgent_end.div_ceil(dpl).try_into().unwrap();
        let file_end_id: u32 = file_end.div_ceil(dpl).try_into().unwrap();
        for range in last {
            if range.start < urgent_end_id && range.end > start_id {
                let skipped = range.end - range.start.max(start_id);
                urgent_end_id = urgent_end_id.saturating_add(skipped).min(file_end_id);
            }
        }

        // Also prefetch the last ~2MB of the file (MKV seek table) so mpv can
        // read it in parallel with the container header instead of sequentially.
        const TAIL_PREFETCH: u64 = 2 * 1024 * 1024;
        let tail_start = file_end.saturating_sub(TAIL_PREFETCH);
        let tail_start_id: u32 = (tail_start / dpl).try_into().unwrap();
        let tail_end_id: u32 = file_end_id;

        // Priority order:
        //   1. The normal 32 MiB playback window for fast startup and low seek latency.
        //   2. The container tail, useful for MKV/MP4 metadata and seeks.
        //   3. Where it is right now, if that is wanted last.
        let urgent = (start_id..urgent_end_id)
            .filter(|i| !is_within(last, *i))
            .filter_map(|i| lengths.validate_piece_index(i));
        let tail = (tail_start_id..tail_end_id).filter_map(|i| lengths.validate_piece_index(i));

        let here_end = (start + LAST_BUT_NEXT).min(file_end).div_ceil(dpl);
        let here_end_id: u32 = here_end.try_into().unwrap();
        let here = (start_id..here_end_id)
            .take_while(|i| is_within(last, *i))
            .filter_map(|i| lengths.validate_piece_index(i));

        urgent.chain(tail).chain(here)
    }
}

pub(crate) fn is_within(ranges: &[Range<u32>], piece: u32) -> bool {
    ranges.iter().any(|range| range.contains(&piece))
}

/// The pieces that lie completely within these parts of the torrent, sorted and without overlaps.
fn whole_pieces(parts: impl Iterator<Item = Range<u64>>, piece_len: u64) -> Vec<Range<u32>> {
    let mut pieces: Vec<Range<u32>> = parts
        .filter_map(|part| {
            let start = part.start.div_ceil(piece_len).try_into().ok()?;
            let end = (part.end / piece_len).try_into().ok()?;
            (start < end).then_some(start..end)
        })
        .collect();
    pieces.sort_by_key(|range| range.start);
    pieces.dedup_by(|next, before| {
        let touches = next.start <= before.end;
        if touches {
            before.end = before.end.max(next.end);
        }
        touches
    });
    pieces
}

struct WantedLast {
    pieces: Vec<Range<u32>>,
    until: Instant,
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    next_stream_id: AtomicUsize,
    streams: DashMap<StreamId, StreamState>,
    /// By file, what the player is going to skip.
    wanted_last: RwLock<HashMap<usize, WantedLast>>,
    /// Leave everything alone that isn't in the window of a stream.
    only_windows: AtomicBool,
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Whether a stream was opened since the torrent was added. Players close a stream and
    /// open the next one to seek, so what's open right now says little.
    pub(crate) fn was_streamed(&self) -> bool {
        self.next_stream_id.load(Ordering::Relaxed) > 0
    }

    pub(crate) fn only_windows(&self) -> bool {
        self.only_windows.load(Ordering::Relaxed)
    }

    /// The pieces to download after all others, sorted.
    pub(crate) fn wanted_last(&self) -> Vec<Range<u32>> {
        let now = Instant::now();
        let mut pieces: Vec<_> = self
            .wanted_last
            .read()
            .values()
            .filter(|last| last.until > now)
            .flat_map(|last| last.pieces.iter().cloned())
            .collect();
        pieces.sort_by_key(|range| range.start);
        pieces
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
        last: &'a [Range<u32>],
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let mut all: Vec<_> = self
            .streams
            .iter()
            .map(|s| s.queue(lengths, last))
            .collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        Interleave { all: all.into() }
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    /// Wake any stream whose current read position falls within the just-written chunk.
    /// Called immediately after each 16KB block is written to disk so streams can serve
    /// data without waiting for full-piece SHA-1 verification.
    pub(crate) fn wake_streams_on_chunk_written(&self, chunk_torrent_abs_start: u64) {
        use librqbit_core::constants::CHUNK_SIZE;
        let chunk_end = chunk_torrent_abs_start + CHUNK_SIZE as u64;
        for mut entry in self.streams.iter_mut() {
            let stream_torrent_pos = {
                let s = entry.value();
                s.file_abs_offset + s.position
            };
            if stream_torrent_pos >= chunk_torrent_abs_start
                && stream_torrent_pos < chunk_end
                && let Some(waker) = entry.value_mut().waker.take()
            {
                debug!(
                    stream_id = *entry.key(),
                    chunk_start = chunk_torrent_abs_start,
                    "waking stream on chunk written"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|s| s.1)
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // Only serve bytes from pieces that passed SHA-1 validation.
        // Unverified chunks can feed corrupt bytes to mpv and make timestamps jump wildly.
        use librqbit_core::constants::CHUNK_SIZE;
        let torrent_abs_pos = self.file_torrent_abs_offset + self.position;
        let piece_verified = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            let verified = ct.is_piece_have(current.id);
            if !verified {
                // Completion takes the tracker write lock before waking streams.
                // Keep the read lock until our waker is installed so completion
                // cannot run between observing a missing piece and registration.
                self.streams
                    .register_waker(self.stream_id, cx.waker().clone());
            }
            verified
        }));

        // Cap reads to the end of the current 16KB chunk so we re-check availability
        // at each chunk boundary. piece_remaining and file_remaining bound the rest.
        let offset_within_chunk = torrent_abs_pos % CHUNK_SIZE as u64;
        let bytes_remaining_in_chunk = CHUNK_SIZE as u64 - offset_within_chunk;

        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .min(bytes_remaining_in_chunk)
                .try_into()
        );

        let buf = &mut buf[..bytes_to_read];

        if !piece_verified {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                piece_id = %current.id,
                position = self.position,
                "poll pending, piece not yet verified"
            );
            return Poll::Pending;
        }

        let start = Instant::now();
        let read_result = self.torrent.shared.spawner.block_in_place(|| {
            self.torrent.with_storage_and_file(
                self.file_id,
                |files, _fi| {
                    files.pread_exact(self.file_id, self.position, buf)?;
                    Ok::<_, anyhow::Error>(())
                },
                &self.metadata,
            )
        });

        if let Err(error) = map_io_err!(read_result).and_then(|inner| map_io_err!(inner)) {
            debug!("stream error {error:#}");
            return Poll::Ready(Err(error));
        }

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        self.streams.drop_stream(self.stream_id);
    }
}

impl ManagedTorrent {
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    /// Download these parts of a file after everything else, because the player is going to
    /// skip them. Only pieces that lie completely within a part count. It replaces what was
    /// set before for the file, and ends by itself, so that a player that is gone has no
    /// influence. Returns how many pieces that are.
    pub fn download_last(
        &self,
        file_id: usize,
        parts: &[Range<u64>],
        valid_for: Duration,
    ) -> anyhow::Result<usize> {
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let file = metadata.file_infos.get(file_id).context("invalid file")?;
        let pieces = whole_pieces(
            parts.iter().map(|part| {
                let end = part.end.min(file.len);
                file.offset_in_torrent + part.start.min(end)..file.offset_in_torrent + end
            }),
            metadata.lengths().default_piece_length() as u64,
        );
        let count = pieces.iter().map(|range| range.len()).sum();
        let streams = self.streams()?;
        let mut wanted_last = streams.wanted_last.write();
        if pieces.is_empty() {
            wanted_last.remove(&file_id);
        } else {
            let until = Instant::now() + valid_for;
            wanted_last.insert(file_id, WantedLast { pieces, until });
        }
        Ok(count)
    }

    /// Download only what the open streams need next, and leave the bandwidth for the rest of
    /// the files to other torrents. This lasts until it's turned off.
    pub fn download_only_stream_windows(&self, only: bool) -> anyhow::Result<()> {
        self.streams()?.only_windows.store(only, Ordering::Relaxed);
        Ok(())
    }

    /// Whether an open stream doesn't have everything yet that it needs next.
    pub fn is_stream_waiting(&self) -> bool {
        let Ok(streams) = self.streams() else {
            return false;
        };
        let last = streams.wanted_last();
        self.with_chunk_tracker(|ct| {
            streams
                .iter_next_pieces(ct.get_lengths(), &last)
                .any(|piece| !ct.is_piece_have(piece))
        })
        .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_fd, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        let streams = self.streams()?;
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: 0,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: 0,
                waker: None,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );

        debug!(stream_id = s.stream_id, file_id, "started stream");

        Ok(s)
    }
}

impl FileStream {
    pub fn position(&self) -> u64 {
        self.position
    }

    fn advance(&mut self, diff: u64) {
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}

#[cfg(test)]
#[path = "streaming_tests.rs"]
mod tests;
