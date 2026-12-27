//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker},
    file_info::FileInfo,
    torrent_state::streaming::is_within,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// The next pieces a stream needs are urgent: several peers share the chunks of each. That's
/// this many pieces, or with small pieces the ones in this many bytes.
const URGENT_PIECES: usize = 4;
const URGENT_BYTES: u32 = 4 * 1024 * 1024;

/// Other pieces of a stream's window have one peer each, but are shared like the urgent ones
/// if they take longer than this.
const SHARE_AFTER: Duration = Duration::from_secs(2);

/// A chunk that didn't arrive this long after it was requested is requested from another peer
/// too. The next peer gets twice the time and so on. A bit more than a request normally waits
/// in the queue of a peer (REQUEST_QUEUE_TIME_STREAMED).
const CHUNK_LATE_AFTER: Duration = Duration::from_millis(1200);
/// A peer that normally answers sooner takes over sooner, but not before this.
const CHUNK_LATE_AFTER_MIN: Duration = Duration::from_millis(300);

/// When a peer that normally takes `latency` to send a chunk should request one that another
/// peer was asked for: once it's likely to be first.
fn chunk_late_after(latency: Option<Duration>) -> Duration {
    latency.map_or(CHUNK_LATE_AFTER, |l| {
        (l * 3 / 2).clamp(CHUNK_LATE_AFTER_MIN, CHUNK_LATE_AFTER)
    })
}

/// A piece that must come from one peer moves to another peer if no chunk came for this long.
const STALLED_AFTER: Duration = Duration::from_secs(5);

/// The last request for a chunk of a piece in flight.
#[derive(Debug, Clone, Copy)]
struct ChunkRequest {
    peer: PeerHandle,
    at: Instant,
    /// How many peers were asked so far.
    attempt: u32,
}

impl ChunkRequest {
    fn is_late(&self, late_after: Duration) -> bool {
        self.at.elapsed() >= late_after * (1 << (self.attempt - 1).min(5))
    }
}

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    /// Other peers downloading chunks of the same piece, for a stream.
    pub helpers: Vec<PeerHandle>,
    pub started: Instant,
    /// When the last chunk arrived, or the owner got the piece.
    pub last_progress: Instant,
    /// Set once a helper joined, even if it left again, or another peer took the
    /// piece over: its chunks may come from several peers.
    pub shared: bool,
    /// By chunk index. None if no peer that's still there was asked.
    requests: Vec<Option<ChunkRequest>>,
    /// Some were requested and have to be again. The peers on the piece may be through with it.
    dropped_requests: bool,
}

impl InflightPiece {
    /// The owner or a helper.
    pub fn is_downloaded_by(&self, peer: PeerHandle) -> bool {
        self.peer == peer || self.helpers.contains(&peer)
    }

    /// Forget what was requested from this peer, so that others request it.
    fn forget_requests_of(&mut self, peer: PeerHandle) {
        for r in &mut self.requests {
            if r.is_some_and(|r| r.peer == peer) {
                *r = None;
                self.dropped_requests = true;
            }
        }
    }
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// The peer should request the chunks nobody sends, of a piece that is in flight already.
    Helping(ValidPieceIndex),
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// How long the peer normally takes to send a chunk after we requested it.
    pub peer_latency: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Pieces to take from the queue only when this peer has no others.
    pub wanted_last: &'a [Range<u32>],
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time, unless it's stolen, or shared because a
///   stream needs it. The peers on a shared piece request different chunks.
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// Complete pieces whose hash is being checked: neither in-flight nor have, and not
    /// to be handed to another peer meanwhile.
    checking: HashSet<ValidPieceIndex>,
    /// Shared pieces that failed their hash check. The bad chunk can't be
    /// pinned on one peer, so they are downloaded by their owner alone from
    /// then on, where the usual disconnect applies.
    no_helpers: HashSet<ValidPieceIndex>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            checking: HashSet::new(),
            no_helpers: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Mutable access to the underlying ChunkTracker.
    pub fn chunks_mut(&mut self) -> &mut ChunkTracker {
        &mut self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        // Likewise the ones being checked: the result has nowhere to go after a pause.
        for piece in self.inflight.into_keys().chain(self.checking) {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. What a stream needs, see [`Self::acquire_priority_piece`]
    /// 2. Try to steal a piece from a peer that's 10x slower
    /// 3. Request chunks of its own pieces again that were dropped
    /// 4. Try to reserve a piece from the queue
    /// 5. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 1. What a stream waits for comes first.
        if let Some(result) = self.acquire_priority_piece(&mut req) {
            return result;
        }

        // 2. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 3. A piece it's on already, if chunks of it aren't requested anymore, as a peer left,
        // is late or choked us. Nobody else may be there to do it.
        if let Some(piece) = self
            .inflight
            .iter()
            .filter(|(_, info)| {
                (info.shared || info.dropped_requests) && info.is_downloaded_by(req.peer)
            })
            .map(|(p, _)| *p)
            .find(|p| {
                self.chunk_to_request(*p, req.peer, req.peer_latency)
                    .is_some()
            })
        {
            return AcquireResult::Helping(piece);
        }

        // 4. Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let mut selected: Option<ValidPieceIndex> = None;
        let mut otherwise: Option<ValidPieceIndex> = None;
        for piece in self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos)
        {
            if self.chunks.is_piece_have(piece)
                || self.inflight.contains_key(&piece)
                || self.checking.contains(&piece)
            {
                continue;
            }
            if !(req.peer_has_piece)(piece) {
                continue;
            }
            if is_within(req.wanted_last, piece.get()) {
                otherwise = otherwise.or(Some(piece));
                continue;
            }
            selected = Some(piece);
            break;
        }

        if let Some(piece) = selected.or(otherwise) {
            return self.reserve_piece(piece, req.peer);
        }

        // 5. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// Walk the priority pieces in order and take the first one that is free, or that has
    /// chunks this peer should request.
    ///
    /// A peer never loses a late piece here, others join it: a peer's requests wait in its
    /// queue for a while, and taking the piece away just before the data arrives would start
    /// that wait over at the next peer, again and again. The exception is a piece that must
    /// come from one peer.
    pub fn acquire_priority_piece<I, P, S>(
        &mut self,
        req: &mut AcquireRequest<I, P, S>,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let piece_len = self.chunks.get_lengths().default_piece_length();
        let urgent_pieces = URGENT_PIECES.max((URGENT_BYTES / piece_len) as usize);
        let mut needed = 0;
        for piece in &mut req.priority_pieces {
            if self.chunks.is_piece_have(piece) || self.checking.contains(&piece) {
                continue;
            }
            let urgent = needed < urgent_pieces;
            needed += 1;
            if !(req.peer_has_piece)(piece) {
                continue;
            }

            let Some(inflight) = self.inflight.get_mut(&piece) else {
                return Some(self.reserve_piece(piece, req.peer));
            };
            if self.no_helpers.contains(&piece) {
                if inflight.peer != req.peer
                    && inflight.last_progress.elapsed() >= STALLED_AFTER
                    && (req.can_steal)(piece)
                    && let Some(from_peer) = self.take_over(piece, req.peer)
                {
                    return Some(AcquireResult::Stolen { piece, from_peer });
                }
                continue;
            }

            if !urgent && inflight.started.elapsed() < SHARE_AFTER {
                continue;
            }
            if self
                .chunk_to_request(piece, req.peer, req.peer_latency)
                .is_none()
            {
                continue;
            }
            self.join(piece, req.peer);
            return Some(AcquireResult::Helping(piece));
        }
        None
    }

    fn join(&mut self, piece: ValidPieceIndex, peer: PeerHandle) {
        if let Some(info) = self.inflight.get_mut(&piece)
            && !info.is_downloaded_by(peer)
        {
            info.helpers.push(peer);
            info.shared = true;
        }
    }

    /// The first chunk of a piece in flight that this peer should request: one nobody was
    /// asked for, or else one that is late. None if it isn't on this piece.
    fn chunk_to_request(
        &self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
        latency: Option<Duration>,
    ) -> Option<ChunkInfo> {
        let late_after = chunk_late_after(latency);
        let info = self.inflight.get(&piece)?;
        let mut late = None;
        for chunk in self.chunks.get_lengths().iter_chunk_infos(piece) {
            if self.chunks.is_chunk_downloaded(&chunk) {
                continue;
            }
            match info.requests[chunk.chunk_index as usize] {
                None => return Some(chunk),
                Some(r) if late.is_none() && r.peer != peer && r.is_late(late_after) => {
                    late = Some(chunk)
                }
                Some(_) => {}
            }
        }
        late
    }

    /// Take the next chunk that this peer should request of a piece it's on, and note that it
    /// was requested. The peers on a piece split it this way, the faster ones get more of it.
    pub fn next_chunk(
        &mut self,
        piece: ValidPieceIndex,
        peer: PeerHandle,
        latency: Option<Duration>,
    ) -> Option<ChunkInfo> {
        if !self.inflight.get(&piece)?.is_downloaded_by(peer) {
            return None;
        }
        let chunk = self.chunk_to_request(piece, peer, latency)?;
        let slot = &mut self.inflight.get_mut(&piece)?.requests[chunk.chunk_index as usize];
        *slot = Some(ChunkRequest {
            peer,
            at: Instant::now(),
            attempt: slot.map_or(1, |r| r.attempt + 1),
        });
        Some(chunk)
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                helpers: Vec::new(),
                shared: false,
                started: Instant::now(),
                last_progress: Instant::now(),
                dropped_requests: false,
                requests: vec![None; self.chunks.get_lengths().chunks_per_piece(piece) as usize],
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            // Not one this peer already downloads, as owner or helper.
            .filter(|(_, info)| !info.is_downloaded_by(req.peer))
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        self.take_over(piece, req.peer)?;

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    /// Make `peer` the owner of a piece in flight, and return the previous one.
    ///
    /// The new owner continues with the chunks that are there already. Only a
    /// piece that failed its hash check before starts over, so that all of it
    /// comes from one peer.
    fn take_over(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> Option<PeerHandle> {
        let start_over = self.no_helpers.contains(&piece);
        let info = self.inflight.get_mut(&piece)?;
        info.helpers.retain(|h| *h != peer);
        info.shared = !start_over;
        info.started = Instant::now();
        info.last_progress = info.started;
        let from_peer = std::mem::replace(&mut info.peer, peer);
        // The caller cancels them.
        info.forget_requests_of(from_peer);
        if start_over {
            info.requests.fill(None);
            self.chunks.mark_piece_broken_if_not_have(piece);
            self.chunks.reserve_needed_piece(piece);
        }
        Some(from_peer)
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`. No peer gets
    /// the piece until then.
    /// The flag tells whether several peers sent its chunks.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<(Duration, bool)> {
        let inflight = self.inflight.remove(&piece)?;
        self.checking.insert(piece);
        Some((inflight.started.elapsed(), inflight.shared))
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.checking.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.checking.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// A shared piece failed its hash check: requeue it, without helpers from
    /// now on.
    pub fn mark_shared_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.checking.remove(&piece);
        self.no_helpers.insert(piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// The peer dropped what we requested (it choked us). It stays on its pieces, but any peer
    /// on them can request the chunks now.
    pub fn forget_requests_of(&mut self, peer: PeerHandle) {
        for info in self.inflight.values_mut() {
            info.forget_requests_of(peer);
        }
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED,
    /// unless a helper is downloading it: then the first helper owns it.
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        for info in self.inflight.values_mut() {
            info.helpers.retain(|h| *h != peer);
            info.forget_requests_of(peer);
            if info.peer == peer && !info.helpers.is_empty() {
                info.peer = info.helpers.remove(0);
            }
        }

        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Mark a chunk as downloaded. Returns the result indicating if the piece is complete.
    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        if let Some(info) = self
            .chunks
            .get_lengths()
            .validate_piece_index(piece.index)
            .and_then(|p| self.inflight.get_mut(&p))
        {
            info.last_progress = Instant::now();
        }
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn pieces_wanted_last_are_taken_when_nothing_else_is_left() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(6));
        let file_infos = make_test_file_infos(6);
        let file_priorities = make_default_file_priorities(&file_infos);
        let mut next = |has: &dyn Fn(u32) -> bool| match tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[0..2, 5..6],
            peer_has_piece: |p| has(p.get()),
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(piece) => Some(piece.get()),
            _ => None,
        };
        assert_eq!(next(&|_| true), Some(2));
        // A peer that has nothing else doesn't sit idle.
        assert_eq!(next(&|piece| piece == 1), Some(1));
        assert_eq!(next(&|_| true), Some(3));
        assert_eq!(next(&|_| true), Some(4));
        assert_eq!(next(&|_| true), Some(0));
        assert_eq!(next(&|_| true), Some(5));
        assert_eq!(next(&|_| true), None);
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = tracker.take_inflight(piece).map(|(elapsed, _)| elapsed);
        assert!(result.is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first and last in priority order).
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Sleep briefly so pieces become stealable
        std::thread::sleep(Duration::from_millis(5));

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms) so 3x threshold = 3ms < 5ms elapsed
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            peer_latency: None,
            priority_pieces: std::iter::empty(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            wanted_last: &[],
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have).
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    // Urgent stream pieces with helpers.

    fn acquire(
        tracker: &mut PieceTracker,
        peer: PeerHandle,
        priority: &[u32],
        file_infos: &FileInfos,
    ) -> AcquireResult {
        let file_priorities = make_default_file_priorities(file_infos);
        tracker.acquire_piece(AcquireRequest {
            peer,
            peer_avg_time: None,
            peer_latency: None,
            priority_pieces: priority.iter().map(|i| index(*i)),
            file_priorities: &file_priorities,
            file_infos,
            wanted_last: &[],
            peer_has_piece: |_| true,
            can_steal: |_| true,
        })
    }

    fn index(i: u32) -> ValidPieceIndex {
        Lengths::new(16384 * 20, 16384)
            .unwrap()
            .validate_piece_index(i)
            .unwrap()
    }

    /// One file of `pieces` pieces of 4 chunks.
    fn tracker_with_chunks(pieces: u32) -> (PieceTracker, FileInfos) {
        let piece_length = 4 * 16384;
        let len = u64::from(piece_length * pieces);
        let lengths = Lengths::new(len, piece_length).unwrap();
        let mut file_infos = make_test_file_infos(pieces);
        file_infos[0].len = len;
        let empty = || BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into());
        let mut selected = empty();
        selected[..pieces as usize].fill(true);
        let chunks = ChunkTracker::new(empty().into_dyn(), selected, lengths, &file_infos).unwrap();
        (PieceTracker::new(chunks), file_infos)
    }

    /// What the peer requests of a piece until there's nothing left for it.
    fn request_all(tracker: &mut PieceTracker, piece: u32, peer: PeerHandle) -> Vec<u32> {
        std::iter::from_fn(|| tracker.next_chunk(index(piece), peer, None))
            .map(|c| c.chunk_index)
            .collect()
    }

    fn receive(tracker: &mut PieceTracker, piece: u32, chunk: u32) -> ChunkMarkingResult {
        let data = vec![0u8; 16384];
        tracker
            .mark_chunk_downloaded(&Piece::from_data(piece, chunk * 16384, data.as_slice()))
            .unwrap()
    }

    fn age(tracker: &mut PieceTracker, piece: u32, by: Duration) {
        let info = tracker.inflight.get_mut(&index(piece)).unwrap();
        info.started -= by;
        info.last_progress -= by;
        for r in info.requests.iter_mut().flatten() {
            r.at -= by;
        }
    }

    fn assert_helping(r: AcquireResult, piece: u32) {
        assert!(
            matches!(r, AcquireResult::Helping(p) if p == index(piece)),
            "{r:?}"
        );
    }

    fn assert_reserved(r: AcquireResult, piece: u32) {
        assert!(
            matches!(r, AcquireResult::Reserved(p) if p == index(piece)),
            "{r:?}"
        );
    }

    #[test]
    fn peers_split_an_urgent_piece() {
        let (mut tracker, fi) = tracker_with_chunks(20);
        assert_reserved(acquire(&mut tracker, peer(1), &[0], &fi), 0);
        assert_eq!(
            tracker
                .next_chunk(index(0), peer(1), None)
                .unwrap()
                .chunk_index,
            0
        );
        assert_helping(acquire(&mut tracker, peer(2), &[0], &fi), 0);
        assert_eq!(
            tracker
                .next_chunk(index(0), peer(2), None)
                .unwrap()
                .chunk_index,
            1
        );
        assert_eq!(request_all(&mut tracker, 0, peer(1)), [2, 3]);
        assert_eq!(request_all(&mut tracker, 0, peer(2)), [0u32; 0]);
        // Everything is on its way, so the next peer takes another piece.
        let r = acquire(&mut tracker, peer(3), &[0], &fi);
        assert!(
            matches!(r, AcquireResult::Reserved(p) if p != index(0)),
            "{r:?}"
        );
        // A peer that isn't on the piece gets no chunks of it.
        assert_eq!(request_all(&mut tracker, 0, peer(3)), [0u32; 0]);
    }

    #[test]
    fn a_late_chunk_is_requested_from_another_peer_and_the_first_one_keeps_its_request() {
        let (mut tracker, fi) = tracker_with_chunks(20);
        acquire(&mut tracker, peer(1), &[0], &fi);
        request_all(&mut tracker, 0, peer(1));
        receive(&mut tracker, 0, 0);
        age(&mut tracker, 0, CHUNK_LATE_AFTER);
        assert_helping(acquire(&mut tracker, peer(2), &[0], &fi), 0);
        assert_eq!(request_all(&mut tracker, 0, peer(2)), [1, 2, 3]);
        // The next peer has to wait twice as long.
        age(&mut tracker, 0, CHUNK_LATE_AFTER);
        assert_reserved(acquire(&mut tracker, peer(3), &[0, 1], &fi), 1);
        age(&mut tracker, 0, CHUNK_LATE_AFTER);
        assert_helping(acquire(&mut tracker, peer(3), &[0], &fi), 0);
        // Still from the first peer too.
        assert!(
            tracker
                .get_inflight(index(0))
                .unwrap()
                .is_downloaded_by(peer(1))
        );
    }

    #[test]
    fn a_window_of_late_pieces_changes_no_owner() {
        // What starved streams: every piece taken from its owner every 2 s.
        let (mut tracker, fi) = tracker_with_chunks(20);
        let window: Vec<u32> = (0..20).collect();
        for p in 0..20 {
            assert_reserved(acquire(&mut tracker, peer(1), &window, &fi), p);
            request_all(&mut tracker, p, peer(1));
        }
        for round in 2..20 {
            for p in 0..20 {
                age(&mut tracker, p, SHARE_AFTER);
            }
            while let AcquireResult::Helping(p) = acquire(&mut tracker, peer(round), &window, &fi) {
                request_all(&mut tracker, p.get(), peer(round));
            }
        }
        for p in 0..20 {
            assert_eq!(tracker.get_inflight(index(p)).unwrap().peer, peer(1));
        }
    }

    #[test]
    fn only_the_first_needed_pieces_are_shared_at_once() {
        // Pieces so big that the count matters, not the bytes.
        let len = 1 << 21;
        let lengths = Lengths::new(u64::from(len) * 10, len).unwrap();
        let mut fi = make_test_file_infos(10);
        fi[0].len = u64::from(len) * 10;
        let empty = || BF::from_boxed_slice(vec![0u8; 2].into_boxed_slice());
        let mut selected = empty();
        selected[..10].fill(true);
        let mut tracker = PieceTracker::new(
            ChunkTracker::new(empty().into_dyn(), selected, lengths, &fi).unwrap(),
        );
        let window: Vec<u32> = (0..10).collect();
        for p in 0..10 {
            tracker.reserve_piece(index(p), peer(1));
        }
        for p in 0..u32::try_from(URGENT_PIECES).unwrap() {
            assert_helping(acquire(&mut tracker, peer(2), &window, &fi), p);
            request_all(&mut tracker, p, peer(2));
        }
        let r = acquire(&mut tracker, peer(2), &window, &fi);
        assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
        // The others are when they take long.
        age(&mut tracker, 7, SHARE_AFTER);
        assert_helping(acquire(&mut tracker, peer(2), &window, &fi), 7);
    }

    #[test]
    fn chunks_of_a_peer_that_left_are_requested_again() {
        let (mut tracker, fi) = tracker_with_chunks(1);
        acquire(&mut tracker, peer(1), &[0], &fi);
        tracker.next_chunk(index(0), peer(1), None);
        acquire(&mut tracker, peer(2), &[0], &fi);
        request_all(&mut tracker, 0, peer(2));
        receive(&mut tracker, 0, 1);
        // The helper takes over, and gets the chunk of the owner, but not the one that's there.
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 0);
        assert_eq!(tracker.get_inflight(index(0)).unwrap().peer, peer(2));
        // Also without any stream left, as nobody else may be there.
        assert_helping(acquire(&mut tracker, peer(2), &[], &fi), 0);
        assert_eq!(request_all(&mut tracker, 0, peer(2)), [0]);
        assert_eq!(tracker.release_pieces_owned_by(peer(2)), 1);
        assert_reserved(acquire(&mut tracker, peer(3), &[], &fi), 0);
        assert_eq!(request_all(&mut tracker, 0, peer(3)), [0, 1, 2, 3]);
    }

    #[test]
    fn chunks_a_peer_dropped_when_it_choked_us_are_requested_again() {
        let (mut tracker, fi) = tracker_with_chunks(1);
        acquire(&mut tracker, peer(1), &[], &fi);
        request_all(&mut tracker, 0, peer(1));
        receive(&mut tracker, 0, 0);
        let r = acquire(&mut tracker, peer(1), &[], &fi);
        assert!(matches!(r, AcquireResult::NoneAvailable), "{r:?}");
        tracker.forget_requests_of(peer(1));
        assert_helping(acquire(&mut tracker, peer(1), &[], &fi), 0);
        assert_eq!(request_all(&mut tracker, 0, peer(1)), [1, 2, 3]);
        assert!(!tracker.get_inflight(index(0)).unwrap().shared);
    }

    #[test]
    fn a_piece_that_failed_its_hash_moves_only_when_it_stalls() {
        let (mut tracker, fi) = tracker_with_chunks(20);
        acquire(&mut tracker, peer(1), &[0], &fi);
        tracker.take_inflight(index(0));
        tracker.mark_shared_piece_hash_failed(index(0));
        assert_reserved(acquire(&mut tracker, peer(1), &[0], &fi), 0);
        request_all(&mut tracker, 0, peer(1));
        age(&mut tracker, 0, STALLED_AFTER);
        receive(&mut tracker, 0, 0);
        assert_reserved(acquire(&mut tracker, peer(2), &[0, 1], &fi), 1);
        age(&mut tracker, 0, STALLED_AFTER);
        let r = acquire(&mut tracker, peer(2), &[0], &fi);
        assert!(
            matches!(r, AcquireResult::Stolen { from_peer, .. } if from_peer == peer(1)),
            "{r:?}"
        );
        // All of it comes from the new one.
        assert_eq!(request_all(&mut tracker, 0, peer(2)), [0, 1, 2, 3]);
    }

    #[test]
    fn a_shared_piece_failing_its_hash_is_retried_without_helpers() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        acquire(&mut tracker, peer(2), &[0], &file_infos);
        let (_, shared) = tracker.take_inflight(index(0)).unwrap();
        assert!(shared);
        tracker.mark_shared_piece_hash_failed(index(0));
        // Requeued: the first peer gets it again, nobody may help with it.
        assert!(matches!(
            acquire(&mut tracker, peer(1), &[0], &file_infos),
            AcquireResult::Reserved(p) if p == index(0)
        ));
        assert!(matches!(
            acquire(&mut tracker, peer(2), &[0], &file_infos),
            AcquireResult::Reserved(p) if p != index(0)
        ));
    }

    #[test]
    fn an_unshared_piece_reports_no_helpers() {
        let file_infos = make_test_file_infos(20);
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(20));
        acquire(&mut tracker, peer(1), &[0], &file_infos);
        assert_eq!(tracker.take_inflight(index(0)).map(|(_, s)| s), Some(false));
    }

    #[test]
    fn a_piece_taken_over_keeps_its_chunks_unless_it_failed_before() {
        // One piece of two chunks.
        let lengths = Lengths::new(32768, 32768).unwrap();
        let mut file_infos = make_test_file_infos(1);
        file_infos[0].len = 32768;
        let empty = || BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice());
        let mut selected = empty();
        selected.set(0, true);
        let chunks = ChunkTracker::new(empty().into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        let data = vec![0u8; 16384];
        let first = lengths.iter_chunk_infos(index(0)).next().unwrap();
        for failed_before in [false, true] {
            acquire(&mut tracker, peer(1), &[], &file_infos);
            tracker.mark_chunk_downloaded(&Piece::from_data(0, 0, data.as_slice()));
            tracker.take_over(index(0), peer(2)).unwrap();
            assert_eq!(tracker.chunks().is_chunk_downloaded(&first), !failed_before);
            let (_, shared) = tracker.take_inflight(index(0)).unwrap();
            assert_eq!(shared, !failed_before);
            tracker.mark_shared_piece_hash_failed(index(0));
        }
    }
}
