//! Streams on simulated swarms: rate limited fake seeders on loopback, one real client.
//!
//! The scenarios in SCENARIOS are a benchmark, run it with
//! `cargo test -p librqbit --lib -- --ignored --nocapture --test-threads 1 stream_bench`.
//! BENCH_REPEAT sets the runs per scenario, BENCH_ONLY picks scenarios by substring.

use std::{
    collections::VecDeque,
    io::SeekFrom,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use librqbit_core::Id20;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, Session,
    SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    torrent_state::{
        FileStream,
        live::peer::stats::snapshot::{PeerStatsFilter, PeerStatsFilterState},
    },
};

use super::fake_peer::{be32, handshake_bytes, peer_id};

const MIB: usize = 1024 * 1024;
const CAP: Duration = Duration::from_secs(60);

/// Serves the whole torrent at `rate` bytes per second; 0 accepts requests and never answers,
/// an odd rate sends corrupt blocks.
struct Seeder {
    addr: SocketAddr,
    served: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Seeder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn seeder(
    n: usize,
    rate: u64,
    rtt: Duration,
    choke: bool,
    content: Arc<Vec<u8>>,
    piece_len: usize,
    info_hash: Id20,
) -> anyhow::Result<Seeder> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let served = Arc::new(AtomicU64::new(0));
    let served2 = served.clone();
    let task = tokio::spawn(async move {
        while let Ok((conn, _)) = listener.accept().await {
            let r = serve(
                conn, n, rate, rtt, choke, &content, piece_len, info_hash, &served2,
            )
            .await;
            tracing::debug!("fake seeder {n} connection ended: {r:?}");
        }
    });
    Ok(Seeder { addr, served, task })
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    mut conn: TcpStream,
    n: usize,
    rate: u64,
    rtt: Duration,
    choke: bool,
    content: &[u8],
    piece_len: usize,
    info_hash: Id20,
    served: &AtomicU64,
) -> anyhow::Result<()> {
    conn.set_nodelay(true)?;
    let mut hs = [0u8; 68];
    conn.read_exact(&mut hs).await?;
    let id: [u8; 8] = format!("-BN{n:04}-").into_bytes().try_into().unwrap();
    conn.write_all(&handshake_bytes(info_hash, &peer_id(&id)))
        .await?;
    let pieces = content.len().div_ceil(piece_len);
    let mut bits = vec![0u8; pieces.div_ceil(8)];
    for p in 0..pieces {
        bits[p / 8] |= 0x80 >> (p % 8);
    }
    let mut msg = u32::try_from(bits.len() + 1)?.to_be_bytes().to_vec();
    msg.push(5);
    msg.extend_from_slice(&bits);
    msg.extend_from_slice(&[0, 0, 0, 1, 1]); // unchoke
    conn.write_all(&msg).await?;

    let (mut rd, mut wr) = conn.into_split();
    // Requests and when they have come a round trip long.
    type Queued = ((u32, u32, u32), tokio::time::Instant);
    let mut queue: VecDeque<Queued> = VecDeque::new();
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = vec![0u8; 64 * 1024];
    let mut choked = false;
    let mut turn = tokio::time::Instant::now() + Duration::from_millis(3000 + n as u64 * 37 % 1000);
    let mut busy = tokio::time::Instant::now();
    loop {
        // The line is busy until `busy`; a block takes its transfer time after that.
        let due = queue
            .front()
            .filter(|_| rate > 0)
            .map(|((_, _, len), ready)| {
                busy.max(*ready) + Duration::from_secs_f64(f64::from(*len) / rate as f64)
            });
        tokio::select! {
            r = rd.read(&mut tmp) => {
                let k = r?;
                if k == 0 {
                    return Ok(());
                }
                buf.extend_from_slice(&tmp[..k]);
                while buf.len() >= 4 && buf.len() >= 4 + be32(&buf) as usize {
                    let len = be32(&buf) as usize;
                    let frame: Vec<u8> = buf.drain(..4 + len).skip(4).collect();
                    if frame.len() == 13 && (frame[0] == 6 || frame[0] == 8) {
                        let req = (be32(&frame[1..]), be32(&frame[5..]), be32(&frame[9..]));
                        if frame[0] == 6 {
                            if choked {
                                continue;
                            }
                            queue.push_back((req, tokio::time::Instant::now() + rtt));
                        } else {
                            queue.retain(|q| q.0 != req);
                        }
                    }
                }
            }
            _ = tokio::time::sleep_until(turn), if choke => {
                choked = !choked;
                // Some peers unchoke soon, and still send what was requested before.
                let keeps = n % 4 == 1;
                if !keeps {
                    queue.clear();
                }
                turn += match (choked, keeps) {
                    (false, _) => Duration::from_secs(3),
                    (true, false) => Duration::from_secs(2),
                    (true, true) => Duration::from_millis(100),
                };
                wr.write_all(&[0, 0, 0, 1, u8::from(!choked)]).await?;
            }
            _ = tokio::time::sleep_until(due.unwrap_or(busy)), if due.is_some() => {
                let ((index, begin, len), _) = queue.pop_front().unwrap();
                busy = due.unwrap();
                let off = index as usize * piece_len + begin as usize;
                let mut m = (9 + len).to_be_bytes().to_vec();
                m.push(7);
                m.extend_from_slice(&index.to_be_bytes());
                m.extend_from_slice(&begin.to_be_bytes());
                m.extend_from_slice(&content[off..off + len as usize]);
                if rate % 2 == 1 {
                    *m.last_mut().unwrap() ^= 0xff;
                }
                wr.write_all(&m).await?;
                served.fetch_add(u64::from(len), Ordering::Relaxed);
            }
        }
    }
}

struct Scenario {
    name: &'static str,
    file_len: usize,
    piece_len: usize,
    /// Connected 300 ms before the others, so they own the first pieces.
    early: &'static [u64],
    late: &'static [u64],
    /// Where each stream starts, in percent of the file.
    streams: &'static [usize],
    /// How much each stream reads.
    read: usize,
    rtt: Duration,
    /// Let the torrent download this long before the first stream opens.
    bulk_before: Duration,
    /// Open each stream after the previous one is done, like a player that seeks.
    seek: bool,
    /// Every seeder chokes the client for 2 s after serving it for 3 s and drops its
    /// requests, or some for a moment without dropping them.
    choke: bool,
}

const SCENARIO: Scenario = Scenario {
    name: "",
    file_len: 64 * MIB,
    piece_len: 4 * MIB,
    early: &[],
    late: &[],
    streams: &[],
    read: 0,
    rtt: Duration::ZERO,
    bulk_before: Duration::ZERO,
    seek: false,
    choke: false,
};

const KB: u64 = 1024;
const MB: u64 = 1024 * 1024;

/// 60 peers of very different speed, 15 MB/s in total. Their full request pipelines (128
/// blocks) are worth 1 to 20 seconds.
const SWARM: &[u64] = &{
    let mut rates = [100 * KB; 60];
    let mut i = 0;
    while i < 60 {
        if i % 4 == 1 {
            rates[i] = 400 * KB;
        } else if i % 12 == 0 {
            rates[i] = MB;
        }
        i += 1;
    }
    rates
};

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "busy_swarm",
        file_len: 640 * MIB,
        piece_len: 256 * 1024,
        late: SWARM,
        streams: &[50, 80],
        read: 24 * MIB,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(3),
        seek: true,
        ..SCENARIO
    },
    Scenario {
        name: "busy_even_swarm",
        file_len: 640 * MIB,
        piece_len: 256 * 1024,
        late: &[250 * KB; 60],
        streams: &[50, 80],
        read: 24 * MIB,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(3),
        seek: true,
        ..SCENARIO
    },
    Scenario {
        name: "busy_big_pieces",
        file_len: 640 * MIB,
        piece_len: 4 * MIB,
        late: SWARM,
        streams: &[50, 80],
        read: 24 * MIB,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(3),
        seek: true,
        ..SCENARIO
    },
    Scenario {
        name: "busy_choking",
        file_len: 640 * MIB,
        piece_len: 256 * 1024,
        late: SWARM,
        streams: &[50, 80],
        read: 24 * MIB,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(3),
        seek: true,
        choke: true,
        ..SCENARIO
    },
    Scenario {
        name: "bulk_choking",
        file_len: 400 * MIB,
        piece_len: 256 * 1024,
        late: SWARM,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(20),
        choke: true,
        ..SCENARIO
    },
    // As fast as it goes, use --release.
    Scenario {
        name: "unlimited",
        file_len: 600 * MIB,
        piece_len: 4 * MIB,
        late: &[1024 * MB; 4],
        streams: &[0],
        read: 600 * MIB,
        ..SCENARIO
    },
    // No stream: how much arrives in 10 s.
    Scenario {
        name: "bulk_swarm",
        file_len: 640 * MIB,
        piece_len: 256 * 1024,
        late: SWARM,
        rtt: Duration::from_millis(80),
        bulk_before: Duration::from_secs(10),
        ..SCENARIO
    },
    Scenario {
        name: "bulk_fast_far",
        file_len: 640 * MIB,
        piece_len: MIB,
        late: &[6 * MB, 6 * MB, 6 * MB],
        rtt: Duration::from_millis(250),
        bulk_before: Duration::from_secs(10),
        ..SCENARIO
    },
    Scenario {
        name: "slow_owner",
        file_len: 64 * MIB,
        piece_len: 4 * MIB,
        early: &[50 * KB],
        late: &[4 * MB, 4 * MB, 4 * MB],
        streams: &[0],
        read: 16 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "dead_owner",
        file_len: 64 * MIB,
        piece_len: 4 * MIB,
        early: &[0],
        late: &[4 * MB, 4 * MB, 4 * MB],
        streams: &[0],
        read: 16 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "even_small_pieces",
        file_len: 64 * MIB,
        piece_len: MIB,
        early: &[],
        late: &[MB, MB, MB, MB],
        streams: &[0],
        read: 16 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "even_big_pieces",
        file_len: 64 * MIB,
        piece_len: 4 * MIB,
        early: &[],
        late: &[MB, MB, MB, MB, MB, MB],
        streams: &[0],
        read: 16 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "two_streams",
        file_len: 64 * MIB,
        piece_len: 4 * MIB,
        early: &[50 * KB],
        late: &[4 * MB, 4 * MB, 4 * MB],
        streams: &[0, 50],
        read: 8 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "three_streams_mixed",
        file_len: 96 * MIB,
        piece_len: 2 * MIB,
        early: &[50 * KB, 0],
        late: &[2 * MB, 2 * MB, 2 * MB, 2 * MB],
        streams: &[0, 40, 70],
        read: 8 * MIB,
        ..SCENARIO
    },
    Scenario {
        name: "corrupt_peer",
        file_len: 96 * MIB,
        piece_len: 2 * MIB,
        early: &[],
        late: &[8 * MB + 1, 4 * MB, 4 * MB, 4 * MB],
        streams: &[0, 50],
        read: 32 * MIB,
        ..SCENARIO
    },
];

fn random_content(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// How reading went, times since the stream was opened.
struct ReadStats {
    first: Option<Duration>,
    /// The longest wait after the first byte.
    stall: Duration,
    /// None if it wasn't done in time.
    done: Option<Duration>,
    got: usize,
}

impl std::fmt::Display for ReadStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = |d: Option<Duration>| d.map_or(f64::NAN, |d| d.as_secs_f64());
        write!(
            f,
            " | ttfb {:>6.2}s stall {:>5.2}s done {:>6.2}s {:>4.1}MiB",
            secs(self.first),
            self.stall.as_secs_f64(),
            secs(self.done),
            self.got as f64 / MIB as f64,
        )
    }
}

/// Reads `want` bytes from `start`.
async fn read_stream(
    mut stream: FileStream,
    content: &[u8],
    start: usize,
    want: usize,
    t0: Instant,
) -> ReadStats {
    let mut buf = vec![0u8; 64 * 1024];
    let (mut got, mut first, mut stall) = (0usize, None, Duration::ZERO);
    let mut last = Instant::now();
    let ok = timeout(CAP, async {
        while got < want {
            let k = stream.read(&mut buf).await.unwrap();
            assert!(k > 0, "early eof");
            assert!(
                buf[..k] == content[start + got..start + got + k],
                "stream returned corrupt data"
            );
            got += k;
            if first.is_none() {
                first = Some(t0.elapsed());
            } else {
                stall = stall.max(last.elapsed());
            }
            last = Instant::now();
        }
    })
    .await
    .is_ok();
    if !ok {
        stall = stall.max(last.elapsed());
    }
    ReadStats {
        first,
        stall,
        done: ok.then(|| t0.elapsed()),
        got,
    }
}

async fn run_scenario(s: &Scenario) -> anyhow::Result<Vec<ReadStats>> {
    let src = TempDir::with_prefix("rqbit_bench_src")?;
    let content = Arc::new(random_content(s.file_len));
    std::fs::write(src.path().join("0.data"), &*content)?;
    let torrent = create_torrent(
        src.path(),
        CreateTorrentOptions {
            name: None,
            piece_length: Some(u32::try_from(s.piece_len)?),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let info_hash = torrent.info_hash();
    let mut early = Vec::new();
    let mut late = Vec::new();
    let mut n = 0;
    for (rates, out) in [(s.early, &mut early), (s.late, &mut late)] {
        for rate in rates {
            out.push(
                seeder(
                    n,
                    *rate,
                    s.rtt,
                    s.choke,
                    content.clone(),
                    s.piece_len,
                    info_hash,
                )
                .await?,
            );
            n += 1;
        }
    }

    let dir = TempDir::with_prefix("rqbit_bench_client")?;
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            connect: Some(ConnectionOptions::default()),
            ipv4_only: true,
            disable_trackers: true,
            peer_limit: Some(80),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused: false,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    handle.wait_until_initialized().await?;
    let live = handle.live().context("live")?;

    if !s.bulk_before.is_zero() {
        for p in early.iter().chain(&late) {
            live.add_peer_if_not_seen(p.addr)?;
        }
        tokio::time::sleep(s.bulk_before).await;
    }

    let mut results = Vec::new();
    let mut tasks = Vec::new();
    let t0 = Instant::now();
    for percent in s.streams {
        let t0 = if s.seek { Instant::now() } else { t0 };
        let mut stream = handle.clone().stream(0).await?;
        let start = s.file_len / 100 * percent;
        stream.seek(SeekFrom::Start(start as u64)).await?;
        let content = content.clone();
        let want = s.read.min(s.file_len - start);
        let task =
            tokio::spawn(async move { read_stream(stream, &content, start, want, t0).await });
        if s.seek {
            results.push(task.await?);
        } else {
            tasks.push(task);
        }
    }
    if s.bulk_before.is_zero() {
        for p in &early {
            live.add_peer_if_not_seen(p.addr)?;
        }
        if !early.is_empty() {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        for p in &late {
            live.add_peer_if_not_seen(p.addr)?;
        }
    }
    for t in tasks {
        results.push(t.await?);
    }
    // Good peers must not be disconnected.
    let snapshot = live.per_peer_stats_snapshot(PeerStatsFilter {
        state: PeerStatsFilterState::All,
    });
    let errors: u32 = snapshot.peers.values().map(|p| p.counters.errors).sum();
    let mut line = format!("BENCH {:<20}", s.name);
    for r in &results {
        line += &r.to_string();
    }
    let served: u64 = early
        .iter()
        .chain(&late)
        .map(|p| p.served.load(Ordering::Relaxed))
        .sum();
    let have = handle.stats().progress_bytes;
    // Late writes must not have touched verified pieces.
    // The bitfield comes first: pieces finishing during the read must not count.
    let verified = handle.get_piece_bitfield();
    let on_disk = std::fs::read(handle.shared().options.output_folder.join("0.data"))?;
    let mut bad = 0;
    for (i, have) in verified.iter().enumerate().take(s.file_len / s.piece_len) {
        let r = i * s.piece_len..(i + 1) * s.piece_len;
        bad += usize::from(*have && on_disk.get(r.clone()) != Some(&content[r]));
    }
    line += &format!(
        " | sent {:.1}MiB for {:.1}MiB verified, {} steals, {errors} peer errors",
        served as f64 / MIB as f64,
        have as f64 / MIB as f64,
        live.stats_snapshot().peer_stats.steals,
    );
    println!("{line}");
    session.stop().await;
    assert_eq!(bad, 0, "verified pieces are corrupt on disk");
    let corrupt_peers = s.late.iter().any(|rate| rate % 2 == 1);
    assert!(errors == 0 || corrupt_peers, "{errors} peer errors");
    Ok(results)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "benchmark"]
async fn stream_bench() -> anyhow::Result<()> {
    let repeat: usize = std::env::var("BENCH_REPEAT").map_or(1, |v| v.parse().unwrap());
    let only = std::env::var("BENCH_ONLY").unwrap_or_default();
    for s in SCENARIOS {
        if !s.name.contains(&only) {
            continue;
        }
        for _ in 0..repeat {
            run_scenario(s).await?;
        }
    }
    Ok(())
}

/// Many peers, busy with pieces the stream doesn't need, whose request queues would last for
/// longer than it takes to call a piece late. Every 2 s each piece of the stream moved to
/// another peer, to the end of its queue, so none was ever complete.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_on_a_busy_swarm_is_not_starved() -> anyhow::Result<()> {
    let results = run_scenario(&Scenario {
        name: "small_busy_swarm",
        file_len: 96 * MIB,
        piece_len: 256 * 1024,
        late: &[128 * KB; 24],
        streams: &[40, 80],
        read: 6 * MIB,
        rtt: Duration::from_millis(50),
        bulk_before: Duration::from_secs(2),
        seek: true,
        ..SCENARIO
    })
    .await?;
    for r in results {
        let done = r.done.context("stream didn't finish")?;
        assert!(done < Duration::from_secs(12), "took {done:?}");
    }
    Ok(())
}

/// The requests a peer drops when it chokes us used to take up its queue forever.
#[tokio::test(flavor = "multi_thread")]
async fn peers_that_choke_are_used_again() -> anyhow::Result<()> {
    let results = run_scenario(&Scenario {
        name: "small_choking_swarm",
        file_len: 64 * MIB,
        piece_len: 256 * 1024,
        late: &[MB; 4],
        streams: &[40],
        read: 8 * MIB,
        bulk_before: Duration::from_secs(6),
        choke: true,
        ..SCENARIO
    })
    .await?;
    for r in results {
        let done = r.done.context("stream didn't finish")?;
        assert!(done < Duration::from_secs(20), "took {done:?}");
    }
    Ok(())
}
