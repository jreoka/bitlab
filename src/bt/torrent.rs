use anyhow::{bail, Context, Result};
use bytes::{Bytes, BytesMut};
use rand::seq::SliceRandom;
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Notify};

use super::dht::DhtNode;
use super::metainfo::{Id20, TorrentMeta, CHUNK_SIZE};
use super::storage::TorrentStorage;
use super::tracker::{AnnounceRequest, TrackerClient, TrackerEvent};
use super::transport::{InboundPeer, PeerStream, TransportManager};
use super::wire::{
    self, Handshake, PeerExtInfo, PeerReader, UtMetadataMsg, WireMsg, MY_EXT_UT_METADATA,
};

const MAX_ACTIVE_PEERS: usize = 96;
const MAX_CONNECT_IN_FLIGHT: usize = 96;
const MAX_ACTIVE_PIECES: usize = 48;
const META_PIECE_SIZE: usize = 16_384;
const MAX_META_SIZE: usize = 16 * 1024 * 1024;
const HEDGE_DELAY: Duration = Duration::from_millis(120);
const URGENT_HEDGE_DELAY: Duration = Duration::from_millis(75);
const ENDGAME_HEDGE_DELAY: Duration = Duration::from_millis(40);
const STALE_REQUEST_TIMEOUT: Duration = Duration::from_millis(1200);
const URGENT_STALE_TIMEOUT: Duration = Duration::from_millis(700);
const META_HEDGE_DELAY: Duration = Duration::from_millis(120);
const META_STALE_TIMEOUT: Duration = Duration::from_millis(800);
const META_MAX_IN_FLIGHT: usize = 16;
const CHOKE_CHURN_AFTER: Duration = Duration::from_secs(6);
const SILENT_CHURN_AFTER: Duration = Duration::from_secs(8);
const INITIAL_PROBE_QUEUE: usize = 12;
const MIN_MEASURED_QUEUE: usize = 4;
const MAX_QUEUE_TARGET: usize = 512;
const FAST_TICK_INTERVAL: Duration = Duration::from_millis(100);
const URGENT_HEDGE_TICK_INTERVAL: Duration = Duration::from_millis(25);
const PEER_RAMP_GRACE: Duration = Duration::from_secs(2);
const UNPROVEN_PEER_PRIOR_BPS: u64 = 256 * 1024;
const MAX_UPLOAD_SLOTS: usize = 4;
const MAX_PEER_QUEUE: usize = 2048;
const MIN_RTT_WINDOW: Duration = Duration::from_secs(30);
const BAD_PEER_BAN_DURATION: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, Default)]
pub struct TorrentStats {
    pub name: String,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub peers: usize,
    pub seeders: usize,
    pub rate_bps: u64,
    pub readers: usize,
    pub paused: bool,
}

#[derive(Clone, Debug)]
pub struct TorrentFileInfo {
    pub idx: usize,
    pub name: String,
    pub len: u64,
    pub is_padding: bool,
}

pub struct TorrentDeps {
    pub dht: Option<Arc<DhtNode>>,
    pub tracker: Arc<TrackerClient>,
    pub transport: Arc<TransportManager>,
    pub readahead: Arc<AtomicI64>,
    pub allow_private: bool,
}

enum ActorCmd {
    InjectMeta(Bytes),
    AddTrackers(Vec<String>),
    AddPeers(Vec<SocketAddr>),
    TrackerSummary { interval: Option<u32>, seeders: u32 },
    SelectFile(usize),
    Pause,
    Unpause,
    Shutdown,
}

enum PeerEvent {
    Connected {
        conn_id: u64,
        addr: SocketAddr,
        supports_fast: bool,
        write_tx: mpsc::UnboundedSender<WireMsg>,
        sent_bitfield: bool,
    },
    ConnectFailed {
        addr: SocketAddr,
    },
    ExtHandshake {
        conn_id: u64,
        ext: PeerExtInfo,
    },
    Msg {
        conn_id: u64,
        msg: WireMsg,
    },
    Disconnected {
        conn_id: u64,
    },
}

struct TorrentShared {
    info_hash: Id20,
    save_dir: PathBuf,
    readahead: Arc<AtomicI64>,
    meta_slot: RwLock<Option<Arc<TorrentMeta>>>,
    meta_notify: Notify,
    storage: RwLock<Option<Arc<TorrentStorage>>>,
    stats: RwLock<TorrentStats>,
    cursor_piece: AtomicUsize,
    wait_pieces: Mutex<HashMap<usize, usize>>,
    active_readers: AtomicUsize,
    work_notify: Notify,
    shutdown_tx: watch::Sender<bool>,
}

pub struct TorrentHandle {
    shared: Arc<TorrentShared>,
    cmd_tx: mpsc::UnboundedSender<ActorCmd>,
}

impl TorrentHandle {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        info_hash: Id20,
        name_hint: Option<String>,
        save_dir: PathBuf,
        initial_trackers: Vec<String>,
        initial_peers: Vec<SocketAddr>,
        initial_meta: Option<Arc<TorrentMeta>>,
        paused: bool,
        deps: Arc<TorrentDeps>,
    ) -> Arc<Self> {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let initial_storage = initial_meta.as_ref().and_then(|m| {
            TorrentStorage::open(save_dir.clone(), m.clone(), deps.readahead.clone()).ok()
        });
        let init_name = initial_meta
            .as_ref()
            .map(|m| m.name.clone())
            .or(name_hint)
            .unwrap_or_else(|| info_hash.as_string());
        let init_total = initial_meta.as_ref().map(|m| m.total_length).unwrap_or(0);
        let init_done = initial_storage
            .as_ref()
            .map(|s| s.completed_selected_bytes())
            .unwrap_or(0);

        let shared = Arc::new(TorrentShared {
            info_hash,
            save_dir,
            readahead: deps.readahead.clone(),
            meta_slot: RwLock::new(initial_meta),
            meta_notify: Notify::new(),
            storage: RwLock::new(initial_storage),
            stats: RwLock::new(TorrentStats {
                name: init_name,
                total_bytes: init_total,
                downloaded_bytes: init_done,
                peers: 0,
                seeders: 0,
                rate_bps: 0,
                readers: 0,
                paused,
            }),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(0),
            work_notify: Notify::new(),
            shutdown_tx,
        });

        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        deps.transport.register_torrent(info_hash, inbound_tx);

        let shared_c = shared.clone();
        let deps_c = deps.clone();
        let cmd_tx_c = cmd_tx.clone();
        tokio::spawn(async move {
            let mut actor = TorrentActor::new(
                shared_c,
                deps_c,
                cmd_tx_c,
                cmd_rx,
                inbound_rx,
                shutdown_rx,
                initial_trackers,
                initial_peers,
                paused,
            );
            actor.run().await;
        });

        Arc::new(Self { shared, cmd_tx })
    }

    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    pub fn stats(&self) -> TorrentStats {
        let mut s = self.shared.stats.read().unwrap().clone();
        s.readers = self.shared.active_readers.load(Ordering::Relaxed);
        s
    }

    pub fn inject_meta_bytes(&self, info_bytes: Bytes) {
        let _ = self.cmd_tx.send(ActorCmd::InjectMeta(info_bytes));
    }

    pub fn add_trackers(&self, trackers: Vec<String>) {
        if !trackers.is_empty() {
            let _ = self.cmd_tx.send(ActorCmd::AddTrackers(trackers));
        }
    }

    pub fn add_peers(&self, peers: Vec<SocketAddr>) {
        if !peers.is_empty() {
            let _ = self.cmd_tx.send(ActorCmd::AddPeers(peers));
        }
    }

    pub fn pause(&self) {
        let _ = self.cmd_tx.send(ActorCmd::Pause);
    }

    pub fn unpause(&self) {
        let _ = self.cmd_tx.send(ActorCmd::Unpause);
    }

    pub fn shutdown(&self) {
        let _ = self.shared.shutdown_tx.send(true);
        let _ = self.cmd_tx.send(ActorCmd::Shutdown);
        self.shared.meta_notify.notify_waiters();
        self.shared.work_notify.notify_waiters();
    }

    pub async fn wait_metadata(&self, timeout: Duration) -> Result<Arc<TorrentMeta>> {
        if let Some(m) = self.shared.meta_slot.read().unwrap().clone() {
            return Ok(m);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut shut_rx = self.shared.shutdown_tx.subscribe();
        loop {
            let notified = self.shared.meta_notify.notified();
            if let Some(m) = self.shared.meta_slot.read().unwrap().clone() {
                return Ok(m);
            }
            if *shut_rx.borrow() {
                bail!("torrent closed while waiting for metadata");
            }
            tokio::select! {
                _ = notified => {}
                _ = shut_rx.changed() => {
                    if *shut_rx.borrow() {
                        bail!("torrent closed while waiting for metadata");
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    if let Some(m) = self.shared.meta_slot.read().unwrap().clone() {
                        return Ok(m);
                    }
                    bail!("metadata timeout");
                }
            }
        }
    }

    pub fn files(&self) -> Vec<TorrentFileInfo> {
        let Some(meta) = self.shared.meta_slot.read().unwrap().clone() else {
            return Vec::new();
        };
        meta.file_infos
            .iter()
            .map(|f| TorrentFileInfo {
                idx: f.idx,
                name: f.relative_filename.to_string_lossy().into_owned(),
                len: f.len,
                is_padding: f.is_padding,
            })
            .collect()
    }

    pub fn open_stream(&self, file_idx: usize, start_offset: u64, len: u64) -> Result<BtByteStream> {
        let st = self
            .shared
            .storage
            .read()
            .unwrap()
            .clone()
            .context("metadata not ready")?;
        st.select_file(file_idx)?;
        let meta = st.meta().clone();
        let entry = meta
            .file_infos
            .get(file_idx)
            .context("file index out of bounds")?;
        if start_offset.saturating_add(len) > entry.len {
            bail!("stream range out of bounds");
        }

        if let Some((start_piece, _)) = meta.file_offset_to_piece(file_idx, start_offset) {
            update_cursor_piece(&self.shared, start_piece);
        }
        let _ = self.cmd_tx.send(ActorCmd::SelectFile(file_idx));
        self.shared.work_notify.notify_one();

        Ok(BtByteStream::new(
            self.shared.clone(),
            st,
            file_idx,
            start_offset,
            len,
        ))
    }

    #[cfg(test)]
    pub fn storage_for_seed(&self) -> Option<Arc<TorrentStorage>> {
        self.shared.storage.read().unwrap().clone()
    }
}

struct ReaderGuard {
    shared: Arc<TorrentShared>,
}
impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.shared.active_readers.fetch_sub(1, Ordering::Relaxed);
    }
}

type FetchFuture = Pin<Box<dyn Future<Output = (Arc<TorrentStorage>, io::Result<Option<Bytes>>)> + Send>>;

enum StreamState {
    Idle,
    Fetching(FetchFuture),
}

pub struct BtByteStream {
    shared: Arc<TorrentShared>,
    storage: Option<Arc<TorrentStorage>>,
    file_idx: usize,
    pos: u64,
    remaining: u64,
    last_notified_piece: usize,
    cancel_rx: watch::Receiver<bool>,
    state: StreamState,
    _guard: ReaderGuard,
}

fn update_cursor_piece(shared: &TorrentShared, piece: usize) {
    let min_wait = shared.wait_pieces.lock().unwrap().keys().copied().min();
    let effective = match min_wait {
        Some(w) if w < piece => w,
        _ => piece,
    };
    shared.cursor_piece.store(effective, Ordering::Relaxed);
}

struct WaitPieceGuard {
    shared: Arc<TorrentShared>,
    piece: usize,
}

impl WaitPieceGuard {
    fn new(shared: Arc<TorrentShared>, piece: usize) -> Self {
        {
            let mut w = shared.wait_pieces.lock().unwrap();
            *w.entry(piece).or_insert(0) += 1;
        }
        Self { shared, piece }
    }
}

impl Drop for WaitPieceGuard {
    fn drop(&mut self) {
        let mut w = self.shared.wait_pieces.lock().unwrap();
        if let Some(c) = w.get_mut(&self.piece) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                w.remove(&self.piece);
            }
        }
    }
}

impl BtByteStream {
    fn new(
        shared: Arc<TorrentShared>,
        storage: Arc<TorrentStorage>,
        file_idx: usize,
        start_offset: u64,
        len: u64,
    ) -> Self {
        shared.active_readers.fetch_add(1, Ordering::Relaxed);
        let cancel_rx = shared.shutdown_tx.subscribe();
        Self {
            shared: shared.clone(),
            storage: Some(storage),
            file_idx,
            pos: start_offset,
            remaining: len,
            last_notified_piece: usize::MAX,
            cancel_rx,
            state: StreamState::Idle,
            _guard: ReaderGuard { shared },
        }
    }
}

impl futures::Stream for BtByteStream {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let StreamState::Idle = self.state {
            if self.remaining == 0 {
                return Poll::Ready(None);
            }
            let Some(storage) = self.storage.take() else {
                return Poll::Ready(None);
            };
            let meta = storage.meta();
            let Some((piece, piece_off)) = meta.file_offset_to_piece(self.file_idx, self.pos)
            else {
                return Poll::Ready(None);
            };
            let piece_len = meta.piece_len(piece) as usize;
            let file_entry = &meta.file_infos[self.file_idx];
            let max_in_file = (file_entry.len - self.pos) as usize;
            let take = (piece_len - piece_off)
                .min(self.remaining as usize)
                .min(max_in_file);
            if take == 0 {
                return Poll::Ready(None);
            }

            // Synchronous zero-copy fast path when piece is already hot in RAM.
            if let Some(bytes) = storage.try_read_ram_slice(piece, piece_off, take) {
                self.pos += take as u64;
                self.remaining -= take as u64;
                if piece != self.last_notified_piece {
                    self.last_notified_piece = piece;
                    update_cursor_piece(&self.shared, piece);
                    self.shared.work_notify.notify_one();
                }
                self.storage = Some(storage);
                return Poll::Ready(Some(Ok(bytes)));
            }

            let _wait_guard = WaitPieceGuard::new(self.shared.clone(), piece);
            self.last_notified_piece = piece;
            update_cursor_piece(&self.shared, piece);
            self.shared.work_notify.notify_one();

            self.pos += take as u64;
            self.remaining -= take as u64;

            let mut cancel = self.cancel_rx.clone();
            self.state = StreamState::Fetching(Box::pin(async move {
                let _wg = _wait_guard;
                if !storage.wait_piece(piece, &mut cancel).await {
                    return (
                        storage,
                        Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "torrent stopped while waiting for piece",
                        )),
                    );
                }
                let res = storage
                    .read_piece_slice(piece, piece_off, take)
                    .await
                    .map(Some)
                    .map_err(io::Error::other);
                (storage, res)
            }));
        }

        if let StreamState::Fetching(ref mut fut) = self.state {
            match fut.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready((storage, res)) => {
                    self.storage = Some(storage);
                    self.state = StreamState::Idle;
                    match res {
                        Ok(Some(b)) => return Poll::Ready(Some(Ok(b))),
                        Ok(None) => return Poll::Ready(None),
                        Err(e) => return Poll::Ready(Some(Err(e))),
                    }
                }
            }
        }
        Poll::Pending
    }
}

struct PeerConn {
    conn_id: u64,
    addr: SocketAddr,
    supports_fast: bool,
    write_tx: mpsc::UnboundedSender<WireMsg>,
    am_choking: bool,
    am_interested: bool,
    peer_choking: bool,
    peer_bitfield: Vec<bool>,
    have_count: usize,
    pending_bitfield: Option<Bytes>,
    pending_have_all: bool,
    pending_haves: Vec<u32>,
    is_seeder: bool,
    allowed_fast: HashSet<u32>,
    suggested: Vec<u32>,
    in_flight: HashMap<(u32, u32), Instant>,
    target_queue: usize,
    probe_floor: usize,
    first_chunk_at: Option<Instant>,
    peer_reqq: usize,
    bytes_this_tick: u64,
    total_bytes_received: u64,
    ewma_bps: u64,
    srtt_ms: u64,
    min_rtt_ms: u64,
    min_rtt_at: Option<Instant>,
    hash_fail_strikes: u8,
    last_timeout: Option<Instant>,
    choked_since: Instant,
    connected_at: Instant,
    ut_metadata_id: Option<u8>,
    ext_handshake_received: bool,
    meta_in_flight: HashMap<u32, Instant>,
    sent_bitfield: bool,
}

struct PieceBuf {
    piece_len: usize,
    chunks: Vec<Option<Bytes>>,
    chunk_inflight: Vec<Vec<(u64, Instant)>>,
    contributors: HashSet<u64>,
    received_chunks: usize,
    verifying: bool,
}

impl PieceBuf {
    fn new(meta: &TorrentMeta, piece: usize) -> Self {
        let piece_len = meta.piece_len(piece) as usize;
        let num_chunks = meta.num_chunks(piece);
        Self {
            piece_len,
            chunks: vec![None; num_chunks],
            chunk_inflight: vec![Vec::new(); num_chunks],
            contributors: HashSet::new(),
            received_chunks: 0,
            verifying: false,
        }
    }

    fn all_received(&self) -> bool {
        self.received_chunks == self.chunks.len()
    }

    fn is_endgame(&self) -> bool {
        self.chunks.len() >= 4 && self.received_chunks * 4 >= self.chunks.len() * 3
    }

    fn take_for_verify(&mut self) -> (usize, Vec<Bytes>) {
        let mut parts = Vec::with_capacity(self.chunks.len());
        for slot in &mut self.chunks {
            if let Some(b) = slot.take() {
                parts.push(b);
            }
        }
        (self.piece_len, parts)
    }
}

struct MetaAssembler {
    total_size: usize,
    num_pieces: usize,
    pieces: Vec<Option<Bytes>>,
    inflight: Vec<Vec<(u64, Instant)>>,
    verifying: bool,
}

impl MetaAssembler {
    fn new(total_size: usize) -> Self {
        let num_pieces = total_size.div_ceil(META_PIECE_SIZE);
        Self {
            total_size,
            num_pieces,
            pieces: vec![None; num_pieces],
            inflight: vec![Vec::new(); num_pieces],
            verifying: false,
        }
    }

    fn complete(&self) -> bool {
        self.pieces.iter().all(|p| p.is_some())
    }

    fn assemble(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(self.total_size);
        for b in self.pieces.iter().flatten() {
            out.extend_from_slice(b);
        }
        out.truncate(self.total_size);
        out.freeze()
    }
}

#[derive(Clone, Copy)]
enum DispatchScope<'a> {
    Set { set: &'a HashSet<usize>, hedge: bool, urgent: bool },
    Future,
}

struct PieceSelectionRanges {
    ranges: Vec<std::ops::RangeInclusive<usize>>,
    tails: Vec<usize>,
}

struct TorrentActor {
    shared: Arc<TorrentShared>,
    deps: Arc<TorrentDeps>,
    cmd_tx: mpsc::UnboundedSender<ActorCmd>,
    cmd_rx: mpsc::UnboundedReceiver<ActorCmd>,
    inbound_rx: mpsc::UnboundedReceiver<InboundPeer>,
    shutdown_rx: watch::Receiver<bool>,
    peer_evt_tx: mpsc::UnboundedSender<PeerEvent>,
    peer_evt_rx: mpsc::UnboundedReceiver<PeerEvent>,
    verify_tx: mpsc::UnboundedSender<(usize, Result<Bytes>)>,
    verify_rx: mpsc::UnboundedReceiver<(usize, Result<Bytes>)>,
    trackers: Vec<String>,
    tracker_seeders: u32,
    next_conn_id: u64,
    peers: HashMap<u64, PeerConn>,
    queued_peers: HashSet<SocketAddr>,
    peer_queue: VecDeque<SocketAddr>,
    peer_queue_v6: VecDeque<SocketAddr>,
    connect_in_flight: HashSet<SocketAddr>,
    peer_backoff: HashMap<SocketAddr, Instant>,
    active_pieces: HashMap<usize, PieceBuf>,
    selected_files: HashSet<usize>,
    meta_asm: Option<MetaAssembler>,
    paused: bool,
    discovery_started: bool,
    last_tracker_announce: Option<Instant>,
    tracker_interval: Duration,
    last_dht_lookup: Option<Instant>,
    total_session_downloaded: Arc<AtomicU64>,
    last_rate_bytes: u64,
    last_rate_tick: Instant,
}

impl TorrentActor {
    #[allow(clippy::too_many_arguments)]
    fn new(
        shared: Arc<TorrentShared>,
        deps: Arc<TorrentDeps>,
        cmd_tx: mpsc::UnboundedSender<ActorCmd>,
        cmd_rx: mpsc::UnboundedReceiver<ActorCmd>,
        inbound_rx: mpsc::UnboundedReceiver<InboundPeer>,
        shutdown_rx: watch::Receiver<bool>,
        initial_trackers: Vec<String>,
        initial_peers: Vec<SocketAddr>,
        paused: bool,
    ) -> Self {
        let (peer_evt_tx, peer_evt_rx) = mpsc::unbounded_channel();
        let (verify_tx, verify_rx) = mpsc::unbounded_channel();

        let mut tracks = initial_trackers;
        if let Some(m) = shared.meta_slot.read().unwrap().as_ref() {
            for t in &m.trackers {
                if !tracks.contains(t) {
                    tracks.push(t.clone());
                }
            }
        }

        let mut queued_peers = HashSet::new();
        let mut peer_queue = VecDeque::new();
        let mut peer_queue_v6 = VecDeque::new();
        for p in initial_peers {
            if queued_peers.insert(p) {
                if p.is_ipv4() {
                    peer_queue.push_back(p);
                } else {
                    peer_queue_v6.push_back(p);
                }
            }
        }

        Self {
            shared,
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            peer_evt_tx,
            peer_evt_rx,
            verify_tx,
            verify_rx,
            trackers: tracks,
            tracker_seeders: 0,
            next_conn_id: 1,
            peers: HashMap::new(),
            queued_peers,
            peer_queue,
            peer_queue_v6,
            connect_in_flight: HashSet::new(),
            peer_backoff: HashMap::new(),
            active_pieces: HashMap::new(),
            selected_files: HashSet::new(),
            meta_asm: None,
            paused,
            discovery_started: false,
            last_tracker_announce: None,
            tracker_interval: Duration::from_secs(120),
            last_dht_lookup: None,
            total_session_downloaded: Arc::new(AtomicU64::new(0)),
            last_rate_bytes: 0,
            last_rate_tick: Instant::now(),
        }
    }

    fn alloc_conn_id(&mut self) -> u64 {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1);
        id
    }

    async fn run(&mut self) {
        if !self.paused {
            self.start_discovery(false);
            self.dial_peers();
        }

        let mut tick = tokio::time::interval(FAST_TICK_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut hedge_tick = tokio::time::interval(URGENT_HEDGE_TICK_INTERVAL);
        hedge_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let need_fast_hedge = !self.paused
                && (self.meta_asm.is_some()
                    || !self.shared.wait_pieces.lock().unwrap().is_empty());
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = self.shared.work_notify.notified() => {
                    self.schedule_all();
                }
                Some(cmd) = self.cmd_rx.recv() => {
                    if !self.handle_cmd(cmd) {
                        break;
                    }
                }
                Some(inbound) = self.inbound_rx.recv() => {
                    self.handle_inbound_peer(inbound);
                }
                Some(evt) = self.peer_evt_rx.recv() => {
                    let mut need_sched = self.handle_peer_event_batched(evt);
                    for _ in 0..63 {
                        match self.peer_evt_rx.try_recv() {
                            Ok(more) => {
                                if self.handle_peer_event_batched(more) {
                                    need_sched = true;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    if need_sched {
                        self.schedule_all();
                    }
                    if !self.paused {
                        self.dial_peers();
                    }
                }
                Some((piece, res)) = self.verify_rx.recv() => {
                    self.handle_verified_piece_inner(piece, res);
                    for _ in 0..15 {
                        match self.verify_rx.try_recv() {
                            Ok((p2, r2)) => self.handle_verified_piece_inner(p2, r2),
                            Err(_) => break,
                        }
                    }
                    self.refresh_stats();
                    self.schedule_pieces();
                }
                _ = hedge_tick.tick(), if need_fast_hedge => {
                    self.schedule_all();
                }
                _ = tick.tick() => {
                    self.on_tick();
                }
            }
        }

        if self.discovery_started {
            self.send_tracker_event(TrackerEvent::Stopped);
        }
        self.deps
            .transport
            .unregister_torrent(&self.shared.info_hash);
        if let Some(st) = self.shared.storage.read().unwrap().as_ref() {
            st.save_fastresume_now();
        }
    }

    fn handle_cmd(&mut self, cmd: ActorCmd) -> bool {
        match cmd {
            ActorCmd::InjectMeta(raw) => {
                self.try_apply_info_bytes(raw);
            }
            ActorCmd::AddTrackers(trs) => {
                let mut added = Vec::new();
                for t in trs {
                    if !t.is_empty() && !self.trackers.contains(&t) {
                        self.trackers.push(t.clone());
                        added.push(t);
                    }
                }
                if !added.is_empty() && !self.paused && self.discovery_started {
                    self.announce_tracker_urls(added, TrackerEvent::Started);
                }
            }
            ActorCmd::AddPeers(mut addrs) => {
                if addrs.len() > 1 {
                    addrs.shuffle(&mut rand::rng());
                }
                let mut front_budget = 8usize;
                for a in addrs {
                    let prioritize_front = front_budget > 0;
                    if self.enqueue_peer_with_priority(a, prioritize_front) && prioritize_front {
                        front_budget -= 1;
                    }
                }
                if !self.paused {
                    self.dial_peers();
                }
            }
            ActorCmd::TrackerSummary { interval, seeders } => {
                if seeders > 0 || self.tracker_seeders == 0 {
                    self.tracker_seeders = seeders;
                }
                if let Some(iv) = interval {
                    self.tracker_interval = Duration::from_secs(u64::from(iv).clamp(30, 1800));
                }
                let rate_bps = self.shared.stats.read().unwrap().rate_bps;
                self.update_stats(rate_bps);
            }
            ActorCmd::SelectFile(idx) => {
                self.selected_files.insert(idx);
                if let Some(st) = self.shared.storage.read().unwrap().clone() {
                    let _ = st.select_file(idx);
                }
                self.prune_out_of_selection_pieces();
                self.schedule_all();
            }
            ActorCmd::Pause => {
                if !self.paused {
                    self.paused = true;
                    // Preserve proven peers (fastest / unchoked first) so Unpause reconnects
                    // immediately without waiting for tracker/DHT rediscovery.
                    let mut reconnect_addrs: Vec<(bool, u64, SocketAddr)> = self
                        .peers
                        .values()
                        .filter(|p| p.hash_fail_strikes == 0)
                        .map(|p| (!p.peer_choking, p.ewma_bps, p.addr))
                        .collect();
                    reconnect_addrs.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                    let peer_ids: Vec<u64> = self.peers.keys().copied().collect();
                    for id in peer_ids {
                        self.drop_peer(id);
                    }
                    for (_, _, addr) in reconnect_addrs {
                        self.peer_backoff.remove(&addr);
                        self.enqueue_peer_with_priority(addr, true);
                    }
                    self.active_pieces.clear();
                    self.send_tracker_event(TrackerEvent::Stopped);
                    self.discovery_started = false;
                    self.last_rate_tick = Instant::now();
                    self.update_stats(0);
                }
            }
            ActorCmd::Unpause => {
                if self.paused {
                    self.paused = false;
                    self.last_rate_tick = Instant::now();
                    self.start_discovery(false);
                    self.dial_peers();
                    self.update_stats(0);
                }
            }
            ActorCmd::Shutdown => return false,
        }
        true
    }

    fn enqueue_peer(&mut self, addr: SocketAddr) {
        self.enqueue_peer_with_priority(addr, false);
    }

    fn enqueue_peer_with_priority(&mut self, addr: SocketAddr, front: bool) -> bool {
        if addr.port() == 0 {
            return false;
        }
        if !self.deps.allow_private && crate::netguard::is_private_address_ip(&addr.ip()) {
            return false;
        }
        if addr == self.deps.transport.local_addr() {
            return false;
        }
        if self.peers.values().any(|p| p.addr == addr) || self.connect_in_flight.contains(&addr) {
            return false;
        }
        if let Some(&retry_at) = self.peer_backoff.get(&addr) {
            if retry_at > Instant::now() {
                return false;
            }
        }
        if self.queued_peers.len() >= MAX_PEER_QUEUE && !front {
            return false;
        }
        if self.queued_peers.insert(addr) {
            if addr.is_ipv4() {
                if front {
                    self.peer_queue.push_front(addr);
                } else {
                    self.peer_queue.push_back(addr);
                }
            } else if front {
                self.peer_queue_v6.push_front(addr);
            } else {
                self.peer_queue_v6.push_back(addr);
            }
            return true;
        }
        false
    }

    fn dial_peers(&mut self) {
        if self.paused {
            return;
        }
        let now = Instant::now();
        let unchoked_count = self.peers.values().filter(|p| !p.peer_choking).count();
        let aggressive_ramp = unchoked_count < 20 || self.peers.len() < 48;
        while self.peers.len() < MAX_ACTIVE_PEERS
            && self.connect_in_flight.len() < MAX_CONNECT_IN_FLIGHT
            && (aggressive_ramp || self.peers.len() + self.connect_in_flight.len() < MAX_ACTIVE_PEERS)
        {
            let Some(addr) = self
                .peer_queue
                .pop_front()
                .or_else(|| self.peer_queue_v6.pop_front())
            else {
                break;
            };
            self.queued_peers.remove(&addr);
            if self.peers.values().any(|p| p.addr == addr) || self.connect_in_flight.contains(&addr)
            {
                continue;
            }
            if let Some(&retry_at) = self.peer_backoff.get(&addr) {
                if retry_at > now {
                    continue;
                }
            }

            self.connect_in_flight.insert(addr);
            let conn_id = self.alloc_conn_id();
            let transport = self.deps.transport.clone();
            let ih = self.shared.info_hash;
            let evt_tx = self.peer_evt_tx.clone();
            let meta_len = self
                .shared
                .meta_slot
                .read()
                .unwrap()
                .as_ref()
                .map(|m| m.info_bytes.len());
            let initial_fast_bf = self.shared.storage.read().unwrap().as_ref().and_then(|st| {
                if st.is_complete() {
                    Some(WireMsg::HaveAll)
                } else if st.have_count() == 0 {
                    Some(WireMsg::HaveNone)
                } else {
                    None
                }
            });
            let mut shut = self.shutdown_rx.clone();

            tokio::spawn(async move {
                let res = tokio::select! {
                    _ = shut.changed() => return,
                    r = transport.connect_peer(addr, ih) => r,
                };
                match res {
                    Ok((stream, hs)) => {
                        tracing::debug!(
                            "peer connected {} via {}",
                            addr,
                            stream.transport_name()
                        );
                        let supports_fast = hs.supports_fast();
                        let init_bf = if supports_fast { initial_fast_bf } else { None };
                        let sent_bitfield = init_bf.is_some();
                        let write_tx = spawn_peer_io(
                            conn_id,
                            stream,
                            hs,
                            meta_len,
                            init_bf,
                            evt_tx.clone(),
                            shut,
                        );
                        let _ = evt_tx.send(PeerEvent::Connected {
                            conn_id,
                            addr,
                            supports_fast,
                            write_tx,
                            sent_bitfield,
                        });
                    }
                    Err(_) => {
                        let _ = evt_tx.send(PeerEvent::ConnectFailed { addr });
                    }
                }
            });
        }
    }

    fn handle_inbound_peer(&mut self, inbound: InboundPeer) {
        if self.paused || self.peers.len() >= MAX_ACTIVE_PEERS {
            return;
        }
        let conn_id = self.alloc_conn_id();
        let meta_len = self
            .shared
            .meta_slot
            .read()
            .unwrap()
            .as_ref()
            .map(|m| m.info_bytes.len());
        let supports_fast = inbound.handshake.supports_fast();
        let write_tx = spawn_peer_io(
            conn_id,
            inbound.stream,
            inbound.handshake,
            meta_len,
            None,
            self.peer_evt_tx.clone(),
            self.shutdown_rx.clone(),
        );
        self.register_connected_peer(conn_id, inbound.addr, supports_fast, write_tx, false);
    }

    fn register_connected_peer(
        &mut self,
        conn_id: u64,
        addr: SocketAddr,
        supports_fast: bool,
        write_tx: mpsc::UnboundedSender<WireMsg>,
        sent_bitfield: bool,
    ) {
        let num_pieces = self
            .shared
            .meta_slot
            .read()
            .unwrap()
            .as_ref()
            .map(|m| m.num_pieces())
            .unwrap_or(0);
        let now = Instant::now();
        let mut peer = PeerConn {
            conn_id,
            addr,
            supports_fast,
            write_tx,
            am_choking: true,
            am_interested: false,
            peer_choking: true,
            peer_bitfield: vec![false; num_pieces],
            have_count: 0,
            pending_bitfield: None,
            pending_have_all: false,
            pending_haves: Vec::new(),
            is_seeder: false,
            allowed_fast: HashSet::new(),
            suggested: Vec::new(),
            in_flight: HashMap::new(),
            target_queue: INITIAL_PROBE_QUEUE,
            probe_floor: INITIAL_PROBE_QUEUE,
            first_chunk_at: None,
            peer_reqq: MAX_QUEUE_TARGET,
            bytes_this_tick: 0,
            total_bytes_received: 0,
            ewma_bps: 0,
            srtt_ms: 0,
            min_rtt_ms: 0,
            min_rtt_at: None,
            hash_fail_strikes: 0,
            last_timeout: None,
            choked_since: now,
            connected_at: now,
            ut_metadata_id: None,
            ext_handshake_received: false,
            meta_in_flight: HashMap::new(),
            sent_bitfield,
        };
        if let Some(st) = self.shared.storage.read().unwrap().as_ref() {
            send_our_bitfield(&mut peer, st);
        }
        self.peers.insert(conn_id, peer);
        self.refresh_stats();
    }

    fn drop_peer(&mut self, conn_id: u64) {
        if let Some(peer) = self.peers.remove(&conn_id) {
            for ((piece, begin), _) in peer.in_flight {
                let cidx = (begin / CHUNK_SIZE) as usize;
                if let Some(pb) = self.active_pieces.get_mut(&(piece as usize)) {
                    if let Some(list) = pb.chunk_inflight.get_mut(cidx) {
                        list.retain(|(cid, _)| *cid != conn_id);
                    }
                }
            }
            if let Some(asm) = &mut self.meta_asm {
                for (mp, _) in peer.meta_in_flight {
                    if let Some(list) = asm.inflight.get_mut(mp as usize) {
                        list.retain(|(cid, _)| *cid != conn_id);
                    }
                }
            }
        }
        self.refresh_stats();
    }

    fn evict_stale_peer_for_slot(&mut self) -> bool {
        let now = Instant::now();
        let victim = self
            .peers
            .values()
            .filter(|p| {
                p.peer_choking
                    && p.allowed_fast.is_empty()
                    && p.ewma_bps == 0
                    && now.duration_since(p.connected_at) >= Duration::from_secs(3)
            })
            .max_by_key(|p| now.duration_since(p.choked_since))
            .map(|p| p.conn_id);
        if let Some(cid) = victim {
            self.drop_peer(cid);
            true
        } else {
            false
        }
    }

    fn handle_peer_event_batched(&mut self, evt: PeerEvent) -> bool {
        match evt {
            PeerEvent::Connected {
                conn_id,
                addr,
                supports_fast,
                write_tx,
                sent_bitfield,
            } => {
                self.connect_in_flight.remove(&addr);
                if self.paused {
                    return false;
                }
                if self.peers.len() >= MAX_ACTIVE_PEERS && !self.evict_stale_peer_for_slot() {
                    return false;
                }
                self.register_connected_peer(conn_id, addr, supports_fast, write_tx, sent_bitfield);
                true
            }
            PeerEvent::ConnectFailed { addr } => {
                self.connect_in_flight.remove(&addr);
                self.peer_backoff
                    .insert(addr, Instant::now() + Duration::from_secs(20));
                false
            }
            PeerEvent::ExtHandshake { conn_id, ext } => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    p.ext_handshake_received = true;
                    p.ut_metadata_id = ext.ut_metadata_id;
                    if let Some(reqq) = ext.reqq {
                        let cap = (reqq as usize).clamp(8, MAX_QUEUE_TARGET);
                        p.peer_reqq = cap;
                        p.target_queue = if p.ewma_bps == 0 {
                            INITIAL_PROBE_QUEUE.min(cap)
                        } else {
                            p.target_queue.min(cap)
                        };
                    }
                }
                if self.shared.meta_slot.read().unwrap().is_none() {
                    if let Some(sz) = ext.metadata_size {
                        if sz > 0 && sz <= MAX_META_SIZE && self.meta_asm.is_none() {
                            self.meta_asm = Some(MetaAssembler::new(sz));
                        }
                    }
                }
                true
            }
            PeerEvent::Msg { conn_id, msg } => self.handle_wire_msg(conn_id, msg),
            PeerEvent::Disconnected { conn_id } => {
                self.drop_peer(conn_id);
                true
            }
        }
    }

    fn handle_wire_msg(&mut self, conn_id: u64, msg: WireMsg) -> bool {
        match msg {
            WireMsg::KeepAlive | WireMsg::NotInterested => false,
            WireMsg::Choke => {
                let mut cleared = Vec::new();
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    p.peer_choking = true;
                    p.choked_since = Instant::now();
                    // BEP 3 non-Fast peers silently discard pending requests on Choke without RejectRequest.
                    if !p.supports_fast && !p.in_flight.is_empty() {
                        cleared.extend(p.in_flight.drain().map(|(k, _)| k));
                    }
                }
                if !cleared.is_empty() {
                    for (piece, begin) in cleared {
                        let cidx = (begin / CHUNK_SIZE) as usize;
                        if let Some(pb) = self.active_pieces.get_mut(&(piece as usize)) {
                            if let Some(list) = pb.chunk_inflight.get_mut(cidx) {
                                list.retain(|(cid, _)| *cid != conn_id);
                            }
                        }
                    }
                    true
                } else {
                    false
                }
            }
            WireMsg::Unchoke => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    p.peer_choking = false;
                }
                true
            }
            WireMsg::Interested => {
                let have_any = self
                    .shared
                    .storage
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|s| s.have_count() > 0)
                    .unwrap_or(false);
                if have_any {
                    let active_uploads = self.peers.values().filter(|p| !p.am_choking).count();
                    if active_uploads < MAX_UPLOAD_SLOTS {
                        if let Some(p) = self.peers.get_mut(&conn_id) {
                            if p.am_choking {
                                p.am_choking = false;
                                let _ = p.write_tx.send(WireMsg::Unchoke);
                            }
                        }
                    }
                }
                false
            }
            WireMsg::Have(idx) => {
                let num_pieces = self
                    .shared
                    .meta_slot
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|m| m.num_pieces());
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    if let Some(np) = num_pieces {
                        if (idx as usize) < np && !p.peer_bitfield[idx as usize] {
                            p.peer_bitfield[idx as usize] = true;
                            p.have_count += 1;
                            p.is_seeder = np > 0 && p.have_count == np;
                        }
                    } else {
                        if p.pending_haves.len() < 4096 {
                            p.pending_haves.push(idx);
                        }
                        if !p.am_interested {
                            p.am_interested = true;
                            let _ = p.write_tx.send(WireMsg::Interested);
                        }
                    }
                }
                true
            }
            WireMsg::Bitfield(bf) => {
                let num_pieces = self
                    .shared
                    .meta_slot
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|m| m.num_pieces());
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    if let Some(np) = num_pieces {
                        p.have_count = apply_bitfield_slice(&mut p.peer_bitfield, &bf, np);
                        p.is_seeder = np > 0 && p.have_count == np;
                    } else {
                        let has_any = bf.iter().any(|&b| b != 0);
                        p.pending_bitfield = Some(bf);
                        if has_any && !p.am_interested {
                            p.am_interested = true;
                            let _ = p.write_tx.send(WireMsg::Interested);
                        }
                    }
                }
                true
            }
            WireMsg::HaveAll => {
                let num_pieces = self
                    .shared
                    .meta_slot
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|m| m.num_pieces());
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    if let Some(np) = num_pieces {
                        p.peer_bitfield.fill(true);
                        p.have_count = np;
                        p.is_seeder = np > 0;
                    } else {
                        p.pending_have_all = true;
                        if !p.am_interested {
                            p.am_interested = true;
                            let _ = p.write_tx.send(WireMsg::Interested);
                        }
                    }
                }
                true
            }
            WireMsg::HaveNone => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    p.peer_bitfield.fill(false);
                    p.have_count = 0;
                    p.pending_have_all = false;
                    p.pending_bitfield = None;
                    p.pending_haves.clear();
                    p.is_seeder = false;
                }
                false
            }
            WireMsg::AllowedFast(piece) => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    if p.allowed_fast.len() < 64 {
                        p.allowed_fast.insert(piece);
                    }
                }
                true
            }
            WireMsg::SuggestPiece(piece) => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    if p.suggested.len() < 32 && !p.suggested.contains(&piece) {
                        p.suggested.push(piece);
                    }
                }
                true
            }
            WireMsg::RejectRequest { index, begin, .. } => {
                if let Some(p) = self.peers.get_mut(&conn_id) {
                    p.in_flight.remove(&(index, begin));
                }
                let cidx = (begin / CHUNK_SIZE) as usize;
                if let Some(pb) = self.active_pieces.get_mut(&(index as usize)) {
                    if let Some(list) = pb.chunk_inflight.get_mut(cidx) {
                        list.retain(|(cid, _)| *cid != conn_id);
                    }
                }
                true
            }
            WireMsg::Piece { index, begin, data } => {
                self.handle_piece_chunk(conn_id, index, begin, data);
                true
            }
            WireMsg::Request {
                index,
                begin,
                length,
            } => {
                self.handle_peer_request(conn_id, index, begin, length);
                false
            }
            WireMsg::Extended { ext_id, payload } => self.handle_extended_msg(conn_id, ext_id, payload),
            WireMsg::Cancel { .. } | WireMsg::Port(_) => false,
        }
    }

    fn handle_peer_request(&mut self, conn_id: u64, index: u32, begin: u32, length: u32) {
        let Some(p) = self.peers.get(&conn_id) else {
            return;
        };
        if p.am_choking || length == 0 || length > 131_072 {
            return;
        }
        let Some(st) = self.shared.storage.read().unwrap().clone() else {
            return;
        };
        if !st.have_piece(index as usize) {
            return;
        }
        let write_tx = p.write_tx.clone();
        tokio::spawn(async move {
            if let Ok(data) = st
                .read_piece_slice(index as usize, begin as usize, length as usize)
                .await
            {
                let _ = write_tx.send(WireMsg::Piece { index, begin, data });
            }
        });
    }

    fn handle_extended_msg(&mut self, conn_id: u64, ext_id: u8, payload: Bytes) -> bool {
        match ext_id {
            MY_EXT_UT_METADATA => {
                let Ok(um) = wire::parse_ut_metadata(&payload) else {
                    return false;
                };
                match um {
                    UtMetadataMsg::Request { piece } => {
                        let meta_opt = self.shared.meta_slot.read().unwrap().clone();
                        let Some(meta) = meta_opt else {
                            return false;
                        };
                        let start = (piece as usize).saturating_mul(META_PIECE_SIZE);
                        if start >= meta.info_bytes.len() {
                            return false;
                        }
                        let end = (start + META_PIECE_SIZE).min(meta.info_bytes.len());
                        let slice = meta.info_bytes.slice(start..end);
                        if let Some(p) = self.peers.get(&conn_id) {
                            if let Some(remote_id) = p.ut_metadata_id {
                                let msg = wire::build_ut_metadata_data(
                                    remote_id,
                                    piece,
                                    meta.info_bytes.len(),
                                    &slice,
                                );
                                let _ = p.write_tx.send(msg);
                            }
                        }
                        false
                    }
                    UtMetadataMsg::Data {
                        piece,
                        total_size,
                        bytes,
                    } => {
                        if let Some(p) = self.peers.get_mut(&conn_id) {
                            p.meta_in_flight.remove(&piece);
                        }
                        if self.shared.meta_slot.read().unwrap().is_some() {
                            return false;
                        }
                        if self.meta_asm.is_none() {
                            if let Some(sz) = total_size {
                                if sz > 0 && sz <= MAX_META_SIZE {
                                    self.meta_asm = Some(MetaAssembler::new(sz));
                                }
                            }
                        }
                        let mut completed_bytes: Option<Bytes> = None;
                        if let Some(asm) = &mut self.meta_asm {
                            let idx = piece as usize;
                            if idx < asm.num_pieces && asm.pieces[idx].is_none() {
                                let expected_len = if idx + 1 == asm.num_pieces {
                                    asm.total_size - idx * META_PIECE_SIZE
                                } else {
                                    META_PIECE_SIZE
                                };
                                if bytes.len() == expected_len {
                                    asm.pieces[idx] = Some(bytes);
                                    asm.inflight[idx].clear();
                                    if asm.complete() && !asm.verifying {
                                        asm.verifying = true;
                                        completed_bytes = Some(asm.assemble());
                                    }
                                }
                            }
                        }
                        if let Some(raw) = completed_bytes {
                            if !self.try_apply_info_bytes(raw) {
                                // Reset corrupted metadata assembly cleanly so other peers can fulfill.
                                self.meta_asm = None;
                            }
                            true
                        } else {
                            true
                        }
                    }
                    UtMetadataMsg::Reject { piece } => {
                        if let Some(p) = self.peers.get_mut(&conn_id) {
                            p.meta_in_flight.remove(&piece);
                        }
                        if let Some(asm) = &mut self.meta_asm {
                            if let Some(list) = asm.inflight.get_mut(piece as usize) {
                                list.retain(|(cid, _)| *cid != conn_id);
                            }
                        }
                        true
                    }
                }
            }
            wire::MY_EXT_UT_PEX => {
                for addr in wire::parse_ut_pex_addrs(&payload) {
                    self.enqueue_peer(addr);
                }
                false
            }
            _ => false,
        }
    }

    fn try_apply_info_bytes(&mut self, raw: Bytes) -> bool {
        if self.shared.meta_slot.read().unwrap().is_some() {
            return true;
        }
        let Ok(meta) = TorrentMeta::from_info_bytes(raw, Some(self.shared.info_hash)) else {
            return false;
        };
        let meta = Arc::new(meta);
        let Ok(st) = TorrentStorage::open(
            self.shared.save_dir.clone(),
            meta.clone(),
            self.deps.readahead.clone(),
        ) else {
            return false;
        };
        for &fidx in &self.selected_files {
            let _ = st.select_file(fidx);
        }
        *self.shared.storage.write().unwrap() = Some(st.clone());
        *self.shared.meta_slot.write().unwrap() = Some(meta.clone());
        self.meta_asm = None;

        let mut newly_added_trackers = Vec::new();
        for t in &meta.trackers {
            if !t.is_empty() && !self.trackers.contains(t) {
                self.trackers.push(t.clone());
                newly_added_trackers.push(t.clone());
            }
        }

        // Migrate every already-connected socket's bitfield/haves WITHOUT dropping connections.
        let num_pieces = meta.num_pieces();
        for peer in self.peers.values_mut() {
            peer.meta_in_flight.clear();
            peer.peer_bitfield = vec![false; num_pieces];
            peer.have_count = 0;
            if peer.pending_have_all {
                peer.peer_bitfield.fill(true);
                peer.have_count = num_pieces;
            } else if let Some(raw_bf) = peer.pending_bitfield.take() {
                peer.have_count = apply_bitfield_slice(&mut peer.peer_bitfield, &raw_bf, num_pieces);
            }
            for idx in peer.pending_haves.drain(..) {
                if (idx as usize) < num_pieces && !peer.peer_bitfield[idx as usize] {
                    peer.peer_bitfield[idx as usize] = true;
                    peer.have_count += 1;
                }
            }
            peer.pending_have_all = false;
            peer.is_seeder = num_pieces > 0 && peer.have_count == num_pieces;
            send_our_bitfield(peer, &st);
        }

        if !newly_added_trackers.is_empty() && !self.paused && self.discovery_started {
            self.announce_tracker_urls(newly_added_trackers, TrackerEvent::Started);
        }
        self.shared.meta_notify.notify_waiters();
        self.refresh_stats();
        self.schedule_all();
        true
    }

    fn handle_piece_chunk(&mut self, conn_id: u64, piece: u32, begin: u32, data: Bytes) {
        let Some(meta) = self.shared.meta_slot.read().unwrap().clone() else {
            return;
        };
        let p_idx = piece as usize;
        if p_idx >= meta.num_pieces() || !begin.is_multiple_of(CHUNK_SIZE) {
            return;
        }
        let c_idx = (begin / CHUNK_SIZE) as usize;
        let expected_len = meta.chunk_len(p_idx, c_idx) as usize;
        if expected_len == 0 || data.len() != expected_len {
            return;
        }

        let got_len = data.len() as u64;
        self.total_session_downloaded
            .fetch_add(got_len, Ordering::Relaxed);
        if let Some(p) = self.peers.get_mut(&conn_id) {
            let sent_at = p.in_flight.remove(&(piece, begin));
            p.bytes_this_tick = p.bytes_this_tick.saturating_add(got_len);
            p.total_bytes_received = p.total_bytes_received.saturating_add(got_len);
            if let Some(t) = sent_at {
                let now = Instant::now();
                let sample_ms = now.duration_since(t).as_millis().clamp(1, 10_000) as u64;
                p.srtt_ms = if p.srtt_ms == 0 {
                    sample_ms
                } else {
                    (p.srtt_ms * 3 + sample_ms) / 4
                };
                let stale_min = p
                    .min_rtt_at
                    .is_none_or(|ts| now.duration_since(ts) >= MIN_RTT_WINDOW);
                if p.min_rtt_ms == 0 || stale_min || sample_ms <= p.min_rtt_ms {
                    p.min_rtt_ms = sample_ms;
                    p.min_rtt_at = Some(now);
                }
            }
            // Bootstrap throughput & pipeline queue immediately on a new peer's first delivered chunk
            // without starving high-RTT seedboxes.
            if p.ewma_bps == 0 {
                let now = Instant::now();
                let elapsed_ms = sent_at
                    .map(|t| now.duration_since(t).as_millis().max(5) as u64)
                    .unwrap_or(50);
                let est_bps = (got_len.saturating_mul(1000) / elapsed_ms)
                    .clamp(UNPROVEN_PEER_PRIOR_BPS, 50 * 1024 * 1024);
                p.ewma_bps = est_bps;
                p.first_chunk_at = Some(now);
                let adaptive = (((est_bps as f64) * 0.8) / (CHUNK_SIZE as f64)).round() as usize;
                let fast_boost = if elapsed_ms <= 250 { 32 } else { 20 };
                let desired = adaptive.max(fast_boost).min(p.peer_reqq);
                p.probe_floor = desired;
                p.target_queue = p.target_queue.max(desired);
            }
        }

        let mut ready_to_verify: Option<(usize, Vec<Bytes>)> = None;
        let mut cancel_peers: Vec<u64> = Vec::new();
        if let Some(pb) = self.active_pieces.get_mut(&p_idx) {
            if c_idx < pb.chunks.len() && pb.chunks[c_idx].is_none() {
                pb.chunks[c_idx] = Some(data);
                pb.contributors.insert(conn_id);
                pb.received_chunks += 1;
                if let Some(list) = pb.chunk_inflight.get_mut(c_idx) {
                    for &(cid, _) in list.iter() {
                        if cid != conn_id {
                            cancel_peers.push(cid);
                        }
                    }
                    list.clear();
                }
                if pb.all_received() && !pb.verifying {
                    pb.verifying = true;
                    ready_to_verify = Some(pb.take_for_verify());
                }
            }
        }

        for cid in cancel_peers {
            if let Some(p) = self.peers.get_mut(&cid) {
                p.in_flight.remove(&(piece, begin));
                let _ = p.write_tx.send(WireMsg::Cancel {
                    index: piece,
                    begin,
                    length: expected_len as u32,
                });
            }
        }

        if let Some((piece_len, chunks)) = ready_to_verify {
            let expected_hash = meta.pieces[p_idx];
            let vtx = self.verify_tx.clone();
            tokio::task::spawn_blocking(move || {
                let mut out = BytesMut::with_capacity(piece_len);
                for b in chunks {
                    out.extend_from_slice(&b);
                }
                let full_bytes = out.freeze();
                let got = Sha1::digest(&full_bytes);
                let res = if got.as_slice() == expected_hash {
                    Ok(full_bytes)
                } else {
                    Err(anyhow::anyhow!("sha1 mismatch for piece {p_idx}"))
                };
                let _ = vtx.send((p_idx, res));
            });
        }

    }

    fn handle_verified_piece_inner(&mut self, piece: usize, res: Result<Bytes>) {
        let removed = self.active_pieces.remove(&piece);
        match res {
            Ok(bytes) => {
                if let Some(st) = self.shared.storage.read().unwrap().clone() {
                    let cur = self.shared.cursor_piece.load(Ordering::Relaxed);
                    st.mark_verified_and_flush(piece, bytes, cur);
                }
                let have_msg = WireMsg::Have(piece as u32);
                for peer in self.peers.values() {
                    if !peer.is_seeder && !peer.peer_bitfield.get(piece).copied().unwrap_or(false) {
                        let _ = peer.write_tx.send(have_msg.clone());
                    }
                }
            }
            Err(e) => {
                tracing::warn!("piece {piece} failed hash verification: {e}");
                if let Some(pb) = removed {
                    let sole_culprit = pb.contributors.len() == 1;
                    let mut to_ban = Vec::new();
                    for cid in pb.contributors {
                        if let Some(p) = self.peers.get_mut(&cid) {
                            p.hash_fail_strikes = p.hash_fail_strikes.saturating_add(1);
                            if sole_culprit || p.hash_fail_strikes >= 2 {
                                to_ban.push((cid, p.addr));
                            }
                        }
                    }
                    let ban_until = Instant::now() + BAD_PEER_BAN_DURATION;
                    for (cid, addr) in to_ban {
                        tracing::warn!("banning peer {addr} after corrupt piece {piece}");
                        self.peer_backoff.insert(addr, ban_until);
                        self.drop_peer(cid);
                    }
                }
            }
        }
    }

    fn schedule_all(&mut self) {
        if self.paused {
            return;
        }
        if self.shared.meta_slot.read().unwrap().is_none() {
            self.schedule_metadata();
        } else {
            self.schedule_pieces();
        }
    }

    fn schedule_metadata(&mut self) {
        let Some(asm) = &mut self.meta_asm else {
            return;
        };
        let now = Instant::now();
        let mut peer_ids: Vec<u64> = self
            .peers
            .iter()
            .filter(|(_, p)| p.ut_metadata_id.is_some() && p.meta_in_flight.len() < META_MAX_IN_FLIGHT)
            .map(|(id, _)| *id)
            .collect();
        if peer_ids.is_empty() {
            return;
        }
        peer_ids.sort_unstable_by_key(|cid| self.peers[cid].meta_in_flight.len());

        let mut rr = 0usize;
        for mp in 0..asm.num_pieces {
            if asm.pieces[mp].is_some() {
                continue;
            }
            let inflight = &mut asm.inflight[mp];
            let can_hedge = inflight.is_empty()
                || (inflight.len() < 3
                    && inflight
                        .iter()
                        .all(|(_, sent)| now.duration_since(*sent) >= META_HEDGE_DELAY));
            if !can_hedge {
                continue;
            }
            let mut assigned = false;
            for attempt in 0..peer_ids.len() {
                let cid = peer_ids[(rr + attempt) % peer_ids.len()];
                if inflight.iter().any(|(id, _)| *id == cid) {
                    continue;
                }
                let Some(peer) = self.peers.get_mut(&cid) else {
                    continue;
                };
                if peer.meta_in_flight.len() >= META_MAX_IN_FLIGHT {
                    continue;
                }
                let Some(remote_id) = peer.ut_metadata_id else {
                    continue;
                };
                peer.meta_in_flight.insert(mp as u32, now);
                inflight.push((cid, now));
                let _ = peer
                    .write_tx
                    .send(wire::build_ut_metadata_request(remote_id, mp as u32));
                rr = (rr + attempt + 1) % peer_ids.len();
                assigned = true;
                break;
            }
            if !assigned {
                break;
            }
        }
    }

    fn cancel_piece_inflight(&mut self, meta: &TorrentMeta, p_idx: usize, pb: PieceBuf) {
        for (c_idx, list) in pb.chunk_inflight.into_iter().enumerate() {
            if pb.chunks[c_idx].is_some() || list.is_empty() {
                continue;
            }
            let begin = (c_idx as u32) * CHUNK_SIZE;
            let length = meta.chunk_len(p_idx, c_idx);
            for (cid, _) in list {
                if let Some(peer) = self.peers.get_mut(&cid) {
                    if peer.in_flight.remove(&(p_idx as u32, begin)).is_some() {
                        let _ = peer.write_tx.send(WireMsg::Cancel {
                            index: p_idx as u32,
                            begin,
                            length,
                        });
                    }
                }
            }
        }
    }

    fn prune_out_of_selection_pieces(&mut self) {
        let Some(meta) = self.shared.meta_slot.read().unwrap().clone() else {
            return;
        };
        let selection = self.build_piece_selection(&meta);
        if selection.ranges.is_empty() {
            return;
        }
        let stale_keys: Vec<usize> = self
            .active_pieces
            .iter()
            .filter(|(p_idx, pb)| {
                !pb.verifying && !selection.ranges.iter().any(|r| r.contains(p_idx))
            })
            .map(|(&p_idx, _)| p_idx)
            .collect();
        for p_idx in stale_keys {
            if let Some(pb) = self.active_pieces.remove(&p_idx) {
                self.cancel_piece_inflight(&meta, p_idx, pb);
            }
        }
    }

    fn ensure_active_piece_slot(
        &mut self,
        meta: &TorrentMeta,
        p_idx: usize,
        priority: &[usize],
        imminent: &HashSet<usize>,
    ) -> bool {
        if self.active_pieces.contains_key(&p_idx) {
            return true;
        }
        if self.active_pieces.len() < MAX_ACTIVE_PIECES {
            self.active_pieces.insert(p_idx, PieceBuf::new(meta, p_idx));
            return true;
        }
        let target_pos = priority.iter().position(|&p| p == p_idx).unwrap_or(usize::MAX);
        let evict_candidate = self
            .active_pieces
            .iter()
            .filter(|(k, pb)| !pb.verifying && !imminent.contains(k))
            .filter_map(|(&k, pb)| {
                let completed = pb.chunks.iter().filter(|c| c.is_some()).count();
                match priority.iter().position(|&p| p == k) {
                    None => Some((usize::MAX, std::cmp::Reverse(completed), k)),
                    Some(epos) if epos > target_pos => {
                        Some((epos, std::cmp::Reverse(completed), k))
                    }
                    _ => None,
                }
            })
            .max_by_key(|&(pos_key, rev_completed, _)| (pos_key, rev_completed))
            .map(|(_, _, k)| k);
        if let Some(evict_idx) = evict_candidate {
            if let Some(pb) = self.active_pieces.remove(&evict_idx) {
                self.cancel_piece_inflight(meta, evict_idx, pb);
            }
            self.active_pieces.insert(p_idx, PieceBuf::new(meta, p_idx));
            return true;
        }
        false
    }

    fn schedule_pieces(&mut self) {
        if self.paused {
            return;
        }
        let Some(meta) = self.shared.meta_slot.read().unwrap().clone() else {
            return;
        };
        let Some(storage) = self.shared.storage.read().unwrap().clone() else {
            return;
        };
        let selection = self.build_piece_selection(&meta);
        if selection.ranges.is_empty() {
            return;
        }

        let cursor = self.shared.cursor_piece.load(Ordering::Relaxed);
        let ra_bytes = self.shared.readahead.load(Ordering::Relaxed).max(8 << 20) as u64;
        let ahead_pieces = (ra_bytes / meta.piece_length.max(1)).clamp(8, 256) as usize;
        let waited: Vec<usize> = {
            let mut v: Vec<usize> = self
                .shared
                .wait_pieces
                .lock()
                .unwrap()
                .keys()
                .copied()
                .collect();
            v.sort_unstable();
            v
        };
        let priority = build_priority_list(
            &storage,
            &selection,
            cursor,
            &waited,
            ahead_pieces,
            meta.num_pieces(),
        );

        // Update Interested state on all connected peers for needed pieces.
        for peer in self.peers.values_mut() {
            let needs_any = priority
                .iter()
                .any(|&p| peer.peer_bitfield.get(p).copied().unwrap_or(false));
            if needs_any != peer.am_interested {
                peer.am_interested = needs_any;
                let _ = peer.write_tx.send(if needs_any {
                    WireMsg::Interested
                } else {
                    WireMsg::NotInterested
                });
            }
        }

        if priority.is_empty() {
            return;
        }

        let mut urgent: HashSet<usize> = HashSet::with_capacity(waited.len() + 3);
        if priority.len() <= 4 {
            urgent.extend(priority.iter().copied());
        } else {
            urgent.extend(waited.iter().copied());
            urgent.insert(cursor);
            urgent.insert(priority[0]);
        }
        let next_tier_pieces = ((4 * 1024 * 1024) / meta.piece_length.max(1)).clamp(2, 8) as usize;
        let mut next_tier: HashSet<usize> = HashSet::new();
        for offset in 1..=next_tier_pieces {
            let next_p = cursor.saturating_add(offset);
            if !urgent.contains(&next_p) {
                next_tier.insert(next_p);
            }
        }
        // Keep EOF tail pieces (MP4 moov / MKV Cues) in next_tier so they download and hedge
        // alongside startup pieces instead of being starved behind Future readahead.
        for &t in &selection.tails {
            if !urgent.contains(&t) {
                next_tier.insert(t);
            }
        }
        let mut protected = urgent.clone();
        protected.extend(next_tier.iter().copied());

        // If urgent pieces need request slots and fast peers are saturated with Future readahead,
        // preempt a bounded batch of low-priority Future chunks so seeks and EOF probes don't HOL-block.
        self.preempt_future_for_urgent(&meta, &priority, &urgent, &protected);

        // Tiered scheduling: complete & hedge active waited/cursor pieces FIRST so a slow peer
        // never blocks playback while faster peers fetch cursor+1..2, EOF tails, or future readahead.
        for scope in [
            DispatchScope::Set { set: &urgent, hedge: false, urgent: true },
            DispatchScope::Set { set: &urgent, hedge: true, urgent: true },
            DispatchScope::Set { set: &next_tier, hedge: false, urgent: false },
            DispatchScope::Set { set: &next_tier, hedge: true, urgent: false },
            DispatchScope::Future,
        ] {
            if !self.has_eligible_peer_headroom(matches!(scope, DispatchScope::Future)) {
                break;
            }
            self.dispatch_requests(&meta, &priority, &protected, scope);
        }
    }

    fn peer_queue_limit(&self, p: &PeerConn, is_future: bool) -> usize {
        if is_future && self.shared.active_readers.load(Ordering::Relaxed) > 0 && p.target_queue >= 8 {
            (p.target_queue * 4 / 5).max(p.target_queue.saturating_sub(8))
        } else {
            p.target_queue
        }
    }

    fn has_eligible_peer_headroom(&self, is_future: bool) -> bool {
        self.peers.values().any(|p| {
            p.in_flight.len() < self.peer_queue_limit(p, is_future)
                && (!p.peer_choking || !p.allowed_fast.is_empty())
        })
    }

    fn preempt_future_for_urgent(
        &mut self,
        meta: &TorrentMeta,
        priority: &[usize],
        urgent: &HashSet<usize>,
        protected: &HashSet<usize>,
    ) {
        let mut needed_urgent_chunks = 0usize;
        let mut urgent_pieces = Vec::new();
        for &p_idx in priority {
            if !urgent.contains(&p_idx) {
                continue;
            }
            let missing = if let Some(pb) = self.active_pieces.get(&p_idx) {
                if pb.verifying || pb.all_received() {
                    0
                } else {
                    pb.chunks
                        .iter()
                        .enumerate()
                        .filter(|(i, c)| c.is_none() && pb.chunk_inflight[*i].is_empty())
                        .count()
                }
            } else {
                meta.num_chunks(p_idx)
            };
            if missing > 0 {
                needed_urgent_chunks = needed_urgent_chunks.saturating_add(missing);
                urgent_pieces.push(p_idx);
            }
        }
        if needed_urgent_chunks == 0 {
            return;
        }

        // Only preempt if existing free headroom across eligible peers cannot cover urgent chunks.
        let free_headroom: usize = self
            .peers
            .values()
            .filter(|p| {
                urgent_pieces.iter().any(|&up| {
                    p.peer_bitfield.get(up).copied().unwrap_or(false)
                        && (!p.peer_choking || p.allowed_fast.contains(&(up as u32)))
                })
            })
            .map(|p| p.target_queue.saturating_sub(p.in_flight.len()))
            .sum();
        if free_headroom >= needed_urgent_chunks {
            return;
        }

        let mut to_reclaim = (needed_urgent_chunks - free_headroom).min(64);
        let mut peer_ids: Vec<u64> = self
            .peers
            .values()
            .filter(|p| {
                p.in_flight.len() >= p.target_queue
                    && urgent_pieces.iter().any(|&up| {
                        p.peer_bitfield.get(up).copied().unwrap_or(false)
                            && (!p.peer_choking || p.allowed_fast.contains(&(up as u32)))
                    })
            })
            .map(|p| p.conn_id)
            .collect();
        peer_ids.sort_unstable_by_key(|cid| std::cmp::Reverse(self.peers[cid].ewma_bps));

        for cid in peer_ids {
            if to_reclaim == 0 {
                break;
            }
            let Some(peer) = self.peers.get_mut(&cid) else {
                continue;
            };
            let mut cancel_list: Vec<(u32, u32, Instant)> = peer
                .in_flight
                .iter()
                .filter(|((piece, _), _)| !protected.contains(&(*piece as usize)))
                .map(|(&(piece, begin), &sent)| (piece, begin, sent))
                .collect();
            if cancel_list.is_empty() {
                continue;
            }
            // Cancel the most recently sent Future requests first (least likely already on the wire back).
            cancel_list.sort_unstable_by_key(|&(_, _, sent)| std::cmp::Reverse(sent));
            let take = cancel_list.len().min(to_reclaim).min(16);
            for (piece, begin, _) in cancel_list.into_iter().take(take) {
                let cidx = (begin / CHUNK_SIZE) as usize;
                let length = meta.chunk_len(piece as usize, cidx);
                if peer.in_flight.remove(&(piece, begin)).is_some() {
                    let _ = peer.write_tx.send(WireMsg::Cancel {
                        index: piece,
                        begin,
                        length,
                    });
                    if let Some(pb) = self.active_pieces.get_mut(&(piece as usize)) {
                        if let Some(list) = pb.chunk_inflight.get_mut(cidx) {
                            list.retain(|(id, _)| *id != cid);
                        }
                    }
                    to_reclaim = to_reclaim.saturating_sub(1);
                }
            }
        }
    }

    fn dispatch_requests(
        &mut self,
        meta: &TorrentMeta,
        priority: &[usize],
        protected: &HashSet<usize>,
        scope: DispatchScope<'_>,
    ) {
        let now = Instant::now();
        let (hedge_pass, is_urgent, is_future) = match scope {
            DispatchScope::Set { hedge, urgent, .. } => (hedge, urgent, false),
            DispatchScope::Future => (false, false, true),
        };

        for &p_idx in priority {
            let in_scope = match scope {
                DispatchScope::Set { set, .. } => set.contains(&p_idx),
                DispatchScope::Future => !protected.contains(&p_idx),
            };
            if !in_scope {
                continue;
            }
            if !self.has_eligible_peer_headroom(is_future) {
                break;
            }
            if !self.ensure_active_piece_slot(meta, p_idx, priority, protected) {
                break;
            }
            let pb_ref = &self.active_pieces[&p_idx];
            if pb_ref.verifying || pb_ref.all_received() {
                continue;
            }

            let num_chunks = meta.num_chunks(p_idx);
            let max_replicas = if is_urgent { 3 } else { 2 };
            let hedge_delay = if is_urgent {
                if self.active_pieces[&p_idx].is_endgame() {
                    ENDGAME_HEDGE_DELAY
                } else {
                    URGENT_HEDGE_DELAY
                }
            } else {
                HEDGE_DELAY
            };

            for c_idx in 0..num_chunks {
                let can_request = {
                    let pb = &self.active_pieces[&p_idx];
                    if pb.chunks[c_idx].is_some() {
                        false
                    } else {
                        let inf = &pb.chunk_inflight[c_idx];
                        if !hedge_pass {
                            inf.is_empty()
                        } else {
                            !inf.is_empty()
                                && inf.len() < max_replicas
                                && inf
                                    .iter()
                                    .all(|(_, sent)| now.duration_since(*sent) >= hedge_delay)
                        }
                    }
                };
                if !can_request {
                    continue;
                }

                // Pick peer with minimum Estimated Completion Time (ECT) so startup & urgent pieces
                // stripe proportionally across all fast peers instead of piling onto one peer.
                let inf_list = &self.active_pieces[&p_idx].chunk_inflight[c_idx];

                let chosen_cid = self
                    .peers
                    .values()
                    .filter(|p| {
                        !inf_list.iter().any(|(cid, _)| *cid == p.conn_id)
                            && p.in_flight.len() < self.peer_queue_limit(p, is_future)
                            && p.peer_bitfield.get(p_idx).copied().unwrap_or(false)
                            && (!p.peer_choking || p.allowed_fast.contains(&(p_idx as u32)))
                    })
                    .min_by_key(|p| {
                        let effective_bps = if p.ewma_bps > 0 {
                            p.ewma_bps
                        } else {
                            UNPROVEN_PEER_PRIOR_BPS
                        };
                        let net_rtt_ms = if p.min_rtt_ms > 0 {
                            p.min_rtt_ms
                        } else {
                            p.srtt_ms
                        };
                        let rtt_us = if net_rtt_ms > 0 {
                            net_rtt_ms.saturating_mul(1000)
                        } else {
                            80_000
                        };
                        let queue_bytes = ((p.in_flight.len() + 1) as u64) * (CHUNK_SIZE as u64);
                        let mut est_us = rtt_us.saturating_add(
                            queue_bytes.saturating_mul(1_000_000) / effective_bps.max(1),
                        );
                        if p.suggested.contains(&(p_idx as u32)) {
                            est_us = est_us * 4 / 5;
                        }
                        if p.last_timeout
                            .is_some_and(|t| now.duration_since(t) < Duration::from_millis(1500))
                        {
                            est_us = est_us.saturating_add(500_000);
                        }
                        (est_us, std::cmp::Reverse(p.ewma_bps), p.in_flight.len())
                    })
                    .map(|p| p.conn_id);

                let Some(cid) = chosen_cid else {
                    continue;
                };

                let begin = (c_idx as u32) * CHUNK_SIZE;
                let length = meta.chunk_len(p_idx, c_idx);
                if let Some(peer) = self.peers.get_mut(&cid) {
                    peer.in_flight.insert((p_idx as u32, begin), now);
                    let _ = peer.write_tx.send(WireMsg::Request {
                        index: p_idx as u32,
                        begin,
                        length,
                    });
                }
                self.active_pieces
                    .get_mut(&p_idx)
                    .unwrap()
                    .chunk_inflight[c_idx]
                    .push((cid, now));
            }
        }
    }

    fn build_piece_selection(&self, meta: &TorrentMeta) -> PieceSelectionRanges {
        if self.selected_files.is_empty() {
            if meta.file_infos.len() > 1 {
                return PieceSelectionRanges {
                    ranges: Vec::new(),
                    tails: Vec::new(),
                };
            }
            let last = meta.num_pieces().saturating_sub(1);
            return PieceSelectionRanges {
                ranges: if meta.num_pieces() == 0 {
                    Vec::new()
                } else {
                    std::iter::once(0..=last).collect()
                },
                tails: if meta.num_pieces() > 4 {
                    vec![last, last - 1]
                } else if meta.num_pieces() > 1 {
                    vec![last]
                } else {
                    Vec::new()
                },
            };
        }
        let mut ranges = Vec::new();
        let mut tails = Vec::new();
        for &fidx in &self.selected_files {
            if let Some(entry) = meta.file_infos.get(fidx) {
                if entry.len > 0 {
                    if let Some(r) = meta.file_range_to_pieces(fidx, 0, entry.len) {
                        let end = *r.end();
                        tails.push(end);
                        if end.saturating_sub(*r.start()) >= 4 {
                            tails.push(end - 1);
                        }
                        ranges.push(r);
                    }
                }
            }
        }
        PieceSelectionRanges { ranges, tails }
    }

    fn on_tick(&mut self) {
        if self.paused {
            self.update_stats(0);
            return;
        }

        let now = Instant::now();
        let prev_bps = self.shared.stats.read().unwrap().rate_bps;
        let smoothed_bps = {
            let elapsed = now.duration_since(self.last_rate_tick);
            if elapsed >= Duration::from_secs(1) {
                let cur_total = self.total_session_downloaded.load(Ordering::Relaxed);
                let delta = cur_total.saturating_sub(self.last_rate_bytes);
                let inst_bps = delta.saturating_mul(1000) / (elapsed.as_millis().max(1) as u64);
                self.last_rate_bytes = cur_total;
                self.last_rate_tick = now;
                if prev_bps == 0 {
                    inst_bps
                } else {
                    (prev_bps * 3 + inst_bps) / 4
                }
            } else {
                prev_bps
            }
        };

        // Update peer EWMA speed, adaptive pipeline queue, and collect timed-out requests.
        let mut drop_ids = Vec::new();
        let mut timed_out_chunks: Vec<(u64, u32, u32)> = Vec::new();
        let has_waiting_peers = !self.peer_queue.is_empty() || !self.peer_queue_v6.is_empty();
        let active_peers_len = self.peers.len();
        let has_meta = self.shared.meta_slot.read().unwrap().is_some();
        let cursor = self.shared.cursor_piece.load(Ordering::Relaxed);
        let waited_set: HashSet<usize> = self
            .shared
            .wait_pieces
            .lock()
            .unwrap()
            .keys()
            .copied()
            .collect();

        let meta_opt = self.shared.meta_slot.read().unwrap().clone();
        for peer in self.peers.values_mut() {
            // 100ms tick -> multiply by 10 for instantaneous bytes/sec estimate.
            // Preserve ewma_bps & target_queue when the peer is idle (e.g. readahead buffer full)
            // or waiting within its normal RTT so fast seeders are never decayed or evicted.
            let pbps = peer.bytes_this_tick.saturating_mul(10);
            peer.bytes_this_tick = 0;
            let net_rtt_ms = if peer.min_rtt_ms > 0 {
                peer.min_rtt_ms
            } else {
                peer.srtt_ms
            };
            let waiting_past_rtt = !peer.in_flight.is_empty()
                && peer.in_flight.values().any(|&sent| {
                    now.duration_since(sent).as_millis() as u64 >= net_rtt_ms.max(150)
                });
            if pbps > 0 {
                if peer.ewma_bps == 0 {
                    peer.ewma_bps = pbps;
                } else {
                    peer.ewma_bps = (peer.ewma_bps * 3 + pbps) / 4;
                }
            } else if waiting_past_rtt {
                peer.ewma_bps = (peer.ewma_bps * 3) / 4;
            }
            if peer.ewma_bps == 0 {
                peer.target_queue = INITIAL_PROBE_QUEUE.min(peer.peer_reqq);
            } else {
                // Use windowed min-RTT with a 0.25-0.75s BDP horizon, and hold the initial
                // fast_boost floor for PEER_RAMP_GRACE unless the peer times out so newly
                // proven fast peers aren't crushed back down to 4 chunks on the first tick.
                let bdp_secs = (((net_rtt_ms.max(50) as f64) * 2.0) / 1000.0).clamp(0.25, 0.75);
                let adaptive =
                    (((peer.ewma_bps as f64) * bdp_secs) / (CHUNK_SIZE as f64)).round() as usize;
                let in_ramp = peer.last_timeout.is_none()
                    && peer
                        .first_chunk_at
                        .is_some_and(|t| now.duration_since(t) < PEER_RAMP_GRACE);
                let floor = if in_ramp {
                    peer.probe_floor.max(MIN_MEASURED_QUEUE)
                } else {
                    MIN_MEASURED_QUEUE
                };
                let min_q = floor.min(peer.peer_reqq);
                peer.target_queue = adaptive.clamp(min_q, peer.peer_reqq);
            }

            let urgent_timeout = if net_rtt_ms > 0 {
                Duration::from_millis((net_rtt_ms.saturating_mul(3)).clamp(700, 2000))
            } else {
                URGENT_STALE_TIMEOUT
            };
            let normal_timeout = if net_rtt_ms > 0 {
                Duration::from_millis((net_rtt_ms.saturating_mul(4)).clamp(1200, 3500))
            } else {
                STALE_REQUEST_TIMEOUT
            };

            for (&(p, b), &sent) in &peer.in_flight {
                let p_usize = p as usize;
                let timeout = if p_usize == cursor || waited_set.contains(&p_usize) {
                    urgent_timeout
                } else {
                    normal_timeout
                };
                if now.duration_since(sent) > timeout {
                    timed_out_chunks.push((peer.conn_id, p, b));
                }
            }

            peer.meta_in_flight
                .retain(|_, sent| now.duration_since(*sent) <= META_STALE_TIMEOUT);

            // Churn dead/permanently-choked/silent peers if spare candidates await dial slots,
            // but never evict a proven unchoked seeder just because the readahead buffer is full.
            if has_waiting_peers && active_peers_len >= MAX_ACTIVE_PEERS / 2 {
                let stalled_choked = peer.peer_choking
                    && peer.allowed_fast.is_empty()
                    && peer.am_interested
                    && now.duration_since(peer.choked_since) > CHOKE_CHURN_AFTER;
                let silent_long = now.duration_since(peer.connected_at) > CHOKE_CHURN_AFTER
                    && !peer.ext_handshake_received
                    && peer.total_bytes_received == 0;
                let zero_output_long = has_meta
                    && peer.total_bytes_received == 0
                    && peer.ewma_bps == 0
                    && now.duration_since(peer.connected_at) > SILENT_CHURN_AFTER;
                if stalled_choked || silent_long || zero_output_long {
                    drop_ids.push(peer.conn_id);
                }
            }
        }

        for (cid, piece, begin) in timed_out_chunks {
            let cidx = (begin / CHUNK_SIZE) as usize;
            let length = meta_opt
                .as_ref()
                .map(|m| m.chunk_len(piece as usize, cidx))
                .unwrap_or(CHUNK_SIZE);
            if let Some(p) = self.peers.get_mut(&cid) {
                if p.in_flight.remove(&(piece, begin)).is_some() {
                    let _ = p.write_tx.send(WireMsg::Cancel {
                        index: piece,
                        begin,
                        length,
                    });
                }
                p.last_timeout = Some(now);
                p.probe_floor = MIN_MEASURED_QUEUE;
                p.target_queue = (p.target_queue / 2).max(MIN_MEASURED_QUEUE.min(p.peer_reqq));
            }
            if let Some(pb) = self.active_pieces.get_mut(&(piece as usize)) {
                if let Some(list) = pb.chunk_inflight.get_mut(cidx) {
                    list.retain(|(id, _)| *id != cid);
                }
            }
        }

        for cid in drop_ids {
            self.drop_peer(cid);
        }

        if self.peer_backoff.len() > 256 {
            self.peer_backoff.retain(|_, &mut retry_at| retry_at > now);
        }

        self.update_stats(smoothed_bps);
        self.schedule_all();
        self.dial_peers();

        // Re-announce trackers/DHT faster if peer pool stays thin or zero unchoked peers exist.
        let unchoked_peers = self.peers.values().filter(|p| !p.peer_choking).count();
        let need_more_peers = self.peers.len() < 12 || unchoked_peers == 0;
        if let Some(last) = self.last_tracker_announce {
            let reannounce_due = if need_more_peers {
                last.elapsed() >= Duration::from_secs(15)
            } else {
                last.elapsed() >= self.tracker_interval
            };
            if reannounce_due {
                self.start_discovery(true);
            }
        }
    }

    fn refresh_stats(&self) {
        let rate_bps = self.shared.stats.read().unwrap().rate_bps;
        self.update_stats(rate_bps);
    }

    fn update_stats(&self, rate_bps: u64) {
        let mut s = self.shared.stats.write().unwrap();
        let connected_seeders = self.peers.values().filter(|p| p.is_seeder).count();
        s.peers = self.peers.len();
        s.seeders = connected_seeders.max(self.tracker_seeders as usize);
        s.rate_bps = rate_bps;
        s.paused = self.paused;
        if let Some(meta) = self.shared.meta_slot.read().unwrap().as_ref() {
            s.name = meta.name.clone();
            if self.selected_files.is_empty() {
                s.total_bytes = meta.total_length;
            } else {
                s.total_bytes = self
                    .selected_files
                    .iter()
                    .filter_map(|&idx| meta.file_infos.get(idx))
                    .map(|f| f.len)
                    .sum();
            }
        }
        if let Some(st) = self.shared.storage.read().unwrap().as_ref() {
            s.downloaded_bytes = st.completed_selected_bytes();
        }
    }

    fn start_discovery(&mut self, tracker_only_if_recent: bool) {
        let first_announce = !self.discovery_started;
        self.discovery_started = true;
        self.last_tracker_announce = Some(Instant::now());
        self.send_tracker_event(if first_announce {
            TrackerEvent::Started
        } else {
            TrackerEvent::None
        });

        let should_dht = match self.last_dht_lookup {
            Some(t) => !tracker_only_if_recent && t.elapsed() >= Duration::from_secs(30),
            None => true,
        };
        if should_dht {
            if let Some(dht) = self.deps.dht.clone() {
                self.last_dht_lookup = Some(Instant::now());
                let ih = self.shared.info_hash;
                let port = self.deps.transport.listen_port();
                let (ptx, mut prx) = mpsc::unbounded_channel();
                let cmd_tx = self.cmd_tx.clone();
                let shut = self.shutdown_rx.clone();
                tokio::spawn(async move {
                    let mut batch = Vec::new();
                    while let Some(addr) = prx.recv().await {
                        batch.push(addr);
                        while let Ok(more) = prx.try_recv() {
                            batch.push(more);
                            if batch.len() >= 16 {
                                break;
                            }
                        }
                        if cmd_tx
                            .send(ActorCmd::AddPeers(std::mem::take(&mut batch)))
                            .is_err()
                        {
                            break;
                        }
                    }
                });
                tokio::spawn(async move {
                    dht.lookup_peers(ih, (port > 0).then_some(port), ptx, shut)
                        .await;
                });
            }
        }
    }

    fn send_tracker_event(&self, event: TrackerEvent) {
        if self.trackers.is_empty() {
            return;
        }
        self.announce_tracker_urls(self.trackers.clone(), event);
    }

    fn announce_tracker_urls(&self, urls: Vec<String>, event: TrackerEvent) {
        if urls.is_empty() {
            return;
        }
        let downloaded = self
            .shared
            .storage
            .read()
            .unwrap()
            .as_ref()
            .map(|s| s.completed_selected_bytes())
            .unwrap_or(0);
        let total = self
            .shared
            .meta_slot
            .read()
            .unwrap()
            .as_ref()
            .map(|m| m.total_length)
            .unwrap_or(0);
        let req = AnnounceRequest {
            info_hash: self.shared.info_hash,
            peer_id: self.deps.transport.peer_id(),
            port: self.deps.transport.listen_port(),
            downloaded,
            uploaded: 0,
            left: total.saturating_sub(downloaded),
            event,
            key: 0x424C_0001,
        };
        let tracker = self.deps.tracker.clone();
        let (ptx, mut prx) = mpsc::unbounded_channel();
        let cmd_tx = self.cmd_tx.clone();

        tokio::spawn(async move {
            while let Some(addr) = prx.recv().await {
                let mut batch = vec![addr];
                while let Ok(more) = prx.try_recv() {
                    batch.push(more);
                    if batch.len() >= 16 {
                        break;
                    }
                }
                if cmd_tx.send(ActorCmd::AddPeers(batch)).is_err() {
                    break;
                }
            }
        });
        let cmd_tx_summary = self.cmd_tx.clone();
        tokio::spawn(async move {
            let (interval, seeders) = tracker.announce_many(&urls, req, ptx).await;
            let _ = cmd_tx_summary.send(ActorCmd::TrackerSummary { interval, seeders });
        });
    }
}

fn spawn_peer_io(
    conn_id: u64,
    stream: PeerStream,
    remote_hs: Handshake,
    meta_size: Option<usize>,
    initial_bitfield: Option<WireMsg>,
    evt_tx: mpsc::UnboundedSender<PeerEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> mpsc::UnboundedSender<WireMsg> {
    let (write_tx, mut write_rx) = mpsc::unbounded_channel::<WireMsg>();
    let (rd, mut wr) = tokio::io::split(stream);

    if remote_hs.supports_ext() {
        let _ = write_tx.send(wire::build_ext_handshake(meta_size));
    }
    if let Some(bf) = initial_bitfield {
        let _ = write_tx.send(bf);
    }

    let evt_tx_r = evt_tx.clone();
    let shut_w = shutdown_rx.clone();

    tokio::spawn(async move {
        let mut scratch = BytesMut::with_capacity(4096);
        let mut batch = Vec::with_capacity(32);
        let mut shut = shut_w;
        loop {
            let first = tokio::select! {
                _ = shut.changed() => break,
                m = write_rx.recv() => match m {
                    Some(m) => m,
                    None => break,
                }
            };
            batch.clear();
            batch.push(first);
            while let Ok(more) = write_rx.try_recv() {
                batch.push(more);
                if batch.len() >= 64 {
                    break;
                }
            }
            if wire::write_batch(&mut wr, &mut scratch, &batch)
                .await
                .is_err()
            {
                break;
            }
        }
    });

    tokio::spawn(async move {
        let mut reader = PeerReader::new(rd);
        loop {
            let msg_res = tokio::select! {
                _ = shutdown_rx.changed() => break,
                res = reader.read_msg() => res,
            };
            let msg = match msg_res {
                Ok(Some(m)) => m,
                Ok(None) | Err(_) => break,
            };
            if let WireMsg::Extended { ext_id: 0, payload } = &msg {
                if let Ok(ext) = wire::parse_ext_handshake(payload) {
                    let _ = evt_tx_r.send(PeerEvent::ExtHandshake { conn_id, ext });
                }
                continue;
            }
            if evt_tx_r.send(PeerEvent::Msg { conn_id, msg }).is_err() {
                break;
            }
        }
        let _ = evt_tx_r.send(PeerEvent::Disconnected { conn_id });
    });

    write_tx
}

fn send_our_bitfield(peer: &mut PeerConn, storage: &TorrentStorage) {
    if peer.sent_bitfield {
        return;
    }
    peer.sent_bitfield = true;
    if peer.supports_fast {
        if storage.is_complete() {
            let _ = peer.write_tx.send(WireMsg::HaveAll);
            return;
        }
        if storage.have_count() == 0 {
            let _ = peer.write_tx.send(WireMsg::HaveNone);
            return;
        }
    }
    let bf = storage.have_bitfield_bytes();
    let _ = peer.write_tx.send(WireMsg::Bitfield(Bytes::from(bf)));
}

fn apply_bitfield_slice(dst: &mut [bool], raw: &[u8], num_pieces: usize) -> usize {
    let mut count = 0usize;
    for (i, slot) in dst.iter_mut().enumerate().take(num_pieces) {
        let byte_idx = i / 8;
        if byte_idx >= raw.len() {
            *slot = false;
            continue;
        }
        let bit = (raw[byte_idx] & (1 << (7 - (i % 8)))) != 0;
        *slot = bit;
        if bit {
            count += 1;
        }
    }
    count
}

fn build_priority_list(
    storage: &TorrentStorage,
    selection: &PieceSelectionRanges,
    cursor: usize,
    waited: &[usize],
    ahead_pieces: usize,
    num_pieces: usize,
) -> Vec<usize> {
    if num_pieces == 0 || selection.ranges.is_empty() {
        return Vec::new();
    }
    let in_selection = |p: usize| selection.ranges.iter().any(|r| r.contains(&p));
    let mut out = Vec::with_capacity(ahead_pieces + selection.tails.len() + waited.len());
    let mut seen = HashSet::new();

    storage.with_have(|have| {
        let has_piece = |p: usize| have.get(p).copied().unwrap_or(false);

        // 1. Every piece currently awaited by an active HTTP stream reader (supports concurrent seeks/MOOV probes).
        for &p in waited {
            if p < num_pieces && in_selection(p) && !has_piece(p) && seen.insert(p) {
                out.push(p);
            }
        }

        // 2. Imminent streaming pieces at playback cursor (cursor..cursor + 3).
        for p in [cursor, cursor.saturating_add(1), cursor.saturating_add(2)] {
            if p < num_pieces && in_selection(p) && !has_piece(p) && seen.insert(p) {
                out.push(p);
            }
        }

        // 3. Last piece of each selected file right behind immediate startup pieces (MOOV/Cues seek readiness).
        for &t in &selection.tails {
            if t < num_pieces && !has_piece(t) && seen.insert(t) {
                out.push(t);
            }
        }

        // 4. Forward sequential readahead window from cursor.
        let window_end = (cursor.saturating_add(ahead_pieces)).min(num_pieces);
        for p in cursor.min(num_pieces)..window_end {
            if in_selection(p) && !has_piece(p) && seen.insert(p) {
                out.push(p);
            }
        }
    });

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bt::bencode::BWriter;
    use crate::bt::transport::TransportConfig;
    use futures::StreamExt;

    async fn make_two_file_torrent(
        dir: &std::path::Path,
    ) -> (Arc<TorrentMeta>, Vec<u8>, Vec<u8>) {
        let f0: Vec<u8> = (0..(40 * 1024)).map(|i| (i % 251) as u8).collect();
        let f1: Vec<u8> = (0..(24 * 1024)).map(|i| ((i * 7) % 251) as u8).collect();
        let mut combined = Vec::new();
        combined.extend_from_slice(&f0);
        combined.extend_from_slice(&f1);
        let piece_len = 32 * 1024usize;
        let mut pieces_cat = Vec::new();
        for ch in combined.chunks(piece_len) {
            pieces_cat.extend_from_slice(&Sha1::digest(ch));
        }

        let mut bw = BWriter::with_capacity(256);
        bw.start_dict();
        bw.push_str("files");
        bw.start_list();
        for (idx, len) in [f0.len(), f1.len()].iter().enumerate() {
            bw.start_dict();
            bw.push_str("length");
            bw.push_int(*len as i64);
            bw.push_str("path");
            bw.start_list();
            bw.push_str(&format!("ep{idx}.bin"));
            bw.end();
            bw.end();
        }
        bw.end();
        bw.push_str("name");
        bw.push_str("pack");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&pieces_cat);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let st = TorrentStorage::open(dir.to_path_buf(), meta.clone(), readahead).unwrap();
        for p in 0..meta.num_pieces() {
            let start = p * piece_len;
            let end = (start + piece_len).min(combined.len());
            st.mark_verified_and_flush(p, Bytes::copy_from_slice(&combined[start..end]), 0);
        }
        st.flush_pending().await;
        (meta, f0, f1)
    }

    #[tokio::test]
    async fn test_magnet_ut_metadata_and_selected_file_streaming() {
        let base =
            std::env::temp_dir().join(format!("bitlab_tor_test_{}", rand::random::<u32>()));
        let seed_dir = base.join("seed");
        let leech_dir = base.join("leech");
        let _ = std::fs::create_dir_all(&seed_dir);
        let _ = std::fs::create_dir_all(&leech_dir);

        let (meta, _f0, f1) = make_two_file_torrent(&seed_dir).await;

        let readahead = Arc::new(AtomicI64::new(8 << 20));
        let tracker_s = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let tr_s = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-SEEDER000001",
        )
        .await
        .unwrap();
        let deps_s = Arc::new(TorrentDeps {
            dht: None,
            tracker: tracker_s,
            transport: tr_s.clone(),
            readahead: readahead.clone(),
            allow_private: true,
        });

        let seeder = TorrentHandle::spawn(
            meta.info_hash,
            None,
            seed_dir.clone(),
            Vec::new(),
            Vec::new(),
            Some(meta.clone()),
            false,
            deps_s,
        );
        if let Some(st) = seeder.storage_for_seed() {
            st.flush_pending().await;
        }

        let tracker_l = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let tr_l = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-LEECHER00002",
        )
        .await
        .unwrap();
        let deps_l = Arc::new(TorrentDeps {
            dht: None,
            tracker: tracker_l,
            transport: tr_l,
            readahead,
            allow_private: true,
        });

        // Leecher starts purely with info_hash + peer hint (NO metadata yet, testing ut_metadata + zero-drop!).
        let leecher = TorrentHandle::spawn(
            meta.info_hash,
            Some("test".into()),
            leech_dir.clone(),
            Vec::new(),
            vec![tr_s.local_addr()],
            None,
            false,
            deps_l,
        );

        let got_meta = leecher.wait_metadata(Duration::from_secs(5)).await.unwrap();
        assert_eq!(got_meta.info_hash, meta.info_hash);

        // Select ONLY file 1 (ep1.bin), stream via BtByteStream, verify exact bytes and NO ep0.bin created!
        let mut stream = leecher.open_stream(1, 0, f1.len() as u64).unwrap();
        let mut received = Vec::new();
        while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
        {
            received.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(received, f1);
        if let Some(st) = leecher.storage_for_seed() {
            st.flush_pending().await;
        }
        assert!(leech_dir.join("pack/ep1.bin").exists());
        assert!(!leech_dir.join("pack/ep0.bin").exists());

        seeder.shutdown();
        leecher.shutdown();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_concurrent_waits_seek_eviction_and_imminent_hedge_first() {
        let base =
            std::env::temp_dir().join(format!("bitlab_sched_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&base);

        let piece_len = 32 * 1024usize;
        let num_pieces = 60usize;
        let mut bw = BWriter::with_capacity(2048);
        bw.start_dict();
        bw.push_str("length");
        bw.push_int((piece_len * num_pieces) as i64);
        bw.push_str("name");
        bw.push_str("movie.mkv");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&vec![0x11u8; num_pieces * 20]);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let st = TorrentStorage::open(base.clone(), meta.clone(), readahead.clone()).unwrap();

        let selection = PieceSelectionRanges {
            ranges: std::iter::once(0..=(num_pieces - 1)).collect(),
            tails: vec![num_pieces - 1],
        };
        let priority = build_priority_list(&st, &selection, 0, &[0, 58], 16, num_pieces);
        assert_eq!(priority[0], 0);
        assert_eq!(priority[1], 58);
        assert_eq!(priority[2], 1);
        assert_eq!(priority[3], 2);
        assert_eq!(priority[4], 59);

        let tracker = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let transport = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-SCHEDTEST001",
        )
        .await
        .unwrap();
        let deps = Arc::new(TorrentDeps {
            dht: None,
            tracker,
            transport,
            readahead: readahead.clone(),
            allow_private: true,
        });
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_inb_tx, inbound_rx) = mpsc::unbounded_channel();
        let (shut_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(TorrentShared {
            info_hash: meta.info_hash,
            save_dir: base.clone(),
            readahead,
            meta_slot: RwLock::new(Some(meta.clone())),
            meta_notify: Notify::new(),
            storage: RwLock::new(Some(st)),
            stats: RwLock::new(TorrentStats::default()),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(0),
            work_notify: Notify::new(),
            shutdown_tx: shut_tx,
        });
        let mut actor = TorrentActor::new(
            shared.clone(),
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            Vec::new(),
            Vec::new(),
            false,
        );

        let (wtx1, mut wrx1) = mpsc::unbounded_channel();
        let (wtx2, mut wrx2) = mpsc::unbounded_channel();
        actor.register_connected_peer(1, "127.0.0.1:41001".parse().unwrap(), false, wtx1, false);
        actor.register_connected_peer(2, "127.0.0.1:41002".parse().unwrap(), false, wtx2, false);
        while wrx1.try_recv().is_ok() {}
        while wrx2.try_recv().is_ok() {}

        for cid in [1u64, 2] {
            let p = actor.peers.get_mut(&cid).unwrap();
            p.peer_choking = false;
            p.peer_bitfield.fill(true);
            p.target_queue = 2;
        }

        // Saturate active_pieces at MAX_ACTIVE_PIECES (32) with old pieces 5..37 on peer 1.
        let stale_ts = Instant::now() - HEDGE_DELAY - Duration::from_millis(20);
        for p in 5..(5 + MAX_ACTIVE_PIECES) {
            let mut pb = PieceBuf::new(&meta, p);
            pb.chunk_inflight[0].push((1, stale_ts));
            actor.active_pieces.insert(p, pb);
            actor
                .peers
                .get_mut(&1)
                .unwrap()
                .in_flight
                .insert((p as u32, 0), stale_ts);
        }

        // Seed piece 0 with 1 slow/stalled chunk on peer 1, chunk 1 already received, while peer 2
        // has only 2 request slots (target_queue = 2).
        let mut p0 = PieceBuf::new(&meta, 0);
        p0.chunk_inflight[0].push((1, stale_ts));
        p0.chunks[1] = Some(Bytes::from(vec![0u8; 16_384]));
        p0.received_chunks = 1;
        // Make room cleanly via eviction: insert after removing one or test eviction of piece 36->0.
        actor.schedule_pieces();

        // Out-of-priority piece from 5..37 must have been evicted & cancelled, and cursor piece 0 inserted & requested!
        assert!(actor.active_pieces.contains_key(&0));
        assert!(actor.active_pieces.len() <= MAX_ACTIVE_PIECES);

        let mut msgs1 = Vec::new();
        while let Ok(m) = wrx1.try_recv() {
            msgs1.push(m);
        }
        assert!(msgs1.iter().any(|m| matches!(m, WireMsg::Cancel { .. })));

        // Verify peer 2 receives a HEDGED request for stalled chunk (0, 0) BEFORE future pieces fill its queue!
        actor.active_pieces.insert(0, p0);
        actor.peers.get_mut(&2).unwrap().in_flight.clear();
        actor.peers.get_mut(&2).unwrap().target_queue = 1;
        while wrx2.try_recv().is_ok() {}

        actor.schedule_pieces();

        let mut msgs2 = Vec::new();
        while let Ok(m) = wrx2.try_recv() {
            msgs2.push(m);
        }
        assert!(
            msgs2
                .iter()
                .any(|m| matches!(m, WireMsg::Request { index: 0, begin: 0, .. })),
            "expected hedged imminent request for piece 0 chunk 0 ahead of future pieces, got {msgs2:?}"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_ect_striping_probe_queue_and_eof_cursor_protection() {
        let base =
            std::env::temp_dir().join(format!("bitlab_ect_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&base);

        // 8 pieces of 256KB each (16 chunks per piece) so striping is clearly visible.
        let piece_len = 256 * 1024usize;
        let num_pieces = 8usize;
        let mut bw = BWriter::with_capacity(2048);
        bw.start_dict();
        bw.push_str("length");
        bw.push_int((piece_len * num_pieces) as i64);
        bw.push_str("name");
        bw.push_str("stream.mkv");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&vec![0x22u8; num_pieces * 20]);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let st = TorrentStorage::open(base.clone(), meta.clone(), readahead.clone()).unwrap();

        let tracker = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let transport = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-ECTTEST00001",
        )
        .await
        .unwrap();
        let deps = Arc::new(TorrentDeps {
            dht: None,
            tracker,
            transport,
            readahead: readahead.clone(),
            allow_private: true,
        });
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_inb_tx, inbound_rx) = mpsc::unbounded_channel();
        let (shut_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(TorrentShared {
            info_hash: meta.info_hash,
            save_dir: base.clone(),
            readahead,
            meta_slot: RwLock::new(Some(meta.clone())),
            meta_notify: Notify::new(),
            storage: RwLock::new(Some(st.clone())),
            stats: RwLock::new(TorrentStats::default()),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(0),
            work_notify: Notify::new(),
            shutdown_tx: shut_tx,
        });
        let mut actor = TorrentActor::new(
            shared.clone(),
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            Vec::new(),
            Vec::new(),
            false,
        );

        // Verify tail selection includes last 2 pieces for >4-piece files.
        let sel = actor.build_piece_selection(&meta);
        assert_eq!(sel.tails, vec![7, 6]);

        // Verify EOF MOOV probe does not hijack cursor_piece when main stream waits at piece 0.
        let _main_wait = WaitPieceGuard::new(shared.clone(), 0);
        update_cursor_piece(&shared, 7);
        assert_eq!(shared.cursor_piece.load(Ordering::Relaxed), 0);
        drop(_main_wait);

        // Verify unproven peer starts with INITIAL_PROBE_QUEUE (12), not 64.
        let (wtx1, mut wrx1) = mpsc::unbounded_channel();
        let (wtx2, mut wrx2) = mpsc::unbounded_channel();
        actor.register_connected_peer(1, "127.0.0.1:42001".parse().unwrap(), false, wtx1, false);
        actor.register_connected_peer(2, "127.0.0.1:42002".parse().unwrap(), false, wtx2, false);
        assert_eq!(actor.peers[&1].target_queue, INITIAL_PROBE_QUEUE);
        while wrx1.try_recv().is_ok() {}
        while wrx2.try_recv().is_ok() {}

        // Configure two fast peers (10 MB/s and 5 MB/s) with large target_queue = 64.
        // ECT striping must split piece 0's 16 chunks across BOTH peers rather than dumping all 16 onto peer 1.
        {
            let p1 = actor.peers.get_mut(&1).unwrap();
            p1.peer_choking = false;
            p1.peer_bitfield.fill(true);
            p1.ewma_bps = 10 * 1024 * 1024;
            p1.target_queue = 64;
        }
        {
            let p2 = actor.peers.get_mut(&2).unwrap();
            p2.peer_choking = false;
            p2.peer_bitfield.fill(true);
            p2.ewma_bps = 5 * 1024 * 1024;
            p2.target_queue = 64;
        }

        actor.schedule_pieces();

        let mut p0_from_1 = 0usize;
        while let Ok(m) = wrx1.try_recv() {
            if matches!(m, WireMsg::Request { index: 0, .. }) {
                p0_from_1 += 1;
            }
        }
        let mut p0_from_2 = 0usize;
        while let Ok(m) = wrx2.try_recv() {
            if matches!(m, WireMsg::Request { index: 0, .. }) {
                p0_from_2 += 1;
            }
        }
        assert_eq!(p0_from_1 + p0_from_2, 16);
        assert!(p0_from_1 > p0_from_2 && p0_from_2 >= 4, "expected proportional ECT striping, got p1={p0_from_1}, p2={p0_from_2}");

        // Verify non-Fast peer Choke immediately releases in_flight chunks so they don't blackhole.
        assert!(!actor.peers[&1].in_flight.is_empty());
        let needs_resched = actor.handle_wire_msg(1, WireMsg::Choke);
        assert!(needs_resched);
        assert!(actor.peers[&1].in_flight.is_empty());

        // Verify synchronous RAM fast-path slice read works without async wait.
        st.mark_verified_and_flush(0, Bytes::from(vec![0x5Au8; piece_len]), 0);
        let fast = st.try_read_ram_slice(0, 1024, 4096).expect("ram fast path hit");
        assert_eq!(fast.len(), 4096);
        assert!(fast.iter().all(|&b| b == 0x5A));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_idle_ewma_preserved_cancel_on_timeout_and_rtt_ect() {
        let base =
            std::env::temp_dir().join(format!("bitlab_opt_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&base);

        let piece_len = 32 * 1024usize;
        let num_pieces = 4usize;
        let mut bw = BWriter::with_capacity(512);
        bw.start_dict();
        bw.push_str("length");
        bw.push_int((piece_len * num_pieces) as i64);
        bw.push_str("name");
        bw.push_str("opt.mkv");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&vec![0x33u8; num_pieces * 20]);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let st = TorrentStorage::open(base.clone(), meta.clone(), readahead.clone()).unwrap();

        let tracker = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let transport = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-OPTTEST00001",
        )
        .await
        .unwrap();
        let deps = Arc::new(TorrentDeps {
            dht: None,
            tracker,
            transport,
            readahead: readahead.clone(),
            allow_private: true,
        });
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_inb_tx, inbound_rx) = mpsc::unbounded_channel();
        let (shut_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(TorrentShared {
            info_hash: meta.info_hash,
            save_dir: base.clone(),
            readahead,
            meta_slot: RwLock::new(Some(meta.clone())),
            meta_notify: Notify::new(),
            storage: RwLock::new(Some(st)),
            stats: RwLock::new(TorrentStats::default()),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(0),
            work_notify: Notify::new(),
            shutdown_tx: shut_tx,
        });
        let mut actor = TorrentActor::new(
            shared.clone(),
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            Vec::new(),
            Vec::new(),
            false,
        );

        let (wtx_fast, mut wrx_fast) = mpsc::unbounded_channel();
        let (wtx_slow, mut wrx_slow) = mpsc::unbounded_channel();
        actor.register_connected_peer(1, "127.0.0.1:43001".parse().unwrap(), false, wtx_fast, false);
        actor.register_connected_peer(2, "127.0.0.1:43002".parse().unwrap(), false, wtx_slow, false);
        while wrx_fast.try_recv().is_ok() {}
        while wrx_slow.try_recv().is_ok() {}

        // 1. Idle fast seeder keeps its EWMA intact across ticks (never decays to 0 or gets evicted).
        {
            let p1 = actor.peers.get_mut(&1).unwrap();
            p1.peer_choking = false;
            p1.peer_bitfield.fill(true);
            p1.have_count = num_pieces;
            p1.is_seeder = true;
            p1.ewma_bps = 10 * 1024 * 1024;
            p1.total_bytes_received = 1024 * 1024;
            p1.srtt_ms = 20;
            p1.connected_at = Instant::now() - Duration::from_secs(30);
        }
        {
            let p2 = actor.peers.get_mut(&2).unwrap();
            p2.peer_choking = false;
            p2.peer_bitfield.fill(true);
            p2.have_count = num_pieces;
            p2.is_seeder = true;
            p2.ewma_bps = 10 * 1024 * 1024;
            p2.total_bytes_received = 1024 * 1024;
            p2.srtt_ms = 250;
            p2.connected_at = Instant::now() - Duration::from_secs(30);
        }

        // Run on_tick with empty in_flight on peer 1 -> ewma_bps must stay 10 MB/s.
        actor.paused = true; // check direct preservation via unpaused with full have
        actor.paused = false;
        // Mark all pieces as not needed by clearing selected_files? Better: test RTT-aware ECT first!
        actor.schedule_pieces();
        let mut p1_reqs = 0usize;
        while let Ok(m) = wrx_fast.try_recv() {
            if matches!(m, WireMsg::Request { index: 0, .. }) {
                p1_reqs += 1;
            }
        }
        let mut p2_reqs = 0usize;
        while let Ok(m) = wrx_slow.try_recv() {
            if matches!(m, WireMsg::Request { index: 0, .. }) {
                p2_reqs += 1;
            }
        }
        // Lower-RTT peer 1 (20ms vs 250ms) should win piece 0 requests!
        assert!(p1_reqs > p2_reqs, "expected low-RTT peer to win piece 0, got p1={p1_reqs} p2={p2_reqs}");

        // 2. Timed-out chunk must send WireMsg::Cancel and set last_timeout.
        let stale = Instant::now() - Duration::from_secs(5);
        actor.peers.get_mut(&2).unwrap().in_flight.clear();
        actor.peers.get_mut(&2).unwrap().in_flight.insert((0, 0), stale);
        actor.peers.get_mut(&1).unwrap().in_flight.clear();
        let prev_ewma_p1 = actor.peers[&1].ewma_bps;
        actor.on_tick();

        // Peer 1 had empty in_flight -> EWMA preserved!
        assert_eq!(actor.peers[&1].ewma_bps, prev_ewma_p1);
        // Peer 2 had timed-out chunk (0, 0) -> WireMsg::Cancel emitted!
        let mut got_cancel = false;
        while let Ok(m) = wrx_slow.try_recv() {
            if matches!(m, WireMsg::Cancel { index: 0, begin: 0, .. }) {
                got_cancel = true;
            }
        }
        assert!(got_cancel, "expected WireMsg::Cancel on timed-out request");
        assert!(actor.peers[&2].last_timeout.is_some());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn test_early_interested_pause_requeue_min_rtt_cap_and_bad_peer_ban() {
        let base =
            std::env::temp_dir().join(format!("bitlab_opt2_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&base);

        let piece_len = 32 * 1024usize;
        let mut bw = BWriter::with_capacity(512);
        bw.start_dict();
        bw.push_str("files");
        bw.start_list();
        for idx in 0..2 {
            bw.start_dict();
            bw.push_str("length");
            bw.push_int(piece_len as i64);
            bw.push_str("path");
            bw.start_list();
            bw.push_str(&format!("ep{idx}.mkv"));
            bw.end();
            bw.end();
        }
        bw.end();
        bw.push_str("name");
        bw.push_str("season");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&vec![0x44u8; 2 * 20]);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let tracker = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let transport = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-OPT2TEST0001",
        )
        .await
        .unwrap();
        let deps = Arc::new(TorrentDeps {
            dht: None,
            tracker,
            transport,
            readahead: readahead.clone(),
            allow_private: true,
        });
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_inb_tx, inbound_rx) = mpsc::unbounded_channel();
        let (shut_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(TorrentShared {
            info_hash: meta.info_hash,
            save_dir: base.clone(),
            readahead,
            meta_slot: RwLock::new(None),
            meta_notify: Notify::new(),
            storage: RwLock::new(None),
            stats: RwLock::new(TorrentStats::default()),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(0),
            work_notify: Notify::new(),
            shutdown_tx: shut_tx,
        });
        let mut actor = TorrentActor::new(
            shared.clone(),
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            Vec::new(),
            Vec::new(),
            false,
        );

        // 1. Pre-metadata HaveAll immediately sends Interested so unchoke overlaps metadata fetch.
        let addr1: SocketAddr = "127.0.0.1:44001".parse().unwrap();
        let (wtx1, mut wrx1) = mpsc::unbounded_channel();
        actor.register_connected_peer(1, addr1, true, wtx1, false);
        actor.handle_wire_msg(1, WireMsg::HaveAll);
        assert!(actor.peers[&1].am_interested);
        let mut saw_interested = false;
        while let Ok(m) = wrx1.try_recv() {
            if matches!(m, WireMsg::Interested) {
                saw_interested = true;
            }
        }
        assert!(saw_interested, "expected immediate Interested before metadata arrives");

        // 2. Multi-file torrent must NOT start downloading file 0 before SelectFile is called.
        assert!(actor.try_apply_info_bytes(meta.info_bytes.clone()));
        assert!(actor.build_piece_selection(&meta).ranges.is_empty());

        // 3. Min-RTT cap prevents target_queue from snowballing when srtt_ms is bloated.
        {
            let p1 = actor.peers.get_mut(&1).unwrap();
            p1.peer_choking = false;
            p1.ewma_bps = 2 * 1024 * 1024; // 2 MB/s = 128 chunks/s
            p1.srtt_ms = 2000; // bloated full-queue elapsed time
            p1.min_rtt_ms = 50; // true network RTT
            p1.peer_reqq = 250;
        }
        actor.on_tick();
        assert!(
            actor.peers[&1].target_queue <= 64,
            "target_queue should stay bounded by min-RTT cap, got {}",
            actor.peers[&1].target_queue
        );

        // 4. Pause re-enqueues proven peers at the front of peer_queue so Unpause can reconnect.
        actor.handle_cmd(ActorCmd::Pause);
        assert!(actor.peers.is_empty());
        assert_eq!(actor.peer_queue.front(), Some(&addr1));

        // 5. Sole contributor to a corrupt piece is immediately dropped and banned.
        actor.paused = false;
        let bad_addr: SocketAddr = "127.0.0.1:44002".parse().unwrap();
        let (wtx2, _wrx2) = mpsc::unbounded_channel();
        actor.register_connected_peer(2, bad_addr, false, wtx2, false);
        let mut pb = PieceBuf::new(&meta, 0);
        pb.contributors.insert(2);
        actor.active_pieces.insert(0, pb);
        actor.handle_verified_piece_inner(0, Err(anyhow::anyhow!("sha1 mismatch")));
        assert!(!actor.peers.contains_key(&2));
        assert!(actor.peer_backoff.get(&bad_addr).is_some_and(|&t| t > Instant::now()));

        let _ = std::fs::remove_dir_all(&base);
    }
    #[tokio::test]
    async fn test_ramp_floor_tail_next_tier_and_urgent_preemption() {
        let base =
            std::env::temp_dir().join(format!("bitlab_ramp_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&base);

        let piece_len = 32 * 1024usize;
        let num_pieces = 24usize;
        let mut bw = BWriter::with_capacity(1024);
        bw.start_dict();
        bw.push_str("length");
        bw.push_int((piece_len * num_pieces) as i64);
        bw.push_str("name");
        bw.push_str("ramp.mkv");
        bw.push_str("piece length");
        bw.push_int(piece_len as i64);
        bw.push_str("pieces");
        bw.push_bytes(&vec![0x44u8; num_pieces * 20]);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(4 << 20));
        let st = TorrentStorage::open(base.clone(), meta.clone(), readahead.clone()).unwrap();

        let tracker = TrackerClient::new(reqwest::Client::new(), true)
            .await
            .unwrap();
        let transport = TransportManager::start(
            TransportConfig {
                listen_port: 0,
                bind_v4_only: true,
                enable_utp: false,
                allow_private: true,
                ..Default::default()
            },
            *b"-BL0001-RAMPTEST0001",
        )
        .await
        .unwrap();
        let deps = Arc::new(TorrentDeps {
            dht: None,
            tracker,
            transport,
            readahead: readahead.clone(),
            allow_private: true,
        });
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_inb_tx, inbound_rx) = mpsc::unbounded_channel();
        let (shut_tx, shutdown_rx) = watch::channel(false);
        let shared = Arc::new(TorrentShared {
            info_hash: meta.info_hash,
            save_dir: base.clone(),
            readahead,
            meta_slot: RwLock::new(Some(meta.clone())),
            meta_notify: Notify::new(),
            storage: RwLock::new(Some(st)),
            stats: RwLock::new(TorrentStats::default()),
            cursor_piece: AtomicUsize::new(0),
            wait_pieces: Mutex::new(HashMap::new()),
            active_readers: AtomicUsize::new(1),
            work_notify: Notify::new(),
            shutdown_tx: shut_tx,
        });
        let mut actor = TorrentActor::new(
            shared.clone(),
            deps,
            cmd_tx,
            cmd_rx,
            inbound_rx,
            shutdown_rx,
            Vec::new(),
            Vec::new(),
            false,
        );

        let (wtx1, mut wrx1) = mpsc::unbounded_channel();
        let (wtx2, mut wrx2) = mpsc::unbounded_channel();
        actor.register_connected_peer(1, "127.0.0.1:44001".parse().unwrap(), false, wtx1, false);
        actor.register_connected_peer(2, "127.0.0.1:44002".parse().unwrap(), false, wtx2, false);
        while wrx1.try_recv().is_ok() {}
        while wrx2.try_recv().is_ok() {}

        for cid in [1u64, 2] {
            let p = actor.peers.get_mut(&cid).unwrap();
            p.peer_choking = false;
            p.peer_bitfield.fill(true);
            p.have_count = num_pieces;
            p.is_seeder = true;
        }

        // 1. First chunk from a fast peer boosts target_queue to 32 and on_tick preserves it during PEER_RAMP_GRACE.
        {
            let p1 = actor.peers.get_mut(&1).unwrap();
            p1.in_flight.insert((0, 0), Instant::now() - Duration::from_millis(80));
            actor.active_pieces.insert(0, PieceBuf::new(&meta, 0));
        }
        actor.handle_piece_chunk(1, 0, 0, Bytes::from(vec![0xAAu8; 16_384]));
        assert!(actor.peers[&1].target_queue >= 32);
        actor.on_tick();
        assert!(
            actor.peers[&1].target_queue >= 32,
            "on_tick should not crush fast_boost during ramp grace, got {}",
            actor.peers[&1].target_queue
        );

        // 2. When peer 1 is completely full of Future requests (pieces 16..20) and a seek waits on piece 5,
        //    preempt_future_for_urgent cancels Future chunks and immediately dispatches piece 5.
        {
            actor.active_pieces.clear();
            let now = Instant::now();
            let p1 = actor.peers.get_mut(&1).unwrap();
            p1.in_flight.clear();
            p1.target_queue = 4;
            p1.ewma_bps = 10 * 1024 * 1024;
            for p_idx in 16..20usize {
                let mut pb = PieceBuf::new(&meta, p_idx);
                pb.chunk_inflight[0].push((1, now));
                actor.active_pieces.insert(p_idx, pb);
                p1.in_flight.insert((p_idx as u32, 0), now);
            }
            // Keep peer 2 choked so peer 1 is the only eligible peer.
            actor.peers.get_mut(&2).unwrap().peer_choking = true;
        }
        while wrx1.try_recv().is_ok() {}
        let _seek_wait = WaitPieceGuard::new(shared.clone(), 5);
        shared.cursor_piece.store(5, Ordering::Relaxed);
        actor.schedule_pieces();

        let mut cancelled_future = false;
        let mut requested_urgent = false;
        while let Ok(m) = wrx1.try_recv() {
            match m {
                WireMsg::Cancel { index, .. } if index >= 16 && index < 20 => {
                    cancelled_future = true;
                }
                WireMsg::Request { index: 5, .. } => {
                    requested_urgent = true;
                }
                _ => {}
            }
        }
        assert!(cancelled_future, "expected Future chunk cancellation for urgent seek");
        assert!(requested_urgent, "expected urgent seek piece 5 to be requested immediately");

        let _ = std::fs::remove_dir_all(&base);
    }
}
