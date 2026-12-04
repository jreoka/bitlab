use anyhow::{bail, Context, Result};
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, Notify};

use super::metainfo::TorrentMeta;

const HAVE_MAGIC: &[u8; 8] = b"BLHAVE01";
const MIN_RAM_CACHE_BYTES: usize = 8 * 1024 * 1024;
const MAX_RAM_CACHE_BYTES: usize = 512 * 1024 * 1024;

struct RamCache {
    pieces: HashMap<usize, (Bytes, u64)>,
    total_bytes: usize,
    seq: u64,
}

impl RamCache {
    fn new() -> Self {
        Self {
            pieces: HashMap::new(),
            total_bytes: 0,
            seq: 0,
        }
    }

    fn get(&mut self, piece: usize) -> Option<Bytes> {
        self.seq = self.seq.wrapping_add(1);
        let s = self.seq;
        if let Some((b, touched)) = self.pieces.get_mut(&piece) {
            *touched = s;
            return Some(b.clone());
        }
        None
    }

    fn insert(&mut self, piece: usize, data: Bytes, budget: usize, cursor_piece: usize, protect_pieces: usize) {
        self.seq = self.seq.wrapping_add(1);
        let s = self.seq;
        if let Some((old, touched)) = self.pieces.get_mut(&piece) {
            self.total_bytes = self.total_bytes.saturating_sub(old.len());
            self.total_bytes = self.total_bytes.saturating_add(data.len());
            *old = data;
            *touched = s;
        } else {
            self.total_bytes = self.total_bytes.saturating_add(data.len());
            self.pieces.insert(piece, (data, s));
        }

        while self.total_bytes > budget && self.pieces.len() > 2 {
            // Protect pieces inside active forward playback window first.
            let protect_end = cursor_piece.saturating_add(protect_pieces.max(32));
            let evict_key = self
                .pieces
                .iter()
                .filter(|(p, _)| **p != piece && (**p < cursor_piece || **p > protect_end))
                .min_by_key(|(_, (_, touched))| *touched)
                .map(|(p, _)| *p)
                .or_else(|| {
                    self.pieces
                        .iter()
                        .filter(|(p, _)| **p != piece)
                        .min_by_key(|(_, (_, touched))| *touched)
                        .map(|(p, _)| *p)
                });
            let Some(k) = evict_key else {
                break;
            };
            if let Some((removed, _)) = self.pieces.remove(&k) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.len());
            }
        }
    }
}

enum FlushCmd {
    WritePiece { piece: usize, data: Bytes },
    SaveHave,
    Sync(oneshot::Sender<()>),
    Shutdown,
}

pub struct TorrentStorage {
    save_dir: PathBuf,
    meta: Arc<TorrentMeta>,
    readahead: Arc<AtomicI64>,
    have: Mutex<Vec<bool>>,
    have_count_atomic: AtomicUsize,
    completed_selected_atomic: AtomicU64,
    selected_files: Mutex<HashSet<usize>>,
    ram: Mutex<RamCache>,
    read_files: Mutex<HashMap<usize, Arc<File>>>,
    in_flight_disk_pieces: Mutex<HashMap<usize, usize>>,
    piece_notify: Notify,
    flush_tx: mpsc::UnboundedSender<FlushCmd>,
    pending_writes: AtomicUsize,
    dirty_since_save: AtomicBool,
}

impl TorrentStorage {
    pub fn open(
        save_dir: PathBuf,
        meta: Arc<TorrentMeta>,
        readahead: Arc<AtomicI64>,
    ) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&save_dir).context("create torrent save dir")?;
        write_meta_if_missing(&save_dir, &meta.info_bytes);

        let num_pieces = meta.num_pieces();
        let initial_have = load_have_bitmap(&save_dir, num_pieces);
        let initial_have_count = initial_have.iter().filter(|&&b| b).count();
        let initial_completed = compute_completed_selected_bytes(&meta, &initial_have, &HashSet::new());
        let (flush_tx, flush_rx) = mpsc::unbounded_channel();

        let storage = Arc::new(Self {
            save_dir: save_dir.clone(),
            meta: meta.clone(),
            readahead,
            have: Mutex::new(initial_have),
            have_count_atomic: AtomicUsize::new(initial_have_count),
            completed_selected_atomic: AtomicU64::new(initial_completed),
            selected_files: Mutex::new(HashSet::new()),
            ram: Mutex::new(RamCache::new()),
            read_files: Mutex::new(HashMap::new()),
            in_flight_disk_pieces: Mutex::new(HashMap::new()),
            piece_notify: Notify::new(),
            flush_tx,
            pending_writes: AtomicUsize::new(0),
            dirty_since_save: AtomicBool::new(false),
        });

        let weak = Arc::downgrade(&storage);
        std::thread::Builder::new()
            .name("bt-disk-flush".into())
            .spawn(move || disk_flush_worker(weak, flush_rx))
            .context("spawn bt-disk-flush thread")?;

        Ok(storage)
    }

    pub fn meta(&self) -> &Arc<TorrentMeta> {
        &self.meta
    }

    pub fn select_file(&self, file_idx: usize) -> Result<()> {
        let Some(entry) = self.meta.file_infos.get(file_idx) else {
            bail!("file index {file_idx} out of bounds");
        };
        let mut sel = self.selected_files.lock().unwrap();
        let is_new = sel.insert(file_idx);
        if is_new {
            let mut h = self.have.lock().unwrap();
            if !entry.is_padding {
                let disk_path = self.save_dir.join(&entry.relative_filename);
                if !disk_path.exists() && entry.len > 0 {
                    // Ensure any pieces overlapping an uncreated file (e.g., boundary pieces
                    // previously verified for a sibling file) are fetched cleanly for this file.
                    if let Some(range) = self.meta.file_range_to_pieces(file_idx, 0, entry.len) {
                        let mut cleared = 0usize;
                        for p in range {
                            if p < h.len() && h[p] {
                                h[p] = false;
                                cleared += 1;
                            }
                        }
                        if cleared > 0 {
                            self.have_count_atomic.fetch_sub(cleared, Ordering::Relaxed);
                        }
                    }
                }
            }
            let recomputed = compute_completed_selected_bytes(&self.meta, &h, &sel);
            self.completed_selected_atomic.store(recomputed, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn have_piece(&self, piece: usize) -> bool {
        self.have.lock().unwrap().get(piece).copied().unwrap_or(false)
    }

    pub fn with_have<R>(&self, f: impl FnOnce(&[bool]) -> R) -> R {
        let h = self.have.lock().unwrap();
        f(&h)
    }

    pub fn have_count(&self) -> usize {
        self.have_count_atomic.load(Ordering::Relaxed)
    }

    pub fn is_complete(&self) -> bool {
        let n = self.meta.num_pieces();
        n > 0 && self.have_count_atomic.load(Ordering::Relaxed) == n
    }

    /// O(1) lock-free read of verified bytes across selected files.
    pub fn completed_selected_bytes(&self) -> u64 {
        self.completed_selected_atomic.load(Ordering::Relaxed)
    }

    pub fn have_bitfield_bytes(&self) -> Vec<u8> {
        let h = self.have.lock().unwrap();
        let mut out = vec![0u8; h.len().div_ceil(8)];
        for (i, &bit) in h.iter().enumerate() {
            if bit {
                out[i / 8] |= 1 << (7 - (i % 8));
            }
        }
        out
    }

    pub fn mark_verified_and_flush(&self, piece: usize, data: Bytes, cursor_piece: usize) {
        let budget = self.ram_budget();
        let ra = self.readahead.load(Ordering::Relaxed).max(8 << 20) as u64;
        let protect_pieces = (ra / self.meta.piece_length.max(1)).clamp(32, 256) as usize;
        {
            let mut ram = self.ram.lock().unwrap();
            ram.insert(piece, data.clone(), budget, cursor_piece, protect_pieces);
        }
        let newly_marked = {
            let mut h = self.have.lock().unwrap();
            if piece < h.len() && !h[piece] {
                h[piece] = true;
                true
            } else {
                false
            }
        };
        if newly_marked {
            self.have_count_atomic.fetch_add(1, Ordering::Relaxed);
            let sel = self.selected_files.lock().unwrap();
            let mut added = 0u64;
            for sl in self.meta.piece_to_file_slices(piece) {
                if sel.is_empty() || sel.contains(&sl.file_idx) {
                    added = added.saturating_add(sl.len as u64);
                }
            }
            if added > 0 {
                self.completed_selected_atomic.fetch_add(added, Ordering::Relaxed);
            }
        }
        self.dirty_since_save.store(true, Ordering::Relaxed);
        self.piece_notify.notify_waiters();
        {
            let mut inflight = self.in_flight_disk_pieces.lock().unwrap();
            *inflight.entry(piece).or_insert(0) += 1;
        }
        self.pending_writes.fetch_add(1, Ordering::Release);
        if self.flush_tx.send(FlushCmd::WritePiece { piece, data }).is_err() {
            self.pending_writes.fetch_sub(1, Ordering::AcqRel);
            let mut inflight = self.in_flight_disk_pieces.lock().unwrap();
            if let Some(c) = inflight.get_mut(&piece) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    inflight.remove(&piece);
                }
            }
        }
    }

    /// Synchronous zero-copy fast path for verified pieces already hot in RAM.
    pub fn try_read_ram_slice(&self, piece: usize, offset: usize, len: usize) -> Option<Bytes> {
        if len == 0 {
            return Some(Bytes::new());
        }
        let plen = self.meta.piece_len(piece) as usize;
        if offset.saturating_add(len) > plen {
            return None;
        }
        if !self.have_piece(piece) {
            return None;
        }
        let full = self.ram.lock().unwrap().get(piece)?;
        if offset + len <= full.len() {
            Some(full.slice(offset..offset + len))
        } else {
            None
        }
    }

    pub async fn wait_piece(&self, piece: usize, cancel: &mut watch::Receiver<bool>) -> bool {
        loop {
            let notified = self.piece_notify.notified();
            if self.have_piece(piece) {
                return true;
            }
            if *cancel.borrow() {
                return false;
            }
            tokio::select! {
                _ = notified => {}
                _ = cancel.changed() => {
                    if *cancel.borrow() {
                        return false;
                    }
                }
            }
        }
    }

    pub async fn read_piece_slice(&self, piece: usize, offset: usize, len: usize) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let plen = self.meta.piece_len(piece) as usize;
        if offset.saturating_add(len) > plen {
            bail!("piece {piece} slice {offset}+{len} out of bounds ({plen})");
        }

        if let Some(full) = self.ram.lock().unwrap().get(piece) {
            if offset + len <= full.len() {
                return Ok(full.slice(offset..offset + len));
            }
        }

        // Only stall on disk flush if THIS specific piece is still queued in the flush worker.
        // Evicted pieces already on disk (e.g. backward seeks) read immediately without waiting
        // behind unrelated forward writes.
        let piece_pending = self.in_flight_disk_pieces.lock().unwrap().contains_key(&piece);
        if piece_pending {
            self.flush_pending().await;
        }

        let meta = self.meta.clone();
        let save_dir = self.save_dir.clone();
        let selected: HashSet<usize> = self.selected_files.lock().unwrap().clone();
        // Prepare or reuse cached read-only Arc<File> descriptors for slices overlapping this piece.
        let req_end = offset + len;
        let mut slice_handles: Vec<(usize, usize, u64, Arc<File>)> = Vec::new();
        for sl in meta.piece_to_file_slices(piece) {
            let sl_start = sl.piece_offset;
            let sl_end = sl.piece_offset + sl.len;
            let ov_start = sl_start.max(offset);
            let ov_end = sl_end.min(req_end);
            if ov_start >= ov_end {
                continue;
            }
            let entry = &meta.file_infos[sl.file_idx];
            if entry.is_padding || (!selected.is_empty() && !selected.contains(&sl.file_idx)) {
                continue;
            }
            let file_pos = sl.file_offset + (ov_start - sl_start) as u64;
            let f = self.get_or_open_read_file(sl.file_idx, &save_dir, &entry.relative_filename)?;
            slice_handles.push((ov_start - offset, ov_end - offset, file_pos, f));
        }

        tokio::task::spawn_blocking(move || {
            let mut out = BytesMut::with_capacity(len);
            out.resize(len, 0);
            for (dst_start, dst_end, file_pos, file) in slice_handles {
                read_exact_at(&file, file_pos, &mut out[dst_start..dst_end])?;
            }
            Ok(out.freeze())
        })
        .await
        .context("disk read task panicked")?
    }

    fn get_or_open_read_file(
        &self,
        file_idx: usize,
        save_dir: &Path,
        rel_path: &Path,
    ) -> Result<Arc<File>> {
        if let Some(f) = self.read_files.lock().unwrap().get(&file_idx).cloned() {
            return Ok(f);
        }
        let path = save_dir.join(rel_path);
        let file = Arc::new(File::open(&path).with_context(|| format!("open {}", path.display()))?);
        self.read_files.lock().unwrap().insert(file_idx, file.clone());
        Ok(file)
    }

    pub fn save_fastresume_now(&self) {
        let _ = self.flush_tx.send(FlushCmd::SaveHave);
    }

    pub async fn flush_pending(&self) {
        let (tx, rx) = oneshot::channel();
        if self.flush_tx.send(FlushCmd::Sync(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    fn ram_budget(&self) -> usize {
        let ra = self.readahead.load(Ordering::Relaxed).max(0) as usize;
        // Double the readahead window for verified backward+forward cache, within bounds.
        (ra.saturating_mul(2)).clamp(MIN_RAM_CACHE_BYTES, MAX_RAM_CACHE_BYTES)
    }
}

impl Drop for TorrentStorage {
    fn drop(&mut self) {
        let _ = self.flush_tx.send(FlushCmd::SaveHave);
        let _ = self.flush_tx.send(FlushCmd::Shutdown);
    }
}

fn compute_completed_selected_bytes(
    meta: &TorrentMeta,
    have: &[bool],
    selected: &HashSet<usize>,
) -> u64 {
    let mut total = 0u64;
    for (p, &ok) in have.iter().enumerate() {
        if !ok {
            continue;
        }
        for sl in meta.piece_to_file_slices(p) {
            if selected.is_empty() || selected.contains(&sl.file_idx) {
                total = total.saturating_add(sl.len as u64);
            }
        }
    }
    total
}

fn disk_flush_worker(weak: std::sync::Weak<TorrentStorage>, mut rx: mpsc::UnboundedReceiver<FlushCmd>) {
    let mut open_files: HashMap<usize, File> = HashMap::new();
    let mut writes_since_save = 0usize;
    let mut last_save = Instant::now();

    while let Some(cmd) = rx.blocking_recv() {
        let Some(st) = weak.upgrade() else {
            break;
        };
        match cmd {
            FlushCmd::WritePiece { piece, data } => {
                if let Err(e) = write_piece_slices(&st, &mut open_files, piece, &data) {
                    tracing::warn!("disk write piece {piece} failed: {e}");
                } else {
                    writes_since_save += 1;
                }
                {
                    let mut inflight = st.in_flight_disk_pieces.lock().unwrap();
                    if let Some(c) = inflight.get_mut(&piece) {
                        *c = c.saturating_sub(1);
                        if *c == 0 {
                            inflight.remove(&piece);
                        }
                    }
                }
                st.pending_writes.fetch_sub(1, Ordering::AcqRel);
                if writes_since_save >= 16 || last_save.elapsed() >= Duration::from_secs(1) {
                    persist_have_bitmap(&st);
                    writes_since_save = 0;
                    last_save = Instant::now();
                }
            }
            FlushCmd::SaveHave => {
                if st.dirty_since_save.swap(false, Ordering::Relaxed) {
                    persist_have_bitmap(&st);
                    writes_since_save = 0;
                    last_save = Instant::now();
                }
            }
            FlushCmd::Sync(tx) => {
                // Pending WritePiece commands ahead in this channel already flushed to the OS
                // page cache via write_all; skip hardware fsync barriers so reads don't stall.
                if st.dirty_since_save.swap(false, Ordering::Relaxed) {
                    persist_have_bitmap(&st);
                }
                let _ = tx.send(());
            }
            FlushCmd::Shutdown => {
                persist_have_bitmap(&st);
                break;
            }
        }
    }
}

fn write_piece_slices(
    st: &TorrentStorage,
    open_files: &mut HashMap<usize, File>,
    piece: usize,
    data: &[u8],
) -> Result<()> {
    let selected = st.selected_files.lock().unwrap().clone();
    for sl in st.meta.piece_to_file_slices(piece) {
        let entry = &st.meta.file_infos[sl.file_idx];
        if entry.is_padding {
            continue;
        }
        if !selected.is_empty() && !selected.contains(&sl.file_idx) {
            continue;
        }
        let end = sl.piece_offset.saturating_add(sl.len);
        if end > data.len() {
            bail!("piece {piece} slice out of bounds");
        }
        let file = get_or_open_sparse_file(st, open_files, sl.file_idx)?;
        file.seek(SeekFrom::Start(sl.file_offset))?;
        file.write_all(&data[sl.piece_offset..end])?;
    }
    Ok(())
}

fn get_or_open_sparse_file<'a>(
    st: &TorrentStorage,
    open_files: &'a mut HashMap<usize, File>,
    file_idx: usize,
) -> Result<&'a mut File> {
    if let std::collections::hash_map::Entry::Vacant(e) = open_files.entry(file_idx) {
        let entry = &st.meta.file_infos[file_idx];
        let full = st.save_dir.join(&entry.relative_filename);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let existed = full.exists();
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&full)
            .with_context(|| format!("open sparse file {}", full.display()))?;
        #[cfg(windows)]
        mark_sparse_windows(&file);
        if !existed || file.metadata().map(|m| m.len()).unwrap_or(0) != entry.len {
            file.set_len(entry.len)?;
        }
        e.insert(file);
    }
    Ok(open_files.get_mut(&file_idx).unwrap())
}

#[cfg(windows)]
fn mark_sparse_windows(file: &File) {
    use std::os::windows::io::AsRawHandle;
    const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;
    #[link(name = "kernel32")]
    extern "system" {
        fn DeviceIoControl(
            h_device: *mut std::ffi::c_void,
            dw_io_control_code: u32,
            lp_in_buffer: *const std::ffi::c_void,
            n_in_buffer_size: u32,
            lp_out_buffer: *mut std::ffi::c_void,
            n_out_buffer_size: u32,
            lp_bytes_returned: *mut u32,
            lp_overlapped: *mut std::ffi::c_void,
        ) -> i32;
    }
    let mut returned: u32 = 0;
    unsafe {
        let _ = DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        );
    }
}

#[cfg(unix)]
fn read_exact_at(file: &File, mut offset: u64, mut dst: &mut [u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    while !dst.is_empty() {
        let n = file.read_at(dst, offset)?;
        if n == 0 {
            bail!("unexpected EOF reading piece slice");
        }
        offset += n as u64;
        dst = &mut dst[n..];
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut offset: u64, mut dst: &mut [u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !dst.is_empty() {
        let n = file.seek_read(dst, offset)?;
        if n == 0 {
            bail!("unexpected EOF reading piece slice");
        }
        offset += n as u64;
        dst = &mut dst[n..];
    }
    Ok(())
}

pub fn write_meta_if_missing(save_dir: &Path, info_bytes: &[u8]) {
    let p = save_dir.join(".bitlab_meta");
    if p.exists() {
        return;
    }
    let _ = std::fs::create_dir_all(save_dir);
    let tmp = save_dir.join(".bitlab_meta.tmp");
    if std::fs::write(&tmp, info_bytes).is_ok() {
        let _ = std::fs::rename(&tmp, p);
    }
}

pub fn read_saved_meta(save_dir: &Path) -> Option<Bytes> {
    let bytes = std::fs::read(save_dir.join(".bitlab_meta")).ok()?;
    Some(Bytes::from(bytes))
}

fn load_have_bitmap(save_dir: &Path, num_pieces: usize) -> Vec<bool> {
    let mut out = vec![false; num_pieces];
    let Ok(bytes) = std::fs::read(save_dir.join(".bitlab_have")) else {
        return out;
    };
    let expected_len = 8 + 4 + num_pieces.div_ceil(8);
    if bytes.len() != expected_len || &bytes[..8] != HAVE_MAGIC {
        return out;
    }
    let stored_n = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
    if stored_n != num_pieces {
        return out;
    }
    let bits = &bytes[12..];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = (bits[i / 8] & (1 << (7 - (i % 8)))) != 0;
    }
    out
}

fn persist_have_bitmap(st: &TorrentStorage) {
    let num_pieces = st.meta.num_pieces();
    let bitfield = st.have_bitfield_bytes();
    let mut buf = Vec::with_capacity(12 + bitfield.len());
    buf.extend_from_slice(HAVE_MAGIC);
    buf.extend_from_slice(&(num_pieces as u32).to_be_bytes());
    buf.extend_from_slice(&bitfield);
    let tmp = st.save_dir.join(".bitlab_have.tmp");
    let dst = st.save_dir.join(".bitlab_have");
    if std::fs::write(&tmp, &buf).is_ok() {
        let _ = std::fs::rename(&tmp, dst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bt::bencode::BWriter;
    use sha1::{Digest, Sha1};

    #[tokio::test]
    async fn test_sparse_selected_only_and_ram_eviction_fallback() {
        let dir = std::env::temp_dir().join(format!("bitlab_st_test_{}", rand::random::<u32>()));
        let _ = std::fs::create_dir_all(&dir);

        // Two 20KB files with 32KB pieces => boundary piece 0 spans file 0 (last 12KB) & file 1 (first 12KB).
        let p0 = vec![0xAAu8; 32 * 1024];
        let p1 = vec![0xBBu8; 8 * 1024];
        let mut pieces_cat = Vec::new();
        pieces_cat.extend_from_slice(&Sha1::digest(&p0));
        pieces_cat.extend_from_slice(&Sha1::digest(&p1));

        let mut bw = BWriter::with_capacity(256);
        bw.start_dict();
        bw.push_str("files");
        bw.start_list();
        for (idx, len) in [(20 * 1024i64), (20 * 1024i64)].iter().enumerate() {
            bw.start_dict();
            bw.push_str("length");
            bw.push_int(*len);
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
        bw.push_int(32 * 1024);
        bw.push_str("pieces");
        bw.push_bytes(&pieces_cat);
        bw.end();

        let meta = Arc::new(TorrentMeta::from_info_bytes(Bytes::from(bw.finish()), None).unwrap());
        let readahead = Arc::new(AtomicI64::new(1 << 20));
        let st = TorrentStorage::open(dir.clone(), meta.clone(), readahead).unwrap();

        // Only select file 0.
        st.select_file(0).unwrap();
        assert_eq!(st.completed_selected_bytes(), 0);
        st.mark_verified_and_flush(0, Bytes::from(p0.clone()), 0);
        assert_eq!(st.completed_selected_bytes(), 20 * 1024);
        st.flush_pending().await;

        assert!(dir.join("pack/ep0.bin").exists());
        assert!(!dir.join("pack/ep1.bin").exists());

        // Clear RAM cache manually to exercise disk fallback pread + cached read handle.
        st.ram.lock().unwrap().pieces.clear();
        let slice = st.read_piece_slice(0, 1024, 2048).await.unwrap();
        assert_eq!(slice.as_ref(), &vec![0xAAu8; 2048][..]);
        assert!(st.read_files.lock().unwrap().contains_key(&0));

        // Reopen fastresume and check selecting unselected ep1 invalidates boundary piece 0 cleanly.
        drop(st);
        let st2 = TorrentStorage::open(dir.clone(), meta, Arc::new(AtomicI64::new(1 << 20))).unwrap();
        assert!(st2.have_piece(0));
        assert_eq!(st2.have_count(), 1);
        st2.select_file(1).unwrap();
        assert!(!st2.have_piece(0));
        assert_eq!(st2.have_count(), 0);
        assert_eq!(st2.completed_selected_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
