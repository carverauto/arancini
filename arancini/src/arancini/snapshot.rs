use super::*;

mod sidecar;

const SNAPSHOT_RESTORE_REPLY_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_RESTORE_KV_GET_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_RESTORE_OBJECT_GET_TIMEOUT: Duration = Duration::from_secs(5);
const SNAPSHOT_RESTORE_OBJECT_READ_TIMEOUT: Duration = Duration::from_secs(10);
type SnapshotFlavor = mpsc::Array<SnapshotCommand>;
type SnapshotTx = crossfire::MAsyncTx<SnapshotFlavor>;
type SnapshotRx = crossfire::AsyncRx<SnapshotFlavor>;

#[derive(Debug)]
pub(super) enum SnapshotCommand {
    Persist {
        worker_id: usize,
        payload: Vec<u8>,
    },
    Restore {
        worker_id: usize,
        reply: oneshot::Sender<std::result::Result<Option<Vec<u8>>, String>>,
    },
}

#[derive(Debug, Clone)]
pub(super) struct SnapshotBridge {
    tx: SnapshotTx,
}

impl SnapshotBridge {
    pub(super) fn start(cfg: CurationConfig, nats: NatsConfig) -> Result<Self> {
        let (bridge, rx) = Self::bounded(cfg.snapshot_sidecar_buffer_size);
        sidecar::spawn_snapshot_sidecar_thread(rx, cfg, nats)?;
        Ok(bridge)
    }

    pub(super) fn bounded(size: usize) -> (Self, SnapshotRx) {
        let (tx, rx) = mpsc::bounded_async(size);
        (Self { tx }, rx)
    }

    async fn enqueue_persist(&self, worker_id: usize, payload: Vec<u8>) -> Result<()> {
        self.tx
            .send(SnapshotCommand::Persist { worker_id, payload })
            .await
            .map_err(|err| anyhow::anyhow!("failed to enqueue shard snapshot persist: {}", err))?;
        if let Some(capacity) = self.tx.capacity() {
            gauge!("risotto_arancini_snapshot_queue_fill_ratio")
                .set(self.tx.len() as f64 / capacity as f64);
        }
        gauge!("risotto_arancini_snapshot_queue_depth").set(self.tx.len() as f64);
        Ok(())
    }

    async fn restore(&self, worker_id: usize) -> Result<Option<Vec<u8>>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SnapshotCommand::Restore {
                worker_id,
                reply: reply_tx,
            })
            .await
            .map_err(|err| anyhow::anyhow!("failed to enqueue shard snapshot restore: {}", err))?;
        if let Some(capacity) = self.tx.capacity() {
            gauge!("risotto_arancini_snapshot_queue_fill_ratio")
                .set(self.tx.len() as f64 / capacity as f64);
        }
        gauge!("risotto_arancini_snapshot_queue_depth").set(self.tx.len() as f64);
        match monoio::time::timeout(SNAPSHOT_RESTORE_REPLY_TIMEOUT, reply_rx).await {
            Ok(Ok(Ok(payload))) => Ok(payload),
            Ok(Ok(Err(err))) => Err(anyhow::anyhow!("{}", err)),
            Ok(Err(err)) => Err(anyhow::anyhow!(
                "failed waiting for snapshot restore response: {}",
                err
            )),
            Err(_) => {
                warn!(
                    "timed out waiting for snapshot restore response for worker {} after {:?}; continuing without snapshot",
                    worker_id, SNAPSHOT_RESTORE_REPLY_TIMEOUT
                );
                Ok(None)
            }
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct SnapshotManifest {
    object_name: String,
    updated_unix_ms: i64,
    payload_size_bytes: usize,
    format_version: u8,
}

struct BytesAsyncReader {
    data: Bytes,
    pos: usize,
}

impl BytesAsyncReader {
    fn new(data: Bytes) -> Self {
        Self { data, pos: 0 }
    }
}

impl AsyncRead for BytesAsyncReader {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.pos >= self.data.len() {
            return std::task::Poll::Ready(Ok(()));
        }
        let remaining = &self.data[self.pos..];
        let to_copy = remaining.len().min(buf.remaining());
        if to_copy == 0 {
            return std::task::Poll::Ready(Ok(()));
        }

        buf.put_slice(&remaining[..to_copy]);
        self.pos += to_copy;
        std::task::Poll::Ready(Ok(()))
    }
}

fn worker_snapshot_path(base_path: &str, worker_id: usize) -> String {
    format!("{}.v2.worker-{}.bin", base_path, worker_id)
}

fn worker_snapshot_manifest_key(worker_id: usize) -> String {
    format!("v2-worker-{}", worker_id)
}

fn worker_snapshot_object_name(worker_id: usize) -> String {
    format!("v2-worker-{}-latest", worker_id)
}

fn install_restored_store(
    shard: &WorkerShardState,
    worker_id: usize,
    source: &str,
    store: MemoryStore,
) -> Result<()> {
    let peers = store.get_peers();
    let mut counts: HashMap<(IpAddr, IpAddr), usize> = HashMap::new();
    for (router_addr, peer) in &peers {
        let updates = store.get_updates_by_peer(router_addr, peer);
        *counts.entry((*router_addr, peer.peer_addr)).or_default() += updates.len();
    }
    for ((router_addr, peer_addr), count) in counts {
        gauge!(
            "risotto_state_updates",
            "router" => router_addr.to_string(),
            "peer" => peer_addr.to_string()
        )
        .set(count as f64);
    }

    let mut state = lock_worker_shard(shard)?;
    state.store = store;
    info!(
        "arancini worker {} restored shard snapshot from {} ({} peers)",
        worker_id,
        source,
        peers.len()
    );
    Ok(())
}

pub(super) async fn load_worker_shard_snapshot_local(
    shard: &WorkerShardState,
    worker_id: usize,
    cfg: &CurationConfig,
) {
    let state_path = worker_snapshot_path(&cfg.state_path, worker_id);
    match monoio::fs::read(&state_path).await {
        Ok(encoded) => match postcard::from_bytes::<MemoryStore>(&encoded) {
            Ok(store) => {
                if let Err(err) = install_restored_store(shard, worker_id, &state_path, store) {
                    error!(
                        "arancini worker {} failed to apply local snapshot {}: {}",
                        worker_id, state_path, err
                    );
                }
            }
            Err(err) => {
                error!(
                    "arancini worker {} failed to deserialize snapshot {}: {}",
                    worker_id, state_path, err
                );
                let backup_path = format!(
                    "{}.corrupted-{}",
                    state_path,
                    chrono::Utc::now().timestamp()
                );
                warn!(
                    "arancini worker {} renaming corrupted snapshot to {}",
                    worker_id, backup_path
                );
                if let Err(rename_err) = std::fs::rename(&state_path, backup_path) {
                    warn!(
                        "arancini worker {} failed to rename corrupted snapshot {}: {}",
                        worker_id, state_path, rename_err
                    );
                }
            }
        },
        Err(err) => {
            if err.kind() == std::io::ErrorKind::NotFound {
                info!(
                    "arancini worker {} snapshot {} not found; starting empty",
                    worker_id, state_path
                );
            } else {
                warn!(
                    "arancini worker {} failed to read snapshot {}: {}",
                    worker_id, state_path, err
                );
            }
        }
    }
}

pub(super) async fn load_worker_shard_snapshot_nats(
    shard: &WorkerShardState,
    worker_id: usize,
    bridge: &SnapshotBridge,
) {
    match bridge.restore(worker_id).await {
        Ok(Some(encoded)) => match postcard::from_bytes::<MemoryStore>(&encoded) {
            Ok(store) => {
                let source = format!(
                    "nats:{}:{}",
                    "manifest",
                    worker_snapshot_manifest_key(worker_id)
                );
                if let Err(err) = install_restored_store(shard, worker_id, &source, store) {
                    error!(
                        "arancini worker {} failed to apply NATS snapshot: {}",
                        worker_id, err
                    );
                }
            }
            Err(err) => {
                error!(
                    "arancini worker {} failed to deserialize NATS snapshot payload: {}",
                    worker_id, err
                );
            }
        },
        Ok(None) => {
            info!(
                "arancini worker {} has no NATS snapshot manifest; starting empty",
                worker_id
            );
        }
        Err(err) => {
            warn!(
                "arancini worker {} failed to restore from NATS snapshot backend: {}",
                worker_id, err
            );
        }
    }
}

async fn dump_worker_shard_snapshot_local(
    shard: &WorkerShardState,
    worker_id: usize,
    cfg: &CurationConfig,
) -> Result<()> {
    let state_path = worker_snapshot_path(&cfg.state_path, worker_id);
    let temp_path = format!("{}.tmp", state_path);
    let parent_dir = std::path::Path::new(&state_path).parent();
    if let Some(parent_dir) = parent_dir
        && !parent_dir.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent_dir).map_err(|err| {
            anyhow::anyhow!(
                "arancini worker {} failed to create snapshot dir {}: {}",
                worker_id,
                parent_dir.display(),
                err
            )
        })?;
    }

    let snapshot_store = {
        let state = lock_worker_shard(shard)?;
        state.store.clone()
    };
    let encoded = postcard::to_allocvec(&snapshot_store).map_err(|err| {
        anyhow::anyhow!(
            "arancini worker {} failed to serialize shard snapshot {}: {}",
            worker_id,
            state_path,
            err
        )
    })?;

    let file = File::create(&temp_path).await.map_err(|err| {
        anyhow::anyhow!(
            "arancini worker {} failed to create snapshot temp file {}: {}",
            worker_id,
            temp_path,
            err
        )
    })?;
    let (write_res, _) = file.write_all_at(encoded, 0).await;
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&temp_path);
        anyhow::bail!(
            "arancini worker {} failed to write snapshot {}: {}",
            worker_id,
            temp_path,
            err
        );
    }
    if let Err(err) = file.sync_all().await {
        let _ = std::fs::remove_file(&temp_path);
        anyhow::bail!(
            "arancini worker {} failed to sync snapshot {}: {}",
            worker_id,
            temp_path,
            err
        );
    }

    std::fs::rename(&temp_path, &state_path).map_err(|err| {
        let _ = std::fs::remove_file(&temp_path);
        anyhow::anyhow!(
            "arancini worker {} failed to rename snapshot {} to {}: {}",
            worker_id,
            temp_path,
            state_path,
            err
        )
    })?;

    Ok(())
}

async fn dump_worker_shard_snapshot_nats(
    shard: &WorkerShardState,
    worker_id: usize,
    bridge: &SnapshotBridge,
) -> Result<()> {
    let snapshot_store = {
        let state = lock_worker_shard(shard)?;
        state.store.clone()
    };
    let encoded = postcard::to_allocvec(&snapshot_store).map_err(|err| {
        anyhow::anyhow!(
            "arancini worker {} failed to serialize shard snapshot for NATS backend: {}",
            worker_id,
            err
        )
    })?;
    bridge.enqueue_persist(worker_id, encoded).await?;
    Ok(())
}

pub(super) async fn worker_snapshot_loop_local(
    worker_id: usize,
    shard: WorkerShardState,
    cfg: CurationConfig,
) {
    let worker_label = worker_id.to_string();
    let interval_secs = cfg.state_save_interval.max(1);
    loop {
        sleep(Duration::from_secs(interval_secs)).await;
        let start = Instant::now();
        match dump_worker_shard_snapshot_local(&shard, worker_id, &cfg).await {
            Ok(()) => {
                counter!("risotto_state_dump_total").increment(1);
                let elapsed = start.elapsed().as_secs_f64();
                histogram!("risotto_state_dump_duration_seconds").record(elapsed);
                histogram!("risotto_arancini_snapshot_duration_seconds", "worker" => worker_label.clone())
                    .record(elapsed);
                trace!(
                    "arancini worker {} persisted shard snapshot to {}",
                    worker_id,
                    worker_snapshot_path(&cfg.state_path, worker_id)
                );
            }
            Err(err) => {
                error!(
                    "arancini worker {} failed to persist shard snapshot: {}",
                    worker_id, err
                );
            }
        }
    }
}

pub(super) async fn worker_snapshot_loop_nats(
    worker_id: usize,
    shard: WorkerShardState,
    cfg: CurationConfig,
    bridge: SnapshotBridge,
) {
    let worker_label = worker_id.to_string();
    let interval_secs = cfg.state_save_interval.max(1);
    loop {
        sleep(Duration::from_secs(interval_secs)).await;
        let start = Instant::now();
        match dump_worker_shard_snapshot_nats(&shard, worker_id, &bridge).await {
            Ok(()) => {
                counter!("risotto_state_dump_total").increment(1);
                let elapsed = start.elapsed().as_secs_f64();
                histogram!("risotto_state_dump_duration_seconds").record(elapsed);
                histogram!("risotto_arancini_snapshot_duration_seconds", "worker" => worker_label.clone())
                    .record(elapsed);
                trace!(
                    "arancini worker {} enqueued shard snapshot to NATS backend",
                    worker_id
                );
            }
            Err(err) => {
                error!(
                    "arancini worker {} failed to enqueue NATS shard snapshot: {}",
                    worker_id, err
                );
            }
        }
    }
}
