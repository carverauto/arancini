use anyhow::Result;
use arancini_lib::sender::UpdateSender;
use arancini_lib::session::RouteSession;
use arancini_lib::state::{State, synthesize_withdraw_update};
use arancini_lib::state_store::memory::MemoryStore;
use arancini_lib::state_store::store::StateStore;
use arancini_lib::update::{Update, UpdateMetadata, decode_updates, new_metadata};
use async_nats::jetstream;
use bgpkit_parser::bmp::messages::{PeerDownNotification, RouteMonitoring};
use bgpkit_parser::parser::bmp::messages::BmpMessageBody;
use bytes::Bytes;
use bytes::BytesMut;
use crossfire::mpsc;
use crossfire::{AsyncRxTrait, AsyncTxTrait};
use metrics::counter;
use metrics::gauge;
use metrics::histogram;
use monoio::fs::File;
use monoio::io::AsyncReadRent;
use monoio::net::{ListenerOpts, TcpListener, TcpStream};
use monoio::time::sleep;
use monoio::{FusionDriver, RuntimeBuilder};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::sync::oneshot;
use tracing::{debug, error, info, trace, warn};

use crate::config::{AppConfig, BMPConfig, CurationConfig, NatsConfig, SnapshotBackend};

mod owner;
mod routes;
mod snapshot;
#[cfg(test)]
mod tests;

use owner::{SessionOwnerGuard, SessionOwnerRegistry};
use routes::process_bmp_message_shard;
use snapshot::{
    SnapshotBridge, load_worker_shard_snapshot_local, load_worker_shard_snapshot_nats,
    worker_snapshot_loop_local, worker_snapshot_loop_nats,
};

const BMP_COMMON_HEADER_LEN: usize = 6;
const BMP_MAX_MESSAGE_TYPE: u8 = 6;
type WorkerShardState = Arc<Mutex<State<MemoryStore>>>;

fn lock_worker_shard(
    shard: &WorkerShardState,
) -> Result<std::sync::MutexGuard<'_, State<MemoryStore>>> {
    shard
        .lock()
        .map_err(|_| anyhow::anyhow!("worker shard state lock poisoned"))
}

#[derive(Debug, Default)]
struct IngestAllocationStats {
    slot_growth_events: u64,
    frame_buffer_growth_events: u64,
}

impl IngestAllocationStats {
    fn record_slot_growth(&mut self) {
        self.slot_growth_events += 1;
        counter!("risotto_arancini_ingest_slot_growth_total").increment(1);
    }

    fn record_frame_buffer_growth(&mut self) {
        self.frame_buffer_growth_events += 1;
        counter!("risotto_arancini_ingest_frame_buffer_growth_total").increment(1);
    }
}

struct FixedSlotRing {
    slots: Vec<Vec<u8>>,
    slot_size: usize,
    next: usize,
}

impl FixedSlotRing {
    fn new(slot_count: usize, slot_size: usize) -> Result<Self> {
        if slot_count == 0 {
            anyhow::bail!("arancini fixed slot count must be greater than 0");
        }
        if slot_size < BMP_COMMON_HEADER_LEN {
            anyhow::bail!(
                "arancini fixed slot size {} must be at least BMP common header length {}",
                slot_size,
                BMP_COMMON_HEADER_LEN
            );
        }

        let mut slots = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            slots.push(Vec::with_capacity(slot_size));
        }

        Ok(Self {
            slots,
            slot_size,
            next: 0,
        })
    }

    fn checkout(&mut self, stats: &mut IngestAllocationStats) -> (usize, Vec<u8>) {
        let idx = self.next;
        self.next = (self.next + 1) % self.slots.len();
        let mut slot = std::mem::take(&mut self.slots[idx]);
        if slot.capacity() < self.slot_size {
            let before = slot.capacity();
            slot.reserve(self.slot_size - slot.capacity());
            if slot.capacity() > before {
                stats.record_slot_growth();
            }
        }
        slot.clear();
        (idx, slot)
    }

    fn checkin(&mut self, idx: usize, mut slot: Vec<u8>, stats: &mut IngestAllocationStats) {
        if slot.capacity() < self.slot_size {
            let before = slot.capacity();
            slot.reserve(self.slot_size - slot.capacity());
            if slot.capacity() > before {
                stats.record_slot_growth();
            }
        }
        slot.clear();
        self.slots[idx] = slot;
    }
}

fn append_frame_chunk(
    frame_buffer: &mut BytesMut,
    chunk: &[u8],
    stats: &mut IngestAllocationStats,
) {
    let remaining = frame_buffer.capacity().saturating_sub(frame_buffer.len());
    if remaining < chunk.len() {
        let before = frame_buffer.capacity();
        frame_buffer.reserve(chunk.len() - remaining);
        if frame_buffer.capacity() > before {
            stats.record_frame_buffer_growth();
        }
    }
    frame_buffer.extend_from_slice(chunk);
}

fn next_packet_length(
    frame_buffer: &BytesMut,
    socket: SocketAddr,
    max_frame_size: usize,
) -> Result<Option<usize>> {
    if frame_buffer.len() < BMP_COMMON_HEADER_LEN {
        return Ok(None);
    }

    let message_version = frame_buffer[0];
    if message_version != 3 {
        anyhow::bail!("{}: unsupported BMP version {}", socket, message_version);
    }

    let packet_length = u32::from_be_bytes(
        frame_buffer[1..5]
            .try_into()
            .expect("BMP header length slice should be 4 bytes"),
    ) as usize;
    if packet_length < BMP_COMMON_HEADER_LEN {
        anyhow::bail!("{}: invalid BMP packet length {}", socket, packet_length);
    }
    if packet_length > max_frame_size {
        anyhow::bail!(
            "{}: BMP packet length {} exceeds configured max {}",
            socket,
            packet_length,
            max_frame_size
        );
    }

    let message_type = frame_buffer[5];
    if message_type > BMP_MAX_MESSAGE_TYPE {
        anyhow::bail!("{}: unsupported BMP message type {}", socket, message_type);
    }

    if frame_buffer.len() < packet_length {
        return Ok(None);
    }

    Ok(Some(packet_length))
}

pub fn spawn_workers<S: UpdateSender>(cfg: Arc<AppConfig>, tx: S) -> Result<()> {
    let workers = cfg.runtime.arancini_workers;
    if workers == 0 {
        anyhow::bail!("arancini runtime requires at least one worker thread");
    }
    let bmp_config = cfg.bmp.clone();
    let curation_cfg = cfg.curation.clone();
    let nats_cfg = cfg.nats.clone();
    let ownership = SessionOwnerRegistry::default();
    let snapshot_bridge =
        if curation_cfg.enabled && curation_cfg.snapshot_backend == SnapshotBackend::NatsKv {
            Some(SnapshotBridge::start(curation_cfg.clone(), nats_cfg)?)
        } else {
            None
        };

    let core_ids = core_affinity::get_core_ids();
    info!(
        "starting arancini runtime with {} monoio workers on {}",
        workers, bmp_config.host
    );

    for worker_id in 0..workers {
        let tx = tx.clone();
        let bmp_config = bmp_config.clone();
        let curation_cfg = curation_cfg.clone();
        let ownership = ownership.clone();
        let snapshot_bridge = snapshot_bridge.clone();
        let pinned_core = core_ids
            .as_ref()
            .and_then(|ids| ids.get(worker_id % ids.len()).cloned());

        std::thread::Builder::new()
            .name(format!("arancini-worker-{}", worker_id))
            .spawn(move || {
                if let Some(core_id) = pinned_core {
                    let _ = core_affinity::set_for_current(core_id);
                }

                let mut runtime = match RuntimeBuilder::<FusionDriver>::new().enable_timer().build()
                {
                    Ok(runtime) => runtime,
                    Err(err) => {
                        error!("failed to build arancini monoio runtime: {}", err);
                        return;
                    }
                };

                runtime.block_on(async move {
                    if let Err(err) = worker_loop(
                        worker_id,
                        bmp_config,
                        tx,
                        ownership,
                        curation_cfg,
                        snapshot_bridge,
                    )
                    .await
                    {
                        error!("arancini worker {} failed: {}", worker_id, err);
                    }
                });
            })?;
    }

    Ok(())
}

async fn worker_loop<S: UpdateSender>(
    worker_id: usize,
    cfg: BMPConfig,
    tx: S,
    ownership: SessionOwnerRegistry,
    curation_cfg: CurationConfig,
    snapshot_bridge: Option<SnapshotBridge>,
) -> Result<()> {
    // SO_REUSEPORT is enabled to let the kernel spread accepted sessions across workers.
    let mut opts = ListenerOpts::new()
        .reuse_port(true)
        .reuse_addr(true)
        .backlog(cfg.listener_backlog);
    if let Some(recv_buf_size) = cfg.socket_recv_buffer_bytes {
        opts = opts.recv_buf_size(recv_buf_size);
    }
    let listener = TcpListener::bind_with_config(cfg.host, &opts)?;
    info!("arancini worker {} listening on {}", worker_id, cfg.host);
    let curation_enabled = curation_cfg.enabled;
    let shard = if curation_enabled {
        Some(Arc::new(Mutex::new(State::new(MemoryStore::new()))))
    } else {
        None
    };
    if curation_enabled {
        if let Some(shard_ref) = &shard {
            match curation_cfg.snapshot_backend {
                SnapshotBackend::Local => {
                    load_worker_shard_snapshot_local(shard_ref, worker_id, &curation_cfg).await;
                }
                SnapshotBackend::NatsKv => {
                    if let Some(bridge) = &snapshot_bridge {
                        load_worker_shard_snapshot_nats(shard_ref, worker_id, bridge).await;
                    } else {
                        error!(
                            "arancini worker {} missing snapshot bridge for NATS restore backend",
                            worker_id
                        );
                    }
                }
            }
        }

        if let Some(snapshot_shard) = shard.clone() {
            let snapshot_cfg = curation_cfg.clone();
            let snapshot_bridge = snapshot_bridge.clone();
            monoio::spawn(async move {
                match snapshot_cfg.snapshot_backend {
                    SnapshotBackend::Local => {
                        worker_snapshot_loop_local(worker_id, snapshot_shard, snapshot_cfg).await
                    }
                    SnapshotBackend::NatsKv => {
                        if let Some(bridge) = snapshot_bridge {
                            worker_snapshot_loop_nats(
                                worker_id,
                                snapshot_shard,
                                snapshot_cfg,
                                bridge,
                            )
                            .await
                        } else {
                            error!(
                                "arancini worker {} missing snapshot bridge for NATS persistence backend",
                                worker_id
                            );
                        }
                    }
                }
            });
        }

        debug!(
            "arancini worker {} enabled local shard curation state",
            worker_id
        );
    }

    loop {
        let (stream, socket) = listener.accept().await?;
        let owner_guard = match ownership.claim(socket.ip(), worker_id) {
            Ok(owner_guard) => owner_guard,
            Err(err) => {
                warn!(
                    "arancini worker {} rejected {} due to ownership conflict: {}",
                    worker_id, socket, err
                );
                continue;
            }
        };
        debug!(
            "arancini worker {} accepted {} (router owner claim active)",
            worker_id, socket
        );

        if let Err(err) = stream.set_nodelay(true) {
            warn!(
                "arancini worker {} failed to set TCP_NODELAY on {}: {}",
                worker_id, socket, err
            );
        }

        let tx = tx.clone();
        let conn_cfg = cfg.clone();
        let shard = shard.clone();
        monoio::spawn(async move {
            if let Err(err) =
                handle_connection(stream, socket, conn_cfg, tx, worker_id, owner_guard, shard).await
            {
                error!("arancini connection {} failed: {}", socket, err);
            }
        });
    }
}

async fn handle_connection<S: UpdateSender>(
    mut stream: TcpStream,
    socket: SocketAddr,
    cfg: BMPConfig,
    tx: S,
    worker_id: usize,
    owner_guard: SessionOwnerGuard,
    shard: Option<WorkerShardState>,
) -> Result<()> {
    owner_guard.assert_owner()?;
    let mut session = RouteSession::default();
    let mut alloc_stats = IngestAllocationStats::default();
    let mut slots = FixedSlotRing::new(
        cfg.arancini_fixed_slot_count,
        cfg.arancini_fixed_slot_size_bytes,
    )?;
    let mut frame_buffer = BytesMut::with_capacity(cfg.arancini_fixed_slot_size_bytes);

    loop {
        let (slot_idx, slot) = slots.checkout(&mut alloc_stats);
        let (res, slot) = stream.read(slot).await;
        let n = match res {
            Ok(0) => {
                slots.checkin(slot_idx, slot, &mut alloc_stats);
                debug!("{}: arancini session closed (EOF)", socket);
                break;
            }
            Ok(n) => n,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ) =>
            {
                slots.checkin(slot_idx, slot, &mut alloc_stats);
                debug!("{}: arancini session closed ({})", socket, err);
                break;
            }
            Err(err) => {
                slots.checkin(slot_idx, slot, &mut alloc_stats);
                anyhow::bail!("{}: failed to read BMP socket data: {}", socket, err)
            }
        };

        append_frame_chunk(&mut frame_buffer, &slot[..n], &mut alloc_stats);
        slots.checkin(slot_idx, slot, &mut alloc_stats);

        loop {
            let packet_length =
                match next_packet_length(&frame_buffer, socket, cfg.arancini_max_frame_size_bytes)?
                {
                    Some(packet_length) => packet_length,
                    None => {
                        break;
                    }
                };

            if frame_buffer.len() < packet_length {
                break;
            }

            trace!(
                "{}: arancini read BMP packet ({} bytes)",
                socket, packet_length
            );
            let mut bytes = frame_buffer.split_to(packet_length).freeze();
            if let Err(err) = process_bmp_message_shard(
                shard.clone(),
                tx.clone(),
                worker_id,
                socket,
                &mut session,
                &mut bytes,
            )
            .await
            {
                if err.to_string().contains("failed to parse BMP message") {
                    counter!("risotto_bmp_parse_errors_total").increment(1);
                    warn!(
                        "{}: dropping unparseable BMP packet and continuing: {}",
                        socket, err
                    );
                    continue;
                }
                return Err(err);
            }
        }

        if frame_buffer.len() > cfg.arancini_max_frame_size_bytes {
            anyhow::bail!(
                "{}: buffered BMP data {} exceeds max frame size {}",
                socket,
                frame_buffer.len(),
                cfg.arancini_max_frame_size_bytes
            );
        }
    }

    debug!(
        "{}: arancini ingest allocation stats: slot_growth_events={}, frame_buffer_growth_events={}",
        socket, alloc_stats.slot_growth_events, alloc_stats.frame_buffer_growth_events
    );
    debug!(
        "{}: arancini session ownership released for worker {}",
        socket, worker_id
    );

    Ok(())
}
