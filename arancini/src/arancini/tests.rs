use super::routes::{
    curate_updates_in_shard, peer_up_withdraws_handler_shard, process_peer_down_shard,
};
use super::snapshot::SnapshotCommand;
use super::*;
use arancini_lib::update::{UpdateAttributes, UpdateMetadata, map_to_ipv6};
use bgpkit_parser::bmp::messages::PeerDownReason;
use chrono::Utc;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Notify, Semaphore};
use tokio::time::{Duration, timeout};

#[derive(Clone)]
struct BlockingSender {
    started: Arc<Notify>,
    release: Arc<Semaphore>,
    sent: Arc<AtomicUsize>,
}

impl Default for BlockingSender {
    fn default() -> Self {
        Self {
            started: Arc::new(Notify::new()),
            release: Arc::new(Semaphore::new(0)),
            sent: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl BlockingSender {
    async fn wait_for_send_start(&self) {
        self.started.notified().await;
    }

    fn release_one_send(&self) {
        self.release.add_permits(1);
    }

    fn sent_count(&self) -> usize {
        self.sent.load(Ordering::Relaxed)
    }
}

impl UpdateSender for BlockingSender {
    fn send<'a>(
        &'a self,
        _update: Update,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            self.sent.fetch_add(1, Ordering::Relaxed);
            self.started.notify_waiters();
            let _permit = self
                .release
                .acquire()
                .await
                .map_err(|_| anyhow::anyhow!("blocking sender gate closed"))?;
            Ok(())
        })
    }
}

fn test_metadata(router: IpAddr, peer: IpAddr) -> UpdateMetadata {
    UpdateMetadata {
        time_bmp_header_ns: Utc::now().timestamp_millis(),
        router_socket: SocketAddr::new(router, 4000),
        peer_addr: peer,
        peer_bgp_id: Ipv4Addr::new(198, 51, 100, 1),
        peer_asn: 64512,
        peer_type: 0,
        peer_distinguisher: 0,
        is_post_policy: false,
        is_adj_rib_out: false,
    }
}

fn insert_announced_prefix(shard: &WorkerShardState, metadata: &UpdateMetadata) {
    let mut state = lock_worker_shard(shard).expect("worker shard lock must be available");
    let update = Update {
        time_received_ns: Utc::now(),
        time_bmp_header_ns: Utc::now(),
        router_addr: map_to_ipv6(metadata.router_socket.ip()),
        router_port: metadata.router_socket.port(),
        peer_addr: map_to_ipv6(metadata.peer_addr),
        peer_bgp_id: metadata.peer_bgp_id,
        peer_asn: metadata.peer_asn,
        peer_type: metadata.peer_type,
        peer_distinguisher: metadata.peer_distinguisher,
        prefix_addr: map_to_ipv6(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 0))),
        prefix_len: 24,
        path_id: None,
        is_post_policy: false,
        is_adj_rib_out: false,
        announced: true,
        synthetic: false,
        attrs: Arc::new(UpdateAttributes::default()),
    };
    state
        .store
        .update(&metadata.router_socket.ip(), &metadata.peer_key(), &update);
}

fn build_test_bmp_packet(payload_len: usize) -> Vec<u8> {
    let len = BMP_COMMON_HEADER_LEN + payload_len;
    let mut packet = Vec::with_capacity(len);
    packet.push(3);
    packet.extend_from_slice(&(len as u32).to_be_bytes());
    packet.push(0);
    packet.extend(std::iter::repeat_n(0_u8, payload_len));
    packet
}

#[test]
fn steady_state_ingest_reuses_slots_and_frame_buffer() {
    let socket: SocketAddr = "127.0.0.1:4000".parse().unwrap();
    let packet = build_test_bmp_packet(64);
    let mut stats = IngestAllocationStats::default();
    let mut ring = FixedSlotRing::new(8, 1024).unwrap();
    let mut frame_buffer = BytesMut::with_capacity(1024);

    for _ in 0..2_000 {
        let (idx, mut slot) = ring.checkout(&mut stats);
        slot.extend_from_slice(&packet);
        append_frame_chunk(&mut frame_buffer, &slot, &mut stats);
        ring.checkin(idx, slot, &mut stats);

        let packet_length = next_packet_length(&frame_buffer, socket, 1024)
            .unwrap()
            .expect("expected complete frame");
        let _ = frame_buffer.split_to(packet_length);
    }

    assert_eq!(
        stats.slot_growth_events, 0,
        "steady-state slot ring should not grow"
    );
    assert_eq!(
        stats.frame_buffer_growth_events, 0,
        "steady-state frame buffer should not grow per message"
    );
}

#[test]
fn partial_frame_returns_none_until_complete() {
    let socket: SocketAddr = "127.0.0.1:4000".parse().unwrap();
    let packet = build_test_bmp_packet(32);
    let mut buffer = BytesMut::with_capacity(128);
    let mut stats = IngestAllocationStats::default();

    append_frame_chunk(&mut buffer, &packet[..4], &mut stats);
    assert!(
        next_packet_length(&buffer, socket, 128).unwrap().is_none(),
        "header is incomplete"
    );

    append_frame_chunk(&mut buffer, &packet[4..], &mut stats);
    assert_eq!(
        next_packet_length(&buffer, socket, 128).unwrap(),
        Some(packet.len())
    );
}

#[test]
fn session_owner_registry_rejects_cross_worker_claims() {
    let registry = SessionOwnerRegistry::default();
    let router_ip: IpAddr = "192.0.2.10".parse().unwrap();

    let first = registry.claim(router_ip, 1).unwrap();
    assert!(registry.claim(router_ip, 2).is_err());
    drop(first);
    assert!(registry.claim(router_ip, 2).is_ok());
}

#[test]
fn session_owner_registry_refcounts_same_worker_claims() {
    let registry = SessionOwnerRegistry::default();
    let router_ip: IpAddr = "198.51.100.77".parse().unwrap();

    let first = registry.claim(router_ip, 3).unwrap();
    let second = registry.claim(router_ip, 3).unwrap();
    assert!(registry.assert_owner(router_ip, 3).is_ok());

    drop(first);
    assert!(
        registry.assert_owner(router_ip, 3).is_ok(),
        "ownership should stay active while one claim remains"
    );

    drop(second);
    assert!(
        registry.assert_owner(router_ip, 3).is_err(),
        "ownership should be removed after final claim drops"
    );
}

#[test]
fn session_owner_registry_wrong_worker_release_does_not_drop_ownership() {
    let registry = SessionOwnerRegistry::default();
    let router_ip: IpAddr = "203.0.113.90".parse().unwrap();

    let guard = registry.claim(router_ip, 7).unwrap();
    registry.release(router_ip, 8);
    assert!(
        registry.assert_owner(router_ip, 7).is_ok(),
        "release from non-owner worker must not clear ownership"
    );

    drop(guard);
    assert!(
        registry.assert_owner(router_ip, 7).is_err(),
        "ownership should clear only after valid owner release"
    );
}

#[test]
fn session_owner_registry_multi_router_ownership_is_sticky_until_release() {
    let registry = SessionOwnerRegistry::default();
    let router_a: IpAddr = "192.0.2.101".parse().unwrap();
    let router_b: IpAddr = "192.0.2.102".parse().unwrap();
    let router_c: IpAddr = "192.0.2.103".parse().unwrap();

    let a_owner = registry.claim(router_a, 0).unwrap();
    let b_owner = registry.claim(router_b, 1).unwrap();
    let c_owner = registry.claim(router_c, 0).unwrap();

    assert!(
        registry.claim(router_a, 1).is_err(),
        "router A ownership must remain pinned to worker 0"
    );
    assert!(
        registry.claim(router_b, 0).is_err(),
        "router B ownership must remain pinned to worker 1"
    );
    assert!(
        registry.assert_owner(router_a, 0).is_ok()
            && registry.assert_owner(router_b, 1).is_ok()
            && registry.assert_owner(router_c, 0).is_ok(),
        "all routers should report their claimed workers"
    );

    drop(a_owner);
    assert!(
        registry.claim(router_a, 1).is_ok(),
        "router A can move workers only after full release"
    );

    drop(b_owner);
    drop(c_owner);
}

#[tokio::test]
async fn process_peer_down_shard_releases_lock_before_send_await() {
    let metadata = test_metadata(
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 40)),
        IpAddr::V4(Ipv4Addr::new(198, 51, 100, 40)),
    );
    let shard = Arc::new(Mutex::new(State::new(MemoryStore::new())));
    insert_announced_prefix(&shard, &metadata);
    let sender = BlockingSender::default();

    let worker_shard = shard.clone();
    let worker_sender = sender.clone();
    let worker_metadata = metadata.clone();
    let task = tokio::spawn(async move {
        process_peer_down_shard(
            Some(worker_shard),
            worker_sender,
            0,
            worker_metadata,
            PeerDownNotification {
                reason: PeerDownReason::RemoteSystemsClosedNoData,
                data: None,
            },
        )
        .await
    });

    timeout(Duration::from_secs(1), sender.wait_for_send_start())
        .await
        .expect("synthetic withdraw send should begin");
    let lock_shard = shard.clone();
    let lock_check =
        tokio::task::spawn_blocking(move || lock_worker_shard(&lock_shard).map(|_| ()));
    let lock_result = timeout(Duration::from_secs(1), lock_check)
        .await
        .expect("lock check should not block");
    lock_result
        .expect("lock check task should not panic")
        .expect("worker shard lock should be acquirable while send awaits");

    sender.release_one_send();
    task.await
        .expect("process_peer_down_shard task should complete")
        .expect("process_peer_down_shard should succeed");
    assert_eq!(sender.sent_count(), 1);
}

#[test]
fn nats_snapshot_restore_preserves_path_ids_and_peers_on_monoio_worker_runtime() {
    let router = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 50));
    let shared_peer_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 50));
    let mut vrf_a = test_metadata(router, shared_peer_ip);
    vrf_a.peer_type = 1;
    vrf_a.peer_distinguisher = 0x0001_0000_0001;
    let mut vrf_b = test_metadata(router, shared_peer_ip);
    vrf_b.peer_type = 1;
    vrf_b.peer_distinguisher = 0x0001_0000_0002;

    let mut source_store = MemoryStore::new();
    for (meta, path_id) in [
        (&vrf_a, None),
        (&vrf_a, Some(0)),
        (&vrf_a, Some(0x8000_0001)),
        (&vrf_b, Some(0x8000_0001)),
    ] {
        let update = Update {
            time_received_ns: Utc::now(),
            time_bmp_header_ns: Utc::now(),
            router_addr: map_to_ipv6(router),
            router_port: 4000,
            peer_addr: map_to_ipv6(meta.peer_addr),
            peer_bgp_id: meta.peer_bgp_id,
            peer_asn: meta.peer_asn,
            peer_type: meta.peer_type,
            peer_distinguisher: meta.peer_distinguisher,
            prefix_addr: map_to_ipv6(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 0))),
            prefix_len: 24,
            path_id,
            is_post_policy: false,
            is_adj_rib_out: false,
            announced: true,
            synthetic: false,
            attrs: Arc::new(UpdateAttributes::default()),
        };
        assert!(source_store.update(&router, &meta.peer_key(), &update));
    }
    let encoded = postcard::to_allocvec(&source_store).expect("snapshot should serialize");

    let (bridge, rx) = SnapshotBridge::bounded(4);
    let shard = Arc::new(Mutex::new(State::new(MemoryStore::new())));
    let mut runtime = RuntimeBuilder::<FusionDriver>::new()
        .enable_timer()
        .build()
        .expect("monoio worker runtime should build");
    runtime.block_on(async {
        let sidecar = monoio::spawn(async move {
            let command = rx
                .recv()
                .await
                .expect("sidecar should receive restore command");
            match command {
                SnapshotCommand::Restore { worker_id, reply } => {
                    assert_eq!(worker_id, 0);
                    reply
                        .send(Ok(Some(encoded)))
                        .expect("reply receiver should still be waiting");
                }
                SnapshotCommand::Persist { .. } => panic!("unexpected persist command"),
            }
        });
        load_worker_shard_snapshot_nats(&shard, 0, &bridge).await;
        sidecar.await;
    });

    let state = lock_worker_shard(&shard).expect("worker shard lock should be available");
    let vrf_a_routes = state.store.get_updates_by_peer(&router, &vrf_a.peer_key());
    let vrf_b_routes = state.store.get_updates_by_peer(&router, &vrf_b.peer_key());
    let mut vrf_a_ids: Vec<Option<u32>> = vrf_a_routes.iter().map(|p| p.path_id).collect();
    vrf_a_ids.sort();
    assert_eq!(vrf_a_ids, vec![None, Some(0), Some(0x8000_0001)]);
    assert_eq!(vrf_b_routes.len(), 1);
    assert_eq!(vrf_b_routes[0].path_id, Some(0x8000_0001));
}

#[test]
fn peer_up_withdraw_handler_shard_preserves_refreshed_add_path_route_while_send_blocks() {
    let router = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 60));
    let peer = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 60));
    let metadata = test_metadata(router, peer);
    let shard = Arc::new(Mutex::new(State::new(MemoryStore::new())));
    let stale_update = Update {
        time_received_ns: Utc::now(),
        time_bmp_header_ns: Utc::now(),
        router_addr: map_to_ipv6(router),
        router_port: 4000,
        peer_addr: map_to_ipv6(peer),
        peer_bgp_id: metadata.peer_bgp_id,
        peer_asn: metadata.peer_asn,
        peer_type: metadata.peer_type,
        peer_distinguisher: metadata.peer_distinguisher,
        prefix_addr: map_to_ipv6(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 60))),
        prefix_len: 24,
        path_id: Some(7),
        is_post_policy: false,
        is_adj_rib_out: false,
        announced: true,
        synthetic: false,
        attrs: Arc::new(UpdateAttributes::default()),
    };
    assert_eq!(
        curate_updates_in_shard(&shard, vec![stale_update.clone()])
            .unwrap()
            .len(),
        1
    );
    std::thread::sleep(Duration::from_millis(5));
    let cutoff = Utc::now();

    let sender = BlockingSender::default();
    let mut runtime = RuntimeBuilder::<FusionDriver>::new()
        .enable_timer()
        .build()
        .expect("monoio worker runtime should build");
    runtime.block_on(async {
        let task = monoio::spawn(peer_up_withdraws_handler_shard(
            shard.clone(),
            sender.clone(),
            0,
            metadata.clone(),
            cutoff,
            0,
        ));
        sender.wait_for_send_start().await;

        let reannounced = curate_updates_in_shard(&shard, vec![stale_update.clone()])
            .expect("reannouncement should curate cleanly");
        assert_eq!(reannounced.len(), 1);
        assert_eq!(reannounced[0].path_id, Some(7));

        sender.release_one_send();
        task.await
            .expect("peer_up_withdraws_handler_shard should succeed");
    });

    assert_eq!(sender.sent_count(), 1);
    let state = lock_worker_shard(&shard).expect("worker shard lock should be available");
    let tracked = state
        .store
        .get_updates_by_peer(&router, &metadata.peer_key());
    assert_eq!(tracked.len(), 1);
    assert_eq!(tracked[0].path_id, Some(7));
}
