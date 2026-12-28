use super::routes::process_peer_down_shard;
use super::*;
use arancini_lib::update::{UpdateAttributes, UpdateMetadata};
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
        is_post_policy: false,
        is_adj_rib_out: false,
    }
}

fn insert_announced_prefix(shard: &WorkerShardState, metadata: &UpdateMetadata) {
    let mut state = lock_worker_shard(shard).expect("worker shard lock must be available");
    let update = Update {
        time_received_ns: Utc::now(),
        time_bmp_header_ns: Utc::now(),
        router_addr: arancini_lib::update::map_to_ipv6(metadata.router_socket.ip()),
        router_port: metadata.router_socket.port(),
        peer_addr: arancini_lib::update::map_to_ipv6(metadata.peer_addr),
        peer_bgp_id: metadata.peer_bgp_id,
        peer_asn: metadata.peer_asn,
        prefix_addr: arancini_lib::update::map_to_ipv6(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 0))),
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
        .update(&metadata.router_socket.ip(), &metadata.peer_addr, &update);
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
