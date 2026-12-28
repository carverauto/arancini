mod frames;

use arancini_lib::process_bmp_message;
use arancini_lib::session::RouteSession;
use arancini_lib::state::{AsyncState, new_state};
use arancini_lib::state_store::memory::MemoryStore;
use arancini_lib::update::{Update, decode_updates, new_metadata};
use bgpkit_parser::bmp::messages::BmpMessageBody;
use bytes::Bytes;
use frames::*;
use hegel::{TestCase, generators as gs};
use tokio::sync::mpsc::Sender;

async fn feed(
    state: &AsyncState<MemoryStore>,
    tx: &Sender<Update>,
    session: &mut RouteSession,
    frames: impl IntoIterator<Item = Bytes>,
) {
    let router = "192.0.2.3:11019".parse().unwrap();
    for mut f in frames {
        process_bmp_message(Some(state.clone()), tx.clone(), router, session, &mut f)
            .await
            .unwrap();
    }
}

fn routes(session: &mut RouteSession, mut frame: Bytes) -> Vec<Update> {
    let msg = session.decode(&mut frame).unwrap();
    assert!(frame.is_empty());
    let metadata = new_metadata("192.0.2.3:11019".parse().unwrap(), &msg).unwrap();
    let BmpMessageBody::RouteMonitoring(body) = msg.message_body else {
        panic!("expected UPDATE")
    };
    decode_updates(body, metadata).unwrap()
}

#[test]
fn externally_decoded_peer_events_control_negotiation() {
    let mut session = RouteSession::default();
    let up = bgpkit_parser::parse_bmp_msg(&mut peer_up(1, 1, 2)).unwrap();
    session.observe(&up);
    let path_id = 0x1800_0001;
    let msg = update(0, &ipv4(Some(path_id)), &[], false);
    let active = routes(&mut session, msg);
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].path_id, Some(path_id));

    let down = bgpkit_parser::parse_bmp_msg(&mut frame(2, 0, &[4])).unwrap();
    session.observe(&down);
    let plain = routes(&mut session, update(0, &ipv4(None), &[], false));
    assert_eq!(plain.len(), 1);
    assert_eq!(plain[0].path_id, None);
}

fn session(family: u8) -> RouteSession {
    let mut session = RouteSession::default();
    // The router can receive and its monitored peer can send in this family.
    session.decode(&mut peer_up(family, 1, 2)).unwrap();
    session
}

#[test]
fn valid_but_ambiguous_classic_and_mp_announcements_and_withdrawals() {
    let v6 = 0x8000_0001;
    let v4 = 0x1800_0001;
    for withdraw in [false, true] {
        let mp = ipv6(Some(v6), withdraw);
        let bytes = update(0, &[], &mp, withdraw);
        let mut s = session(2);
        let route = routes(&mut s, bytes);
        assert_eq!(route.len(), 1);
        assert_eq!(
            route[0].prefix_addr,
            "2001:db8:1::".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(
            (route[0].prefix_len, route[0].path_id, route[0].announced),
            (96, Some(v6), !withdraw)
        );
        // The same bytes in the opposite direction are an ordinary /128.
        let other = routes(&mut s, update(0x10, &[], &mp, withdraw));
        assert_eq!((other[0].prefix_len, other[0].path_id), (128, None));

        let mut s = session(1);
        let route = routes(&mut s, update(0, &ipv4(Some(v4)), &[], withdraw));
        assert_eq!(route.len(), 1);
        assert_eq!(route[0].path_id, Some(v4));
        assert_eq!(route[0].announced, !withdraw);
        let other = routes(&mut s, update(0x10, &ipv4(Some(v4)), &[], withdraw));
        assert_eq!(other.len(), 2);
        assert!(other.iter().all(|u| u.path_id.is_none()));
    }
}

#[test]
fn direction_replacement_and_peer_down_drop_prior_capabilities() {
    let mp = ipv6(Some(0x8000_0001), false);
    let mut s = session(2);
    let outbound = update(0x10, &[], &mp, false);
    s.decode(&mut peer_up(2, 2, 1)).unwrap();
    assert_eq!(
        routes(&mut s, outbound.clone())[0].path_id,
        Some(0x8000_0001)
    );
    assert_eq!(routes(&mut s, update(0, &[], &mp, false))[0].path_id, None);
    s.decode(&mut peer_up(2, 2, 0)).unwrap();
    assert_eq!(routes(&mut s, outbound.clone())[0].path_id, None);
    s.decode(&mut peer_up(2, 2, 1)).unwrap();
    s.decode(&mut frame(2, 0, &[4])).unwrap();
    assert_eq!(routes(&mut s, outbound)[0].path_id, None);
}

#[hegel::test]
fn family_specific_add_path_survives_mixed_updates(tc: TestCase) {
    let id = tc.draw(gs::integers::<u32>());
    for (family, classic, multi) in [(1, Some(id), None), (2, None, Some(id))] {
        let mut s = session(family);
        for withdraw in [false, true] {
            let list = routes(
                &mut s,
                update(0, &ipv4(classic), &ipv6(multi, withdraw), withdraw),
            );
            assert_eq!(list.len(), 2);
            assert_eq!(list[0].address_family(), (1, 1));
            assert_eq!(list[1].address_family(), (2, 1));
            assert_eq!((list[0].prefix_len, list[0].path_id), (24, classic));
            assert_eq!((list[1].prefix_len, list[1].path_id), (96, multi));
            assert!(list.iter().all(|u| u.announced != withdraw));
        }
    }
}

#[test]
fn malformed_multiprotocol_framing_is_never_silently_dropped() {
    for withdraw in [false, true] {
        let mut mp = ipv6(Some(0xf000_0001), withdraw);
        let mut unnegotiated = RouteSession::default();
        assert!(
            unnegotiated
                .decode(&mut update(0, &[], &mp, withdraw))
                .is_err()
        );
        let mut negotiated = session(2);
        let route = routes(&mut negotiated, update(0, &[], &mp, withdraw));
        assert_eq!(route.len(), 1);
        assert_eq!(route[0].path_id, Some(0xf000_0001));
        mp.pop();
        mp[2] -= 1;
        assert!(
            unnegotiated
                .decode(&mut update(0, &[], &mp, withdraw))
                .is_err()
        );
        assert!(
            negotiated
                .decode(&mut update(0, &[], &mp, withdraw))
                .is_err()
        );
    }
}

#[test]
fn malformed_mp_reach_next_hop_is_rejected_on_initial_and_repaired_paths() {
    let v4_nh = [192, 0, 2, 9];
    let v6_nh = [0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let v6_ll = [0xfe, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let v6_pair = [v6_nh, v6_ll].concat();
    let vpn_nh = [&[0u8; 8][..], &v6_nh].concat();
    let vpn_pair = [&[0u8; 8][..], &v6_nh, &[0u8; 8][..], &v6_ll].concat();
    let nonzero_rd_nh = [&[0, 1, 0, 0, 0, 0, 0, 1][..], &v6_nh].concat();
    let v4_nlri = [24, 198, 51, 100];
    let v6_nlri = [32, 0x20, 1, 0x0d, 0xb8];
    let v6_default = [0, 24, 0x20, 1, 8, 0];
    let v6_add = [0, 0, 0, 7, 32, 0x20, 1, 0x0d, 0xb8];

    let mut unnegotiated = RouteSession::default();
    for mut pkt in [
        update(0, &[], &mp_reach(1, 1, &[], &v4_nlri), false),
        update(
            0,
            &[],
            &mp_reach(1, 1, &[], &[0, 24, 198, 51, 100, 0]),
            false,
        ),
        update(0, &[], &mp_reach(1, 1, &vpn_nh, &v4_nlri), false),
        update(0, &[], &mp_reach(1, 128, &nonzero_rd_nh, &v4_nlri), false),
        update(0, &[], &mp_reach(2, 1, &[], &v6_nlri), false),
        update(0, &[], &mp_reach(2, 1, &[], &v6_default), false),
        update(0, &[], &mp_reach(2, 1, &v4_nh, &v6_nlri), false),
        update(0, &[], &mp_reach(2, 1, &vpn_nh, &v6_nlri), false),
        update(0, &[], &mp_reach(2, 1, &vpn_pair, &v6_nlri), false),
        update(0, &[], &mp_reach(2, 2, &[], &v6_nlri), false),
        update(0, &[], &mp_reach(2, 128, &[], &v6_nlri), false),
        update(0, &[], &mp_reach(2, 128, &v6_nh, &v6_nlri), false),
        update(0, &[], &mp_reach(2, 128, &nonzero_rd_nh, &v6_nlri), false),
    ] {
        assert!(unnegotiated.decode(&mut pkt).is_err());
    }
    let mut neg_v4 = session(1);
    for mut pkt in [
        update(0, &[], &mp_reach(1, 1, &[], &ipv4(Some(7))), false),
        update(0, &ipv4(Some(7)), &mp_reach(1, 2, &[], &v4_nlri), false),
        update(0, &ipv4(Some(7)), &mp_reach(2, 1, &[], &v6_nlri), false),
        update(0, &ipv4(Some(7)), &mp_reach(2, 1, &v4_nh, &v6_nlri), false),
        update(0, &ipv4(Some(7)), &mp_reach(2, 1, &vpn_nh, &v6_nlri), false),
    ] {
        assert!(neg_v4.decode(&mut pkt).is_err());
    }
    let mut neg_v6 = session(2);
    for mut pkt in [
        update(0, &[], &mp_reach(2, 1, &[], &v6_add), false),
        update(0, &ipv4(None), &mp_reach(2, 1, &[], &v6_add), false),
        update(0, &ipv4(None), &mp_reach(2, 1, &v4_nh, &v6_add), false),
        update(0, &ipv4(None), &mp_reach(2, 1, &vpn_nh, &v6_add), false),
    ] {
        assert!(neg_v6.decode(&mut pkt).is_err());
    }
    for (afi, safi, nh, nlri, expected) in [
        (1, 1, &v4_nh[..], &v4_nlri[..], "::ffff:192.0.2.9"),
        (2, 1, &v6_nh[..], &v6_nlri[..], "2001:db8::1"),
        (2, 1, &v6_pair[..], &v6_nlri[..], "2001:db8::1"),
    ] {
        let ok = routes(
            &mut unnegotiated,
            update(0, &[], &mp_reach(afi, safi, nh, nlri), false),
        );
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].attrs.next_hop, Some(expected.parse().unwrap()));
    }
}

#[tokio::test]
async fn non_zero_trailing_prefix_bits_canonicalize_across_all_carriers_and_snapshots() {
    let v4_dirty = [0, 0, 0, 7, 20, 10, 0, 15];
    let v4_clean = [0, 0, 0, 7, 20, 10, 0, 0];
    let v6_dirty = [0, 0, 0, 7, 44, 0x20, 0x01, 0x0d, 0xb8, 0x00, 0x0f];
    let v6_clean = [0, 0, 0, 7, 44, 0x20, 0x01, 0x0d, 0xb8, 0x00, 0x00];
    let v6_nh = [0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let mut session = RouteSession::default();
    let state = new_state(MemoryStore::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);

    feed(
        &state,
        &tx,
        &mut session,
        [
            peer_up(1, 1, 2),
            update(0, &v4_dirty, &[], false),
            update(0, &v4_clean, &[], true),
            update(0, &v4_clean, &[], false),
            update(0, &v4_dirty, &[], true),
            update(0, &[], &mp_reach(1, 1, &[192, 0, 2, 9], &v4_dirty), false),
            update(0, &[], &mp_unreach(1, 1, &v4_clean), true),
            frame(2, 0, &[4]),
        ],
    )
    .await;
    let expected_v4: std::net::IpAddr = "::ffff:10.0.0.0".parse().unwrap();
    for announced in [true, false, true, false, true, false] {
        let r = rx.try_recv().unwrap();
        assert_eq!(
            (r.prefix_addr, r.prefix_len, r.path_id, r.announced),
            (expected_v4, 20, Some(7), announced)
        );
    }
    assert!(rx.try_recv().is_err());

    let state_v6 = new_state(MemoryStore::new());
    feed(
        &state_v6,
        &tx,
        &mut session,
        [
            peer_up(2, 1, 2),
            update(0, &[], &mp_reach(2, 1, &v6_nh, &v6_dirty), false),
        ],
    )
    .await;
    let expected_v6: std::net::IpAddr = "2001:db8::".parse().unwrap();
    let r = rx.try_recv().unwrap();
    assert_eq!(
        (r.prefix_addr, r.prefix_len, r.path_id, r.announced),
        (expected_v6, 44, Some(7), true)
    );

    let snapshot = postcard::to_allocvec(&state_v6.lock().await.store).unwrap();
    let restored = new_state(postcard::from_bytes::<MemoryStore>(&snapshot).unwrap());
    feed(
        &restored,
        &tx,
        &mut session,
        [
            update(0, &[], &mp_unreach(2, 1, &v6_clean), true),
            frame(2, 0, &[4]),
        ],
    )
    .await;
    let r = rx.try_recv().unwrap();
    assert_eq!(
        (
            r.prefix_addr,
            r.prefix_len,
            r.path_id,
            r.announced,
            r.synthetic
        ),
        (expected_v6, 44, Some(7), false, false)
    );
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn overlapping_announcement_and_withdrawal_keeps_matching_path_and_withdraws_distinct_id() {
    let id7_dirty = [0, 0, 0, 7, 20, 10, 0, 15];
    let id7_clean = [0, 0, 0, 7, 20, 10, 0, 0];
    let id8_clean = [0, 0, 0, 8, 20, 10, 0, 0];
    let mut session = RouteSession::default();
    let state = new_state(MemoryStore::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);

    feed(
        &state,
        &tx,
        &mut session,
        [
            peer_up(1, 1, 2),
            update(0, &id8_clean, &[], false),
            update_mixed(0, &[id7_clean, id8_clean].concat(), &[], &id7_dirty),
            frame(2, 0, &[4]),
        ],
    )
    .await;
    let expected: std::net::IpAddr = "::ffff:10.0.0.0".parse().unwrap();
    for (id, announced, synthetic) in [
        (8, true, false),
        (7, true, false),
        (8, false, false),
        (7, false, true),
    ] {
        let r = rx.try_recv().unwrap();
        assert_eq!(
            (
                r.prefix_addr,
                r.prefix_len,
                r.path_id,
                r.announced,
                r.synthetic
            ),
            (expected, 20, Some(id), announced, synthetic)
        );
    }
    assert!(rx.try_recv().is_err());
}

#[test]
fn known_default_route_remains_ordinary_even_if_it_looks_like_a_path() {
    let ordinary = [0, 24, 192, 0, 2, 0];
    for withdraw in [false, true] {
        for mut s in [RouteSession::default(), session(2)] {
            let list = routes(&mut s, update(0, &ordinary, &[], withdraw));
            assert_eq!(list.len(), 3);
            assert!(list.iter().all(|u| u.path_id.is_none()));
            assert!(list.iter().all(|u| u.announced != withdraw));
        }
    }
}

#[test]
fn negotiated_plain_multiprotocol_default_routes_are_not_guessed_as_add_path() {
    for withdraw in [false, true] {
        let mut mp = ipv6(None, withdraw);
        mp.truncate(mp.len() - 13);
        mp.extend_from_slice(&[0, 24, 0x20, 1, 8, 0]);
        mp[2] = (mp.len() - 3) as u8;
        let expected_nh = (!withdraw).then(|| "2001:db8::1".parse().unwrap());
        for (mut s, v4) in [
            (RouteSession::default(), Vec::new()),
            (session(1), Vec::new()),
            (session(1), ipv4(Some(7))),
        ] {
            let list = routes(&mut s, update(0, &v4, &mp, withdraw));
            let v6: Vec<_> = list
                .iter()
                .filter(|u| u.address_family() == (2, 1))
                .collect();
            assert_eq!(
                v6.iter().map(|u| u.prefix_len).collect::<Vec<_>>(),
                [0, 24, 0]
            );
            assert!(
                v6.iter()
                    .all(|u| u.path_id.is_none() && u.announced != withdraw)
            );
            assert!(v6.iter().all(|u| u.attrs.next_hop == expected_nh));
        }
    }
}

#[test]
fn synthetic_updates_use_the_correct_family_for_mapped_ipv6_networks_and_multicast() {
    use arancini_lib::state::synthesize_withdraw_update;
    use arancini_lib::state_store::{memory::MemoryStore, store::StateStore};
    let mut s = session(2);
    let mut mp = ipv6(Some(0), false);
    let n = mp.len();
    mp[n - 12..].copy_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff]);
    let packet = update(0, &[], &mp, false);
    let metadata = new_metadata(
        "192.0.2.3:11019".parse().unwrap(),
        &s.decode(&mut packet.clone()).unwrap(),
    )
    .unwrap();
    let mut list = routes(&mut s, packet);
    let mapped = list.pop().unwrap();
    assert_eq!(mapped.prefix_len, 96);
    assert_eq!(mapped.address_family(), (2, 1));
    assert_eq!(mapped.path_id, Some(0));
    let mut multicast = mapped.clone();
    std::sync::Arc::make_mut(&mut multicast.attrs).mp_reach_safi = Some(2);
    let mut store = MemoryStore::new();
    let (router, peer) = (mapped.router_addr, mapped.peer_key());
    for route in [mapped, multicast] {
        assert!(store.update(&router, &peer, &route));
    }
    let tracked = store.get_updates_by_peer(&router, &peer);
    assert_eq!(tracked.len(), 2);
    for prefix in tracked {
        let withdrawal = synthesize_withdraw_update(&prefix, metadata.clone());
        assert_eq!(withdrawal.address_family(), prefix.family);
        assert_eq!(withdrawal.path_id, Some(0));
        assert!(store.update(&router, &peer, &withdrawal));
    }
    assert!(store.get_updates_by_peer(&router, &peer).is_empty());
}

#[tokio::test]
async fn processor_tracks_path_zero_and_withdraws_only_its_surviving_sibling() {
    let mut session = RouteSession::default();
    let state = new_state(MemoryStore::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let first = ipv6(Some(0), false);
    feed(
        &state,
        &tx,
        &mut session,
        [
            peer_up(2, 1, 2),
            update(0, &[], &first, false),
            update(0, &[], &first, false),
            update(0, &[], &ipv6(Some(0x8000_0001), false), false),
            update(0, &[], &ipv6(Some(0), true), true),
            update(0, &[], &ipv6(Some(0), true), true),
            frame(2, 0, &[4]),
        ],
    )
    .await;
    for (id, announced, synthetic) in [
        (0, true, false),
        (0x8000_0001, true, false),
        (0, false, false),
        (0x8000_0001, false, true),
    ] {
        let route = rx.try_recv().unwrap();
        assert_eq!(
            (route.path_id, route.announced, route.synthetic),
            (Some(id), announced, synthetic)
        );
        assert_eq!(route.address_family(), (2, 1));
    }
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn distinct_peers_sharing_an_address_stay_isolated_through_withdrawals_and_snapshots() {
    let mut session = RouteSession::default();
    let state = new_state(MemoryStore::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let mp = ipv6(Some(7), false);

    feed(
        &state,
        &tx,
        &mut session,
        [
            peer_up_for_peer(1, 0x0001_0000_0001, 2, 1, 2),
            peer_up_for_peer(1, 0x0001_0000_0002, 2, 1, 2),
            update_for_peer(1, 0x0001_0000_0001, 0, &[], &mp, false),
            update_for_peer(1, 0x0001_0000_0002, 0, &[], &mp, false),
        ],
    )
    .await;
    for expected_rd in [0x0001_0000_0001_u64, 0x0001_0000_0002_u64] {
        let r = rx.try_recv().unwrap();
        assert_eq!(
            (
                r.peer_type,
                r.peer_distinguisher,
                r.path_id,
                r.announced,
                r.synthetic
            ),
            (1, expected_rd, Some(7), true, false)
        );
    }

    let snapshot = postcard::to_allocvec(&state.lock().await.store).unwrap();
    let restored = new_state(postcard::from_bytes::<MemoryStore>(&snapshot).unwrap());
    for expected_rd in [0x0001_0000_0001_u64, 0x0001_0000_0002_u64] {
        feed(
            &restored,
            &tx,
            &mut session,
            [frame_for_peer(2, 1, expected_rd, 0, &[4])],
        )
        .await;
        let w = rx.try_recv().unwrap();
        assert_eq!(
            (
                w.peer_type,
                w.peer_distinguisher,
                w.path_id,
                w.announced,
                w.synthetic
            ),
            (1, expected_rd, Some(7), false, true)
        );
        assert!(rx.try_recv().is_err());
    }
}
