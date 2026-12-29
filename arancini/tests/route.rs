mod common;
#[path = "../src/serializer.rs"]
mod serializer;
#[path = "../src/update_capnp.rs"]
mod update_capnp;

use serializer::{serialize_update, serialize_update_into};
use std::sync::Arc;

#[test]
fn med_zero_is_distinct_from_missing_in_both_outputs() {
    let mut update = common::route(4);
    let missing = serialize_update(&update);
    Arc::make_mut(&mut update.attrs).multi_exit_discriminator = Some(0);
    let mut output = Vec::new();
    serialize_update_into(&update, &mut output);
    assert_eq!(output, serialize_update(&update));
    assert_ne!(missing, output);
}

use arancini_lib::state::{TimedPrefix, synthesize_withdraw_update};
use arancini_lib::update::UpdateMetadata;
use capnp::serialize::read_message_from_flat_slice_no_alloc;
use hegel::{TestCase, generators as gs};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[hegel::test]
fn optional_attributes_round_trip_independently(tc: TestCase) {
    let mut update = common::route(0);
    update.path_id = tc.draw(gs::optional(gs::integers()));
    update.peer_type = tc.draw(gs::integers());
    update.peer_distinguisher = tc.draw(gs::integers());
    let attrs = Arc::make_mut(&mut update.attrs);
    let next_hop = tc.draw(gs::optional(gs::sampled_from(&[
        (
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 192, 0, 2, 7],
        ),
        (IpAddr::V6(Ipv6Addr::UNSPECIFIED), [0; 16]),
        (
            IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 3)),
            [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3],
        ),
    ])));
    attrs.next_hop = next_hop.map(|(hop, _)| hop);
    attrs.multi_exit_discriminator = tc.draw(gs::optional(gs::integers()));
    attrs.local_preference = tc.draw(gs::optional(gs::integers()));
    attrs.only_to_customer = tc.draw(gs::optional(gs::integers()));
    attrs.aggregator_asn = tc.draw(gs::optional(gs::integers()));
    attrs.aggregator_bgp_id = tc.draw(gs::optional(gs::integers()));
    attrs.originator_id = tc.draw(gs::optional(gs::integers()));
    attrs.mp_reach_afi = tc.draw(gs::optional(gs::integers()));
    attrs.mp_reach_safi = tc.draw(gs::optional(gs::integers()));
    attrs.mp_unreach_afi = tc.draw(gs::optional(gs::integers()));
    attrs.mp_unreach_safi = tc.draw(gs::optional(gs::integers()));
    let frame = serialize_update(&update);
    let mut bytes = frame.as_slice();
    let message = read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
    assert!(bytes.is_empty());
    let u = message.get_root::<update_capnp::update::Reader>().unwrap();
    assert_eq!(u.get_has_path_id().then(|| u.get_path_id()), update.path_id);
    assert_eq!(u.get_peer_type(), update.peer_type);
    assert_eq!(u.get_peer_distinguisher(), update.peer_distinguisher);
    let a = &update.attrs;
    assert_eq!(u.get_time_bmp_header_ns(), 0);
    assert_eq!(u.get_time_received_ns(), 1_700_000_000_000_000_123);
    assert_eq!(
        u.get_router_addr().unwrap(),
        &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 192, 0, 2, 1]
    );
    assert_eq!(
        u.get_peer_addr().unwrap(),
        &[0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
    );
    assert_eq!(
        u.get_prefix_addr().unwrap(),
        &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 203, 0, 113, 0]
    );
    assert_eq!(u.has_next_hop(), next_hop.is_some());
    if let Some((_, expected_next_hop)) = next_hop {
        assert_eq!(u.get_next_hop().unwrap(), expected_next_hop.as_slice());
    }
    assert_eq!(
        u.get_has_multi_exit_disc().then(|| u.get_multi_exit_disc()),
        a.multi_exit_discriminator
    );
    assert_eq!(
        u.get_has_local_preference()
            .then(|| u.get_local_preference()),
        a.local_preference
    );
    assert_eq!(
        u.get_has_only_to_customer()
            .then(|| u.get_only_to_customer()),
        a.only_to_customer
    );
    assert_eq!(
        u.get_has_aggregator_asn().then(|| u.get_aggregator_asn()),
        a.aggregator_asn
    );
    assert_eq!(
        u.get_has_aggregator_bgp_id()
            .then(|| u.get_aggregator_bgp_id()),
        a.aggregator_bgp_id
    );
    assert_eq!(
        u.get_has_originator_id().then(|| u.get_originator_id()),
        a.originator_id
    );
    assert_eq!(
        u.get_has_mp_reach_afi().then(|| u.get_mp_reach_afi()),
        a.mp_reach_afi
    );
    assert_eq!(
        u.get_has_mp_reach_safi().then(|| u.get_mp_reach_safi()),
        a.mp_reach_safi
    );
    assert_eq!(
        u.get_has_mp_unreach_afi().then(|| u.get_mp_unreach_afi()),
        a.mp_unreach_afi
    );
    assert_eq!(
        u.get_has_mp_unreach_safi().then(|| u.get_mp_unreach_safi()),
        a.mp_unreach_safi
    );
}

#[test]
fn a_long_path_followed_by_a_withdrawal_reuses_the_output_without_trailing_segments() {
    let mut buf = Vec::new();
    let update = common::route(512);
    serialize_update_into(&update, &mut buf);
    let capacity = buf.capacity();
    let mut bytes = buf.as_slice();
    let frame = read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
    let u = frame.get_root::<update_capnp::update::Reader>().unwrap();
    assert!(bytes.is_empty());
    assert!(
        u.get_as_path()
            .unwrap()
            .iter()
            .eq(update.attrs.as_path.iter().copied())
    );

    let prefix = TimedPrefix {
        prefix_addr: update.prefix_addr,
        prefix_len: update.prefix_len,
        path_id: update.path_id,
        family: update.address_family(),
        is_post_policy: update.is_post_policy,
        is_adj_rib_out: update.is_adj_rib_out,
        timestamp: 0,
    };
    let metadata = UpdateMetadata {
        time_bmp_header_ns: 0,
        router_socket: SocketAddr::new(update.router_addr, update.router_port),
        peer_addr: update.peer_addr,
        peer_bgp_id: update.peer_bgp_id,
        peer_asn: update.peer_asn,
        peer_type: update.peer_type,
        peer_distinguisher: update.peer_distinguisher,
        is_post_policy: update.is_post_policy,
        is_adj_rib_out: update.is_adj_rib_out,
    };
    let withdrawal = synthesize_withdraw_update(&prefix, metadata.clone());
    serialize_update_into(&withdrawal, &mut buf);
    assert_eq!(buf.capacity(), capacity);
    assert_eq!(buf, serialize_update(&withdrawal));
    let mut bytes = buf.as_slice();
    let frame = read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
    let u = frame.get_root::<update_capnp::update::Reader>().unwrap();
    assert!(bytes.is_empty());
    assert!(u.get_synthetic());
    assert!(!u.get_announced());
    assert_eq!(u.get_time_bmp_header_ns(), 0);
    assert!(u.get_time_received_ns() > 0);
    assert!(u.get_as_path().unwrap().is_empty());
    assert!(!u.has_next_hop());
    assert!(!u.get_has_multi_exit_disc());
    assert!(!u.get_has_local_preference());
    assert!(!u.get_has_only_to_customer());
    assert!(!u.get_has_aggregator_asn());
    assert!(!u.get_has_aggregator_bgp_id());
    assert!(!u.get_has_originator_id());
    assert!(!u.get_has_mp_reach_afi());
    assert!(!u.get_has_mp_reach_safi());
    assert!(!u.get_has_mp_unreach_afi());
    assert!(!u.get_has_mp_unreach_safi());

    let timestamped_withdrawal = synthesize_withdraw_update(
        &prefix,
        UpdateMetadata {
            time_bmp_header_ns: 1_700_000_000_123,
            ..metadata
        },
    );
    serialize_update_into(&timestamped_withdrawal, &mut buf);
    assert_eq!(buf.capacity(), capacity);
    let mut bytes = buf.as_slice();
    let frame = read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
    let u = frame.get_root::<update_capnp::update::Reader>().unwrap();
    assert!(bytes.is_empty());
    assert!(u.get_synthetic());
    assert!(!u.get_announced());
    assert_eq!(u.get_time_bmp_header_ns(), 1_700_000_000_123_000_000);
}

#[hegel::test]
fn paths_survive_restore_and_withdraw_independently(tc: TestCase) {
    use arancini_lib::state_store::{memory::MemoryStore, store::StateStore};
    use std::collections::HashSet;
    let mut route = common::route(2);
    let (router, peer) = (route.router_addr, route.peer_key());
    let mut memory = MemoryStore::new();
    let mut ids = HashSet::from([None, Some(0), Some(u32::MAX)]);
    ids.extend(
        tc.draw(gs::vecs(gs::integers::<u32>()).max_size(32))
            .into_iter()
            .map(Some),
    );
    for &path in &ids {
        route.path_id = path;
        assert!(memory.update(&router, &peer, &route));
        assert!(!memory.update(&router, &peer, &route));
    }
    let buf = postcard::to_allocvec(&memory).unwrap();
    let mut restored: MemoryStore = postcard::from_bytes(&buf).unwrap();
    route.path_id = Some(0);
    route.announced = false;
    assert!(restored.update(&router, &peer, &route));
    assert!(!restored.update(&router, &peer, &route));
    ids.remove(&Some(0));
    let metadata = UpdateMetadata {
        time_bmp_header_ns: 0,
        router_socket: SocketAddr::new(router, route.router_port),
        peer_addr: route.peer_addr,
        peer_bgp_id: route.peer_bgp_id,
        peer_asn: route.peer_asn,
        peer_type: route.peer_type,
        peer_distinguisher: route.peer_distinguisher,
        is_post_policy: route.is_post_policy,
        is_adj_rib_out: route.is_adj_rib_out,
    };
    let remaining = restored.get_updates_by_peer(&router, &peer);
    assert_eq!(remaining.len(), ids.len());
    let mut encoded = Vec::new();
    for prefix in remaining {
        let withdrawal = synthesize_withdraw_update(&prefix, metadata.clone());
        assert!(withdrawal.synthetic && !withdrawal.announced);
        assert_eq!(withdrawal.path_id, prefix.path_id);
        serialize_update_into(&withdrawal, &mut encoded);
        let mut bytes = encoded.as_slice();
        let message =
            read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
        let update = message.get_root::<update_capnp::update::Reader>().unwrap();
        assert!(ids.remove(&update.get_has_path_id().then(|| update.get_path_id())));
        assert!(restored.update(&router, &peer, &withdrawal));
    }
    assert!(ids.is_empty());
    assert!(restored.get_updates_by_peer(&router, &peer).is_empty());
}
