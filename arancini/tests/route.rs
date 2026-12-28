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

use capnp::serialize::read_message_from_flat_slice_no_alloc;
use hegel::{TestCase, generators as gs};
use serializer::serialize_ip_addr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

#[hegel::test]
fn optional_attributes_round_trip_independently(tc: TestCase) {
    let mut update = common::route(0);
    let attrs = Arc::make_mut(&mut update.attrs);
    attrs.next_hop = tc.draw(gs::optional(gs::sampled_from(&[
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)),
        IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        "2001:db8::3".parse().unwrap(),
    ])));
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
    let a = &update.attrs;
    assert_eq!(u.get_time_bmp_header_ns(), 0);
    assert_eq!(u.get_time_received_ns(), 1_700_000_000_000_000_123);
    assert_eq!(u.has_next_hop(), a.next_hop.is_some());
    if let Some(hop) = a.next_hop {
        assert_eq!(u.get_next_hop().unwrap(), serialize_ip_addr(hop));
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
    let mut update = common::route(512);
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

    update.attrs = Arc::new(arancini_lib::update::UpdateAttributes::synthetic_withdraw());
    update.announced = false;
    update.synthetic = true;
    serialize_update_into(&update, &mut buf);
    assert_eq!(buf.capacity(), capacity);
    assert_eq!(buf, serialize_update(&update));
    let mut bytes = buf.as_slice();
    let frame = read_message_from_flat_slice_no_alloc(&mut bytes, Default::default()).unwrap();
    let u = frame.get_root::<update_capnp::update::Reader>().unwrap();
    assert!(bytes.is_empty());
    assert!(u.get_synthetic());
    assert!(!u.get_announced());
    assert!(u.get_as_path().unwrap().is_empty());
    assert!(!u.has_next_hop());
}
