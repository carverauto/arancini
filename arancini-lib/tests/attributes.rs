//! Route attributes keep their meaning from the wire to the published update.

use arancini_lib::update::{Update, UpdateAttributes, UpdateMetadata, decode_updates};
use bgpkit_parser::bgp::messages::parse_bgp_update_message;
use bgpkit_parser::bmp::messages::RouteMonitoring;
use bgpkit_parser::models::{AsnLength, BgpMessage};
use bytes::Bytes;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

const OPTIONAL_TRANSITIVE: u8 = 0xc0;

fn attribute(flags: u8, attribute_type: u8, value: &[u8]) -> Vec<u8> {
    let length = u8::try_from(value.len()).unwrap();
    [&[flags, attribute_type, length][..], value].concat()
}

/// Decodes an UPDATE that announces 192.0.2.0/24 with these path attributes.
fn decode(attributes: &[u8], asn_length: AsnLength) -> UpdateAttributes {
    let updates = decode_routes(attributes, asn_length);
    assert_eq!(updates.len(), 1);
    updates[0].attrs.as_ref().clone()
}

fn decode_raw_update(
    withdrawn: &[u8],
    attributes: &[u8],
    announced: &[u8],
    add_path: bool,
    asn_length: AsnLength,
) -> Option<Vec<Update>> {
    let w_len = u16::try_from(withdrawn.len()).unwrap().to_be_bytes();
    let a_len = u16::try_from(attributes.len()).unwrap().to_be_bytes();
    let update = [&w_len[..], withdrawn, &a_len[..], attributes, announced].concat();
    let update = parse_bgp_update_message(Bytes::from(update), add_path, &asn_length).unwrap();
    let peer = Ipv4Addr::new(198, 51, 100, 1);
    decode_updates(
        RouteMonitoring {
            bgp_message: BgpMessage::Update(update),
            tlvs: vec![],
        },
        UpdateMetadata {
            time_bmp_header_ns: 0,
            router_socket: SocketAddr::from((peer, 179)),
            peer_addr: IpAddr::V4(peer),
            peer_bgp_id: peer,
            peer_asn: 64500,
            peer_type: 0,
            peer_distinguisher: 0,
            is_post_policy: false,
            is_adj_rib_out: false,
        },
    )
}

fn decode_routes(attributes: &[u8], asn_length: AsnLength) -> Vec<Update> {
    decode_raw_update(&[], attributes, &[24, 192, 0, 2], false, asn_length).unwrap()
}

#[test]
fn mp_reach_next_hop_belongs_to_the_ipv6_announcement() {
    // RFC 4760 MP_REACH_NLRI with a 16-byte next hop and 2001:db8::/32.
    let reach = [
        0, 2, 1, 16, 0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 32, 0x20, 1, 0x0d,
        0xb8,
    ];
    let attributes = [
        attribute(0x80, 14, &reach),
        attribute(0x40, 3, &[192, 0, 2, 7]),
    ]
    .concat();
    let updates = decode_routes(&attributes, AsnLength::Bits32);
    assert_eq!(updates.len(), 2);
    for (prefix, hop) in [
        ("::ffff:192.0.2.0", "::ffff:192.0.2.7"),
        ("2001:db8::", "2001:db8::3"),
    ] {
        let addr = prefix.parse::<IpAddr>().unwrap();
        let route = updates.iter().find(|u| u.prefix_addr == addr).unwrap();
        assert_eq!(route.attrs.next_hop, Some(hop.parse().unwrap()));
    }
}

#[test]
fn extended_communities_keep_their_wire_octets() {
    let rate = 1000.0_f32.to_be_bytes();
    let communities: Vec<[u8; 8]> = vec![
        // Route target, two-octet AS
        [0x00, 0x02, 0xfb, 0xf4, 0, 0, 0, 100],
        // MAC mobility, sticky, sequence 7
        [0x06, 0x00, 0x01, 0, 0, 0, 0, 7],
        // FlowSpec traffic rate in bytes
        [0x80, 0x06, 0xfb, 0xf4, rate[0], rate[1], rate[2], rate[3]],
        // FlowSpec traffic action: sample only, then terminal only
        [0x80, 0x07, 0, 0, 0, 0, 0, 0x02],
        [0x80, 0x07, 0, 0, 0, 0, 0, 0x01],
        // FlowSpec redirect: two-octet AS, IPv4 and four-octet AS
        [0x80, 0x08, 0xfb, 0xf4, 0, 0, 0, 100],
        [0x81, 0x08, 203, 0, 113, 1, 0, 100],
        [0x82, 0x08, 0, 1, 0, 1, 0, 100],
        // FlowSpec traffic marking, DSCP 46
        [0x80, 0x09, 0, 0, 0, 0, 0, 46],
        // FlowSpec traffic rate in packets
        [0x80, 0x0c, 0xfb, 0xf4, rate[0], rate[1], rate[2], rate[3]],
        // FlowSpec redirect to an IPv4 address, with copy
        [0x01, 0x0c, 203, 0, 113, 1, 0, 1],
    ];
    let attributes = attribute(OPTIONAL_TRANSITIVE, 16, &communities.concat());

    let decoded = decode(&attributes, AsnLength::Bits32);

    let expected: Vec<(u8, u8, Vec<u8>)> = communities
        .iter()
        .map(|octets| (octets[0], octets[1], octets[2..].to_vec()))
        .collect();
    assert_eq!(decoded.extended_communities, expected);
}

#[test]
fn a_two_octet_session_reports_the_real_four_octet_as_path() {
    // RFC 6793: AS_TRANS (23456) stands in for an AS that needs four octets.
    let as_path = [2, 2, 0xfb, 0xf4, 0x5b, 0xa0];
    let as4_path = [&[2, 1][..], &4_200_000_001_u32.to_be_bytes()].concat();
    let attributes = [
        attribute(0x40, 2, &as_path),
        attribute(OPTIONAL_TRANSITIVE, 17, &as4_path),
    ]
    .concat();

    let decoded = decode(&attributes, AsnLength::Bits16);

    assert_eq!(decoded.as_path, vec![64500, 4_200_000_001]);
}

#[test]
fn decode_updates_rejects_malformed_mp_reach_next_hop() {
    let v4_nh = [192, 0, 2, 9];
    let v6_nh = [0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let vpn_nh = [&[0u8; 8][..], &v6_nh].concat();
    let v6_nlri = [32, 0x20, 1, 0x0d, 0xb8];

    for nh in [&[][..], &v4_nh[..], &vpn_nh[..]] {
        let mut reach = vec![0, 2, 1, nh.len() as u8];
        reach.extend_from_slice(nh);
        reach.push(0);
        reach.extend_from_slice(&v6_nlri);
        let attrs = attribute(0x80, 14, &reach);
        assert!(decode_raw_update(&[], &attrs, &[], false, AsnLength::Bits32).is_none());
    }
}

#[test]
fn decode_updates_ignores_overlapping_withdrawals_across_carriers() {
    let v4_id7_dirty = [0, 0, 0, 7, 28, 203, 0, 113, 31];
    let v4_id7_clean = [0, 0, 0, 7, 28, 203, 0, 113, 16];
    let v4_id8_clean = [0, 0, 0, 8, 28, 203, 0, 113, 16];

    let classic = decode_raw_update(
        &[v4_id7_clean, v4_id8_clean].concat(),
        &[],
        &v4_id7_dirty,
        true,
        AsnLength::Bits32,
    )
    .unwrap();
    assert_eq!(classic.len(), 2);
    assert_eq!(
        classic
            .iter()
            .map(|u| (u.prefix_addr, u.prefix_len, u.path_id, u.announced))
            .collect::<Vec<_>>(),
        vec![
            ("::ffff:203.0.113.16".parse().unwrap(), 28, Some(7), true),
            ("::ffff:203.0.113.16".parse().unwrap(), 28, Some(8), false),
        ]
    );

    let v6_nh = [0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let v6_id7_dirty = [0, 0, 0, 7, 44, 0x20, 0x01, 0x0d, 0xb8, 0x00, 0x0f];
    let v6_id7_clean = [0, 0, 0, 7, 44, 0x20, 0x01, 0x0d, 0xb8, 0x00, 0x00];
    let mut reach = vec![0, 2, 1, 16];
    reach.extend_from_slice(&v6_nh);
    reach.push(0);
    reach.extend_from_slice(&v6_id7_dirty);
    let mut unreach_unicast = vec![0, 2, 1];
    unreach_unicast.extend_from_slice(&v6_id7_clean);
    let attrs = [
        attribute(0x80, 14, &reach),
        attribute(0x80, 15, &unreach_unicast),
    ]
    .concat();
    let mp_same = decode_raw_update(&[], &attrs, &[], true, AsnLength::Bits32).unwrap();
    assert_eq!(mp_same.len(), 1);
    assert_eq!(
        (
            mp_same[0].prefix_addr,
            mp_same[0].prefix_len,
            mp_same[0].path_id,
            mp_same[0].announced
        ),
        ("2001:db8::".parse().unwrap(), 44, Some(7), true)
    );

    let mut unreach_multicast = vec![0, 2, 2];
    unreach_multicast.extend_from_slice(&v6_id7_clean);
    let attrs = [
        attribute(0x80, 14, &reach),
        attribute(0x80, 15, &unreach_multicast),
    ]
    .concat();
    let mp_diff_safi = decode_raw_update(&[], &attrs, &[], true, AsnLength::Bits32).unwrap();
    assert_eq!(mp_diff_safi.len(), 2);
    assert_eq!(mp_diff_safi[0].address_family(), (2, 1));
    assert_eq!(mp_diff_safi[1].address_family(), (2, 2));
    assert!(mp_diff_safi[0].announced && !mp_diff_safi[1].announced);
}
