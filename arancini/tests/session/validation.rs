use super::{RouteSession, frames::*, routes, session};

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
