use arancini_lib::update::{Update, UpdateAttributes};
use chrono::{DateTime, Utc};
use std::net::Ipv4Addr;
use std::sync::Arc;

pub fn route(path_length: usize) -> Update {
    Update {
        time_received_ns: DateTime::<Utc>::from_timestamp_nanos(1_700_000_000_000_000_123),
        time_bmp_header_ns: DateTime::<Utc>::UNIX_EPOCH,
        router_addr: Ipv4Addr::new(192, 0, 2, 1).into(),
        router_port: 11019,
        peer_addr: "2001:db8::1".parse().unwrap(),
        peer_bgp_id: Ipv4Addr::new(198, 51, 100, 2),
        peer_asn: 64512,
        peer_type: 0,
        peer_distinguisher: 0,
        prefix_addr: Ipv4Addr::new(203, 0, 113, 0).into(),
        prefix_len: 24,
        path_id: None,
        is_post_policy: true,
        is_adj_rib_out: false,
        announced: true,
        synthetic: false,
        attrs: Arc::new(UpdateAttributes {
            origin: "igp".into(),
            as_path: (64512..).take(path_length).collect(),
            communities: vec![(64512, 42)],
            ..Default::default()
        }),
    }
}
