mod communities;
pub use communities::new_communities;
use communities::{extract_extended_communities, extract_large_communities};

use ahash::RandomState;
use bgpkit_parser::bmp::messages::{BmpMessage, BmpPerPeerHeader, PerPeerFlags, RouteMonitoring};
use bgpkit_parser::models::*;
use chrono::{DateTime, TimeZone, Utc};
use core::net::IpAddr;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PeerKey {
    pub peer_type: u8,
    pub peer_distinguisher: u64,
    pub peer_addr: IpAddr,
    pub peer_asn: u32,
    pub peer_bgp_id: Ipv4Addr,
}

impl PeerKey {
    pub fn new(
        peer_type: u8,
        peer_distinguisher: u64,
        peer_addr: IpAddr,
        peer_asn: u32,
        peer_bgp_id: Ipv4Addr,
    ) -> Self {
        Self {
            peer_type,
            peer_distinguisher,
            peer_addr: map_to_ipv6(peer_addr),
            peer_asn,
            peer_bgp_id,
        }
    }

    pub fn normalized(self) -> Self {
        Self {
            peer_addr: map_to_ipv6(self.peer_addr),
            ..self
        }
    }

    pub(crate) fn from_per_peer_header(header: &BmpPerPeerHeader) -> Self {
        Self::new(
            u8::from(header.peer_type),
            header.peer_distinguisher,
            header.peer_ip,
            header.peer_asn.to_u32(),
            header.peer_bgp_id,
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct UpdateMetadata {
    pub time_bmp_header_ns: i64,
    pub router_socket: SocketAddr,
    pub peer_addr: IpAddr,
    pub peer_bgp_id: Ipv4Addr,
    pub peer_asn: u32,
    pub peer_type: u8,
    pub peer_distinguisher: u64,
    pub is_post_policy: bool,
    pub is_adj_rib_out: bool,
}

impl UpdateMetadata {
    pub fn peer_key(&self) -> PeerKey {
        PeerKey::new(
            self.peer_type,
            self.peer_distinguisher,
            self.peer_addr,
            self.peer_asn,
            self.peer_bgp_id,
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    pub time_received_ns: DateTime<Utc>,
    pub time_bmp_header_ns: DateTime<Utc>,
    pub router_addr: IpAddr,
    pub router_port: u16,
    pub peer_addr: IpAddr,
    pub peer_bgp_id: Ipv4Addr,
    pub peer_asn: u32,
    pub peer_type: u8,
    pub peer_distinguisher: u64,
    pub prefix_addr: IpAddr,
    pub prefix_len: u8,
    /// RFC 7911 path identifier. Zero is distinct from an ordinary route.
    pub path_id: Option<u32>,
    pub is_post_policy: bool,
    pub is_adj_rib_out: bool,
    pub announced: bool,
    pub synthetic: bool,
    pub attrs: Arc<UpdateAttributes>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct UpdateAttributes {
    pub origin: String,
    pub as_path: Vec<u32>,
    pub next_hop: Option<IpAddr>,
    pub multi_exit_discriminator: Option<u32>,
    pub local_preference: Option<u32>,
    pub only_to_customer: Option<u32>,
    pub atomic_aggregate: bool,
    pub aggregator_asn: Option<u32>,
    pub aggregator_bgp_id: Option<u32>,
    pub communities: Vec<(u32, u16)>,
    pub extended_communities: Vec<(u8, u8, Vec<u8>)>, // (type_high, type_low, value)
    pub large_communities: Vec<(u32, u32, u32)>,      // (global_admin, local_data1, local_data2)
    pub originator_id: Option<u32>,
    pub cluster_list: Vec<u32>,
    pub mp_reach_afi: Option<u16>,
    pub mp_reach_safi: Option<u8>,
    pub mp_unreach_afi: Option<u16>,
    pub mp_unreach_safi: Option<u8>,
}

impl UpdateAttributes {
    pub fn synthetic_withdraw() -> Self {
        Self {
            origin: "INCOMPLETE".to_string(),
            ..Default::default()
        }
    }
}

impl Update {
    /// The same family identifies the tracked route and the NATS subject.
    /// A mapped-looking IPv6 network of length 96 or longer is still IPv6.
    pub fn address_family(&self) -> (u16, u8) {
        let (afi, safi) = if self.announced {
            (self.attrs.mp_reach_afi, self.attrs.mp_reach_safi)
        } else {
            (self.attrs.mp_unreach_afi, self.attrs.mp_unreach_safi)
        };
        let ipv4 = self.prefix_len <= 32 && self.prefix_addr.to_canonical().is_ipv4();
        (afi.unwrap_or(if ipv4 { 1 } else { 2 }), safi.unwrap_or(1))
    }

    pub fn peer_key(&self) -> PeerKey {
        PeerKey::new(
            self.peer_type,
            self.peer_distinguisher,
            self.peer_addr,
            self.peer_asn,
            self.peer_bgp_id,
        )
    }

    /// Generate a partition key for streaming pipelines based on router and peer
    /// This ensures all updates for the same router/peer combination
    /// are routed to the same partition for ordered processing
    pub fn partition_key(&self) -> String {
        format!("{}:{}", self.router_addr, self.peer_addr)
    }
}

pub(crate) fn bmp_header_timestamp(time_bmp_header_ms: i64) -> DateTime<Utc> {
    if time_bmp_header_ms == 0 {
        return DateTime::<Utc>::UNIX_EPOCH;
    }
    Utc.timestamp_millis_opt(time_bmp_header_ms)
        .single()
        .filter(|dt| time_bmp_header_ms > 0 && dt.timestamp_nanos_opt().is_some())
        .unwrap_or_else(|| {
            warn!(
                "failed to parse timestamp: {}, using UNIX_EPOCH",
                time_bmp_header_ms
            );
            DateTime::<Utc>::UNIX_EPOCH
        })
}

pub(crate) fn valid_mp_reach_next_hop(nlri: &Nlri) -> bool {
    match (nlri.afi, nlri.safi) {
        (Afi::Ipv4, Safi::Unicast | Safi::Multicast | Safi::UnicastMulticast | Safi::MplsLabel) => {
            matches!(
                nlri.next_hop,
                Some(
                    NextHopAddress::Ipv4(_)
                        | NextHopAddress::Ipv6(_)
                        | NextHopAddress::Ipv6LinkLocal(_, _)
                )
            )
        }
        (Afi::Ipv6, Safi::Unicast | Safi::Multicast | Safi::UnicastMulticast | Safi::MplsLabel) => {
            matches!(
                nlri.next_hop,
                Some(NextHopAddress::Ipv6(_) | NextHopAddress::Ipv6LinkLocal(_, _))
            )
        }
        // The parser can return an ordinary IP hop for a VPNv6 prefix or
        // keep a nonzero route distinguisher in a VPN next hop.
        (afi @ (Afi::Ipv4 | Afi::Ipv6), Safi::MplsVpn | Safi::MulticastVpn) => {
            match nlri.next_hop {
                Some(NextHopAddress::Ipv4(_)) => afi == Afi::Ipv4,
                Some(NextHopAddress::VpnIpv6(rd, _)) => rd.0 == [0; 8],
                Some(NextHopAddress::VpnIpv6LinkLocal(rd1, _, rd2, _)) => {
                    rd1.0 == [0; 8] && rd2.0 == [0; 8]
                }
                _ => false,
            }
        }
        // Other families have different next-hop encodings. Leave their
        // validation to the parser and the session's warning checks.
        _ => true,
    }
}

type Family = (u16, u8);
const CLASSIC: Family = (1, 1);
type RouteKey = (Family, IpAddr, u8, Option<u32>);

fn family_of(nlri: Option<&Nlri>) -> Family {
    nlri.map_or(CLASSIC, |n| (u16::from(n.afi), u8::from(n.safi)))
}

fn route_key(family: Family, prefix: &NetworkPrefix) -> RouteKey {
    (
        family,
        map_to_ipv6(prefix.prefix.network()),
        prefix.prefix.prefix_len(),
        prefix.path_id,
    )
}

fn overlap_keys(
    announcements: [(Family, &[NetworkPrefix]); 2],
    withdrawals: [(Family, &[NetworkPrefix]); 2],
) -> Option<HashSet<RouteKey, RandomState>> {
    let relevant = announcements.into_iter().filter(|(family, _)| {
        withdrawals
            .iter()
            .any(|(other, prefixes)| other == family && !prefixes.is_empty())
    });
    let count = relevant
        .clone()
        .map(|(_, prefixes)| prefixes.len())
        .sum::<usize>();
    if count == 0 {
        return None;
    }
    let mut keys = HashSet::with_capacity_and_hasher(count, RandomState::default());
    for (family, prefixes) in relevant {
        keys.extend(prefixes.iter().map(|prefix| route_key(family, prefix)));
    }
    Some(keys)
}

pub fn decode_updates(message: RouteMonitoring, metadata: UpdateMetadata) -> Option<Vec<Update>> {
    let bgp_update = match message.bgp_message {
        bgpkit_parser::models::BgpMessage::Update(update) => update,
        _ => return None,
    };

    let attributes = &bgp_update.attributes;
    let reach = attributes.get_reachable_nlri();
    if reach.is_some_and(|nlri| !valid_mp_reach_next_hop(nlri)) {
        return None;
    }
    let unreach = attributes.get_unreachable_nlri();
    let mp_announced = reach.map_or(&[][..], |nlri| nlri.prefixes.as_slice());
    let mp_withdrawn = unreach.map_or(&[][..], |nlri| nlri.prefixes.as_slice());
    let announced_count = bgp_update.announced_prefixes.len() + mp_announced.len();
    let withdrawn_count = bgp_update.withdrawn_prefixes.len() + mp_withdrawn.len();
    let count = announced_count + withdrawn_count;
    if count == 0 {
        return None;
    }

    // NEXT_HOP and MP_REACH describe different sets of announced prefixes.
    let next_hop = attributes.next_hop().map(map_to_ipv6);
    let mp_hop = reach
        .and_then(|nlri| nlri.next_hop)
        .map(|hop| map_to_ipv6(hop.addr()));
    let communities: Vec<MetaCommunity> = attributes.iter_communities().collect();

    let time_bmp_header_ns = bmp_header_timestamp(metadata.time_bmp_header_ns);

    let shared_attrs = Arc::new(UpdateAttributes {
        origin: attributes.origin().to_string(),
        as_path: new_path(attributes.effective_as_path()),
        next_hop: None,
        multi_exit_discriminator: attributes.multi_exit_discriminator(),
        local_preference: attributes.local_preference(),
        only_to_customer: attributes.only_to_customer().map(|asn| asn.to_u32()),
        atomic_aggregate: attributes.atomic_aggregate(),
        aggregator_asn: attributes.aggregator().map(|(asn, _)| asn.to_u32()),
        aggregator_bgp_id: attributes.aggregator().map(|(_, id)| u32::from(id)),
        communities: new_communities(&communities),
        extended_communities: extract_extended_communities(&communities),
        large_communities: extract_large_communities(&communities),
        originator_id: attributes.origin_id().map(u32::from),
        cluster_list: attributes.clusters().map_or_else(Vec::new, |c| c.to_vec()),
        mp_reach_afi: None,
        mp_reach_safi: None,
        mp_unreach_afi: None,
        mp_unreach_safi: None,
    });

    // Create base update template to avoid repetition
    let mut base_update = Update {
        time_received_ns: Utc::now(),
        time_bmp_header_ns,
        router_addr: map_to_ipv6(metadata.router_socket.ip()),
        router_port: metadata.router_socket.port(),
        peer_addr: map_to_ipv6(metadata.peer_addr),
        peer_bgp_id: metadata.peer_bgp_id,
        peer_asn: metadata.peer_asn,
        peer_type: metadata.peer_type,
        peer_distinguisher: metadata.peer_distinguisher,
        is_post_policy: metadata.is_post_policy,
        is_adj_rib_out: metadata.is_adj_rib_out,
        synthetic: false,
        attrs: shared_attrs,

        // These will be overridden per prefix
        prefix_addr: std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        prefix_len: 0,
        path_id: None,
        announced: false,
    };

    // Only an announcement in the same AFI/SAFI can supersede a withdrawal.
    // Keep the common disjoint-family UPDATE out of the hash table entirely.
    let announced_keys = if announced_count == 0 || withdrawn_count == 0 {
        None
    } else {
        overlap_keys(
            [
                (CLASSIC, &bgp_update.announced_prefixes),
                (family_of(reach), mp_announced),
            ],
            [
                (CLASSIC, &bgp_update.withdrawn_prefixes),
                (family_of(unreach), mp_withdrawn),
            ],
        )
    };

    // MP attributes belong to the NLRI in that carrier. Classic routes
    // sharing the UPDATE must keep their own family and next hop.
    let mut updates = Vec::with_capacity(count);
    for (prefixes, announced, hop, mp) in [
        (
            bgp_update.announced_prefixes.as_slice(),
            true,
            next_hop,
            None,
        ),
        (bgp_update.withdrawn_prefixes.as_slice(), false, None, None),
        (mp_announced, true, mp_hop, reach),
        (mp_withdrawn, false, None, unreach),
    ] {
        let family = family_of(mp);
        let mut iter = prefixes
            .iter()
            .filter(|prefix| {
                announced
                    || announced_keys
                        .as_ref()
                        .is_none_or(|keys| !keys.contains(&route_key(family, prefix)))
            })
            .peekable();
        if iter.peek().is_none() {
            continue;
        }
        if mp.is_some() || base_update.attrs.next_hop != hop {
            let attrs = Arc::make_mut(&mut base_update.attrs);
            attrs.next_hop = hop;
            let (afi, safi) = mp
                .map(|nlri| (u16::from(nlri.afi), u8::from(nlri.safi)))
                .unzip();
            attrs.mp_reach_afi = afi.filter(|_| announced);
            attrs.mp_reach_safi = safi.filter(|_| announced);
            attrs.mp_unreach_afi = afi.filter(|_| !announced);
            attrs.mp_unreach_safi = safi.filter(|_| !announced);
        }
        updates.extend(iter.map(|prefix| Update {
            prefix_addr: map_to_ipv6(prefix.prefix.network()),
            prefix_len: prefix.prefix.prefix_len(),
            path_id: prefix.path_id,
            announced,
            ..base_update.clone()
        }));
    }

    Some(updates)
}

pub fn new_metadata(socket: SocketAddr, message: &BmpMessage) -> Option<UpdateMetadata> {
    // Get peer information
    let pph = message.per_peer_header?;
    let peer = Peer::new(pph.peer_bgp_id, pph.peer_ip, pph.peer_asn);

    // Get header information
    let time_bmp_header_ns = (pph.timestamp * 1000.0) as i64;

    let is_post_policy = match pph.peer_flags {
        PerPeerFlags::PeerFlags(flags) => flags.is_post_policy(),
        PerPeerFlags::LocalRibPeerFlags(_) => false,
    };

    let is_adj_rib_out = match pph.peer_flags {
        PerPeerFlags::PeerFlags(flags) => flags.is_adj_rib_out(),
        PerPeerFlags::LocalRibPeerFlags(_) => false,
    };

    Some(UpdateMetadata {
        time_bmp_header_ns,
        router_socket: socket,
        peer_addr: peer.peer_ip,
        peer_bgp_id: peer.peer_bgp_id,
        peer_asn: peer.peer_asn.to_u32(),
        peer_type: u8::from(pph.peer_type),
        peer_distinguisher: pph.peer_distinguisher,
        is_post_policy,
        is_adj_rib_out,
    })
}

pub fn new_peer_from_metadata(metadata: UpdateMetadata) -> Peer {
    Peer::new(
        metadata.peer_bgp_id,
        metadata.peer_addr,
        Asn::new_32bit(metadata.peer_asn),
    )
}

pub fn new_path(path: Option<AsPath>) -> Vec<u32> {
    match path {
        Some(mut path) => {
            let mut constructed_path: Vec<u32> = Vec::new();
            path.coalesce();
            for segment in path.into_segments_iter() {
                if let AsPathSegment::AsSequence(dedup_asns) = segment {
                    for asn in dedup_asns {
                        constructed_path.push(asn.to_u32());
                    }
                }
            }
            constructed_path
        }
        None => Vec::new(),
    }
}

pub fn map_to_ipv6(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V6(v4.to_ipv6_mapped()),
        IpAddr::V6(v6) => IpAddr::V6(v6),
    }
}
