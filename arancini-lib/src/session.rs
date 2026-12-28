//! BMP route decoding with per-connection, per-peer ADD-PATH negotiation.
//! A path ID can itself look like a valid ordinary NLRI. A successful parse
//! alone cannot disambiguate those messages.

use crate::update::{PeerKey, valid_mp_reach_next_hop};
use anyhow::{Context, Result, ensure};
use bgpkit_parser::bgp::{attributes::parse_attributes, parse_bgp_message};
use bgpkit_parser::bmp::{
    BmpSession,
    messages::{
        BmpMessage, BmpMessageBody, BmpMsgType, BmpPerPeerHeader, PeerFlags, PerPeerFlags,
        RouteMonitoring, parse_bmp_common_header, parse_per_peer_header,
    },
};
use bgpkit_parser::error::BgpValidationWarning;
use bgpkit_parser::models::{
    Afi, AsnLength, AttrType, AttributeValue, Attributes, BgpMessage, NetworkPrefix, Safi,
};
use bgpkit_parser::parser::utils::ReadUtils;
use bytes::{Buf, Bytes};
use std::collections::HashMap;

type Family = (Afi, Safi);

#[derive(Default)]
struct Negotiated {
    inbound: Vec<Family>,
    outbound: Vec<Family>,
}

/// Keep one of these per TCP connection. A new Peer Up replaces both
/// directions, even if neither OPEN advertises the capability.
#[derive(Default)]
pub struct RouteSession {
    peers: HashMap<PeerKey, Negotiated>,
}

impl RouteSession {
    /// Apply a peer lifecycle message decoded outside this session.
    /// Collectors with their own Peer Up parser must pass both OPENs here
    /// before calling [`Self::decode`] for route monitoring. The default
    /// decoder already observes every peer event it handles.
    pub fn observe(&mut self, message: &BmpMessage) {
        if matches!(message.message_body, BmpMessageBody::TerminationMessage(_)) {
            self.peers.clear();
            return;
        }
        let Some(header) = message.per_peer_header else {
            return;
        };
        match &message.message_body {
            BmpMessageBody::PeerUpNotification(up) => {
                // Delegate OPEN negotiation to bgpkit. Keep only the result
                // for the lifetime of this peer, including an explicit empty set.
                let mut session = BmpSession::new();
                session.observe_peer_up(&header, up);
                let mut negotiated = Negotiated::default();
                let mut direction = header;
                if let PerPeerFlags::PeerFlags(mut flags) = header.peer_flags {
                    flags.remove(PeerFlags::IS_ADJ_RIB_OUT);
                    direction.peer_flags = PerPeerFlags::PeerFlags(flags);
                    negotiated.inbound = session.add_path_families(&direction).to_vec();
                    flags.insert(PeerFlags::IS_ADJ_RIB_OUT);
                    direction.peer_flags = PerPeerFlags::PeerFlags(flags);
                    negotiated.outbound = session.add_path_families(&direction).to_vec();
                }
                self.peers
                    .insert(PeerKey::from_per_peer_header(&header), negotiated);
            }
            BmpMessageBody::PeerDownNotification(_) => {
                self.peers.remove(&PeerKey::from_per_peer_header(&header));
            }
            _ => {}
        }
    }

    fn route(&self, header: &BmpPerPeerHeader, data: &mut Bytes) -> Result<RouteMonitoring> {
        let asn_len = header.asn_length();
        let families = self
            .peers
            .get(&PeerKey::from_per_peer_header(header))
            .map_or(&[][..], |known| {
                let outbound = matches!(
                    header.peer_flags,
                    PerPeerFlags::PeerFlags(flags) if flags.is_adj_rib_out()
                );
                if outbound {
                    &known.outbound
                } else {
                    &known.inbound
                }
            });
        let (remaining, bgp_message) = negotiated_update(data, &asn_len, families)?;
        *data = remaining;
        Ok(RouteMonitoring {
            bgp_message,
            tlvs: vec![],
        })
    }

    /// Decode a complete BMP frame. Other versions and non-route messages
    /// retain bgpkit's own framing and TLV handling.
    pub fn decode(&mut self, data: &mut Bytes) -> Result<BmpMessage> {
        if data.first() == Some(&3) && data.get(5) == Some(&(BmpMsgType::RouteMonitoring as u8)) {
            let common_header = parse_bmp_common_header(data)?;
            let count = (common_header.msg_len as usize)
                .checked_sub(6)
                .context("invalid BMP length")?;
            ensure!(data.len() >= count, "truncated BMP body");
            let mut body = data.split_to(count);
            let header = parse_per_peer_header(&mut body)?;
            let route = self.route(&header, &mut body)?;
            return Ok(BmpMessage {
                common_header,
                per_peer_header: Some(header),
                message_body: BmpMessageBody::RouteMonitoring(route),
            });
        }
        let message = bgpkit_parser::parse_bmp_msg(data)?;
        self.observe(&message);
        Ok(message)
    }
}

fn check_nlri(attrs: &Attributes) -> Result<()> {
    for warning in attrs.validation_warnings() {
        match warning {
            BgpValidationWarning::MalformedNlri { .. }
            | BgpValidationWarning::InvalidMpReachNextHop { .. }
            | BgpValidationWarning::VpnNextHopNonZeroRd { .. }
            | BgpValidationWarning::OptionalAttributeError {
                attr_type: AttrType::MP_REACHABLE_NLRI | AttrType::MP_UNREACHABLE_NLRI,
                ..
            }
            | BgpValidationWarning::PartialAttributeError {
                attr_type: AttrType::MP_REACHABLE_NLRI | AttrType::MP_UNREACHABLE_NLRI,
                ..
            } => anyhow::bail!("malformed route-monitoring NLRI"),
            _ => {}
        }
    }
    for value in attrs {
        if let AttributeValue::MpReachNlri(nlri) = value {
            ensure!(
                valid_mp_reach_next_hop(nlri),
                "malformed MP_REACH_NLRI next hop"
            );
        }
    }
    Ok(())
}

fn word(data: &[u8]) -> Result<usize> {
    let [hi, lo, ..] = data else {
        anyhow::bail!("truncated BGP length");
    };
    Ok(u16::from_be_bytes([*hi, *lo]) as usize)
}

struct Carrier {
    kind: AttrType,
    add: bool,
    raw: std::ops::Range<usize>,
    offset: usize,
}

/// Locate the MP carriers without decoding or copying any prefixes. A
/// message may contain classic IPv4 and a different negotiated MP family.
fn carriers(mut attrs: &[u8], families: &[Family]) -> Result<[Option<Carrier>; 2]> {
    let mut mp = [None, None];
    let mut start = 0;
    while !attrs.is_empty() {
        ensure!(attrs.len() >= 3, "truncated BGP attribute header");
        let (offset, len) = if attrs[0] & 0x10 != 0 {
            (4, word(&attrs[2..])?)
        } else {
            (3, attrs[2] as usize)
        };
        ensure!(attrs.len() >= offset + len, "truncated BGP attribute");
        let (raw, rest) = attrs.split_at(offset + len);
        attrs = rest;
        let range = start..start + raw.len();
        start = range.end;
        let (index, kind) = match raw[1] {
            14 => (0, AttrType::MP_REACHABLE_NLRI),
            15 => (1, AttrType::MP_UNREACHABLE_NLRI),
            _ => continue,
        };
        ensure!(len >= 3 && mp[index].is_none(), "invalid MP NLRI carrier");
        let afi = word(&raw[offset..])?;
        let safi = raw[offset + 2];
        let add = families
            .iter()
            .any(|&(a, s)| usize::from(u16::from(a)) == afi && u8::from(s) == safi);
        mp[index] = Some(Carrier {
            kind,
            add,
            raw: range,
            offset,
        });
    }
    Ok(mp)
}

fn negotiated_update(
    data: &Bytes,
    asn: &AsnLength,
    families: &[Family],
) -> Result<(Bytes, BgpMessage)> {
    if data.get(18) != Some(&2) {
        let mut cursor = data.clone();
        let message = parse_bgp_message(&mut cursor, false, asn)?;
        return Ok((cursor, message));
    }
    let length = word(&data[16..])?;
    ensure!(
        (23..=data.len()).contains(&length),
        "invalid BGP UPDATE length"
    );
    let withdrawn_len = word(&data[19..])?;
    let attr_start = 23 + withdrawn_len;
    ensure!(attr_start <= length, "truncated BGP withdrawn routes");
    let attr_end = attr_start + word(&data[attr_start - 2..])?;
    ensure!(attr_end <= length, "truncated BGP attributes");
    let classic = families.contains(&(Afi::Ipv4, Safi::Unicast));
    let mp = carriers(&data[attr_start..attr_end], families)?;
    let add = if withdrawn_len == 0 && attr_end == length {
        mp.iter().flatten().next().map_or(classic, |m| m.add)
    } else {
        classic
    };
    let mut cursor = data.clone();
    let mut message = parse_bgp_message(&mut cursor, add, asn)?;
    let BgpMessage::Update(u) = &mut message else {
        anyhow::bail!("expected UPDATE")
    };

    for m in mp.into_iter().flatten() {
        let parsed = if m.kind == AttrType::MP_REACHABLE_NLRI {
            u.attributes.get_reachable_nlri()
        } else {
            u.attributes.get_unreachable_nlri()
        };
        let guessed = !m.add
            && parsed
                .and_then(|n| n.prefixes.first())
                .is_some_and(|p| p.path_id.is_some());
        let reparse = m.add != add;
        if reparse || guessed {
            let raw = data.slice(attr_start + m.raw.start..attr_start + m.raw.end);
            repair_carrier(&mut u.attributes, raw, asn, m, reparse)?;
        }
    }
    check_nlri(&u.attributes)?;

    // The ordinary parser guesses ADD-PATH on a leading default route.
    // A known non-ADD-PATH Peer Up is authoritative here.
    if !classic {
        for (list, range) in [
            (&mut u.withdrawn_prefixes, 21..attr_start - 2),
            (&mut u.announced_prefixes, attr_end..length),
        ] {
            if list.first().is_some_and(|p| p.path_id.is_some()) {
                read_ordinary(data.slice(range), Afi::Ipv4, list)?;
            }
        }
    }
    Ok((cursor, message))
}

fn read_ordinary(mut bytes: Bytes, afi: Afi, list: &mut Vec<NetworkPrefix>) -> Result<()> {
    list.clear();
    while bytes.has_remaining() {
        list.push(bytes.read_nlri_prefix(&afi, false)?);
    }
    Ok(())
}

// bgpkit takes one ADD-PATH switch for a whole UPDATE. Only a mixed
// negotiation needs a second attribute parse; an ambiguous default route
// reuses the parsed carrier and re-reads ordinary prefixes.
fn repair_carrier(
    attrs: &mut Attributes,
    raw: Bytes,
    asn: &AsnLength,
    m: Carrier,
    reparse: bool,
) -> Result<()> {
    let prior = std::mem::take(attrs);
    for warning in prior.validation_warnings() {
        match warning {
            BgpValidationWarning::OptionalAttributeError { attr_type, .. }
            | BgpValidationWarning::PartialAttributeError { attr_type, .. }
                if reparse && *attr_type == m.kind => {}
            other => attrs.add_validation_warning(other.clone()),
        }
    }
    let mut existing = None;
    for attr in prior.into_attributes_iter() {
        if attr.value.attr_type() == m.kind {
            existing = Some(attr);
        } else {
            attrs.add_attr(attr);
        }
    }
    let mut replacement = if reparse {
        let parsed = parse_attributes(raw.clone(), asn, m.add, None, None, None)?;
        check_nlri(&parsed)?;
        parsed
            .into_attributes_iter()
            .find(|a| a.value.attr_type() == m.kind)
            .context("missing negotiated MP attribute")?
    } else {
        existing.context("missing negotiated MP attribute")?
    };
    let nlri = match &mut replacement.value {
        AttributeValue::MpReachNlri(n) | AttributeValue::MpUnreachNlri(n) => n,
        _ => anyhow::bail!("invalid MP attribute"),
    };
    if !m.add && nlri.prefixes.first().is_some_and(|p| p.path_id.is_some()) {
        // AFI + SAFI, then for MP_REACH a counted next hop and reserved byte.
        let mut start = m.offset + 3;
        if m.kind == AttrType::MP_REACHABLE_NLRI {
            start += 2 + usize::from(*raw.get(start).context("short MP next hop")?);
        }
        ensure!(start <= raw.len(), "truncated MP next hop");
        read_ordinary(raw.slice(start..), nlri.afi, &mut nlri.prefixes)?;
    }

    attrs.add_attr(replacement);
    Ok(())
}
