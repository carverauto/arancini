//! Synthetic BMP v3 frames for negotiated ADD-PATH tests.
use bytes::Bytes;

pub fn frame(kind: u8, flags: u8, body: &[u8]) -> Bytes {
    frame_for_peer(kind, 0, 0, flags, body)
}

pub fn frame_for_peer(
    kind: u8,
    peer_type: u8,
    distinguisher: u64,
    flags: u8,
    body: &[u8],
) -> Bytes {
    let mut bytes = vec![3, 0, 0, 0, 0, kind, peer_type, flags];
    bytes.extend_from_slice(&distinguisher.to_be_bytes());
    bytes.extend_from_slice(&[0; 12]);
    bytes.extend_from_slice(&[192, 0, 2, 1]);
    bytes.extend_from_slice(&64512_u32.to_be_bytes());
    bytes.extend_from_slice(&[192, 0, 2, 2]);
    bytes.extend_from_slice(&1_700_000_000_u32.to_be_bytes());
    bytes.extend_from_slice(&42_u32.to_be_bytes());
    bytes.extend_from_slice(body);
    let len = bytes.len() as u32;
    bytes[1..5].copy_from_slice(&len.to_be_bytes());
    bytes.into()
}

fn bgp(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0xff; 16];
    bytes.extend_from_slice(&((19 + body.len()) as u16).to_be_bytes());
    bytes.push(kind);
    bytes.extend_from_slice(body);
    bytes
}

fn open(afi: u8, mode: u8, id: u8) -> Vec<u8> {
    let mut body = vec![4, 0xfc, id, 0, 90, 192, 0, 2, id];
    if mode == 0 {
        body.push(0);
    } else {
        body.extend_from_slice(&[8, 2, 6, 69, 4, 0, afi, 1, mode]);
    }
    bgp(1, &body)
}

pub fn peer_up(afi: u8, send: u8, receive: u8) -> Bytes {
    peer_up_for_peer(0, 0, afi, send, receive)
}

pub fn peer_up_for_peer(
    peer_type: u8,
    distinguisher: u64,
    afi: u8,
    send: u8,
    receive: u8,
) -> Bytes {
    let mut data = vec![0; 12];
    data.extend_from_slice(&[192, 0, 2, 3, 0, 179, 0, 179]);
    data.extend_from_slice(&open(afi, send, 3));
    data.extend_from_slice(&open(afi, receive, 2));
    frame_for_peer(3, peer_type, distinguisher, 0, &data)
}

pub fn ipv4(path: Option<u32>) -> Vec<u8> {
    let mut prefix = Vec::new();
    if let Some(id) = path {
        prefix.extend_from_slice(&id.to_be_bytes());
    }
    prefix.extend_from_slice(&[24, 198, 51, 100]);
    prefix
}

pub fn ipv6(path: Option<u32>, withdraw: bool) -> Vec<u8> {
    let mut mp = vec![0, 2, 1];
    if !withdraw {
        mp.push(16);
        mp.extend_from_slice(&[0x20, 1, 0xd, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
        mp.push(0);
    }
    if let Some(id) = path {
        mp.extend_from_slice(&id.to_be_bytes());
    }
    mp.extend_from_slice(&[96, 0x20, 1, 0x0d, 0xb8, 0, 1, 0, 0, 0, 0, 0, 0]);
    let mut attr = vec![0x80, if withdraw { 15 } else { 14 }, mp.len() as u8];
    attr.extend_from_slice(&mp);
    attr
}

pub fn mp_reach(afi: u16, safi: u8, next_hop: &[u8], nlri: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&afi.to_be_bytes());
    body.push(safi);
    body.push(next_hop.len() as u8);
    body.extend_from_slice(next_hop);
    body.push(0);
    body.extend_from_slice(nlri);
    let mut attr = vec![0x80, 14, body.len() as u8];
    attr.extend_from_slice(&body);
    attr
}

pub fn mp_unreach(afi: u16, safi: u8, nlri: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&afi.to_be_bytes());
    body.push(safi);
    body.extend_from_slice(nlri);
    let mut attr = vec![0x80, 15, body.len() as u8];
    attr.extend_from_slice(&body);
    attr
}

pub fn update(flags: u8, v4: &[u8], mp: &[u8], withdraw: bool) -> Bytes {
    update_for_peer(0, 0, flags, v4, mp, withdraw)
}

pub fn update_mixed(flags: u8, withdrawn: &[u8], mp: &[u8], announced: &[u8]) -> Bytes {
    update_parts_for_peer(0, 0, flags, withdrawn, mp, announced)
}

pub fn update_for_peer(
    peer_type: u8,
    distinguisher: u64,
    flags: u8,
    v4: &[u8],
    mp: &[u8],
    withdraw: bool,
) -> Bytes {
    let (removed, added) = if withdraw {
        (v4, &[][..])
    } else {
        (&[][..], v4)
    };
    update_parts_for_peer(peer_type, distinguisher, flags, removed, mp, added)
}

fn update_parts_for_peer(
    peer_type: u8,
    distinguisher: u64,
    flags: u8,
    removed: &[u8],
    mp: &[u8],
    added: &[u8],
) -> Bytes {
    let mut data = Vec::from((removed.len() as u16).to_be_bytes());
    data.extend_from_slice(removed);
    data.extend_from_slice(&(mp.len() as u16).to_be_bytes());
    data.extend_from_slice(mp);
    data.extend_from_slice(added);
    frame_for_peer(0, peer_type, distinguisher, flags, &bgp(2, &data))
}
