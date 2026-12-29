use bgpkit_parser::models::*;

pub fn new_communities(communities: &[MetaCommunity]) -> Vec<(u32, u16)> {
    communities
        .iter()
        .filter_map(|community| match community {
            MetaCommunity::Plain(community) => match community {
                bgpkit_parser::models::Community::Custom(asn, value) => {
                    Some((asn.to_u32(), *value))
                }
                // Well-known communities use reserved ASN 65535 (0xFFFF)
                bgpkit_parser::models::Community::NoExport => Some((0xFFFF, 0xFF01)),
                bgpkit_parser::models::Community::NoAdvertise => Some((0xFFFF, 0xFF02)),
                bgpkit_parser::models::Community::NoExportSubConfed => Some((0xFFFF, 0xFF03)),
            },
            // For extended and large communities, we could extract the first 32 bits
            // but since the return type is (u32, u16), we'll skip them for now
            // as they don't fit the standard community format
            MetaCommunity::Extended(_)
            | MetaCommunity::Ipv6Extended(_)
            | MetaCommunity::Large(_) => None,
        })
        .collect()
}

// Helper functions for extracting community data into simple types.
// Extended communities are reported as (type, subtype, value), with the octets they have on the wire.
pub(super) fn extract_extended_communities(
    communities: &[MetaCommunity],
) -> Vec<(u8, u8, Vec<u8>)> {
    communities
        .iter()
        .filter_map(|community| match community {
            MetaCommunity::Extended(ext_comm) => {
                let type_byte = u8::from(ext_comm.community_type());
                match ext_comm {
                    bgpkit_parser::models::ExtendedCommunity::TransitiveTwoOctetAs(ec)
                    | bgpkit_parser::models::ExtendedCommunity::NonTransitiveTwoOctetAs(ec) => {
                        Some((
                            type_byte,
                            ec.subtype,
                            [
                                &ec.global_admin.to_u32().to_be_bytes()[2..],
                                &ec.local_admin,
                            ]
                            .concat(),
                        ))
                    }
                    bgpkit_parser::models::ExtendedCommunity::TransitiveIpv4Addr(ec)
                    | bgpkit_parser::models::ExtendedCommunity::NonTransitiveIpv4Addr(ec)
                    | bgpkit_parser::models::ExtendedCommunity::FlowSpecRedirectIpv4(ec) => Some((
                        type_byte,
                        ec.subtype,
                        [
                            ec.global_admin.octets().as_slice(),
                            ec.local_admin.as_slice(),
                        ]
                        .concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::TransitiveFourOctetAs(ec)
                    | bgpkit_parser::models::ExtendedCommunity::NonTransitiveFourOctetAs(ec)
                    | bgpkit_parser::models::ExtendedCommunity::FlowSpecRedirectFourOctetAs(ec) => {
                        Some((
                            type_byte,
                            ec.subtype,
                            [
                                ec.global_admin.to_u32().to_be_bytes().as_slice(),
                                ec.local_admin.as_slice(),
                            ]
                            .concat(),
                        ))
                    }
                    bgpkit_parser::models::ExtendedCommunity::TransitiveOpaque(ec)
                    | bgpkit_parser::models::ExtendedCommunity::NonTransitiveOpaque(ec) => {
                        Some((type_byte, ec.subtype, ec.value.to_vec()))
                    }
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecTrafficRate(fs) => Some((
                        type_byte,
                        0x06,
                        [
                            &fs.as_number.to_be_bytes()[..],
                            &fs.rate_bytes_per_sec.to_be_bytes()[..],
                        ]
                        .concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecTrafficAction(fs) => {
                        // The sample bit is 0x02 and the terminal bit 0x01 of the last octet.
                        let flags = (u8::from(fs.sample) << 1) | u8::from(fs.terminal);
                        Some((type_byte, 0x07, vec![0, 0, 0, 0, 0, flags]))
                    }
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecRedirect(ec) => Some((
                        type_byte,
                        ec.subtype,
                        [
                            &ec.global_admin.to_u32().to_be_bytes()[2..],
                            &ec.local_admin,
                        ]
                        .concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecTrafficMarking(fs) => {
                        Some((type_byte, 0x09, vec![0, 0, 0, 0, 0, fs.dscp]))
                    }
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecTrafficRatePackets(fs) => {
                        Some((
                            type_byte,
                            0x0c,
                            [
                                &fs.as_number.to_be_bytes()[..],
                                &fs.rate_packets_per_sec.to_be_bytes()[..],
                            ]
                            .concat(),
                        ))
                    }
                    bgpkit_parser::models::ExtendedCommunity::FlowSpecRedirectToIpv4(fs) => Some((
                        type_byte,
                        0x0c,
                        [&fs.target.octets()[..], &[0, u8::from(fs.copy)]].concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::MacMobility(mobility) => Some((
                        type_byte,
                        0x00,
                        [
                            &[u8::from(mobility.sticky), 0][..],
                            &mobility.sequence.to_be_bytes()[..],
                        ]
                        .concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::LinkBandwidth(lb) => Some((
                        type_byte,
                        0x04,
                        [
                            &lb.global_admin.to_be_bytes()[..],
                            &lb.bandwidth.to_be_bytes()[..],
                        ]
                        .concat(),
                    )),
                    bgpkit_parser::models::ExtendedCommunity::Raw(raw) => {
                        Some((raw[0], raw[1], raw[2..].to_vec()))
                    }
                }
            }
            MetaCommunity::Ipv6Extended(ipv6_ext_comm) => {
                let type_byte = u8::from(ipv6_ext_comm.community_type);
                Some((
                    type_byte,
                    ipv6_ext_comm.subtype,
                    [
                        ipv6_ext_comm.global_admin.octets().as_slice(),
                        &ipv6_ext_comm.local_admin,
                    ]
                    .concat(),
                ))
            }
            _ => None,
        })
        .collect()
}

pub(super) fn extract_large_communities(communities: &[MetaCommunity]) -> Vec<(u32, u32, u32)> {
    communities
        .iter()
        .filter_map(|community| match community {
            MetaCommunity::Large(large_comm) => Some((
                large_comm.global_admin,
                large_comm.local_data[0],
                large_comm.local_data[1],
            )),
            _ => None,
        })
        .collect()
}
