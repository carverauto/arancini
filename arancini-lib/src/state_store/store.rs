use std::net::IpAddr;

use crate::state::TimedPrefix;
use crate::update::{PeerKey, Update};

pub trait StateStore: Send + Sync + 'static {
    // Get (router, peer) tuples from the state
    fn get_peers(&self) -> Vec<(IpAddr, PeerKey)>;

    // Add a peer for a given router in the state
    // If called multiple times, it must not add the peer again
    fn add_peer(&mut self, router_addr: &IpAddr, peer: &PeerKey);

    // Remove a peer for a given router in the state
    // It must remove all updates associated with the router and peer
    fn remove_peer(&mut self, router_addr: &IpAddr, peer: &PeerKey);

    // Get the updates for a specific router and peer from the state
    fn get_updates_by_peer(&self, router_addr: &IpAddr, peer: &PeerKey) -> Vec<TimedPrefix>;

    // Atomically remove and return updates for a specific router and peer older than cutoff_ms
    fn remove_stale_updates(
        &mut self,
        router_addr: &IpAddr,
        peer: &PeerKey,
        cutoff_ms: i64,
    ) -> Vec<TimedPrefix>;

    // Update the state with a new update
    // If the update should be emited downstream, the function must return true, else false
    fn update(&mut self, router_addr: &IpAddr, peer: &PeerKey, update: &Update) -> bool;
}
