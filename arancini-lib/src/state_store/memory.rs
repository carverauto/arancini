use ahash::RandomState;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;

use crate::state::TimedPrefix;
use crate::state_store::store::StateStore;
use crate::update::{PeerKey, Update, map_to_ipv6};

#[derive(Serialize, Deserialize, Clone)]
pub struct MemoryStore {
    routers: HashMap<IpAddr, Router, RandomState>,
}

impl MemoryStore {
    pub fn new() -> MemoryStore {
        MemoryStore {
            routers: HashMap::with_hasher(RandomState::default()),
        }
    }

    fn _get_router(&mut self, router_addr: &IpAddr) -> &mut Router {
        // Route updates use mapped IPv4 addresses, while BMP peer events
        // can carry native IPv4 addresses for the same router and peer.
        self.routers
            .entry(map_to_ipv6(*router_addr))
            .or_insert_with(Router::new)
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl StateStore for MemoryStore {
    fn add_peer(&mut self, router_addr: &IpAddr, peer: &PeerKey) {
        let router = self._get_router(router_addr);
        router.add_peer(&peer.normalized());
    }

    fn remove_peer(&mut self, router_addr: &IpAddr, peer: &PeerKey) {
        let router = self._get_router(router_addr);
        router.remove_peer(&peer.normalized());
    }

    fn get_peers(&self) -> Vec<(IpAddr, PeerKey)> {
        let mut peers = Vec::new();
        for (router_addr, router) in &self.routers {
            for peer in router.peers.keys() {
                peers.push((*router_addr, *peer));
            }
        }
        peers
    }

    fn get_updates_by_peer(&self, router_addr: &IpAddr, peer: &PeerKey) -> Vec<TimedPrefix> {
        self.routers
            .get(&map_to_ipv6(*router_addr))
            .and_then(|router| router.peers.get(&peer.normalized()))
            .map(|peer| peer.updates.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn remove_stale_updates(
        &mut self,
        router_addr: &IpAddr,
        peer: &PeerKey,
        cutoff_ms: i64,
    ) -> Vec<TimedPrefix> {
        let Some(router) = self.routers.get_mut(&map_to_ipv6(*router_addr)) else {
            return Vec::new();
        };
        let Some(peer) = router.peers.get_mut(&peer.normalized()) else {
            return Vec::new();
        };
        let mut stale = Vec::new();
        peer.updates.retain(|entry| {
            if entry.timestamp < cutoff_ms {
                stale.push(entry.clone());
                false
            } else {
                true
            }
        });
        stale
    }

    fn update(&mut self, router_addr: &IpAddr, peer: &PeerKey, update: &Update) -> bool {
        let router = self._get_router(router_addr);
        router.update(&peer.normalized(), update)
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Peer {
    pub peer: PeerKey,
    pub updates: HashSet<TimedPrefix, RandomState>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Router {
    peers: HashMap<PeerKey, Peer, RandomState>,
}

impl Router {
    fn new() -> Router {
        Router {
            peers: HashMap::with_hasher(RandomState::default()),
        }
    }

    fn add_peer(&mut self, peer: &PeerKey) {
        self.peers.entry(*peer).or_insert_with(|| Peer {
            peer: *peer,
            updates: HashSet::with_hasher(RandomState::default()),
        });
    }

    fn remove_peer(&mut self, peer: &PeerKey) {
        self.peers.remove(peer);
    }

    fn update(&mut self, peer: &PeerKey, update: &Update) -> bool {
        self.add_peer(peer);
        let peer = self.peers.get_mut(peer).unwrap();

        let now: i64 = chrono::Utc::now().timestamp_millis();
        let timed_prefix = TimedPrefix {
            prefix_addr: map_to_ipv6(update.prefix_addr),
            prefix_len: update.prefix_len,
            path_id: update.path_id,
            family: update.address_family(),
            is_post_policy: update.is_post_policy,
            is_adj_rib_out: update.is_adj_rib_out,
            timestamp: now,
        };

        // Replace also refreshes the timestamp. Both operations tell us if
        // the route changed membership in a single hash table lookup.
        if update.announced {
            peer.updates.replace(timed_prefix).is_none()
        } else {
            peer.updates.remove(&timed_prefix)
        }
    }
}
