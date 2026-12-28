use super::*;

#[derive(Debug, Clone, Copy)]
struct SessionOwnerEntry {
    worker_id: usize,
    ref_count: usize,
}

#[derive(Debug, Clone, Default)]
pub(super) struct SessionOwnerRegistry {
    owners: Arc<std::sync::Mutex<HashMap<IpAddr, SessionOwnerEntry>>>,
}

#[derive(Debug)]
pub(super) struct SessionOwnerGuard {
    registry: SessionOwnerRegistry,
    router_ip: IpAddr,
    worker_id: usize,
}

impl SessionOwnerRegistry {
    pub(super) fn claim(&self, router_ip: IpAddr, worker_id: usize) -> Result<SessionOwnerGuard> {
        let mut owners = self
            .owners
            .lock()
            .map_err(|_| anyhow::anyhow!("session owner registry lock poisoned"))?;
        match owners.entry(router_ip) {
            Entry::Vacant(slot) => {
                slot.insert(SessionOwnerEntry {
                    worker_id,
                    ref_count: 1,
                });
            }
            Entry::Occupied(mut slot) => {
                let owner = slot.get_mut();
                if owner.worker_id != worker_id {
                    counter!("risotto_arancini_session_ownership_conflicts_total").increment(1);
                    anyhow::bail!(
                        "router {} already owned by worker {}, worker {} cannot claim",
                        router_ip,
                        owner.worker_id,
                        worker_id
                    );
                }
                owner.ref_count += 1;
                counter!("risotto_arancini_session_duplicate_claims_total").increment(1);
            }
        }

        counter!("risotto_arancini_session_claim_total").increment(1);
        Ok(SessionOwnerGuard {
            registry: self.clone(),
            router_ip,
            worker_id,
        })
    }

    pub(super) fn assert_owner(&self, router_ip: IpAddr, worker_id: usize) -> Result<()> {
        let owners = self
            .owners
            .lock()
            .map_err(|_| anyhow::anyhow!("session owner registry lock poisoned"))?;
        match owners.get(&router_ip) {
            Some(owner) if owner.worker_id == worker_id => Ok(()),
            Some(owner) => {
                counter!("risotto_arancini_session_ownership_assert_failures_total").increment(1);
                anyhow::bail!(
                    "router {} ownership mismatch: expected worker {}, found worker {}",
                    router_ip,
                    worker_id,
                    owner.worker_id
                )
            }
            None => {
                counter!("risotto_arancini_session_ownership_assert_failures_total").increment(1);
                anyhow::bail!(
                    "router {} has no active owner while asserting worker {}",
                    router_ip,
                    worker_id
                )
            }
        }
    }

    pub(super) fn release(&self, router_ip: IpAddr, worker_id: usize) {
        let mut owners = match self.owners.lock() {
            Ok(owners) => owners,
            Err(_) => {
                error!("session owner registry lock poisoned during release");
                return;
            }
        };

        let mut remove_entry = false;
        if let Some(owner) = owners.get_mut(&router_ip) {
            if owner.worker_id != worker_id {
                counter!("risotto_arancini_session_ownership_assert_failures_total").increment(1);
                warn!(
                    "router {} release by worker {} rejected; owned by worker {}",
                    router_ip, worker_id, owner.worker_id
                );
                return;
            }

            if owner.ref_count > 1 {
                owner.ref_count -= 1;
            } else {
                remove_entry = true;
            }
            counter!("risotto_arancini_session_release_total").increment(1);
        }

        if remove_entry {
            owners.remove(&router_ip);
        }
    }
}

impl SessionOwnerGuard {
    pub(super) fn assert_owner(&self) -> Result<()> {
        self.registry.assert_owner(self.router_ip, self.worker_id)
    }
}

impl Drop for SessionOwnerGuard {
    fn drop(&mut self) {
        self.registry.release(self.router_ip, self.worker_id);
    }
}
