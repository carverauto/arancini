use super::*;

fn curate_updates_in_shard(shard: &WorkerShardState, updates: Vec<Update>) -> Result<Vec<Update>> {
    let mut to_emit = Vec::new();
    let mut state = lock_worker_shard(shard)?;
    for update in updates {
        if state.update(&update.router_addr, &update.peer_addr, &update)? {
            to_emit.push(update);
        }
    }
    Ok(to_emit)
}

async fn process_route_monitoring_shard<S: UpdateSender>(
    shard: Option<WorkerShardState>,
    tx: S,
    worker_id: usize,
    metadata: UpdateMetadata,
    body: RouteMonitoring,
) -> Result<()> {
    let updates = decode_updates(body, metadata).unwrap_or_default();
    let update_count = updates.len() as u64;
    counter!("risotto_rx_updates_total").increment(update_count);
    counter!("risotto_arancini_worker_rx_updates_total", "worker" => worker_id.to_string())
        .increment(update_count);

    if updates.is_empty() {
        return Ok(());
    }

    let to_emit = match shard {
        Some(shard) => curate_updates_in_shard(&shard, updates)?,
        None => updates,
    };

    let mut sent_updates = 0_u64;
    for update in to_emit {
        tx.send(update).await?;
        sent_updates += 1;
    }
    counter!("risotto_tx_updates_total").increment(sent_updates);
    counter!("risotto_arancini_worker_tx_updates_total", "worker" => worker_id.to_string())
        .increment(sent_updates);

    Ok(())
}

async fn process_peer_up_shard<S: UpdateSender>(
    shard: Option<WorkerShardState>,
    tx: S,
    worker_id: usize,
    metadata: UpdateMetadata,
) -> Result<()> {
    if let Some(shard) = shard {
        {
            let mut state = lock_worker_shard(&shard)?;
            state.add_peer(&metadata.router_socket.ip(), &metadata.peer_addr)?;
        }

        gauge!(
            "risotto_peer_established",
            "router" => metadata.router_socket.ip().to_string(),
            "peer" => metadata.peer_addr.to_string()
        )
        .set(1);

        let spawn_shard = shard.clone();
        let spawn_tx = tx.clone();
        monoio::spawn(async move {
            if let Err(err) =
                peer_up_withdraws_handler_shard(spawn_shard, spawn_tx, worker_id, metadata, 300)
                    .await
            {
                error!("arancini peer_up stale-withdraw handler failed: {}", err);
            }
        });
    }

    Ok(())
}

async fn peer_up_withdraws_handler_shard<S: UpdateSender>(
    shard: WorkerShardState,
    tx: S,
    worker_id: usize,
    metadata: UpdateMetadata,
    sleep_time: u64,
) -> Result<()> {
    let startup = chrono::Utc::now();
    sleep(Duration::from_secs(sleep_time)).await;

    let stale_prefixes = {
        let state = lock_worker_shard(&shard)?;
        state
            .store
            .get_updates_by_peer(&metadata.router_socket.ip(), &metadata.peer_addr)
            .into_iter()
            .filter(|timed_prefix| timed_prefix.timestamp < startup.timestamp_millis())
            .collect::<Vec<_>>()
    };

    let stale_count = stale_prefixes.len() as u64;
    counter!("risotto_tx_updates_total").increment(stale_count);
    counter!("risotto_arancini_worker_tx_updates_total", "worker" => worker_id.to_string())
        .increment(stale_count);

    for prefix in &stale_prefixes {
        let update = synthesize_withdraw_update(prefix, metadata.clone());
        tx.send(update).await?;
    }

    {
        let mut state = lock_worker_shard(&shard)?;
        for prefix in &stale_prefixes {
            let update = synthesize_withdraw_update(prefix, metadata.clone());
            state
                .store
                .update(&update.router_addr, &metadata.peer_addr, &update);
        }
    }

    Ok(())
}

pub(super) async fn process_peer_down_shard<S: UpdateSender>(
    shard: Option<WorkerShardState>,
    tx: S,
    worker_id: usize,
    metadata: UpdateMetadata,
    _: PeerDownNotification,
) -> Result<()> {
    if let Some(shard) = shard {
        let synthetic_updates = {
            let mut state = lock_worker_shard(&shard)?;
            let prefixes =
                state.get_updates_by_peer(&metadata.router_socket.ip(), &metadata.peer_addr)?;
            let synthetic_updates = prefixes
                .into_iter()
                .map(|prefix| synthesize_withdraw_update(&prefix, metadata.clone()))
                .collect::<Vec<_>>();
            state.remove_peer(&metadata.router_socket.ip(), &metadata.peer_addr)?;
            synthetic_updates
        };

        gauge!(
            "risotto_peer_established",
            "router" => metadata.router_socket.ip().to_string(),
            "peer" => metadata.peer_addr.to_string()
        )
        .set(0);

        let synthetic_count = synthetic_updates.len() as u64;
        counter!("risotto_tx_updates_total").increment(synthetic_count);
        counter!("risotto_arancini_worker_tx_updates_total", "worker" => worker_id.to_string())
            .increment(synthetic_count);
        for update in synthetic_updates {
            tx.send(update).await?;
        }
    }

    Ok(())
}

pub(super) async fn process_bmp_message_shard<S: UpdateSender>(
    shard: Option<WorkerShardState>,
    tx: S,
    worker_id: usize,
    socket: SocketAddr,
    session: &mut RouteSession,
    bytes: &mut Bytes,
) -> Result<()> {
    let message = session
        .decode(bytes)
        .map_err(|err| anyhow::anyhow!("failed to parse BMP message: {err}"))?;
    trace!("{} - {:?}", socket, message);
    let metadata = new_metadata(socket, &message);

    let metric_name = "risotto_bmp_messages_total";
    match message.message_body {
        BmpMessageBody::InitiationMessage(body) => {
            trace!("{}: {:?}", socket, body);
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "initiation")
                .increment(1);
        }
        BmpMessageBody::PeerUpNotification(body) => {
            trace!("{}: {:?}", socket, body);
            let metadata = metadata.ok_or_else(|| {
                anyhow::anyhow!("{}: PeerUpNotification: no per-peer header", socket)
            })?;
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "peer_up_notification")
                .increment(1);
            process_peer_up_shard(shard, tx, worker_id, metadata).await?;
        }
        BmpMessageBody::RouteMonitoring(body) => {
            trace!("{}: {:?}", socket, body);
            let metadata = metadata.ok_or_else(|| {
                anyhow::anyhow!("{}: RouteMonitoring: no per-peer header", socket)
            })?;
            if !metadata.peer_addr.is_unspecified() {
                counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "route_monitoring")
                    .increment(1);
                process_route_monitoring_shard(shard, tx, worker_id, metadata, body).await?;
            }
        }
        BmpMessageBody::RouteMirroring(body) => {
            trace!("{}: {:?}", socket, body);
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "route_mirroring")
                .increment(1);
        }
        BmpMessageBody::PeerDownNotification(body) => {
            trace!("{}: {:?}", socket, body);
            let metadata = metadata.ok_or_else(|| {
                anyhow::anyhow!("{}: PeerDownNotification: no per-peer header", socket)
            })?;
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "peer_down_notification")
                .increment(1);
            process_peer_down_shard(shard, tx, worker_id, metadata, body).await?;
        }
        BmpMessageBody::TerminationMessage(body) => {
            trace!("{}: {:?}", socket, body);
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "termination")
                .increment(1);
        }
        BmpMessageBody::StatsReport(body) => {
            trace!("{}: {:?}", socket, body);
            counter!(metric_name, "router" =>  socket.ip().to_string(), "type" => "stats_report")
                .increment(1);
        }
    }

    Ok(())
}
