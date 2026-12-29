use super::*;

pub(super) fn spawn_snapshot_sidecar_thread(
    rx: SnapshotRx,
    curation_cfg: CurationConfig,
    nats_cfg: NatsConfig,
) -> Result<()> {
    std::thread::Builder::new()
        .name("arancini-snapshot-sidecar".to_string())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(err) => {
                    error!("failed to build arancini snapshot sidecar runtime: {}", err);
                    return;
                }
            };

            runtime.block_on(async move {
                if let Err(err) = snapshot_sidecar_loop(rx, curation_cfg, nats_cfg).await {
                    error!("arancini snapshot sidecar failed: {}", err);
                }
            });
        })
        .map(|_| ())
        .map_err(|err| anyhow::anyhow!("failed to spawn snapshot sidecar thread: {}", err))
}

async fn get_or_create_kv_store(
    js: &jetstream::Context,
    bucket: &str,
) -> Result<jetstream::kv::Store> {
    match js.get_key_value(bucket).await {
        Ok(kv) => Ok(kv),
        Err(_) => {
            js.create_key_value(jetstream::kv::Config {
                bucket: bucket.to_string(),
                ..Default::default()
            })
            .await
            .map_err(|err| anyhow::anyhow!("failed to create key-value bucket {}: {}", bucket, err))
        }
    }
}

async fn get_or_create_object_store(
    js: &jetstream::Context,
    bucket: &str,
) -> Result<jetstream::object_store::ObjectStore> {
    match js.get_object_store(bucket).await {
        Ok(store) => Ok(store),
        Err(_) => js
            .create_object_store(jetstream::object_store::Config {
                bucket: bucket.to_string(),
                ..Default::default()
            })
            .await
            .map_err(|err| {
                anyhow::anyhow!("failed to create object store bucket {}: {}", bucket, err)
            }),
    }
}

async fn snapshot_sidecar_loop(
    rx: SnapshotRx,
    curation_cfg: CurationConfig,
    nats_cfg: NatsConfig,
) -> Result<()> {
    let client = crate::nats::connect(&nats_cfg).await.map_err(|err| {
        anyhow::anyhow!(
            "failed to connect snapshot sidecar to NATS {}: {}",
            nats_cfg.server,
            err
        )
    })?;
    let js = jetstream::new(client);
    let kv = get_or_create_kv_store(&js, &curation_cfg.snapshot_nats_kv_bucket).await?;
    let object_store =
        get_or_create_object_store(&js, &curation_cfg.snapshot_nats_object_store_bucket).await?;

    info!(
        "arancini snapshot sidecar connected to {} (kv={}, object_store={})",
        nats_cfg.server,
        curation_cfg.snapshot_nats_kv_bucket,
        curation_cfg.snapshot_nats_object_store_bucket
    );

    loop {
        let command = match rx.recv().await {
            Ok(command) => command,
            Err(_) => break,
        };
        if let Some(capacity) = rx.capacity() {
            gauge!("risotto_arancini_snapshot_queue_fill_ratio")
                .set(rx.len() as f64 / capacity as f64);
        }
        gauge!("risotto_arancini_snapshot_queue_depth").set(rx.len() as f64);

        match command {
            SnapshotCommand::Persist { worker_id, payload } => {
                let object_name = worker_snapshot_object_name(worker_id);
                let payload_size_bytes = payload.len();
                let mut reader = BytesAsyncReader::new(Bytes::from(payload));
                if let Err(err) = object_store.put(object_name.as_str(), &mut reader).await {
                    counter!("risotto_arancini_snapshot_errors_total").increment(1);
                    error!(
                        "snapshot sidecar failed object-store put for {}: {}",
                        object_name, err
                    );
                    continue;
                }

                let manifest = SnapshotManifest {
                    object_name,
                    updated_unix_ms: chrono::Utc::now().timestamp_millis(),
                    payload_size_bytes,
                    format_version: 1,
                };
                let manifest_key = worker_snapshot_manifest_key(worker_id);
                let manifest_payload = match serde_json::to_vec(&manifest) {
                    Ok(payload) => payload,
                    Err(err) => {
                        counter!("risotto_arancini_snapshot_errors_total").increment(1);
                        error!(
                            "snapshot sidecar failed to encode snapshot manifest: {}",
                            err
                        );
                        continue;
                    }
                };
                if let Err(err) = kv.put(manifest_key.clone(), manifest_payload.into()).await {
                    counter!("risotto_arancini_snapshot_errors_total").increment(1);
                    error!(
                        "snapshot sidecar failed kv put for {}: {}",
                        manifest_key, err
                    );
                    continue;
                }
                counter!("risotto_arancini_snapshot_persist_total").increment(1);
            }
            SnapshotCommand::Restore { worker_id, reply } => {
                let response = async {
                    let manifest_key = worker_snapshot_manifest_key(worker_id);
                    let manifest_bytes = match tokio::time::timeout(
                        SNAPSHOT_RESTORE_KV_GET_TIMEOUT,
                        kv.get(manifest_key.clone()),
                    )
                    .await
                    {
                        Ok(Ok(Some(bytes))) => bytes,
                        Ok(Ok(None)) => return Ok(None),
                        Ok(Err(err)) => {
                            return Err(anyhow::anyhow!(
                                "failed kv get for {}: {}",
                                manifest_key,
                                err
                            ))
                        }
                        Err(_) => {
                            warn!(
                                "snapshot sidecar timed out kv get for {} after {:?}; continuing without snapshot",
                                manifest_key, SNAPSHOT_RESTORE_KV_GET_TIMEOUT
                            );
                            return Ok(None);
                        }
                    };
                    let manifest: SnapshotManifest = serde_json::from_slice(&manifest_bytes)
                        .map_err(|err| {
                            anyhow::anyhow!("failed to decode manifest json: {}", err)
                        })?;

                    let mut object = tokio::time::timeout(
                        SNAPSHOT_RESTORE_OBJECT_GET_TIMEOUT,
                        object_store.get(manifest.object_name.clone()),
                    )
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!(
                            "timed out object-store get for {} after {:?}",
                            manifest.object_name,
                            SNAPSHOT_RESTORE_OBJECT_GET_TIMEOUT
                        )
                    })?
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "failed object-store get for {}: {}",
                            manifest.object_name,
                            err
                        )
                    })?;
                    let mut payload = Vec::with_capacity(manifest.payload_size_bytes);
                    tokio::time::timeout(
                        SNAPSHOT_RESTORE_OBJECT_READ_TIMEOUT,
                        object.read_to_end(&mut payload),
                    )
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!(
                            "timed out reading object payload for {} after {:?}",
                            manifest.object_name,
                            SNAPSHOT_RESTORE_OBJECT_READ_TIMEOUT
                        )
                    })?
                    .map_err(|err| anyhow::anyhow!("failed reading object payload: {}", err))?;
                    Ok(Some(payload))
                }
                .await
                .map_err(|err| err.to_string());
                if response.is_err() {
                    counter!("risotto_arancini_snapshot_errors_total").increment(1);
                } else {
                    counter!("risotto_arancini_snapshot_restore_total").increment(1);
                }
                let _ = reply.send(response);
            }
        }
    }

    Ok(())
}
