use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;

pub(super) fn set_metrics(metrics_address: SocketAddr) {
    let prom_builder = PrometheusBuilder::new();
    prom_builder
        .with_http_listener(metrics_address)
        .install()
        .expect("Failed to install Prometheus metrics exporter");

    // Producer metrics
    metrics::describe_counter!(
        "risotto_kafka_messages_total",
        "Total number of Kafka messages produced"
    );

    // State metrics
    metrics::describe_counter!("risotto_state_dump_total", "Total number of state dumps");
    metrics::describe_counter!(
        "risotto_state_dump_duration_seconds",
        "Duration of state dump in seconds"
    );
    metrics::describe_gauge!("risotto_peer_established", "Peer established for a router");
    metrics::describe_gauge!("risotto_state_updates", "Number of updates in the state");

    // Statistics metrics
    metrics::describe_counter!(
        "risotto_bmp_messages_total",
        "Total number of BMP messages received"
    );
    metrics::describe_counter!(
        "risotto_bmp_parse_errors_total",
        "Total number of BMP messages that failed to parse"
    );
    metrics::describe_counter!(
        "risotto_rx_updates_total",
        "Total number of updates received"
    );
    metrics::describe_counter!(
        "risotto_tx_updates_total",
        "Total number of updates transmitted"
    );
    metrics::describe_counter!(
        "risotto_arancini_ingest_slot_growth_total",
        "Number of Arancini ingest slot ring capacity growth events"
    );
    metrics::describe_counter!(
        "risotto_arancini_ingest_frame_buffer_growth_total",
        "Number of Arancini ingest frame-buffer capacity growth events"
    );
    metrics::describe_counter!(
        "risotto_arancini_session_claim_total",
        "Total number of Arancini router-session ownership claims"
    );
    metrics::describe_counter!(
        "risotto_arancini_session_release_total",
        "Total number of Arancini router-session ownership releases"
    );
    metrics::describe_counter!(
        "risotto_arancini_session_ownership_conflicts_total",
        "Total number of Arancini router-session ownership conflicts across workers"
    );
    metrics::describe_counter!(
        "risotto_arancini_session_duplicate_claims_total",
        "Total number of duplicate Arancini router-session claims by the same worker"
    );
    metrics::describe_counter!(
        "risotto_arancini_session_ownership_assert_failures_total",
        "Total number of Arancini router-session ownership assertion failures"
    );
    metrics::describe_counter!(
        "risotto_arancini_bridge_tx_total",
        "Total number of updates sent into the Arancini monoio->tokio bridge"
    );
    metrics::describe_counter!(
        "risotto_arancini_bridge_rx_total",
        "Total number of updates drained from the Arancini monoio->tokio bridge"
    );
    metrics::describe_gauge!(
        "risotto_arancini_bridge_queue_fill_ratio",
        "Current fill ratio of the Arancini monoio->tokio bridge queue"
    );
    metrics::describe_gauge!(
        "risotto_arancini_bridge_queue_depth",
        "Current depth of the Arancini monoio->tokio bridge queue"
    );
    metrics::describe_gauge!(
        "risotto_arancini_snapshot_queue_fill_ratio",
        "Current fill ratio of the Arancini snapshot command queue"
    );
    metrics::describe_gauge!(
        "risotto_arancini_snapshot_queue_depth",
        "Current depth of the Arancini snapshot command queue"
    );
    metrics::describe_counter!(
        "risotto_arancini_snapshot_persist_total",
        "Total number of shard snapshots persisted by snapshot backend"
    );
    metrics::describe_counter!(
        "risotto_arancini_snapshot_restore_total",
        "Total number of shard snapshot restore requests served by snapshot backend"
    );
    metrics::describe_counter!(
        "risotto_arancini_snapshot_errors_total",
        "Total number of shard snapshot backend errors"
    );
    metrics::describe_counter!(
        "risotto_arancini_worker_rx_updates_total",
        "Total number of updates decoded per Arancini worker"
    );
    metrics::describe_counter!(
        "risotto_arancini_worker_tx_updates_total",
        "Total number of emitted updates per Arancini worker"
    );
    metrics::describe_histogram!(
        "risotto_arancini_snapshot_duration_seconds",
        "Elapsed seconds to complete per-worker shard snapshot persistence"
    );
    metrics::describe_counter!(
        "risotto_arancini_nats_publish_enqueued_total",
        "Total number of updates enqueued for JetStream publish"
    );
    metrics::describe_histogram!(
        "risotto_arancini_nats_publish_enqueue_latency_seconds",
        "Elapsed seconds to enqueue JetStream publish requests"
    );
    metrics::describe_counter!(
        "risotto_arancini_nats_publish_errors_total",
        "Total number of JetStream publish enqueue errors"
    );
    metrics::describe_counter!(
        "risotto_arancini_nats_ack_success_total",
        "Total number of successful JetStream publish acknowledgements"
    );
    metrics::describe_counter!(
        "risotto_arancini_nats_ack_failure_total",
        "Total number of failed JetStream publish acknowledgements"
    );
    metrics::describe_gauge!(
        "risotto_arancini_nats_ack_inflight",
        "Current number of in-flight JetStream publish acknowledgements"
    );
    metrics::describe_histogram!(
        "risotto_arancini_nats_ack_lag_seconds",
        "Elapsed seconds from publish enqueue to JetStream acknowledgement"
    );
}
