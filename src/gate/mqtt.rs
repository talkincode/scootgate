//! Best-effort MQTT plane for the ScootGate: idempotent usage events out,
//! authorization-sync notifications in.
//!
//! The MQTT connection only ever accelerates or informs — the poll loop and
//! the versioned snapshot stay the source of truth, and a broker outage must
//! never stall the data path. Usage events therefore go through a bounded
//! queue with drop-on-full semantics, and every event carries a unique
//! `event_id` so the control plane can deduplicate at-least-once delivery.

use super::auth::Authorizer;
use super::routing::snapshot::RoutingHandle;
use super::usage::{OutboxRecord, UsageConfig, UsageEvent, UsageOutbox, UsageReporter, UsageStats};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, Outgoing, QoS, Transport};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, Notify};
use tracing::{debug, error, info, warn};

const MQTT_KEEP_ALIVE: Duration = Duration::from_secs(30);
const MQTT_ERROR_BACKOFF: Duration = Duration::from_secs(1);
const MAX_NOTIFY_PAYLOAD_BYTES: usize = 4 * 1024;

/// ScootGate MQTT boundary. Required: a ScootGate that cannot report usage or hear
/// revocation notifications must not start silently degraded.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateMqttConfig {
    /// Broker URL: `mqtt://host[:port]` or `mqtts://host[:port]`.
    pub broker: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    /// Topic namespace: usage goes to `{prefix}/usage`, notifications arrive
    /// on `{prefix}/auth/notify`.
    #[serde(default = "default_topic_prefix")]
    pub topic_prefix: String,
    /// MQTT client identifier; defaults to `scootgate-{instance_id}`.
    #[serde(default)]
    pub client_id: String,
    /// Bounded in-memory usage queue; overflow drops the oldest pressure by
    /// rejecting the newest event (best effort, never blocks the data path).
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
}

fn default_topic_prefix() -> String {
    "scootgate".to_string()
}

fn default_queue_capacity() -> usize {
    1024
}

impl GateMqttConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        parse_broker_url(&self.broker)?;
        let prefix = self.topic_prefix.trim();
        anyhow::ensure!(
            !prefix.is_empty() && !prefix.contains(['#', '+', ' ', '\t', '\r', '\n']),
            "ScootGate mqtt.topic_prefix must be a non-empty literal topic segment"
        );
        anyhow::ensure!(
            self.queue_capacity > 0,
            "ScootGate mqtt.queue_capacity must be greater than zero"
        );
        anyhow::ensure!(
            self.password.is_empty() || !self.username.trim().is_empty(),
            "ScootGate mqtt.password is set but mqtt.username is empty; credentials would be silently ignored"
        );
        Ok(())
    }

    fn effective_client_id(&self, instance_id: &str) -> String {
        let configured = self.client_id.trim();
        if configured.is_empty() {
            format!("scootgate-{instance_id}")
        } else {
            configured.to_string()
        }
    }

    fn usage_topic(&self) -> String {
        format!("{}/usage", self.topic_prefix.trim())
    }

    fn notify_topic(&self) -> String {
        format!("{}/auth/notify", self.topic_prefix.trim())
    }

    fn routing_notify_topic(&self) -> String {
        format!("{}/routing/notify", self.topic_prefix.trim())
    }
}

/// Parses the broker URL without pulling in a full URL parser: the accepted
/// shape is deliberately narrow (`scheme://host[:port]`).
fn parse_broker_url(broker: &str) -> anyhow::Result<(String, u16, bool)> {
    let broker = broker.trim();
    anyhow::ensure!(
        !broker.is_empty(),
        "ScootGate mqtt.broker must not be empty"
    );
    let (scheme, rest) = broker.split_once("://").ok_or_else(|| {
        anyhow::anyhow!("ScootGate mqtt.broker must be a scheme://host[:port] URL")
    })?;
    let tls = match scheme.to_ascii_lowercase().as_str() {
        "tcp" | "mqtt" => false,
        "ssl" | "tls" | "tcps" | "mqtts" => true,
        other => anyhow::bail!("ScootGate mqtt.broker has an unsupported scheme {other:?}"),
    };
    anyhow::ensure!(
        !rest.contains('/'),
        "ScootGate mqtt.broker must not carry a path"
    );
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) => {
            let port: u16 = port
                .parse()
                .map_err(|_| anyhow::anyhow!("ScootGate mqtt.broker port is invalid"))?;
            (host, port)
        }
        None => (rest, if tls { 8883 } else { 1883 }),
    };
    anyhow::ensure!(!host.is_empty(), "ScootGate mqtt.broker host is required");
    Ok((host.to_string(), port, tls))
}

/// The running MQTT plane: an rumqttc event loop plus a publisher draining
/// the bounded persistence queue and acknowledged disk outbox.
pub struct GateMqtt {
    reporter: UsageReporter,
    client: AsyncClient,
    eventloop: rumqttc::EventLoop,
    usage_rx: mpsc::Receiver<UsageEvent>,
    usage_outbox: UsageOutbox,
    usage_flush_interval: Duration,
    usage_stats: UsageStats,
    usage_topic: String,
    notify_topic: String,
    routing_notify_topic: String,
    authorizer: Arc<Authorizer>,
    kick: Arc<Notify>,
    routing: Arc<RoutingHandle>,
    routing_kick: Arc<Notify>,
}

impl GateMqtt {
    pub fn connect(
        config: &GateMqttConfig,
        usage_config: &UsageConfig,
        instance_id: &str,
        authorizer: Arc<Authorizer>,
        kick: Arc<Notify>,
        routing: Arc<RoutingHandle>,
        routing_kick: Arc<Notify>,
    ) -> anyhow::Result<Self> {
        let (host, port, tls) = parse_broker_url(&config.broker)?;
        let mut options = MqttOptions::new(config.effective_client_id(instance_id), host, port);
        options.set_transport(if tls {
            Transport::tls_with_default_config()
        } else {
            Transport::tcp()
        });
        options.set_keep_alive(MQTT_KEEP_ALIVE);
        options.set_clean_session(true);
        if !config.username.trim().is_empty() {
            options.set_credentials(config.username.trim(), config.password.clone());
        }
        let (client, eventloop) = AsyncClient::new(options, 64);
        let usage_stats = UsageStats::default();
        let usage_outbox = match UsageOutbox::open(usage_config, usage_stats.clone()) {
            Ok(outbox) => outbox,
            Err(error) => {
                error!(
                    %error,
                    path = %usage_config.outbox_path,
                    "usage outbox unavailable; usage events will be dropped"
                );
                UsageOutbox::disabled(usage_config, usage_stats.clone())
            }
        };
        let (reporter, usage_rx) = UsageReporter::channel(
            instance_id.to_string(),
            config.queue_capacity,
            usage_stats.clone(),
        );
        Ok(GateMqtt {
            reporter,
            client,
            eventloop,
            usage_rx,
            usage_outbox,
            usage_flush_interval: usage_config.flush_interval(),
            usage_stats,
            usage_topic: config.usage_topic(),
            notify_topic: config.notify_topic(),
            routing_notify_topic: config.routing_notify_topic(),
            authorizer,
            kick,
            routing,
            routing_kick,
        })
    }

    pub fn reporter(&self) -> UsageReporter {
        self.reporter.clone()
    }

    pub fn usage_stats(&self) -> UsageStats {
        self.usage_stats.clone()
    }

    /// Runs the MQTT plane until shutdown. Every event is persisted before it
    /// can be published and removed only after its QoS 1 PUBACK.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let GateMqtt {
            reporter: _,
            client,
            mut eventloop,
            mut usage_rx,
            mut usage_outbox,
            usage_flush_interval,
            usage_stats: _,
            usage_topic,
            notify_topic,
            routing_notify_topic,
            authorizer,
            kick,
            routing,
            routing_kick,
        } = self;
        let mut connected = false;
        let mut usage_queue_open = true;
        let mut inflight: Option<InflightUsage> = None;
        let mut flush = tokio::time::interval(usage_flush_interval);
        flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = crate::lifecycle::shutdown_requested(&mut shutdown) => break,
                event = usage_rx.recv(), if usage_queue_open => {
                    match event {
                        Some(event) => {
                            usage_outbox.append(&event);
                        }
                        None => usage_queue_open = false,
                    }
                }
                _ = flush.tick() => {
                    if connected {
                        start_usage_publish(
                            &client,
                            &usage_topic,
                            &usage_outbox,
                            &mut inflight,
                        )
                        .await;
                    }
                }
                event = eventloop.poll() => {
                    match event {
                        Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                            connected = true;
                            info!(
                                topic = %notify_topic,
                                routing_topic = %routing_notify_topic,
                                "gate mqtt connected"
                            );
                            // Clean sessions require subscriptions after every
                            // reconnect. The eventloop itself retransmits any
                            // unacknowledged QoS 1 usage publish.
                            if let Err(error) =
                                client.subscribe(&notify_topic, QoS::AtLeastOnce).await
                            {
                                warn!(%error, "gate mqtt subscribe enqueue failed");
                            }
                            if let Err(error) = client
                                .subscribe(&routing_notify_topic, QoS::AtLeastOnce)
                                .await
                            {
                                warn!(%error, "gate mqtt routing subscribe enqueue failed");
                            }
                            start_usage_publish(
                                &client,
                                &usage_topic,
                                &usage_outbox,
                                &mut inflight,
                            )
                            .await;
                        }
                        Ok(Event::Incoming(Incoming::Publish(publish))) => {
                            if publish.topic == notify_topic {
                                handle_auth_notify(&publish.payload, &authorizer, &kick);
                            } else if publish.topic == routing_notify_topic {
                                handle_routing_notify(
                                    &publish.payload,
                                    &routing,
                                    &routing_kick,
                                );
                            }
                        }
                        Ok(Event::Outgoing(Outgoing::Publish(packet_id))) => {
                            if let Some(inflight) = inflight.as_mut() {
                                inflight.packet_id = Some(packet_id);
                            }
                        }
                        Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                            let acknowledged = inflight
                                .as_ref()
                                .is_some_and(|item| item.packet_id == Some(ack.pkid));
                            if acknowledged {
                                let item = inflight.take().expect("checked inflight");
                                if let Err(error) = usage_outbox.acknowledge(&item.record) {
                                    warn!(
                                        %error,
                                        event_id = %item.record.event_id,
                                        "usage outbox acknowledgement could not be committed"
                                    );
                                }
                                start_usage_publish(
                                    &client,
                                    &usage_topic,
                                    &usage_outbox,
                                    &mut inflight,
                                )
                                .await;
                            }
                        }
                        Ok(_) => {}
                        Err(error) => {
                            connected = false;
                            debug!(%error, "gate mqtt connection error; backing off");
                            tokio::select! {
                                _ = crate::lifecycle::shutdown_requested(&mut shutdown) => break,
                                _ = tokio::time::sleep(MQTT_ERROR_BACKOFF) => {}
                            }
                        }
                    }
                }
            }
        }
        info!("scootgate mqtt plane stopped");
    }
}

struct InflightUsage {
    record: OutboxRecord,
    packet_id: Option<u16>,
}

async fn start_usage_publish(
    client: &AsyncClient,
    topic: &str,
    outbox: &UsageOutbox,
    inflight: &mut Option<InflightUsage>,
) {
    if inflight.is_some() {
        return;
    }
    let Some(record) = outbox.front().cloned() else {
        return;
    };
    // AtLeastOnce + stable event_id: reconnects and process restarts may
    // duplicate delivery, but the control plane can safely deduplicate it.
    match client
        .publish(topic, QoS::AtLeastOnce, false, record.payload.clone())
        .await
    {
        Ok(()) => {
            *inflight = Some(InflightUsage {
                record,
                packet_id: None,
            });
        }
        Err(error) => {
            debug!(%error, "gate usage publish enqueue failed");
        }
    }
}

/// A notification is only ever a hint to poll: malformed payloads are
/// ignored, and only a strictly newer version triggers a kick (duplicate and
/// out-of-order deliveries collapse into no-ops).
fn handle_auth_notify(payload: &[u8], authorizer: &Authorizer, kick: &Notify) {
    if payload.len() > MAX_NOTIFY_PAYLOAD_BYTES {
        warn!("gate auth notify payload too large; ignored");
        return;
    }
    #[derive(Deserialize)]
    struct NotifyMessage {
        version: u64,
    }
    let message: NotifyMessage = match serde_json::from_slice(payload) {
        Ok(message) => message,
        Err(error) => {
            warn!(%error, "gate auth notify payload malformed; ignored");
            return;
        }
    };
    let seen = authorizer.version();
    if message.version > seen {
        debug!(
            announced = message.version,
            seen, "gate auth notify: kicking snapshot sync"
        );
        kick.notify_one();
    }
}

/// Routing snapshot notification: same contract as auth — only a hint to
/// poll, only strictly newer versions kick, never a direct state change
/// (draft §17.7).
fn handle_routing_notify(payload: &[u8], routing: &RoutingHandle, kick: &Notify) {
    if payload.len() > MAX_NOTIFY_PAYLOAD_BYTES {
        warn!("gate routing notify payload too large; ignored");
        return;
    }
    #[derive(Deserialize)]
    struct NotifyMessage {
        version: u64,
    }
    let message: NotifyMessage = match serde_json::from_slice(payload) {
        Ok(message) => message,
        Err(error) => {
            warn!(%error, "gate routing notify payload malformed; ignored");
            return;
        }
    };
    let seen = routing.snapshot_version();
    if message.version > seen {
        debug!(
            announced = message.version,
            seen, "gate routing notify: kicking snapshot sync"
        );
        kick.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::usage::{TokenUsage, UsageSample};

    fn config(broker: &str) -> GateMqttConfig {
        GateMqttConfig {
            broker: broker.to_string(),
            username: String::new(),
            password: String::new(),
            topic_prefix: default_topic_prefix(),
            client_id: String::new(),
            queue_capacity: default_queue_capacity(),
        }
    }

    #[test]
    fn broker_urls_parse_with_scheme_defaults() {
        assert_eq!(
            parse_broker_url("mqtt://10.0.0.9").expect("mqtt"),
            ("10.0.0.9".to_string(), 1883, false)
        );
        assert_eq!(
            parse_broker_url("mqtts://broker.example.com:9999").expect("mqtts"),
            ("broker.example.com".to_string(), 9999, true)
        );
        for broker in [
            "",
            "10.0.0.9:1883",
            "http://10.0.0.9",
            "mqtt://",
            "mqtt://h/p",
        ] {
            assert!(
                parse_broker_url(broker).is_err(),
                "{broker:?} must be rejected"
            );
        }
    }

    #[test]
    fn topic_prefixes_must_be_literal_segments() {
        for prefix in [" ", "a/#", "a/+", "a b"] {
            let mut cfg = config("mqtt://10.0.0.9");
            cfg.topic_prefix = prefix.to_string();
            assert!(cfg.validate().is_err(), "{prefix:?} must be rejected");
        }
        assert!(config("mqtt://10.0.0.9").validate().is_ok());
    }

    #[test]
    fn usage_events_carry_unique_ids_and_never_the_raw_key() {
        let stats = UsageStats::default();
        let (reporter, mut rx) = UsageReporter::channel("gate-unit".to_string(), 4, stats.clone());
        for _ in 0..2 {
            reporter.report(UsageSample {
                tenant_id: "tenant-unit".to_string(),
                key_id: "key-unit".to_string(),
                provider: "openai_compatible",
                path: "/v1/chat/completions".to_string(),
                status: 200,
                outcome: "relayed",
                public_model: Some("chat-fast".to_string()),
                upstream_model: Some("real-model".to_string()),
                backend_id: Some("b1".to_string()),
                selection_attempts: 1,
                attempted_backend_ids: vec!["b1".to_string()],
                failure_stage: None,
                send_state: "response_received",
                routing_version: 42,
                token_usage: Some(TokenUsage {
                    prompt_tokens: Some(3),
                    completion_tokens: Some(5),
                }),
                request_body_bytes: 10,
                response_body_bytes: 20,
                first_byte_ms: Some(2),
                duration_ms: 5,
            });
        }
        let first = rx.try_recv().expect("first event");
        let second = rx.try_recv().expect("second event");
        assert_ne!(first.event_id, second.event_id);
        assert_eq!(first.schema, 2);
        assert_eq!(first.outcome, "relayed");
        assert_eq!(first.send_state, "response_received");
        assert_eq!(first.charge_state, "provider_reported");
        assert_eq!(first.prompt_tokens, Some(3));
        assert_eq!(first.completion_tokens, Some(5));
        assert_eq!(first.first_byte_ms, Some(2));
        assert_eq!(first.backend_id.as_deref(), Some("b1"));
        assert_eq!(first.routing_version, 42);
        let json = serde_json::to_string(&first).expect("serialize");
        assert!(!json.contains("sk-"), "no key material: {json}");
    }

    #[test]
    fn a_full_queue_drops_events_instead_of_blocking() {
        let stats = UsageStats::default();
        let (reporter, _rx) = UsageReporter::channel("gate-unit".to_string(), 1, stats.clone());
        for _ in 0..3 {
            reporter.report(UsageSample {
                tenant_id: "t".to_string(),
                key_id: "k".to_string(),
                provider: "openai_compatible",
                path: "/v1/chat/completions".to_string(),
                status: 200,
                outcome: "relayed",
                public_model: None,
                upstream_model: None,
                backend_id: None,
                selection_attempts: 0,
                attempted_backend_ids: Vec::new(),
                failure_stage: None,
                send_state: "not_sent",
                routing_version: 0,
                token_usage: None,
                request_body_bytes: 0,
                response_body_bytes: 0,
                first_byte_ms: None,
                duration_ms: 0,
            });
        }
        assert_eq!(stats.snapshot().dropped_events, 2);
    }

    #[tokio::test]
    async fn auth_notifications_kick_only_for_strictly_newer_versions() {
        let authorizer = Authorizer::new();
        let kick = Arc::new(Notify::new());
        // Version 0 authorizer: any positive announcement stores a kick.
        handle_auth_notify(br#"{"version":3}"#, &authorizer, &kick);
        tokio::time::timeout(Duration::from_secs(1), kick.notified())
            .await
            .expect("a newer version must kick the syncer");
        // Malformed payloads and stale versions are silently ignored.
        handle_auth_notify(b"not json", &authorizer, &kick);
        handle_auth_notify(br#"{"version":0}"#, &authorizer, &kick);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), kick.notified())
                .await
                .is_err(),
            "stale or malformed notifications must not kick"
        );
    }

    #[tokio::test]
    async fn routing_notifications_kick_only_for_strictly_newer_versions() {
        let routing = RoutingHandle::new_snapshot(Duration::from_secs(300));
        let kick = Arc::new(Notify::new());
        handle_routing_notify(br#"{"version":7}"#, &routing, &kick);
        tokio::time::timeout(Duration::from_secs(1), kick.notified())
            .await
            .expect("a newer routing version must kick the syncer");
        handle_routing_notify(b"not json", &routing, &kick);
        handle_routing_notify(br#"{"version":0}"#, &routing, &kick);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), kick.notified())
                .await
                .is_err(),
            "stale or malformed routing notifications must not kick"
        );
    }
}
