//! Independent API-gateway process boundary.
//!
//! Provider protocols, authorization snapshots, controlled egress, and usage
//! reporting are added behind this boundary rather than to the upstream proxy path.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};

pub mod api;
pub mod auth;
pub mod egress;
pub mod mqtt;
mod responses_adapter;
pub mod routing;
pub mod usage;

use crate::io::IoStream;
use api::ApiGateway;
use auth::{AuthSyncer, Authorizer};
use egress::EgressClient;
use mqtt::GateMqtt;
use routing::config::{BackendConfig, CredentialConfig, ModelConfig, RoutingConfig};
use routing::snapshot::{RoutingHandle, RoutingSourceConfig, RoutingSourceMode, RoutingSyncer};
use routing::RoutingTable;
use usage::{UsageConfig, UsageReporter, UsageStats};

const MAX_REQUEST_HEAD_BYTES: usize = 16 * 1024;
const MAX_CONFIGURED_CONCURRENCY: usize = 16_384;
const MAX_REQUEST_HEAD_TIMEOUT_MS: u64 = 60_000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScootGateConfig {
    pub instance_id: String,
    pub server: ServerConfig,
    #[serde(default)]
    pub health: HealthConfig,
    pub auth: AuthConfig,
    pub egress: egress::EgressConfig,
    #[serde(default)]
    pub api: api::ApiConfig,
    #[serde(default)]
    pub routing: RoutingConfig,
    #[serde(default)]
    pub routing_source: RoutingSourceConfig,
    #[serde(default)]
    pub credentials: HashMap<String, CredentialConfig>,
    #[serde(default)]
    pub backends: HashMap<String, BackendConfig>,
    #[serde(default)]
    pub models: HashMap<String, ModelConfig>,
    #[serde(default)]
    pub usage: UsageConfig,
    pub mqtt: mqtt::GateMqttConfig,
    #[serde(default)]
    pub shutdown: ShutdownConfig,
    #[serde(default)]
    pub log: LogConfig,
}

impl ScootGateConfig {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("read ScootGate config {path}: {e}"))?;
        let config: ScootGateConfig = toml::from_str(&text)
            .map_err(|e| anyhow::anyhow!("parse ScootGate config {path}: {e}"))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.instance_id.trim().is_empty(),
            "ScootGate instance_id must not be empty"
        );
        anyhow::ensure!(
            self.server.listen != self.health.listen || self.server.listen.port() == 0,
            "ScootGate server.listen and health.listen must be different"
        );
        validate_listener_limits(
            "server",
            self.server.max_concurrent_requests,
            self.server.request_head_timeout_ms,
        )?;
        validate_listener_limits(
            "health",
            self.health.max_concurrent_requests,
            self.health.request_head_timeout_ms,
        )?;
        self.auth.validate()?;
        self.egress.validate()?;
        self.api.validate()?;
        self.routing_source.validate(&self.backends, &self.models)?;
        match self.routing_source.mode {
            // Static: the local TOML must fully describe the routing data.
            RoutingSourceMode::Static => routing::config::validate_routing_data(
                &self.credentials,
                &self.backends,
                &self.models,
                &self.routing,
            )?,
            // Snapshot: routing data arrives later; validate what is local.
            RoutingSourceMode::Snapshot => {
                routing::config::validate_routing_params(&self.credentials, &self.routing)?
            }
        }
        self.usage.validate()?;
        if let Some(tls) = &self.server.tls {
            tls.validate()?;
        }
        self.mqtt.validate()?;
        anyhow::ensure!(
            self.shutdown.grace_period_secs > 0,
            "ScootGate shutdown.grace_period_secs must be greater than zero"
        );
        anyhow::ensure!(
            !self.log.level.trim().is_empty(),
            "ScootGate log.level must not be empty"
        );
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub listen: SocketAddr,
    #[serde(default = "default_api_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    #[serde(default = "default_request_head_timeout_ms")]
    pub request_head_timeout_ms: u64,
    /// Native TLS termination for the API listener. When present, clients
    /// must speak TLS 1.2+; when absent, the listener is plaintext
    /// (development mode).
    #[serde(default)]
    pub tls: Option<ServerTlsConfig>,
}

/// `[server.tls]`: PEM certificate chain and private key for ingress TLS.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerTlsConfig {
    pub cert: String,
    pub key: String,
}

impl ServerTlsConfig {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.cert.trim().is_empty(),
            "ScootGate server.tls.cert must not be empty"
        );
        anyhow::ensure!(
            !self.key.trim().is_empty(),
            "ScootGate server.tls.key must not be empty"
        );
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HealthConfig {
    pub listen: SocketAddr,
    pub max_concurrent_requests: usize,
    pub request_head_timeout_ms: u64,
}

/// Control-plane authorization sync. Required: a ScootGate that cannot learn who
/// is authorized must not start.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Complete snapshot URL, used exactly as configured (only a `since`
    /// query parameter is appended).
    pub snapshot_url: String,
    /// Dedicated ScootGate service token for the control plane.
    pub token: String,
    /// Digest-only snapshot cache; never contains raw API keys.
    #[serde(default = "default_auth_cache_path")]
    pub cache_path: String,
    #[serde(default = "default_auth_poll_interval_secs")]
    pub poll_interval_secs: u64,
}

impl AuthConfig {
    fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.snapshot_url.trim().is_empty(),
            "ScootGate auth.snapshot_url must not be empty"
        );
        anyhow::ensure!(
            !self.token.trim().is_empty(),
            "ScootGate auth.token must not be empty"
        );
        anyhow::ensure!(
            !self.cache_path.trim().is_empty(),
            "ScootGate auth.cache_path must not be empty"
        );
        anyhow::ensure!(
            self.poll_interval_secs > 0,
            "ScootGate auth.poll_interval_secs must be greater than zero"
        );
        Ok(())
    }
}

fn default_auth_cache_path() -> String {
    "./data/scootgate-auth-snapshot.json".to_string()
}

fn default_auth_poll_interval_secs() -> u64 {
    30
}

impl Default for HealthConfig {
    fn default() -> Self {
        HealthConfig {
            listen: SocketAddr::from(([127, 0, 0, 1], 9091)),
            max_concurrent_requests: default_health_max_concurrent_requests(),
            request_head_timeout_ms: default_request_head_timeout_ms(),
        }
    }
}

fn default_api_max_concurrent_requests() -> usize {
    1024
}

fn default_health_max_concurrent_requests() -> usize {
    64
}

fn default_request_head_timeout_ms() -> u64 {
    5_000
}

fn validate_listener_limits(
    owner: &str,
    max_concurrent_requests: usize,
    request_head_timeout_ms: u64,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=MAX_CONFIGURED_CONCURRENCY).contains(&max_concurrent_requests),
        "ScootGate {owner}.max_concurrent_requests must be in 1..={MAX_CONFIGURED_CONCURRENCY}"
    );
    anyhow::ensure!(
        (1..=MAX_REQUEST_HEAD_TIMEOUT_MS).contains(&request_head_timeout_ms),
        "ScootGate {owner}.request_head_timeout_ms must be in 1..={MAX_REQUEST_HEAD_TIMEOUT_MS}"
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShutdownConfig {
    pub grace_period_secs: u64,
}

impl Default for ShutdownConfig {
    fn default() -> Self {
        ShutdownConfig {
            grace_period_secs: 30,
        }
    }
}

impl ShutdownConfig {
    pub fn grace_period(&self) -> Duration {
        Duration::from_secs(self.grace_period_secs)
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogConfig {
    pub level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            level: "info".to_string(),
        }
    }
}

pub struct ScootGateService {
    api_listener: TcpListener,
    health_listener: TcpListener,
    health: Arc<RuntimeHealth>,
    authorizer: Arc<Authorizer>,
    syncer: AuthSyncer,
    egress: Arc<EgressClient>,
    gateway: Arc<ApiGateway>,
    tls_acceptor: Option<TlsAcceptor>,
    mqtt: GateMqtt,
    routing_syncer: Option<RoutingSyncer>,
    api_limits: ListenerLimits,
    health_limits: ListenerLimits,
}

impl ScootGateService {
    pub async fn bind(config: &ScootGateConfig) -> anyhow::Result<Self> {
        let api_listener = TcpListener::bind(config.server.listen).await.map_err(|e| {
            anyhow::anyhow!("bind ScootGate API listener {}: {e}", config.server.listen)
        })?;
        let health_listener = TcpListener::bind(config.health.listen).await.map_err(|e| {
            anyhow::anyhow!(
                "bind ScootGate health listener {}: {e}",
                config.health.listen
            )
        })?;
        let authorizer = Authorizer::new();
        let syncer = AuthSyncer::new(config.auth.clone(), authorizer.clone())?;
        syncer.load_cache();
        let egress = Arc::new(EgressClient::new(config.egress.clone()));
        // Credential resolution is fail-fast: a gate that cannot present a
        // backend credential must not start.
        let routing_handle = match config.routing_source.mode {
            RoutingSourceMode::Static => RoutingHandle::new_static(RoutingTable::compile(
                &config.credentials,
                &config.backends,
                &config.models,
                &config.routing,
                None,
            )?),
            // Fail-closed: no routing data (and no readiness) until a
            // snapshot is applied from cache or the control plane.
            RoutingSourceMode::Snapshot => RoutingHandle::new_snapshot(Duration::from_secs(
                config.routing_source.max_stale_secs,
            )),
        };
        let routing_syncer = match config.routing_source.mode {
            RoutingSourceMode::Static => None,
            RoutingSourceMode::Snapshot => {
                let syncer = RoutingSyncer::new(
                    config.routing_source.clone(),
                    routing_handle.clone(),
                    config.credentials.clone(),
                    config.routing.clone(),
                )?;
                syncer.load_cache();
                Some(syncer)
            }
        };
        let routing_kick = routing_syncer
            .as_ref()
            .map(RoutingSyncer::kick_handle)
            .unwrap_or_default();
        let gateway = Arc::new(ApiGateway::new(&config.api, routing_handle.clone())?);
        let tls_acceptor = config
            .server
            .tls
            .as_ref()
            .map(|tls| crate::tls::server_acceptor(&tls.cert, &tls.key))
            .transpose()?;
        let mqtt = GateMqtt::connect(
            &config.mqtt,
            &config.usage,
            &config.instance_id,
            authorizer.clone(),
            syncer.kick_handle(),
            routing_handle.clone(),
            routing_kick,
        )?;
        let usage_stats = mqtt.usage_stats();
        let health = RuntimeHealth::new(
            config.instance_id.clone(),
            authorizer.clone(),
            routing_handle.clone(),
            usage_stats,
        );

        info!(
            instance_id = %config.instance_id,
            api_listen = %api_listener.local_addr()?,
            api_tls = tls_acceptor.is_some(),
            health_listen = %health_listener.local_addr()?,
            auth_snapshot_version = authorizer.version(),
            egress_kind = ?egress.kind(),
            egress_addr = %egress.addr(),
            "scootgate listeners bound"
        );

        Ok(ScootGateService {
            api_listener,
            health_listener,
            health,
            authorizer,
            syncer,
            egress,
            gateway,
            tls_acceptor,
            mqtt,
            routing_syncer,
            api_limits: ListenerLimits::from_server(&config.server),
            health_limits: ListenerLimits::from_health(&config.health),
        })
    }

    pub fn health(&self) -> Arc<RuntimeHealth> {
        self.health.clone()
    }

    pub async fn run(self, shutdown: watch::Receiver<bool>) -> anyhow::Result<()> {
        let ScootGateService {
            api_listener,
            health_listener,
            health,
            authorizer,
            syncer,
            egress,
            gateway,
            tls_acceptor,
            mqtt,
            routing_syncer,
            api_limits,
            health_limits,
        } = self;
        let reporter = mqtt.reporter();
        let mut services = JoinSet::new();
        services.spawn(run_api_listener(
            api_listener,
            ApiContext {
                authorizer,
                egress,
                gateway,
                tls_acceptor,
                reporter,
            },
            api_limits,
            shutdown.clone(),
        ));
        services.spawn(run_health_listener(
            health_listener,
            health,
            health_limits,
            shutdown.clone(),
        ));
        let mqtt_shutdown = shutdown.clone();
        services.spawn(async move {
            mqtt.run(mqtt_shutdown).await;
            Ok(())
        });
        if let Some(routing_syncer) = routing_syncer {
            let routing_shutdown = shutdown.clone();
            services.spawn(async move {
                routing_syncer.run_polling(routing_shutdown).await;
                Ok(())
            });
        }
        services.spawn(async move {
            syncer.run_polling(shutdown).await;
            Ok(())
        });

        while let Some(result) = services.join_next().await {
            match result {
                Ok(Ok(())) if services.is_empty() => return Ok(()),
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    services.abort_all();
                    while services.join_next().await.is_some() {}
                    return Err(error);
                }
                Err(error) => {
                    services.abort_all();
                    while services.join_next().await.is_some() {}
                    return Err(anyhow::anyhow!("ScootGate listener task failed: {error}"));
                }
            }
        }
        Ok(())
    }
}

pub struct RuntimeHealth {
    instance_id: String,
    draining: AtomicBool,
    authorizer: Arc<Authorizer>,
    routing: Arc<RoutingHandle>,
    usage_stats: UsageStats,
}

impl RuntimeHealth {
    fn new(
        instance_id: String,
        authorizer: Arc<Authorizer>,
        routing: Arc<RoutingHandle>,
        usage_stats: UsageStats,
    ) -> Arc<Self> {
        Arc::new(RuntimeHealth {
            instance_id,
            draining: AtomicBool::new(false),
            authorizer,
            routing,
            usage_stats,
        })
    }

    pub fn begin_draining(&self) {
        self.draining.store(true, Ordering::Release);
    }

    fn snapshot(&self, liveness: bool) -> HealthSnapshot<'_> {
        let draining = self.draining.load(Ordering::Acquire);
        let auth_snapshot_version = self.authorizer.version();
        let routing_ready = self.routing.ready();
        let usage_outbox = self.usage_stats.snapshot();
        let ready = auth_snapshot_version > 0 && routing_ready && !draining;
        let status = if liveness {
            "alive"
        } else if draining {
            "draining"
        } else if ready {
            "ready"
        } else {
            "starting"
        };
        HealthSnapshot {
            service: "scootgate",
            instance_id: &self.instance_id,
            version: env!("CARGO_PKG_VERSION"),
            status,
            ready,
            auth_snapshot_version,
            routing_snapshot_version: self.routing.snapshot_version(),
            usage_outbox,
        }
    }
}

#[derive(Serialize)]
struct HealthSnapshot<'a> {
    service: &'static str,
    instance_id: &'a str,
    version: &'static str,
    status: &'static str,
    ready: bool,
    auth_snapshot_version: u64,
    /// Control-plane routing snapshot version; 0 in static mode.
    routing_snapshot_version: u64,
    usage_outbox: usage::UsageStatsSnapshot,
}

#[derive(Clone, Copy)]
struct ListenerLimits {
    max_concurrent_requests: usize,
    request_head_timeout: Duration,
}

impl ListenerLimits {
    fn from_server(config: &ServerConfig) -> Self {
        ListenerLimits {
            max_concurrent_requests: config.max_concurrent_requests,
            request_head_timeout: Duration::from_millis(config.request_head_timeout_ms),
        }
    }

    fn from_health(config: &HealthConfig) -> Self {
        ListenerLimits {
            max_concurrent_requests: config.max_concurrent_requests,
            request_head_timeout: Duration::from_millis(config.request_head_timeout_ms),
        }
    }
}

/// Everything one API connection needs; cloning is cheap (all `Arc`s).
#[derive(Clone)]
struct ApiContext {
    authorizer: Arc<Authorizer>,
    egress: Arc<EgressClient>,
    gateway: Arc<ApiGateway>,
    tls_acceptor: Option<TlsAcceptor>,
    reporter: UsageReporter,
}

async fn run_api_listener(
    listener: TcpListener,
    context: ApiContext,
    limits: ListenerLimits,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut requests = JoinSet::new();
    let permits = Arc::new(Semaphore::new(limits.max_concurrent_requests));
    loop {
        while let Some(result) = requests.try_join_next() {
            log_request_task_result("API", result);
        }
        let permit = tokio::select! {
            biased;
            _ = crate::lifecycle::shutdown_requested(&mut shutdown) => break,
            permit = permits.clone().acquire_owned() => permit
                .map_err(|_| anyhow::anyhow!("ScootGate API request limiter closed"))?,
        };
        let accepted = tokio::select! {
            biased;
            _ = crate::lifecycle::shutdown_requested(&mut shutdown) => {
                drop(permit);
                break;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) =
            accepted.map_err(|e| anyhow::anyhow!("ScootGate API listener accept failed: {e}"))?;
        let context = context.clone();
        requests.spawn(async move {
            let _permit = permit;
            if let Err(error) =
                serve_api_request(stream, context, limits.request_head_timeout).await
            {
                warn!(%peer, %error, "ScootGate API request failed");
            }
        });
    }
    drop(listener);
    while let Some(result) = requests.join_next().await {
        log_request_task_result("API", result);
    }
    info!("scootgate API listener stopped");
    Ok(())
}

async fn run_health_listener(
    listener: TcpListener,
    health: Arc<RuntimeHealth>,
    limits: ListenerLimits,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut requests = JoinSet::new();
    let permits = Arc::new(Semaphore::new(limits.max_concurrent_requests));
    loop {
        while let Some(result) = requests.try_join_next() {
            log_request_task_result("health", result);
        }
        let permit = tokio::select! {
            biased;
            _ = crate::lifecycle::shutdown_requested(&mut shutdown) => break,
            permit = permits.clone().acquire_owned() => permit
                .map_err(|_| anyhow::anyhow!("ScootGate health request limiter closed"))?,
        };
        let accepted = tokio::select! {
            biased;
            _ = crate::lifecycle::shutdown_requested(&mut shutdown) => {
                drop(permit);
                break;
            }
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) = accepted
            .map_err(|e| anyhow::anyhow!("ScootGate health listener accept failed: {e}"))?;
        let health = health.clone();
        requests.spawn(async move {
            let _permit = permit;
            if let Err(error) =
                serve_health_request(stream, health, limits.request_head_timeout).await
            {
                warn!(%peer, %error, "ScootGate health request failed");
            }
        });
    }
    drop(listener);
    while let Some(result) = requests.join_next().await {
        log_request_task_result("health", result);
    }
    info!("scootgate health listener stopped");
    Ok(())
}

fn log_request_task_result(listener: &str, result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        warn!(listener, %error, "ScootGate request task failed");
    }
}

async fn read_request_head(
    stream: &mut TcpStream,
    request_head_timeout: Duration,
) -> io::Result<Vec<u8>> {
    match tokio::time::timeout(
        request_head_timeout,
        crate::util::read_http_head(stream, MAX_REQUEST_HEAD_BYTES),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "request head timed out",
        )),
    }
}

async fn serve_api_request(
    stream: TcpStream,
    context: ApiContext,
    request_head_timeout: Duration,
) -> io::Result<()> {
    // Native ingress TLS: the handshake shares the head-read budget so a
    // stalled handshake cannot pin a connection slot.
    let mut stream: Box<dyn IoStream> = match context.tls_acceptor {
        Some(acceptor) => {
            match tokio::time::timeout(request_head_timeout, acceptor.accept(stream)).await {
                Ok(Ok(tls)) => Box::new(tls),
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "ingress TLS handshake timed out",
                    ));
                }
            }
        }
        None => Box::new(stream),
    };
    let (head, remainder) = match tokio::time::timeout(
        request_head_timeout,
        crate::util::read_http_head_with_remainder(&mut stream, MAX_REQUEST_HEAD_BYTES),
    )
    .await
    {
        Ok(result) => result?,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "request head timed out",
            ));
        }
    };
    let head = String::from_utf8_lossy(&head).to_string();
    let Some(key) = authorize_request_head(&context.authorizer, &head) else {
        return respond_unauthorized(&mut stream).await;
    };
    context
        .gateway
        .serve(
            stream,
            api::AcceptedRequest {
                head: &head,
                remainder,
                key,
            },
            &context.egress,
            &context.reporter,
            request_head_timeout,
        )
        .await
}

/// Extracts the presented API key and authorizes it against the current
/// snapshot. `Authorization: Bearer` wins over `x-api-key` when both appear.
fn authorize_request_head(authorizer: &Authorizer, head: &str) -> Option<auth::AuthorizedKey> {
    let presented = extract_api_key(head)?;
    authorizer.authorize(&presented)
}

fn extract_api_key(head: &str) -> Option<String> {
    let mut api_key_header = None;
    for line in head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if name.eq_ignore_ascii_case("authorization") {
            let mut parts = value.splitn(2, char::is_whitespace);
            let scheme = parts.next().unwrap_or("");
            let credentials = parts.next().unwrap_or("").trim();
            if scheme.eq_ignore_ascii_case("bearer") && !credentials.is_empty() {
                return Some(credentials.to_string());
            }
        } else if name.eq_ignore_ascii_case("x-api-key") && !value.is_empty() {
            api_key_header.get_or_insert_with(|| value.to_string());
        }
    }
    api_key_header
}

async fn respond_unauthorized(stream: &mut Box<dyn IoStream>) -> io::Result<()> {
    let body: &[u8] = br#"{"status":"unauthorized"}"#;
    let head = format!(
        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nWWW-Authenticate: Bearer\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await
}

async fn serve_health_request(
    mut stream: TcpStream,
    health: Arc<RuntimeHealth>,
    request_head_timeout: Duration,
) -> io::Result<()> {
    let head = read_request_head(&mut stream, request_head_timeout).await?;
    let request = String::from_utf8_lossy(&head);
    let mut parts = request.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let head_only = method.eq_ignore_ascii_case("HEAD");
    if !method.eq_ignore_ascii_case("GET") && !head_only {
        return respond(
            &mut stream,
            405,
            "Method Not Allowed",
            br#"{"status":"method_not_allowed"}"#,
            false,
        )
        .await;
    }

    match target.split('?').next().unwrap_or(target) {
        "/healthz" => {
            let body = serde_json::to_vec(&health.snapshot(true)).map_err(io::Error::other)?;
            respond(&mut stream, 200, "OK", &body, head_only).await
        }
        "/readyz" => {
            let snapshot = health.snapshot(false);
            let (status, reason) = if snapshot.ready {
                (200, "OK")
            } else {
                (503, "Service Unavailable")
            };
            let body = serde_json::to_vec(&snapshot).map_err(io::Error::other)?;
            respond(&mut stream, status, reason, &body, head_only).await
        }
        _ => {
            respond(
                &mut stream,
                404,
                "Not Found",
                br#"{"status":"not_found"}"#,
                head_only,
            )
            .await
        }
    }
}

async fn respond(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &[u8],
    head_only: bool,
) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    if !head_only {
        stream.write_all(body).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::ScootGateConfig;
    use std::path::PathBuf;

    #[test]
    fn example_scootgate_config_parses() {
        let config = ScootGateConfig::load("scootgate.example.toml")
            .expect("ScootGate example config parses");

        assert_eq!(config.instance_id, "dev-01");
        assert_eq!(config.server.listen.to_string(), "127.0.0.1:8081");
        assert_eq!(config.server.max_concurrent_requests, 1024);
        assert_eq!(config.server.request_head_timeout_ms, 5_000);
        assert_eq!(config.health.listen.to_string(), "127.0.0.1:9091");
        assert_eq!(config.health.max_concurrent_requests, 64);
        assert_eq!(
            config.auth.cache_path,
            "./data/scootgate-auth-snapshot.json"
        );
        assert_eq!(config.auth.poll_interval_secs, 30);
        assert_eq!(config.egress.kind, super::egress::EgressKind::HttpConnect);
        assert_eq!(config.egress.connect_timeout_ms, 10_000);
        assert!(!config.egress.tls);
        assert!(config.server.tls.is_none());
        assert_eq!(config.api.max_request_body_bytes, 1024 * 1024);
        assert_eq!(config.api.response_head_timeout_ms, 30_000);
        assert_eq!(config.api.stream_idle_timeout_ms, 300_000);
        assert_eq!(config.routing.max_pre_send_attempts, 2);
        assert_eq!(config.credentials.len(), 2);
        assert!(config.backends.contains_key("openai-primary"));
        assert!(config.backends.contains_key("anthropic-primary"));
        assert!(config.models.contains_key("gpt-fast"));
        assert!(config.models.contains_key("claude-fast"));
        assert_eq!(config.models["gpt-fast"].targets.len(), 1);
        assert_eq!(config.models["gpt-fast"].targets[0].model, "gpt-4o-mini");
        assert_eq!(config.mqtt.broker, "mqtt://10.0.0.6:1883");
        assert_eq!(config.mqtt.topic_prefix, "scootgate");
        assert_eq!(config.mqtt.queue_capacity, 1024);
        assert_eq!(config.shutdown.grace_period_secs, 30);
    }

    #[test]
    fn documented_scenarios_parse_and_validate() {
        let static_config: ScootGateConfig =
            toml::from_str(include_str!("../../docs/examples/static-production.toml"))
                .expect("static production scenario parses");
        static_config
            .validate()
            .expect("static production scenario validates");
        assert_eq!(
            static_config.routing_source.mode,
            super::routing::snapshot::RoutingSourceMode::Static
        );
        assert_eq!(static_config.backends.len(), 3);
        assert_eq!(static_config.models["chat-fast"].targets.len(), 2);

        let snapshot_config: ScootGateConfig =
            toml::from_str(include_str!("../../docs/examples/snapshot-node.toml"))
                .expect("snapshot node scenario parses");
        snapshot_config
            .validate()
            .expect("snapshot node scenario validates");
        assert_eq!(
            snapshot_config.routing_source.mode,
            super::routing::snapshot::RoutingSourceMode::Snapshot
        );
        assert!(snapshot_config.backends.is_empty());
        assert!(snapshot_config.models.is_empty());

        let auth: super::auth::RawAuthSnapshot =
            serde_json::from_str(include_str!("../../docs/examples/auth-snapshot.json"))
                .expect("documented auth snapshot parses");
        let authorizer = super::auth::Authorizer::new();
        assert_eq!(
            authorizer
                .apply(auth)
                .expect("documented auth snapshot validates"),
            7
        );

        let mut versions = Vec::new();
        for input in [
            include_str!("../../docs/examples/routing-snapshot-v41.json"),
            include_str!("../../docs/examples/routing-snapshot-v42.json"),
        ] {
            let snapshot: super::routing::snapshot::RawRoutingSnapshot =
                serde_json::from_str(input).expect("documented routing snapshot parses");
            super::routing::config::validate_routing_data(
                &snapshot_config.credentials,
                &snapshot.backends,
                &snapshot.models,
                &snapshot_config.routing,
            )
            .expect("documented routing snapshot validates");
            versions.push(snapshot.version);
        }
        assert_eq!(versions, vec![41, 42]);
    }

    #[test]
    fn gate_config_rejects_unsafe_or_ambiguous_boundaries() {
        for (name, input, expected) in [
            (
                "empty-instance",
                r#"
instance_id = " "
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "instance_id",
            ),
            (
                "authoritative-usage",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[usage]
authoritative = true
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "authoritative",
            ),
            (
                "shared-listener",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:9091"
[health]
listen = "127.0.0.1:9091"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "must be different",
            ),
            (
                "zero-grace",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[shutdown]
grace_period_secs = 0
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "greater than zero",
            ),
            (
                "node-config-field",
                r#"
instance_id = "gate-1"
node_id = "edge-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "unknown field",
            ),
            (
                "zero-concurrency",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
max_concurrent_requests = 0
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "max_concurrent_requests",
            ),
            (
                "unbounded-timeout",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
request_head_timeout_ms = 60001
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "request_head_timeout_ms",
            ),
            (
                "missing-auth",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "auth",
            ),
            (
                "missing-egress",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "egress",
            ),
            (
                "empty-egress-username",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "socks5"
addr = "10.0.0.5:1080"
username = " "
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "egress.username",
            ),
            (
                "empty-auth-token",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = " "
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "auth.token",
            ),
            (
                "empty-auth-url",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = " "
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "auth.snapshot_url",
            ),
            (
                "zero-auth-poll",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
poll_interval_secs = 0
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "auth.poll_interval_secs",
            ),
            (
                "snapshot-mode-with-local-routing-data",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[routing_source]
mode = "snapshot"
snapshot_url = "https://cp.example.com/routing-snapshot"
token_env = "SCOOTGATE_TEST_ROUTING_TOKEN"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "forbids local",
            ),
            (
                "snapshot-mode-without-token-env",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[routing_source]
mode = "snapshot"
snapshot_url = "https://cp.example.com/routing-snapshot"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "token_env",
            ),
            (
                "missing-routing-data",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "at least one backend",
            ),
            (
                "no-models-configured",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "at least one public model",
            ),
            (
                "backend-upstream-with-path",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_ANTHROPIC_KEY"
[backends.b1]
protocol = "anthropic_messages"
upstream = "https://api.anthropic.com/v1"
credential_ref = "main"
[models.claude]
protocol = "anthropic_messages"
targets = [{ backend = "b1", model = "claude-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "without path",
            ),
            (
                "backend-plaintext-scheme",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "ftp://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "http or https",
            ),
            (
                "credential-without-source",
                r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
[mqtt]
broker = "mqtt://10.0.0.9:1883"
"#,
                "exactly one of",
            ),
        ] {
            let path = write_temp_config(name, input);
            let error = ScootGateConfig::load(path.to_str().expect("UTF-8 path"))
                .expect_err("invalid ScootGate config must be rejected");
            assert!(
                error.to_string().contains(expected),
                "{name}: unexpected error: {error}"
            );
            let _ = std::fs::remove_file(path);
        }
    }

    #[test]
    fn gate_config_requires_a_sane_mqtt_boundary() {
        let base = r#"
instance_id = "gate-1"
[server]
listen = "127.0.0.1:8081"
[auth]
snapshot_url = "https://cp.example.com/snapshot"
token = "gate-token"
[egress]
kind = "http_connect"
addr = "10.0.0.5:8080"
username = "gate-egress"
password = "secret"
[credentials.main]
env = "SCOOTGATE_TEST_OPENAI_KEY"
[backends.b1]
protocol = "openai_compatible"
upstream = "https://api.openai.com"
credential_ref = "main"
[models.gpt]
protocol = "openai_compatible"
targets = [{ backend = "b1", model = "gpt-real" }]
"#;
        for (name, mqtt, expected) in [
            ("missing-mqtt", "", "mqtt"),
            ("empty-broker", "[mqtt]\nbroker = \" \"\n", "broker"),
            (
                "http-scheme-broker",
                "[mqtt]\nbroker = \"http://10.0.0.9:1883\"\n",
                "scheme",
            ),
            (
                "unknown-mqtt-field",
                "[mqtt]\nbroker = \"mqtt://10.0.0.9:1883\"\nbogus = true\n",
                "bogus",
            ),
            (
                "empty-topic-prefix",
                "[mqtt]\nbroker = \"mqtt://10.0.0.9:1883\"\ntopic_prefix = \" \"\n",
                "topic_prefix",
            ),
            (
                "password-without-username",
                "[mqtt]\nbroker = \"mqtt://10.0.0.9:1883\"\npassword = \"secret\"\n",
                "username",
            ),
        ] {
            let path = write_temp_config(name, &format!("{base}{mqtt}"));
            let error = ScootGateConfig::load(path.to_str().expect("UTF-8 path"))
                .expect_err("invalid ScootGate MQTT config must be rejected");
            assert!(
                error.to_string().contains(expected),
                "{name}: unexpected error: {error}"
            );
            let _ = std::fs::remove_file(path);
        }
    }

    fn write_temp_config(name: &str, input: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "scootgate-{name}-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::write(&path, input).expect("write ScootGate test config");
        path
    }
}
