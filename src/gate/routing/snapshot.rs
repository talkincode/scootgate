//! Versioned routing snapshots (draft §10.2–10.3, stage 4).
//!
//! Two mutually exclusive routing sources exist:
//!
//! - `static`: `[backends]` and `[models]` live in the local TOML. The table
//!   is compiled once at startup and never swapped.
//! - `snapshot`: the local TOML only keeps `[credentials]`; backends and
//!   models come from a versioned control-plane snapshot that is fetched,
//!   validated, compiled, and atomically swapped in. A rejected snapshot
//!   never replaces the last good one, and in-flight requests keep the table
//!   they started with until they finish.
//!
//! Snapshots never carry credential values — only `credential_ref` names
//! that must resolve against the local `[credentials]` section.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::sync::{watch, Notify};
use tracing::{info, warn};

use super::config::{BackendConfig, CredentialConfig, ModelConfig, RoutingConfig};
use super::RoutingTable;

/// Only snapshot schema understood by this build.
pub const ROUTING_SNAPSHOT_SCHEMA: u32 = 1;
const MAX_ROUTING_SNAPSHOT_BYTES: usize = 8 * 1024 * 1024;
const MAX_ROUTING_POLL_BACKOFF_SECS: u64 = 300;
/// Debounce for MQTT-kicked polls; see `AuthSyncer` for the rationale.
const KICK_DEBOUNCE: Duration = Duration::from_millis(500);

/// `[routing_source]`: where backends and models come from.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingSourceConfig {
    #[serde(default)]
    pub mode: RoutingSourceMode,
    /// Complete snapshot URL (snapshot mode), used exactly as configured;
    /// only a `since` query parameter is appended.
    #[serde(default)]
    pub snapshot_url: String,
    /// Environment variable holding the control-plane token (snapshot mode).
    /// The token value itself never appears in configuration files.
    #[serde(default)]
    pub token_env: String,
    #[serde(default = "default_routing_cache_path")]
    pub cache_path: String,
    #[serde(default = "default_routing_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// Readiness turns off when the control plane has been unreachable for
    /// longer than this; the last good snapshot keeps serving regardless.
    #[serde(default = "default_routing_max_stale_secs")]
    pub max_stale_secs: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingSourceMode {
    #[default]
    Static,
    Snapshot,
}

impl Default for RoutingSourceConfig {
    fn default() -> Self {
        RoutingSourceConfig {
            mode: RoutingSourceMode::Static,
            snapshot_url: String::new(),
            token_env: String::new(),
            cache_path: default_routing_cache_path(),
            poll_interval_secs: default_routing_poll_interval_secs(),
            max_stale_secs: default_routing_max_stale_secs(),
        }
    }
}

fn default_routing_cache_path() -> String {
    "./data/scootgate-routing-snapshot.json".to_string()
}

fn default_routing_poll_interval_secs() -> u64 {
    30
}

fn default_routing_max_stale_secs() -> u64 {
    300
}

impl RoutingSourceConfig {
    /// Validates the source declaration together with the local routing
    /// data: `static` requires local backends/models, `snapshot` forbids
    /// them (strict mutual exclusion, draft §10.2, no field-level merging).
    pub fn validate(
        &self,
        local_backends: &HashMap<String, BackendConfig>,
        local_models: &HashMap<String, ModelConfig>,
    ) -> anyhow::Result<()> {
        match self.mode {
            RoutingSourceMode::Static => {
                anyhow::ensure!(
                    self.snapshot_url.trim().is_empty() && self.token_env.trim().is_empty(),
                    "ScootGate routing_source: snapshot_url/token_env require mode = \"snapshot\""
                );
            }
            RoutingSourceMode::Snapshot => {
                anyhow::ensure!(
                    local_backends.is_empty() && local_models.is_empty(),
                    "ScootGate routing_source mode \"snapshot\" forbids local [backends] and \
                     [models]; routing data must come from the snapshot"
                );
                anyhow::ensure!(
                    !self.snapshot_url.trim().is_empty(),
                    "ScootGate routing_source.snapshot_url must not be empty in snapshot mode"
                );
                anyhow::ensure!(
                    !self.token_env.trim().is_empty(),
                    "ScootGate routing_source.token_env must not be empty in snapshot mode"
                );
                anyhow::ensure!(
                    !self.cache_path.trim().is_empty(),
                    "ScootGate routing_source.cache_path must not be empty"
                );
                anyhow::ensure!(
                    self.poll_interval_secs > 0,
                    "ScootGate routing_source.poll_interval_secs must be greater than zero"
                );
                anyhow::ensure!(
                    self.max_stale_secs >= self.poll_interval_secs,
                    "ScootGate routing_source.max_stale_secs must be at least poll_interval_secs"
                );
            }
        }
        Ok(())
    }
}

/// The versioned routing snapshot document as served by the control plane.
/// Carries only credential *references*; values stay local.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawRoutingSnapshot {
    pub schema: u32,
    /// Strictly monotonically increasing; older or equal versions are
    /// rejected as replays.
    pub version: u64,
    pub backends: HashMap<String, BackendConfig>,
    pub models: HashMap<String, ModelConfig>,
}

/// Hot-swappable holder of the current routing table. Requests clone the
/// inner `Arc` once at the start and keep it for their whole lifetime, so a
/// swap never disturbs an in-flight request.
pub struct RoutingHandle {
    table: RwLock<Option<Arc<RoutingTable>>>,
    snapshot_version: AtomicU64,
    last_refresh: Mutex<Option<Instant>>,
    /// `None` in static mode: the table never goes stale.
    max_stale: Option<Duration>,
}

impl RoutingHandle {
    /// Static mode: the table exists for the process lifetime.
    pub fn new_static(table: RoutingTable) -> Arc<Self> {
        Arc::new(RoutingHandle {
            table: RwLock::new(Some(Arc::new(table))),
            snapshot_version: AtomicU64::new(0),
            last_refresh: Mutex::new(None),
            max_stale: None,
        })
    }

    /// Snapshot mode: starts empty (unready, fail-closed) until a snapshot
    /// is applied from cache or the control plane.
    pub fn new_snapshot(max_stale: Duration) -> Arc<Self> {
        Arc::new(RoutingHandle {
            table: RwLock::new(None),
            snapshot_version: AtomicU64::new(0),
            last_refresh: Mutex::new(None),
            max_stale: Some(max_stale),
        })
    }

    pub fn current(&self) -> Option<Arc<RoutingTable>> {
        self.table.read().expect("routing table lock").clone()
    }

    /// Control-plane snapshot version; 0 in static mode or before the first
    /// snapshot is applied.
    pub fn snapshot_version(&self) -> u64 {
        self.snapshot_version.load(Ordering::Acquire)
    }

    /// Readiness contribution: a routing table must exist, and in snapshot
    /// mode the control plane must have been reachable recently. A stale
    /// node keeps serving its last good snapshot but reports unready so it
    /// can be drained.
    pub fn ready(&self) -> bool {
        let has_table = self.table.read().expect("routing table lock").is_some();
        let Some(max_stale) = self.max_stale else {
            return has_table;
        };
        let fresh = self
            .last_refresh
            .lock()
            .expect("routing refresh lock")
            .map(|at| at.elapsed() <= max_stale)
            .unwrap_or(false);
        has_table && fresh
    }

    /// Marks the control plane as reachable now (successful sync, including
    /// a 304 "nothing newer").
    pub fn touch(&self) {
        *self.last_refresh.lock().expect("routing refresh lock") = Some(Instant::now());
    }

    /// Validates, compiles, and atomically installs a snapshot. On any
    /// error the previous table stays in place untouched (draft §10.3).
    /// Backend runtime state is inherited where the backend is unchanged.
    pub fn apply(
        &self,
        raw: &RawRoutingSnapshot,
        credentials: &HashMap<String, CredentialConfig>,
        routing: &RoutingConfig,
    ) -> anyhow::Result<u64> {
        anyhow::ensure!(
            raw.schema == ROUTING_SNAPSHOT_SCHEMA,
            "routing snapshot schema {} is not supported (expected {ROUTING_SNAPSHOT_SCHEMA})",
            raw.schema
        );
        let current = self.snapshot_version();
        anyhow::ensure!(
            raw.version > current,
            "routing snapshot version {} is not newer than the applied version {current}",
            raw.version
        );
        let prev = self.current();
        let mut table = RoutingTable::compile(
            credentials,
            &raw.backends,
            &raw.models,
            routing,
            prev.as_deref(),
        )?;
        table.version = raw.version;
        *self.table.write().expect("routing table lock") = Some(Arc::new(table));
        self.snapshot_version.store(raw.version, Ordering::Release);
        info!(
            version = raw.version,
            backends = raw.backends.len(),
            models = raw.models.len(),
            "routing snapshot applied"
        );
        Ok(raw.version)
    }
}

/// Polls the control plane for routing snapshots (snapshot mode only).
/// Mirrors `AuthSyncer`: bounded response, version monotonicity, atomic
/// cache writes, exponential backoff, MQTT kick with debounce.
pub struct RoutingSyncer {
    config: RoutingSourceConfig,
    token: String,
    handle: Arc<RoutingHandle>,
    credentials: HashMap<String, CredentialConfig>,
    routing: RoutingConfig,
    client: reqwest::Client,
    kick: Arc<Notify>,
}

impl RoutingSyncer {
    /// Fail-fast: a snapshot-mode gate that cannot present its control-plane
    /// token must not start.
    pub fn new(
        config: RoutingSourceConfig,
        handle: Arc<RoutingHandle>,
        credentials: HashMap<String, CredentialConfig>,
        routing: RoutingConfig,
    ) -> anyhow::Result<Self> {
        let token = std::env::var(config.token_env.trim()).map_err(|_| {
            anyhow::anyhow!(
                "ScootGate routing_source.token_env {:?} is not set",
                config.token_env
            )
        })?;
        anyhow::ensure!(
            !token.trim().is_empty(),
            "ScootGate routing_source.token_env {:?} is empty",
            config.token_env
        );
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(RoutingSyncer {
            config,
            token,
            handle,
            credentials,
            routing,
            client,
            kick: Arc::new(Notify::new()),
        })
    }

    pub fn kick_handle(&self) -> Arc<Notify> {
        self.kick.clone()
    }

    /// Loads the cached snapshot, if any. Startup continues without it; the
    /// gate simply stays unready until the first successful sync. The cache
    /// counts as a refresh: it was written by a previously successful sync.
    pub fn load_cache(&self) {
        match load_cache(Path::new(&self.config.cache_path)) {
            Ok(Some(raw)) => match self.handle.apply(&raw, &self.credentials, &self.routing) {
                Ok(_) => self.handle.touch(),
                Err(error) => warn!(%error, "cached routing snapshot rejected"),
            },
            Ok(None) => info!("routing snapshot cache not found"),
            Err(error) => warn!(%error, "load routing snapshot cache failed"),
        }
    }

    pub async fn run_polling(self, mut shutdown: watch::Receiver<bool>) {
        let interval = Duration::from_secs(self.config.poll_interval_secs.max(1));
        let mut failures = 0u32;
        loop {
            match self.sync_once().await {
                Ok(()) => {
                    failures = 0;
                    self.handle.touch();
                }
                Err(error) => {
                    failures = failures.saturating_add(1);
                    warn!(%error, consecutive_failures = failures, "routing snapshot sync failed");
                }
            }
            let delay = next_poll_delay(interval, failures);
            tokio::select! {
                _ = crate::lifecycle::shutdown_requested(&mut shutdown) => return,
                _ = tokio::time::sleep(delay) => {}
                _ = self.kick.notified() => {
                    tokio::select! {
                        _ = crate::lifecycle::shutdown_requested(&mut shutdown) => return,
                        _ = tokio::time::sleep(KICK_DEBOUNCE) => {}
                    }
                }
            }
        }
    }

    async fn sync_once(&self) -> anyhow::Result<()> {
        let since = self.handle.snapshot_version();
        let Some(body) = self.fetch(since).await? else {
            return Ok(());
        };
        let raw: RawRoutingSnapshot = serde_json::from_slice(&body)?;
        self.handle.apply(&raw, &self.credentials, &self.routing)?;
        if let Err(error) = save_cache(Path::new(&self.config.cache_path), &body) {
            warn!(%error, "persist routing snapshot cache failed");
        }
        Ok(())
    }

    async fn fetch(&self, since: u64) -> anyhow::Result<Option<Vec<u8>>> {
        let separator = if self.config.snapshot_url.contains('?') {
            '&'
        } else {
            '?'
        };
        let url = format!("{}{separator}since={since}", self.config.snapshot_url);
        let resp = self
            .client
            .get(&url)
            .bearer_auth(&self.token)
            .send()
            .await?;
        if resp.status().as_u16() == 304 {
            return Ok(None);
        }
        anyhow::ensure!(
            resp.status().is_success(),
            "control plane returned {}",
            resp.status()
        );
        let body = read_limited_response(resp, MAX_ROUTING_SNAPSHOT_BYTES).await?;
        Ok(Some(body))
    }
}

fn next_poll_delay(base: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return base;
    }
    let base_secs = base.as_secs().max(1);
    let cap_secs = MAX_ROUTING_POLL_BACKOFF_SECS.max(base_secs);
    let multiplier = 1u64 << consecutive_failures.min(5);
    Duration::from_secs(base_secs.saturating_mul(multiplier).min(cap_secs))
}

async fn read_limited_response(mut resp: reqwest::Response, cap: usize) -> anyhow::Result<Vec<u8>> {
    if let Some(size) = resp.content_length() {
        anyhow::ensure!(
            size <= cap as u64,
            "routing snapshot response is too large: {size} > {cap} bytes"
        );
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        anyhow::ensure!(
            body.len().saturating_add(chunk.len()) <= cap,
            "routing snapshot response is too large: > {cap} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn load_cache(path: &Path) -> anyhow::Result<Option<RawRoutingSnapshot>> {
    if !path.exists() {
        return Ok(None);
    }
    let size = std::fs::metadata(path)?.len();
    anyhow::ensure!(
        size <= MAX_ROUTING_SNAPSHOT_BYTES as u64,
        "routing snapshot cache is too large: {size} > {MAX_ROUTING_SNAPSHOT_BYTES} bytes"
    );
    let bytes = std::fs::read(path)?;
    let raw = serde_json::from_slice(&bytes)?;
    Ok(Some(raw))
}

/// Persists the raw snapshot bytes exactly as validated, via an atomic
/// temp-file rename so a crash can never leave a torn cache.
fn save_cache(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    anyhow::ensure!(
        bytes.len() <= MAX_ROUTING_SNAPSHOT_BYTES,
        "routing snapshot cache payload is too large: {} > {MAX_ROUTING_SNAPSHOT_BYTES} bytes",
        bytes.len()
    );
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }
    atomic_write(path, bytes)
}

fn atomic_write(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("routing snapshot cache path must include a file name"))?
        .to_string_lossy();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = path.with_file_name(format!("{file_name}.tmp.{}.{nanos}", std::process::id()));

    let result = (|| -> anyhow::Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, path)?;
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                if let Ok(dir_file) = std::fs::File::open(dir) {
                    let _ = dir_file.sync_all();
                }
            }
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::routing::config::{ProviderProtocol, TargetConfig};

    fn credentials(env_key: &str) -> HashMap<String, CredentialConfig> {
        std::env::set_var(env_key, "sk-snapshot-unit");
        HashMap::from([(
            "main".to_string(),
            CredentialConfig {
                env: Some(env_key.to_string()),
                file: None,
            },
        )])
    }

    fn raw_snapshot(version: u64, upstream: &str, credential_ref: &str) -> RawRoutingSnapshot {
        RawRoutingSnapshot {
            schema: ROUTING_SNAPSHOT_SCHEMA,
            version,
            backends: HashMap::from([(
                "b1".to_string(),
                BackendConfig {
                    protocol: ProviderProtocol::OpenaiCompatible,
                    upstream: upstream.to_string(),
                    credential_ref: credential_ref.to_string(),
                    max_inflight_per_node: 4,
                    enabled: true,
                },
            )]),
            models: HashMap::from([(
                "chat".to_string(),
                ModelConfig {
                    protocol: ProviderProtocol::OpenaiCompatible,
                    enabled: true,
                    targets: vec![TargetConfig {
                        backend: "b1".to_string(),
                        model: "real".to_string(),
                        weight: 100,
                        supports_stream: true,
                        supports_tools: true,
                        supports_json_schema: true,
                    }],
                },
            )]),
        }
    }

    fn snapshot_source() -> RoutingSourceConfig {
        RoutingSourceConfig {
            mode: RoutingSourceMode::Snapshot,
            snapshot_url: "https://cp.example.com/routing".to_string(),
            token_env: "SCOOTGATE_UNIT_ROUTING_TOKEN".to_string(),
            ..RoutingSourceConfig::default()
        }
    }

    #[test]
    fn source_modes_are_strictly_mutually_exclusive() {
        let no_backends: HashMap<String, BackendConfig> = HashMap::new();
        let no_models: HashMap<String, ModelConfig> = HashMap::new();
        let backends = raw_snapshot(1, "https://api.example.com", "main").backends;
        let models = raw_snapshot(1, "https://api.example.com", "main").models;

        // Static with snapshot fields set is rejected.
        let misdeclared = RoutingSourceConfig {
            snapshot_url: "https://cp.example.com/routing".to_string(),
            ..RoutingSourceConfig::default()
        };
        assert!(misdeclared
            .validate(&backends, &models)
            .unwrap_err()
            .to_string()
            .contains("mode = \"snapshot\""));

        // Snapshot with local routing data is rejected: no merging.
        assert!(snapshot_source()
            .validate(&backends, &models)
            .unwrap_err()
            .to_string()
            .contains("forbids local"));

        // Snapshot without a token env is rejected.
        let mut no_token = snapshot_source();
        no_token.token_env = String::new();
        assert!(no_token
            .validate(&no_backends, &no_models)
            .unwrap_err()
            .to_string()
            .contains("token_env"));

        assert!(snapshot_source().validate(&no_backends, &no_models).is_ok());
        assert!(RoutingSourceConfig::default()
            .validate(&backends, &models)
            .is_ok());
    }

    #[test]
    fn apply_rejects_bad_snapshots_and_keeps_the_last_good_table() {
        let env_key = format!("SCOOTGATE_UNIT_SNAP_APPLY_{}", std::process::id());
        let credentials = credentials(&env_key);
        let routing = RoutingConfig::default();
        let handle = RoutingHandle::new_snapshot(Duration::from_secs(300));
        assert!(handle.current().is_none());

        let v1 = raw_snapshot(1, "https://api.example.com", "main");
        handle.apply(&v1, &credentials, &routing).expect("apply v1");
        assert_eq!(handle.snapshot_version(), 1);
        let table_v1 = handle.current().expect("table v1");
        assert_eq!(table_v1.version, 1);

        // Replayed and stale versions are rejected.
        let replay = raw_snapshot(1, "https://api2.example.com", "main");
        assert!(handle.apply(&replay, &credentials, &routing).is_err());

        // Unsupported schema is rejected.
        let mut bad_schema = raw_snapshot(2, "https://api2.example.com", "main");
        bad_schema.schema = 99;
        assert!(handle.apply(&bad_schema, &credentials, &routing).is_err());

        // Unknown credential reference is rejected as a whole.
        let bad_ref = raw_snapshot(2, "https://api2.example.com", "ghost");
        assert!(handle.apply(&bad_ref, &credentials, &routing).is_err());

        // Every rejection left the old table untouched.
        assert_eq!(handle.snapshot_version(), 1);
        assert!(Arc::ptr_eq(&handle.current().expect("still v1"), &table_v1));

        let v2 = raw_snapshot(2, "https://api2.example.com", "main");
        handle.apply(&v2, &credentials, &routing).expect("apply v2");
        assert_eq!(handle.snapshot_version(), 2);
        assert_eq!(handle.current().expect("table v2").version, 2);
    }

    #[test]
    fn apply_inherits_backend_state_only_when_the_backend_is_unchanged() {
        let env_key = format!("SCOOTGATE_UNIT_SNAP_INHERIT_{}", std::process::id());
        let credentials = credentials(&env_key);
        let routing = RoutingConfig::default();
        let handle = RoutingHandle::new_snapshot(Duration::from_secs(300));

        let v1 = raw_snapshot(1, "https://api.example.com", "main");
        handle.apply(&v1, &credentials, &routing).expect("apply v1");
        // Mark local state on b1: a disabled flag survives inheritance.
        let selection_err = {
            let table = handle.current().expect("table v1");
            table.backend("b1").expect("b1 runtime").disable();
            table
        };
        drop(selection_err);

        // Same backend definition: state is inherited, b1 stays disabled.
        let v2 = raw_snapshot(2, "https://api.example.com", "main");
        handle.apply(&v2, &credentials, &routing).expect("apply v2");
        assert!(handle
            .current()
            .expect("table v2")
            .backend("b1")
            .expect("b1 runtime")
            .is_disabled());

        // Changed upstream: the runtime state is reset.
        let v3 = raw_snapshot(3, "https://api-eu.example.com", "main");
        handle.apply(&v3, &credentials, &routing).expect("apply v3");
        assert!(!handle
            .current()
            .expect("table v3")
            .backend("b1")
            .expect("b1 runtime")
            .is_disabled());
    }

    #[test]
    fn readiness_requires_a_table_and_a_fresh_control_plane() {
        let env_key = format!("SCOOTGATE_UNIT_SNAP_READY_{}", std::process::id());
        let credentials = credentials(&env_key);
        let routing = RoutingConfig::default();

        let handle = RoutingHandle::new_snapshot(Duration::from_secs(300));
        assert!(!handle.ready(), "no table, no readiness");

        let v1 = raw_snapshot(1, "https://api.example.com", "main");
        handle.apply(&v1, &credentials, &routing).expect("apply v1");
        assert!(!handle.ready(), "a table alone is not fresh");
        handle.touch();
        assert!(handle.ready());

        // A zero staleness budget flips readiness immediately; the table
        // itself keeps serving (fail-open never happens on data, only on
        // readiness signaling).
        let strict = RoutingHandle::new_snapshot(Duration::ZERO);
        strict.apply(&v1, &credentials, &routing).expect("apply");
        strict.touch();
        std::thread::sleep(Duration::from_millis(20));
        assert!(!strict.ready());
        assert!(strict.current().is_some());

        // Static mode never goes stale.
        let table = RoutingTable::compile(&credentials, &v1.backends, &v1.models, &routing, None)
            .expect("compile static");
        let static_handle = RoutingHandle::new_static(table);
        assert!(static_handle.ready());
        assert_eq!(static_handle.snapshot_version(), 0);
    }
}
