//! Versioned API-key authorization snapshots for the ScootGate boundary.
//!
//! The control plane is the source of truth for API keys. ScootGate consumes a
//! compiled, versioned snapshot of SHA-256 key digests and swaps it in
//! atomically. Malformed or stale data never authorizes a request: invalid
//! snapshots are rejected wholesale and the previous valid snapshot stays
//! active. Raw customer API keys never appear in snapshots or caches.

use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Notify};
use tracing::{info, warn};

const MAX_AUTH_SNAPSHOT_BYTES: usize = 8 * 1024 * 1024;
const MAX_AUTH_POLL_BACKOFF_SECS: u64 = 300;
/// Floor between notification-driven syncs: coalesces bursts and keeps a
/// hostile broker from turning kicks into a control-plane request flood.
const KICK_DEBOUNCE: Duration = Duration::from_millis(500);
const KEY_SHA256_HEX_LEN: usize = 64;

/// Wire and cache format published by the control plane. Contains key digests
/// only — never raw API keys or upstream credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawAuthSnapshot {
    pub version: u64,
    pub keys: Vec<RawAuthKey>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawAuthKey {
    pub key_id: String,
    pub tenant_id: String,
    pub key_sha256: String,
    pub status: KeyStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyStatus {
    Active,
    Revoked,
}

/// Identity attached to an authorized request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedKey {
    pub key_id: String,
    pub tenant_id: String,
}

/// Compiled lookup: lowercase hex SHA-256 digest -> identity. Only active
/// keys are retained; revoked keys are dropped at compile time so a lookup
/// miss and a revoked key are indistinguishable (both 401).
#[derive(Debug)]
struct AuthSnapshot {
    version: u64,
    active_keys: HashMap<String, AuthorizedKey>,
}

impl AuthSnapshot {
    fn empty() -> Self {
        AuthSnapshot {
            version: 0,
            active_keys: HashMap::new(),
        }
    }

    fn compile(raw: RawAuthSnapshot) -> anyhow::Result<Self> {
        anyhow::ensure!(
            raw.version > 0,
            "auth snapshot version must be greater than zero"
        );
        let mut active_keys = HashMap::new();
        let mut seen = std::collections::HashSet::new();
        for key in &raw.keys {
            anyhow::ensure!(
                !key.key_id.trim().is_empty(),
                "auth snapshot key_id must not be empty"
            );
            anyhow::ensure!(
                !key.tenant_id.trim().is_empty(),
                "auth snapshot tenant_id must not be empty (key {})",
                key.key_id
            );
            let digest = normalize_digest(&key.key_sha256).ok_or_else(|| {
                anyhow::anyhow!(
                    "auth snapshot key {} has an invalid key_sha256 (expected {} hex chars)",
                    key.key_id,
                    KEY_SHA256_HEX_LEN
                )
            })?;
            anyhow::ensure!(
                seen.insert(digest.clone()),
                "auth snapshot key {} duplicates another key digest",
                key.key_id
            );
            if key.status == KeyStatus::Active {
                active_keys.insert(
                    digest,
                    AuthorizedKey {
                        key_id: key.key_id.clone(),
                        tenant_id: key.tenant_id.clone(),
                    },
                );
            }
        }
        Ok(AuthSnapshot {
            version: raw.version,
            active_keys,
        })
    }
}

fn normalize_digest(digest: &str) -> Option<String> {
    if digest.len() != KEY_SHA256_HEX_LEN {
        return None;
    }
    if !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(digest.to_ascii_lowercase())
}

fn sha256_hex(input: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, input.as_bytes());
    let mut out = String::with_capacity(KEY_SHA256_HEX_LEN);
    for byte in digest.as_ref() {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Hot-swappable authorization state. Starts empty (version 0) and rejects
/// every key until a valid snapshot is applied.
pub struct Authorizer {
    snapshot: ArcSwap<AuthSnapshot>,
}

impl Authorizer {
    pub fn new() -> Arc<Self> {
        Arc::new(Authorizer {
            snapshot: ArcSwap::from_pointee(AuthSnapshot::empty()),
        })
    }

    pub fn version(&self) -> u64 {
        self.snapshot.load().version
    }

    /// True once any valid snapshot has been applied; gates readiness.
    pub fn has_snapshot(&self) -> bool {
        self.version() > 0
    }

    /// Fail-closed lookup: hashes the presented key and requires an active
    /// digest match in the current snapshot.
    pub fn authorize(&self, presented_key: &str) -> Option<AuthorizedKey> {
        if presented_key.is_empty() {
            return None;
        }
        let digest = sha256_hex(presented_key);
        self.snapshot.load().active_keys.get(&digest).cloned()
    }

    /// Compiles and applies a snapshot atomically. Versions must be strictly
    /// increasing; a stale or equal version is rejected so replayed data can
    /// never roll authorization back.
    pub fn apply(&self, raw: RawAuthSnapshot) -> anyhow::Result<u64> {
        let compiled = AuthSnapshot::compile(raw)?;
        let current = self.snapshot.load().version;
        anyhow::ensure!(
            compiled.version > current,
            "auth snapshot version {} is not newer than the active version {current}",
            compiled.version
        );
        let version = compiled.version;
        let active = compiled.active_keys.len();
        self.snapshot.store(Arc::new(compiled));
        info!(version, active_keys = active, "auth snapshot applied");
        Ok(version)
    }
}

/// ScootGate-owned control-plane sync loop for authorization snapshots. Mirrors
/// the ScootGate snapshot syncer: cache-first startup, `since` polling with 304
/// short-circuit, bounded response size, atomic digest-only cache writes,
/// and exponential backoff on failures.
pub struct AuthSyncer {
    config: super::AuthConfig,
    authorizer: Arc<Authorizer>,
    client: reqwest::Client,
    kick: Arc<Notify>,
}

impl AuthSyncer {
    pub fn new(config: super::AuthConfig, authorizer: Arc<Authorizer>) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(AuthSyncer {
            config,
            authorizer,
            client,
            kick: Arc::new(Notify::new()),
        })
    }

    /// Shared handle that forces an immediate snapshot poll: an MQTT
    /// notification kicks this instead of waiting out the interval. Notify
    /// semantics coalesce duplicate kicks into a single wake-up.
    pub fn kick_handle(&self) -> Arc<Notify> {
        self.kick.clone()
    }

    /// Loads the cached snapshot, if any. Startup continues without it; the
    /// authorizer simply stays empty (and the ScootGate unready) until sync.
    pub fn load_cache(&self) {
        match load_cache(Path::new(&self.config.cache_path)) {
            Ok(Some(raw)) => {
                if let Err(error) = self.authorizer.apply(raw) {
                    warn!(%error, "cached auth snapshot rejected");
                }
            }
            Ok(None) => info!("auth snapshot cache not found"),
            Err(error) => warn!(%error, "load auth snapshot cache failed"),
        }
    }

    pub async fn run_polling(self, mut shutdown: watch::Receiver<bool>) {
        let interval = Duration::from_secs(self.config.poll_interval_secs.max(1));
        let mut failures = 0u32;
        loop {
            match self.sync_once().await {
                Ok(()) => failures = 0,
                Err(error) => {
                    failures = failures.saturating_add(1);
                    warn!(%error, consecutive_failures = failures, "auth snapshot sync failed");
                }
            }
            let delay = next_poll_delay(interval, failures);
            tokio::select! {
                _ = crate::lifecycle::shutdown_requested(&mut shutdown) => return,
                _ = tokio::time::sleep(delay) => {}
                // An MQTT auth notification short-circuits the wait; the
                // sync itself still goes through the same snapshot fetch.
                // The small debounce below caps how fast a replayed or
                // malicious notification stream can drive control-plane
                // fetches — acceleration must not bypass backoff entirely.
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
        let since = self.authorizer.version();
        let Some(raw) = self.fetch(since).await? else {
            return Ok(());
        };
        let raw_for_cache = raw.clone();
        self.authorizer.apply(raw)?;
        if let Err(error) = save_cache(Path::new(&self.config.cache_path), &raw_for_cache) {
            warn!(%error, "persist auth snapshot cache failed");
        }
        Ok(())
    }

    async fn fetch(&self, since: u64) -> anyhow::Result<Option<RawAuthSnapshot>> {
        let separator = if self.config.snapshot_url.contains('?') {
            '&'
        } else {
            '?'
        };
        let url = format!("{}{separator}since={since}", self.config.snapshot_url);
        let resp = self
            .client
            .get(&url)
            .bearer_auth(&self.config.token)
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
        let body = read_limited_response(resp, MAX_AUTH_SNAPSHOT_BYTES).await?;
        let raw: RawAuthSnapshot = serde_json::from_slice(&body)?;
        if raw.version <= since {
            return Ok(None);
        }
        Ok(Some(raw))
    }
}

fn next_poll_delay(base: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return base;
    }
    let base_secs = base.as_secs().max(1);
    let cap_secs = MAX_AUTH_POLL_BACKOFF_SECS.max(base_secs);
    let multiplier = 1u64 << consecutive_failures.min(5);
    Duration::from_secs(base_secs.saturating_mul(multiplier).min(cap_secs))
}

async fn read_limited_response(mut resp: reqwest::Response, cap: usize) -> anyhow::Result<Vec<u8>> {
    if let Some(size) = resp.content_length() {
        anyhow::ensure!(
            size <= cap as u64,
            "auth snapshot response is too large: {size} > {cap} bytes"
        );
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        anyhow::ensure!(
            body.len().saturating_add(chunk.len()) <= cap,
            "auth snapshot response is too large: > {cap} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn load_cache(path: &Path) -> anyhow::Result<Option<RawAuthSnapshot>> {
    if !path.exists() {
        return Ok(None);
    }
    let size = std::fs::metadata(path)?.len();
    anyhow::ensure!(
        size <= MAX_AUTH_SNAPSHOT_BYTES as u64,
        "auth snapshot cache is too large: {size} > {MAX_AUTH_SNAPSHOT_BYTES} bytes"
    );
    let bytes = std::fs::read(path)?;
    let raw = serde_json::from_slice(&bytes)?;
    Ok(Some(raw))
}

fn save_cache(path: &Path, raw: &RawAuthSnapshot) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec(raw)?;
    anyhow::ensure!(
        bytes.len() <= MAX_AUTH_SNAPSHOT_BYTES,
        "auth snapshot cache payload is too large: {} > {MAX_AUTH_SNAPSHOT_BYTES} bytes",
        bytes.len()
    );
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }
    atomic_write(path, &bytes)
}

fn atomic_write(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("auth snapshot cache path must include a file name"))?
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

    const KEY: &str = "unit-test-key";
    // printf 'unit-test-key' | shasum -a 256
    const KEY_SHA256: &str = "d101499dc8b0fc3c4c17eed2fca52bb0e6c7c642f244f1a995136b9cb56ec6de";

    fn raw(version: u64, keys: Vec<RawAuthKey>) -> RawAuthSnapshot {
        RawAuthSnapshot { version, keys }
    }

    fn key(id: &str, digest: &str, status: KeyStatus) -> RawAuthKey {
        RawAuthKey {
            key_id: id.to_string(),
            tenant_id: format!("tenant-{id}"),
            key_sha256: digest.to_string(),
            status,
        }
    }

    #[test]
    fn authorize_hashes_presented_keys_and_matches_digests() {
        let authorizer = Authorizer::new();
        authorizer
            .apply(raw(1, vec![key("k1", KEY_SHA256, KeyStatus::Active)]))
            .expect("apply snapshot");

        let authorized = authorizer.authorize(KEY).expect("key authorized");
        assert_eq!(authorized.key_id, "k1");
        assert_eq!(authorized.tenant_id, "tenant-k1");
        assert!(authorizer.authorize("wrong-key").is_none());
        assert!(authorizer.authorize("").is_none());
    }

    #[test]
    fn digests_match_case_insensitively_but_keys_do_not() {
        let authorizer = Authorizer::new();
        authorizer
            .apply(raw(
                1,
                vec![key("k1", &KEY_SHA256.to_uppercase(), KeyStatus::Active)],
            ))
            .expect("uppercase digest accepted");
        assert!(authorizer.authorize(KEY).is_some());
        assert!(authorizer.authorize(&KEY.to_uppercase()).is_none());
    }

    #[test]
    fn empty_authorizer_rejects_every_key() {
        let authorizer = Authorizer::new();
        assert!(!authorizer.has_snapshot());
        assert_eq!(authorizer.version(), 0);
        assert!(authorizer.authorize(KEY).is_none());
    }

    #[test]
    fn revoked_keys_are_dropped_at_compile_time() {
        let authorizer = Authorizer::new();
        authorizer
            .apply(raw(1, vec![key("k1", KEY_SHA256, KeyStatus::Revoked)]))
            .expect("apply snapshot");
        assert!(authorizer.has_snapshot());
        assert!(authorizer.authorize(KEY).is_none());
    }

    #[test]
    fn invalid_snapshots_are_rejected_and_keep_the_previous_snapshot() {
        let authorizer = Authorizer::new();
        authorizer
            .apply(raw(5, vec![key("k1", KEY_SHA256, KeyStatus::Active)]))
            .expect("apply snapshot");

        for (name, snapshot) in [
            ("zero-version", raw(0, vec![])),
            ("stale-version", raw(5, vec![])),
            (
                "short-digest",
                raw(6, vec![key("k2", "abc123", KeyStatus::Active)]),
            ),
            (
                "non-hex-digest",
                raw(6, vec![key("k2", &"z".repeat(64), KeyStatus::Active)]),
            ),
            (
                "raw-key-instead-of-digest",
                raw(6, vec![key("k2", KEY, KeyStatus::Active)]),
            ),
            (
                "duplicate-digest",
                raw(
                    6,
                    vec![
                        key("k2", KEY_SHA256, KeyStatus::Active),
                        key("k3", &KEY_SHA256.to_uppercase(), KeyStatus::Revoked),
                    ],
                ),
            ),
            (
                "empty-key-id",
                raw(6, vec![key(" ", KEY_SHA256, KeyStatus::Active)]),
            ),
        ] {
            let error = authorizer
                .apply(snapshot)
                .expect_err("invalid snapshot must be rejected");
            assert!(
                authorizer.version() == 5 && authorizer.authorize(KEY).is_some(),
                "{name}: previous snapshot must stay active after: {error}"
            );
        }
    }

    #[test]
    fn versions_are_strictly_monotonic() {
        let authorizer = Authorizer::new();
        authorizer.apply(raw(2, vec![])).expect("apply v2");
        let error = authorizer.apply(raw(2, vec![])).expect_err("equal version");
        assert!(error.to_string().contains("not newer"));
        let error = authorizer.apply(raw(1, vec![])).expect_err("older version");
        assert!(error.to_string().contains("not newer"));
        authorizer.apply(raw(3, vec![])).expect("apply v3");
        assert_eq!(authorizer.version(), 3);
    }

    #[test]
    fn snapshot_wire_format_rejects_unknown_fields_and_bad_status() {
        let unknown_field: Result<RawAuthSnapshot, _> =
            serde_json::from_str(r#"{"version":1,"keys":[],"raw_keys":["leaked"]}"#);
        assert!(unknown_field.is_err());

        let bad_status: Result<RawAuthSnapshot, _> = serde_json::from_str(
            r#"{"version":1,"keys":[{"key_id":"k","tenant_id":"t","key_sha256":"a","status":"paused"}]}"#,
        );
        assert!(bad_status.is_err());
    }

    #[test]
    fn cache_round_trips_digests_atomically() {
        let dir = std::env::temp_dir().join(format!(
            "scootgate-auth-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let path = dir.join("auth-cache.json");
        let snapshot = raw(7, vec![key("k1", KEY_SHA256, KeyStatus::Active)]);

        save_cache(&path, &snapshot).expect("save cache");
        let loaded = load_cache(&path)
            .expect("load cache")
            .expect("cache exists");
        assert_eq!(loaded.version, 7);
        assert_eq!(loaded.keys.len(), 1);

        let text = std::fs::read_to_string(&path).expect("read cache");
        assert!(!text.contains(KEY), "cache must not contain raw keys");

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn missing_cache_is_not_an_error() {
        let missing = std::env::temp_dir().join("scootgate-auth-cache-missing.json");
        let _ = std::fs::remove_file(&missing);
        assert!(load_cache(&missing).expect("load").is_none());
    }

    #[test]
    fn poll_backoff_grows_and_caps() {
        let base = Duration::from_secs(2);
        assert_eq!(next_poll_delay(base, 0), base);
        assert_eq!(next_poll_delay(base, 1), Duration::from_secs(4));
        assert_eq!(next_poll_delay(base, 3), Duration::from_secs(16));
        assert_eq!(next_poll_delay(base, 30), Duration::from_secs(64));
        assert_eq!(
            next_poll_delay(Duration::from_secs(600), 5),
            Duration::from_secs(600)
        );
    }
}
