//! Non-authoritative usage events and their bounded local outbox.
//!
//! Request tasks only enqueue completed samples. The MQTT plane owns disk
//! persistence and delivery, so slow or failed storage never stalls provider
//! traffic. Events remain on disk until the broker acknowledges their QoS 1
//! publish; stable event IDs make replay safe for a deduplicating consumer.

use super::routing::config::ProviderProtocol;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tracing::{error, warn};

pub const USAGE_SCHEMA: u32 = 2;
const MAX_PROVIDER_USAGE_CAPTURE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UsageDelivery {
    #[default]
    MqttOutbox,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OutboxFullPolicy {
    #[default]
    DropNewest,
}

/// `[usage]` is deliberately narrow: this channel is observational and may
/// not be promoted into an authoritative billing ledger by configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsageConfig {
    pub schema: u32,
    pub delivery: UsageDelivery,
    pub authoritative: bool,
    pub outbox_path: String,
    pub max_outbox_bytes: u64,
    pub flush_interval_ms: u64,
    pub on_full: OutboxFullPolicy,
}

impl Default for UsageConfig {
    fn default() -> Self {
        UsageConfig {
            schema: USAGE_SCHEMA,
            delivery: UsageDelivery::MqttOutbox,
            authoritative: false,
            outbox_path: "./data/usage-outbox".to_string(),
            max_outbox_bytes: 1024 * 1024 * 1024,
            flush_interval_ms: 500,
            on_full: OutboxFullPolicy::DropNewest,
        }
    }
}

impl UsageConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.schema == USAGE_SCHEMA,
            "ScootGate usage.schema must be {USAGE_SCHEMA}"
        );
        anyhow::ensure!(
            self.delivery == UsageDelivery::MqttOutbox,
            "ScootGate usage.delivery must be mqtt_outbox"
        );
        anyhow::ensure!(
            !self.authoritative,
            "ScootGate usage.authoritative must remain false; authoritative billing requires a separate WAL design"
        );
        anyhow::ensure!(
            !self.outbox_path.trim().is_empty(),
            "ScootGate usage.outbox_path must not be empty"
        );
        anyhow::ensure!(
            self.max_outbox_bytes > 0,
            "ScootGate usage.max_outbox_bytes must be greater than zero"
        );
        anyhow::ensure!(
            self.flush_interval_ms > 0 && self.flush_interval_ms <= 60_000,
            "ScootGate usage.flush_interval_ms must be between 1 and 60000"
        );
        anyhow::ensure!(
            self.on_full == OutboxFullPolicy::DropNewest,
            "ScootGate usage.on_full must be drop_newest"
        );
        Ok(())
    }

    pub fn flush_interval(&self) -> Duration {
        Duration::from_millis(self.flush_interval_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenUsage {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
}

impl TokenUsage {
    pub fn reported(self) -> bool {
        self.prompt_tokens.is_some() || self.completion_tokens.is_some()
    }
}

/// Bounded side channel for extracting provider-reported token usage without
/// retaining response content in events or logs. Oversized responses keep the
/// tail so final SSE usage frames can still be observed.
pub struct ProviderUsageCapture {
    protocol: ProviderProtocol,
    body: Vec<u8>,
    truncated: bool,
}

impl ProviderUsageCapture {
    pub fn new(protocol: ProviderProtocol) -> Self {
        ProviderUsageCapture {
            protocol,
            body: Vec::new(),
            truncated: false,
        }
    }

    pub fn observe(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        if self.body.len().saturating_add(bytes.len()) <= MAX_PROVIDER_USAGE_CAPTURE_BYTES {
            self.body.extend_from_slice(bytes);
            return;
        }
        self.truncated = true;
        if bytes.len() >= MAX_PROVIDER_USAGE_CAPTURE_BYTES {
            self.body.clear();
            self.body
                .extend_from_slice(&bytes[bytes.len() - MAX_PROVIDER_USAGE_CAPTURE_BYTES..]);
            return;
        }
        let excess = self
            .body
            .len()
            .saturating_add(bytes.len())
            .saturating_sub(MAX_PROVIDER_USAGE_CAPTURE_BYTES);
        self.body.drain(..excess);
        self.body.extend_from_slice(bytes);
    }

    pub fn finish(self) -> Option<TokenUsage> {
        let mut usage = TokenUsage {
            prompt_tokens: None,
            completion_tokens: None,
        };
        if !self.truncated {
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&self.body) {
                merge_usage(&mut usage, usage_from_value(self.protocol, &value));
            }
        }

        for line in self.body.split(|byte| *byte == b'\n') {
            let line = trim_ascii(line);
            let Some(data) = line.strip_prefix(b"data:") else {
                continue;
            };
            let data = trim_ascii(data);
            if data == b"[DONE]" {
                continue;
            }
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(data) {
                merge_usage(&mut usage, usage_from_value(self.protocol, &value));
            }
        }
        usage.reported().then_some(usage)
    }
}

fn usage_from_value(protocol: ProviderProtocol, value: &serde_json::Value) -> Option<TokenUsage> {
    let mut usage = TokenUsage {
        prompt_tokens: None,
        completion_tokens: None,
    };
    match protocol {
        ProviderProtocol::OpenaiCompatible => {
            let fields = value.get("usage")?;
            usage.prompt_tokens = fields.get("prompt_tokens").and_then(|item| item.as_u64());
            usage.completion_tokens = fields
                .get("completion_tokens")
                .and_then(|item| item.as_u64());
        }
        ProviderProtocol::AnthropicMessages => {
            for fields in [
                value.get("usage"),
                value.get("message").and_then(|item| item.get("usage")),
                value.get("delta").and_then(|item| item.get("usage")),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(input) = fields.get("input_tokens").and_then(|item| item.as_u64()) {
                    usage.prompt_tokens = Some(input);
                }
                if let Some(output) = fields.get("output_tokens").and_then(|item| item.as_u64()) {
                    usage.completion_tokens = Some(output);
                }
            }
        }
    }
    usage.reported().then_some(usage)
}

fn merge_usage(current: &mut TokenUsage, observed: Option<TokenUsage>) {
    let Some(observed) = observed else {
        return;
    };
    if observed.prompt_tokens.is_some() {
        current.prompt_tokens = observed.prompt_tokens;
    }
    if observed.completion_tokens.is_some() {
        current.completion_tokens = observed.completion_tokens;
    }
}

fn trim_ascii(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

/// One record per completed provider routing. It never carries raw client or
/// provider credentials, request bodies, or response bodies.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UsageEvent {
    pub schema: u32,
    pub event_id: String,
    pub instance_id: String,
    pub tenant_id: String,
    pub key_id: String,
    pub provider: String,
    pub path: String,
    pub status: u16,
    pub outcome: String,
    pub public_model: Option<String>,
    pub upstream_model: Option<String>,
    pub backend_id: Option<String>,
    pub selection_attempts: u32,
    pub attempted_backend_ids: Vec<String>,
    pub failure_stage: Option<String>,
    pub send_state: String,
    pub charge_state: String,
    pub routing_version: u64,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub request_body_bytes: u64,
    pub response_body_bytes: u64,
    pub first_byte_ms: Option<u64>,
    pub duration_ms: u64,
    pub ts_unix_ms: u64,
}

/// Everything the request path knows about one finished request.
#[derive(Debug)]
pub struct UsageSample {
    pub tenant_id: String,
    pub key_id: String,
    pub provider: &'static str,
    pub path: String,
    pub status: u16,
    pub outcome: &'static str,
    pub public_model: Option<String>,
    pub upstream_model: Option<String>,
    pub backend_id: Option<String>,
    pub selection_attempts: u32,
    pub attempted_backend_ids: Vec<String>,
    pub failure_stage: Option<&'static str>,
    pub send_state: &'static str,
    pub routing_version: u64,
    pub token_usage: Option<TokenUsage>,
    pub request_body_bytes: u64,
    pub response_body_bytes: u64,
    pub first_byte_ms: Option<u64>,
    pub duration_ms: u64,
}

#[derive(Clone, Default)]
pub struct UsageStats {
    inner: Arc<UsageStatsInner>,
}

#[derive(Default)]
struct UsageStatsInner {
    pending_events: AtomicU64,
    pending_bytes: AtomicU64,
    dropped_events: AtomicU64,
    oldest_event_unix_ms: AtomicU64,
}

#[derive(Debug, Serialize)]
pub struct UsageStatsSnapshot {
    pub pending_events: u64,
    pub pending_bytes: u64,
    pub dropped_events: u64,
    pub oldest_event_age_secs: Option<u64>,
}

impl UsageStats {
    pub fn snapshot(&self) -> UsageStatsSnapshot {
        let oldest = self.inner.oldest_event_unix_ms.load(Ordering::Acquire);
        UsageStatsSnapshot {
            pending_events: self.inner.pending_events.load(Ordering::Acquire),
            pending_bytes: self.inner.pending_bytes.load(Ordering::Acquire),
            dropped_events: self.inner.dropped_events.load(Ordering::Acquire),
            oldest_event_age_secs: (oldest > 0)
                .then(|| unix_time_ms().saturating_sub(oldest) / 1_000),
        }
    }

    fn set_backlog(&self, pending_events: usize, pending_bytes: u64, oldest_ms: Option<u64>) {
        self.inner
            .pending_events
            .store(pending_events as u64, Ordering::Release);
        self.inner
            .pending_bytes
            .store(pending_bytes, Ordering::Release);
        self.inner
            .oldest_event_unix_ms
            .store(oldest_ms.unwrap_or(0), Ordering::Release);
    }

    pub(crate) fn note_drop(&self) -> u64 {
        self.inner.dropped_events.fetch_add(1, Ordering::AcqRel) + 1
    }
}

/// Cheap-to-clone request-path handle. Queue overflow is intentionally
/// drop-newest and never awaits disk or MQTT.
#[derive(Clone)]
pub struct UsageReporter {
    inner: Arc<ReporterInner>,
}

struct ReporterInner {
    instance_id: String,
    epoch_ns: u128,
    sequence: AtomicU64,
    queue: mpsc::Sender<UsageEvent>,
    stats: UsageStats,
}

impl UsageReporter {
    pub(crate) fn channel(
        instance_id: String,
        capacity: usize,
        stats: UsageStats,
    ) -> (Self, mpsc::Receiver<UsageEvent>) {
        let (queue, receiver) = mpsc::channel(capacity);
        let epoch_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        (
            UsageReporter {
                inner: Arc::new(ReporterInner {
                    instance_id,
                    epoch_ns,
                    sequence: AtomicU64::new(0),
                    queue,
                    stats,
                }),
            },
            receiver,
        )
    }

    #[cfg(test)]
    pub(crate) fn disabled() -> Self {
        let (reporter, receiver) =
            UsageReporter::channel("gate-test".to_string(), 1, UsageStats::default());
        drop(receiver);
        reporter
    }

    pub fn report(&self, sample: UsageSample) {
        let sequence = self.inner.sequence.fetch_add(1, Ordering::Relaxed);
        let token_usage = sample.token_usage.filter(|usage| usage.reported());
        let charge_state = if token_usage.is_some() {
            "provider_reported"
        } else if matches!(sample.send_state, "not_sent" | "definitely_not_sent") {
            "not_sent"
        } else {
            "unknown"
        };
        let event = UsageEvent {
            schema: USAGE_SCHEMA,
            event_id: format!(
                "{}-{}-{}",
                self.inner.instance_id, self.inner.epoch_ns, sequence
            ),
            instance_id: self.inner.instance_id.clone(),
            tenant_id: sample.tenant_id,
            key_id: sample.key_id,
            provider: sample.provider.to_string(),
            path: sample.path,
            status: sample.status,
            outcome: sample.outcome.to_string(),
            public_model: sample.public_model,
            upstream_model: sample.upstream_model,
            backend_id: sample.backend_id,
            selection_attempts: sample.selection_attempts,
            attempted_backend_ids: sample.attempted_backend_ids,
            failure_stage: sample.failure_stage.map(str::to_string),
            send_state: sample.send_state.to_string(),
            charge_state: charge_state.to_string(),
            routing_version: sample.routing_version,
            prompt_tokens: token_usage.and_then(|usage| usage.prompt_tokens),
            completion_tokens: token_usage.and_then(|usage| usage.completion_tokens),
            request_body_bytes: sample.request_body_bytes,
            response_body_bytes: sample.response_body_bytes,
            first_byte_ms: sample.first_byte_ms,
            duration_ms: sample.duration_ms,
            ts_unix_ms: unix_time_ms(),
        };
        if self.inner.queue.try_send(event).is_err() {
            let dropped = self.inner.stats.note_drop();
            error!(
                dropped,
                "gate usage event dropped: bounded persistence queue unavailable"
            );
        }
    }
}

#[derive(Clone)]
pub(crate) struct OutboxRecord {
    path: PathBuf,
    pub payload: Vec<u8>,
    pub event_id: String,
    created_unix_ms: u64,
}

pub(crate) struct UsageOutbox {
    directory: Option<PathBuf>,
    max_bytes: u64,
    used_bytes: u64,
    next_sequence: u64,
    pending: VecDeque<OutboxRecord>,
    stats: UsageStats,
}

impl UsageOutbox {
    pub fn open(config: &UsageConfig, stats: UsageStats) -> io::Result<Self> {
        let directory = PathBuf::from(config.outbox_path.trim());
        fs::create_dir_all(&directory)?;
        secure_directory(&directory)?;

        let mut files = Vec::new();
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let path = entry.path();
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if file_name.contains(".tmp-") {
                if let Err(error) = fs::remove_file(&path) {
                    warn!(path = %path.display(), %error, "remove stale usage outbox temporary file failed");
                }
                continue;
            }
            if path.extension().and_then(|value| value.to_str()) == Some("json") {
                files.push(path);
            }
        }
        files.sort();

        let mut pending = VecDeque::new();
        let mut used_bytes = 0u64;
        for path in files {
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.file_type().is_file() {
                warn!(path = %path.display(), "non-file usage outbox entry ignored");
                continue;
            }
            let payload = fs::read(&path)?;
            match serde_json::from_slice::<UsageEvent>(&payload) {
                Ok(event) if event.schema == USAGE_SCHEMA => {
                    used_bytes = used_bytes.saturating_add(payload.len() as u64);
                    pending.push_back(OutboxRecord {
                        path,
                        payload,
                        event_id: event.event_id,
                        created_unix_ms: event.ts_unix_ms,
                    });
                }
                Ok(_) | Err(_) => {
                    let dropped = stats.note_drop();
                    error!(
                        path = %path.display(),
                        dropped,
                        "invalid usage outbox record dropped during recovery"
                    );
                    fs::remove_file(&path)?;
                }
            }
        }

        let outbox = UsageOutbox {
            directory: Some(directory),
            max_bytes: config.max_outbox_bytes,
            used_bytes,
            next_sequence: 0,
            pending,
            stats,
        };
        outbox.refresh_stats();
        Ok(outbox)
    }

    /// Storage failures may not prevent the gateway from starting. A disabled
    /// outbox preserves bounded drop accounting and emits a high-priority log
    /// for every event it cannot persist.
    pub fn disabled(config: &UsageConfig, stats: UsageStats) -> Self {
        stats.set_backlog(0, 0, None);
        UsageOutbox {
            directory: None,
            max_bytes: config.max_outbox_bytes,
            used_bytes: 0,
            next_sequence: 0,
            pending: VecDeque::new(),
            stats,
        }
    }

    pub fn append(&mut self, event: &UsageEvent) -> bool {
        match self.try_append(event) {
            Ok(persisted) => persisted,
            Err(error) => {
                let dropped = self.stats.note_drop();
                error!(
                    %error,
                    dropped,
                    "usage outbox persistence failed; newest event dropped"
                );
                false
            }
        }
    }

    fn try_append(&mut self, event: &UsageEvent) -> io::Result<bool> {
        let Some(directory) = self.directory.as_ref() else {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "usage outbox is disabled",
            ));
        };
        let payload = serde_json::to_vec(event).map_err(io::Error::other)?;
        let size = payload.len() as u64;
        if size > self.max_bytes || self.used_bytes.saturating_add(size) > self.max_bytes {
            let dropped = self.stats.note_drop();
            error!(
                dropped,
                pending_bytes = self.used_bytes,
                event_bytes = size,
                max_outbox_bytes = self.max_bytes,
                "usage outbox full; newest event dropped"
            );
            return Ok(false);
        }

        let created_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let (path, temporary) = loop {
            let sequence = self.next_sequence;
            self.next_sequence = self.next_sequence.wrapping_add(1);
            let name = format!("{created_ns:020}-{sequence:020}.json");
            let path = directory.join(name);
            let temporary = directory.join(format!(".tmp-{created_ns:020}-{sequence:020}"));
            match create_private_file(&temporary) {
                Ok(mut file) => {
                    let write = file.write_all(&payload).and_then(|()| file.sync_all());
                    if let Err(error) = write {
                        drop(file);
                        let _ = fs::remove_file(&temporary);
                        return Err(error);
                    }
                    break (path, temporary);
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        if let Err(error) = fs::rename(&temporary, &path) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        sync_directory(directory);

        self.used_bytes = self.used_bytes.saturating_add(size);
        self.pending.push_back(OutboxRecord {
            path,
            payload,
            event_id: event.event_id.clone(),
            created_unix_ms: event.ts_unix_ms,
        });
        self.refresh_stats();
        Ok(true)
    }

    pub fn front(&self) -> Option<&OutboxRecord> {
        self.pending.front()
    }

    pub fn acknowledge(&mut self, record: &OutboxRecord) -> io::Result<()> {
        let Some(front) = self.pending.front() else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "usage outbox has no pending record",
            ));
        };
        if front.path != record.path {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage outbox acknowledgement is out of order",
            ));
        }
        match fs::remove_file(&record.path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        self.used_bytes = self.used_bytes.saturating_sub(record.payload.len() as u64);
        self.pending.pop_front();
        if let Some(directory) = self.directory.as_ref() {
            sync_directory(directory);
        }
        self.refresh_stats();
        Ok(())
    }

    fn refresh_stats(&self) {
        self.stats.set_backlog(
            self.pending.len(),
            self.used_bytes,
            self.pending.front().map(|record| record.created_unix_ms),
        );
    }
}

fn create_private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn secure_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn sync_directory(path: &Path) {
    if let Ok(directory) = File::open(path) {
        if let Err(error) = directory.sync_all() {
            warn!(path = %path.display(), %error, "sync usage outbox directory failed");
        }
    }
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(path: &Path, max_bytes: u64) -> UsageConfig {
        UsageConfig {
            outbox_path: path.display().to_string(),
            max_outbox_bytes: max_bytes,
            ..UsageConfig::default()
        }
    }

    fn event(id: &str) -> UsageEvent {
        UsageEvent {
            schema: USAGE_SCHEMA,
            event_id: id.to_string(),
            instance_id: "gate-unit".to_string(),
            tenant_id: "tenant-unit".to_string(),
            key_id: "key-unit".to_string(),
            provider: "openai_compatible".to_string(),
            path: "/v1/chat/completions".to_string(),
            status: 200,
            outcome: "relayed".to_string(),
            public_model: Some("chat".to_string()),
            upstream_model: Some("chat-real".to_string()),
            backend_id: Some("b1".to_string()),
            selection_attempts: 1,
            attempted_backend_ids: vec!["b1".to_string()],
            failure_stage: None,
            send_state: "response_received".to_string(),
            charge_state: "provider_reported".to_string(),
            routing_version: 7,
            prompt_tokens: Some(3),
            completion_tokens: Some(5),
            request_body_bytes: 10,
            response_body_bytes: 20,
            first_byte_ms: Some(4),
            duration_ms: 30,
            ts_unix_ms: unix_time_ms(),
        }
    }

    fn temporary_directory(label: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "scootgate-usage-unit-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        fs::create_dir(&path).expect("create temp directory");
        path
    }

    #[test]
    fn usage_config_refuses_authoritative_or_unbounded_modes() {
        let mut invalid = UsageConfig {
            authoritative: true,
            ..UsageConfig::default()
        };
        assert!(invalid
            .validate()
            .unwrap_err()
            .to_string()
            .contains("false"));
        invalid.authoritative = false;
        invalid.max_outbox_bytes = 0;
        assert!(invalid
            .validate()
            .unwrap_err()
            .to_string()
            .contains("max_outbox_bytes"));
        invalid.max_outbox_bytes = 1024;
        invalid.flush_interval_ms = 0;
        assert!(invalid
            .validate()
            .unwrap_err()
            .to_string()
            .contains("flush_interval_ms"));
    }

    #[test]
    fn provider_usage_capture_reads_native_json_and_sse_fields() {
        let mut openai = ProviderUsageCapture::new(ProviderProtocol::OpenaiCompatible);
        openai
            .observe(br#"{"id":"chatcmpl-1","usage":{"prompt_tokens":12,"completion_tokens":7}}"#);
        assert_eq!(
            openai.finish(),
            Some(TokenUsage {
                prompt_tokens: Some(12),
                completion_tokens: Some(7),
            })
        );

        let mut anthropic = ProviderUsageCapture::new(ProviderProtocol::AnthropicMessages);
        anthropic.observe(
            b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":9,\"output_tokens\":1}}}\n\n",
        );
        anthropic.observe(
            b"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":6}}\n\n",
        );
        assert_eq!(
            anthropic.finish(),
            Some(TokenUsage {
                prompt_tokens: Some(9),
                completion_tokens: Some(6),
            })
        );
    }

    #[test]
    fn provider_usage_capture_never_estimates_missing_tokens() {
        let mut capture = ProviderUsageCapture::new(ProviderProtocol::OpenaiCompatible);
        capture.observe(br#"{"id":"chatcmpl-no-usage","choices":[{"index":0}]}"#);
        assert_eq!(capture.finish(), None);
    }

    #[test]
    fn persisted_events_survive_reopen_and_leave_only_after_ack() {
        let directory = temporary_directory("replay");
        let stats = UsageStats::default();
        let mut outbox =
            UsageOutbox::open(&config(&directory, 64 * 1024), stats.clone()).expect("open");
        assert!(outbox.append(&event("event-1")));
        let record = outbox.front().expect("pending").clone();
        assert!(record.path.exists());
        drop(outbox);

        let mut reopened =
            UsageOutbox::open(&config(&directory, 64 * 1024), stats.clone()).expect("reopen");
        let recovered = reopened.front().expect("recovered").clone();
        assert_eq!(recovered.event_id, "event-1");
        reopened.acknowledge(&recovered).expect("ack");
        assert!(reopened.front().is_none());
        assert!(!recovered.path.exists());
        assert_eq!(stats.snapshot().pending_events, 0);
        fs::remove_dir_all(directory).expect("remove temp directory");
    }

    #[test]
    fn full_outbox_drops_newest_without_displacing_old_events() {
        let directory = temporary_directory("full");
        let probe = serde_json::to_vec(&event("event-1")).expect("serialize");
        let stats = UsageStats::default();
        let mut outbox = UsageOutbox::open(&config(&directory, probe.len() as u64), stats.clone())
            .expect("open");
        assert!(outbox.append(&event("event-1")));
        assert!(!outbox.append(&event("event-2")));
        assert_eq!(outbox.front().expect("oldest").event_id, "event-1");
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.pending_events, 1);
        assert_eq!(snapshot.dropped_events, 1);
        fs::remove_dir_all(directory).expect("remove temp directory");
    }
}
