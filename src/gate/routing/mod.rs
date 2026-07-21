//! Model routing runtime: compiled routing table, per-backend state
//! (inflight permits, EWMA, circuit breaker), and the selection loop.
//!
//! The table is compiled once at startup from static configuration.
//! Credential values are resolved here (env/file, fail-fast) and wrapped in
//! [`Secret`] so they cannot leak through `Debug` formatting or serialization.

pub mod balancer;
pub mod circuit;
pub mod config;
pub mod snapshot;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use balancer::{Candidate, Rng};
use circuit::{Admission, CircuitBreaker};
use config::{
    BackendConfig, CredentialConfig, LoadBalancingConfig, ModelConfig, Origin, ProviderProtocol,
    RoutingConfig, TargetConfig,
};

/// An API credential value. Never printed, never serialized.
pub struct Secret(String);

impl Secret {
    pub fn new(value: String) -> Self {
        Secret(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// First-byte latency EWMA (draft §8.2). Milliseconds.
#[derive(Debug)]
pub struct Ewma {
    alpha: f64,
    initial_ms: f64,
    value: Mutex<Option<f64>>,
}

impl Ewma {
    fn new(alpha: f64, initial_ms: f64) -> Self {
        Ewma {
            alpha,
            initial_ms,
            value: Mutex::new(None),
        }
    }

    pub fn observe(&self, sample_ms: f64) {
        let mut value = self.value.lock().expect("ewma lock");
        *value = Some(match *value {
            Some(current) => current + self.alpha * (sample_ms - current),
            None => sample_ms,
        });
    }

    pub fn get(&self) -> f64 {
        self.value
            .lock()
            .expect("ewma lock")
            .unwrap_or(self.initial_ms)
    }
}

/// Shared per-backend runtime state.
#[derive(Debug)]
pub struct BackendRuntime {
    pub id: String,
    pub protocol: ProviderProtocol,
    pub origin: Origin,
    pub credential: Secret,
    pub capacity: usize,
    semaphore: Arc<Semaphore>,
    disabled: AtomicBool,
    pub ewma: Ewma,
    pub circuit: CircuitBreaker,
    /// Slow-start ramp anchor: creation time or last recovery from open.
    ramp_start: Mutex<Instant>,
}

impl BackendRuntime {
    pub fn inflight(&self) -> usize {
        self.capacity
            .saturating_sub(self.semaphore.available_permits())
    }

    /// Permanently disables the backend for this process (401/403 from the
    /// provider means the credential is bad for every model on it).
    pub fn disable(&self) {
        self.disabled.store(true, Ordering::Relaxed);
    }

    pub fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Relaxed)
    }

    /// Restarts the slow-start ramp after the circuit recovers from open.
    pub fn note_recovered(&self, now: Instant) {
        *self.ramp_start.lock().expect("ramp lock") = now;
    }

    fn ramp_elapsed_ms(&self, now: Instant) -> u64 {
        now.duration_since(*self.ramp_start.lock().expect("ramp lock"))
            .as_millis() as u64
    }
}

/// One public-model → backend binding.
#[derive(Debug)]
pub struct Target {
    pub public_model: String,
    pub upstream_model: String,
    pub weight: u32,
    pub supports_stream: bool,
    pub supports_tools: bool,
    pub supports_json_schema: bool,
    pub backend: Arc<BackendRuntime>,
}

#[derive(Debug)]
struct PublicModel {
    protocol: ProviderProtocol,
    enabled: bool,
    targets: Vec<Arc<Target>>,
}

/// Capabilities required by a specific request body (draft §7.2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequiredCapabilities {
    pub stream: bool,
    pub tools: bool,
    pub json_schema: bool,
}

impl RequiredCapabilities {
    fn satisfied_by(&self, target: &Target) -> bool {
        (!self.stream || target.supports_stream)
            && (!self.tools || target.supports_tools)
            && (!self.json_schema || target.supports_json_schema)
    }
}

/// A granted selection: target plus the held inflight permit. Dropping the
/// permit releases the slot.
#[derive(Debug)]
pub struct Selection {
    pub target: Arc<Target>,
    pub permit: OwnedSemaphorePermit,
    /// True when this request is the single half-open probe; the caller must
    /// report the outcome to the breaker exactly once either way.
    pub probe: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectError {
    /// Model not configured, disabled, or wrong protocol for the endpoint.
    UnknownModel,
    /// Model exists but no target supports the requested capabilities.
    UnsupportedCapability,
    /// All capability-compatible targets are disabled, excluded, open,
    /// throttled, or at their inflight cap.
    NoBackendAvailable,
}

#[derive(Debug)]
pub struct RoutingTable {
    /// Version reported in usage events: the control-plane snapshot version
    /// in snapshot mode, or a fingerprint of the local routing data in
    /// static mode.
    pub version: u64,
    pub max_pre_send_attempts: u32,
    load_balancing: LoadBalancingConfig,
    models: HashMap<String, PublicModel>,
    /// Backend runtimes by id, kept for state inheritance across snapshot
    /// swaps (draft §10.3).
    backends: HashMap<String, Arc<BackendRuntime>>,
    rng: Mutex<Rng>,
}

impl RoutingTable {
    /// Validates routing data, resolves credentials (fail-fast), and builds
    /// runtime state. Backends with `enabled = false` are dropped along with
    /// targets referencing them.
    ///
    /// `prev` enables state inheritance across snapshot swaps: a backend
    /// whose id, protocol, origin, credential, and capacity are unchanged
    /// keeps its runtime (EWMA, circuit breaker, inflight permits, disabled
    /// flag). Any change resets that backend's state (draft §10.3).
    pub fn compile(
        credentials: &HashMap<String, CredentialConfig>,
        backends: &HashMap<String, BackendConfig>,
        models: &HashMap<String, ModelConfig>,
        routing: &RoutingConfig,
        prev: Option<&RoutingTable>,
    ) -> anyhow::Result<Self> {
        config::validate_routing_data(credentials, backends, models, routing)?;

        let mut resolved: HashMap<&str, Secret> = HashMap::new();
        for (id, credential) in credentials {
            resolved.insert(id.as_str(), resolve_credential(id, credential)?);
        }

        let now = Instant::now();
        let lb = &routing.load_balancing;
        let mut runtimes: HashMap<&str, Arc<BackendRuntime>> = HashMap::new();
        let mut sorted_backends: Vec<(&String, &BackendConfig)> = backends.iter().collect();
        sorted_backends.sort_by_key(|(id, _)| id.as_str());
        for (id, backend) in &sorted_backends {
            if !backend.enabled {
                continue;
            }
            let origin = config::parse_origin(id, &backend.upstream)?;
            let credential = resolved
                .remove(backend.credential_ref.as_str())
                .map(Ok)
                .unwrap_or_else(|| {
                    // Credential shared by several backends: resolve again.
                    resolve_credential(
                        &backend.credential_ref,
                        &credentials[&backend.credential_ref],
                    )
                })?;
            if let Some(inherited) = prev.and_then(|p| p.backends.get(id.as_str())) {
                let unchanged = inherited.protocol == backend.protocol
                    && inherited.origin == origin
                    && inherited.credential.expose() == credential.expose()
                    && inherited.capacity == backend.max_inflight_per_node;
                if unchanged {
                    runtimes.insert(id.as_str(), Arc::clone(inherited));
                    continue;
                }
            }
            runtimes.insert(
                id.as_str(),
                Arc::new(BackendRuntime {
                    id: (*id).clone(),
                    protocol: backend.protocol,
                    origin,
                    credential,
                    capacity: backend.max_inflight_per_node,
                    semaphore: Arc::new(Semaphore::new(backend.max_inflight_per_node)),
                    disabled: AtomicBool::new(false),
                    ewma: Ewma::new(lb.ewma_alpha, lb.initial_first_byte_ms as f64),
                    circuit: CircuitBreaker::new(&routing.circuit_breaker),
                    ramp_start: Mutex::new(now),
                }),
            );
        }

        let mut table_models = HashMap::new();
        for (name, model) in models {
            let targets: Vec<Arc<Target>> = model
                .targets
                .iter()
                .filter_map(|t: &TargetConfig| {
                    runtimes.get(t.backend.as_str()).map(|backend| {
                        Arc::new(Target {
                            public_model: name.clone(),
                            upstream_model: t.model.clone(),
                            weight: t.weight,
                            supports_stream: t.supports_stream,
                            supports_tools: t.supports_tools,
                            supports_json_schema: t.supports_json_schema,
                            backend: Arc::clone(backend),
                        })
                    })
                })
                .collect();
            table_models.insert(
                name.clone(),
                PublicModel {
                    protocol: model.protocol,
                    enabled: model.enabled,
                    targets,
                },
            );
        }

        Ok(RoutingTable {
            version: fingerprint(backends, models),
            max_pre_send_attempts: routing.max_pre_send_attempts,
            load_balancing: lb.clone(),
            models: table_models,
            backends: runtimes
                .into_iter()
                .map(|(id, runtime)| (id.to_string(), runtime))
                .collect(),
            rng: Mutex::new(Rng::from_entropy()),
        })
    }

    #[cfg(test)]
    pub fn reseed(&self, seed: u64) {
        *self.rng.lock().expect("rng lock") = Rng::new(seed);
    }

    /// Backend runtime by id.
    pub fn backend(&self, id: &str) -> Option<&Arc<BackendRuntime>> {
        self.backends.get(id)
    }

    /// Public model names for `GET /v1/models`: OpenAI-compatible, enabled,
    /// and having at least one configured target. Sorted for stable output.
    pub fn openai_model_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self
            .models
            .iter()
            .filter(|(_, m)| {
                m.enabled
                    && m.protocol == ProviderProtocol::OpenaiCompatible
                    && !m.targets.is_empty()
            })
            .map(|(name, _)| name.as_str())
            .collect();
        names.sort_unstable();
        names
    }

    /// Selects a target for one attempt. `exclude` lists backend ids already
    /// tried in this request (safe reselect, draft §9.2).
    pub fn select(
        &self,
        public_model: &str,
        endpoint_protocol: ProviderProtocol,
        required: RequiredCapabilities,
        exclude: &[&str],
    ) -> Result<Selection, SelectError> {
        let model = self
            .models
            .get(public_model)
            .filter(|m| m.enabled && m.protocol == endpoint_protocol)
            .ok_or(SelectError::UnknownModel)?;
        if model.targets.is_empty() {
            return Err(SelectError::NoBackendAvailable);
        }

        let capable: Vec<&Arc<Target>> = model
            .targets
            .iter()
            .filter(|t| required.satisfied_by(t))
            .collect();
        if capable.is_empty() {
            return Err(SelectError::UnsupportedCapability);
        }

        let now = Instant::now();
        let mut pool: Vec<&Arc<Target>> = capable
            .into_iter()
            .filter(|t| {
                let b = &t.backend;
                !b.is_disabled()
                    && !exclude.contains(&b.id.as_str())
                    && b.circuit.selectable(now)
                    && b.inflight() < b.capacity
            })
            .collect();

        while !pool.is_empty() {
            let candidates: Vec<Candidate> = pool
                .iter()
                .enumerate()
                .map(|(index, t)| Candidate {
                    index,
                    effective_weight: balancer::effective_weight(
                        t.weight,
                        t.backend.ramp_elapsed_ms(now),
                        self.load_balancing.slow_start_secs * 1_000,
                    ),
                    inflight: t.backend.inflight() as u64,
                    capacity: t.backend.capacity as u64,
                    ewma_first_byte_ms: t.backend.ewma.get(),
                })
                .collect();
            let picked = {
                let mut rng = self.rng.lock().expect("rng lock");
                balancer::select(self.load_balancing.algorithm, &candidates, &mut rng)
            };
            let Some(position) = picked else { break };
            let target = pool[position];
            let admission = target.backend.circuit.try_admit(now);
            if admission == Admission::Rejected {
                pool.remove(position);
                continue;
            }
            match Arc::clone(&target.backend.semaphore).try_acquire_owned() {
                Ok(permit) => {
                    return Ok(Selection {
                        target: Arc::clone(target),
                        permit,
                        probe: admission == Admission::AdmittedProbe,
                    });
                }
                Err(_) => {
                    if admission == Admission::AdmittedProbe {
                        target.backend.circuit.release_probe();
                    }
                    pool.remove(position);
                }
            }
        }
        Err(SelectError::NoBackendAvailable)
    }
}

fn resolve_credential(id: &str, credential: &CredentialConfig) -> anyhow::Result<Secret> {
    let value = match (&credential.env, &credential.file) {
        (Some(env), None) => std::env::var(env).map_err(|_| {
            anyhow::anyhow!("ScootGate credentials.{id}: environment variable {env} is not set")
        })?,
        (None, Some(file)) => std::fs::read_to_string(file)
            .map_err(|e| anyhow::anyhow!("ScootGate credentials.{id}: reading {file}: {e}"))?,
        _ => anyhow::bail!("ScootGate credentials.{id} must set exactly one of `env` or `file`"),
    };
    let value = value.trim().to_string();
    anyhow::ensure!(
        !value.is_empty(),
        "ScootGate credentials.{id} resolved to an empty value"
    );
    Ok(Secret::new(value))
}

/// FNV-1a fingerprint of the routing data, reported as `routing_version`.
fn fingerprint(
    backends: &HashMap<String, BackendConfig>,
    models: &HashMap<String, ModelConfig>,
) -> u64 {
    let mut keys: Vec<String> = Vec::new();
    for (id, b) in backends {
        keys.push(format!(
            "b:{id}:{}:{}:{}:{}:{}",
            b.protocol.label(),
            b.upstream,
            b.credential_ref,
            b.max_inflight_per_node,
            b.enabled
        ));
    }
    for (name, m) in models {
        for t in &m.targets {
            keys.push(format!(
                "m:{name}:{}:{}:{}:{}:{}:{}:{}:{}",
                m.protocol.label(),
                m.enabled,
                t.backend,
                t.model,
                t.weight,
                t.supports_stream,
                t.supports_tools,
                t.supports_json_schema
            ));
        }
    }
    keys.sort_unstable();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for key in keys {
        for byte in key.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_key(name: &str) -> String {
        format!("SCOOTGATE_TEST_{name}_{}", std::process::id())
    }

    type RoutingFixture = (
        HashMap<String, CredentialConfig>,
        HashMap<String, BackendConfig>,
        HashMap<String, ModelConfig>,
        RoutingConfig,
    );

    fn fixture(env_name: &str) -> RoutingFixture {
        let credentials = HashMap::from([(
            "c1".to_string(),
            CredentialConfig {
                env: Some(env_name.to_string()),
                file: None,
            },
        )]);
        let backends = HashMap::from([
            (
                "b1".to_string(),
                BackendConfig {
                    protocol: ProviderProtocol::OpenaiCompatible,
                    upstream: "https://one.example.com".to_string(),
                    credential_ref: "c1".to_string(),
                    max_inflight_per_node: 2,
                    enabled: true,
                },
            ),
            (
                "b2".to_string(),
                BackendConfig {
                    protocol: ProviderProtocol::OpenaiCompatible,
                    upstream: "https://two.example.com".to_string(),
                    credential_ref: "c1".to_string(),
                    max_inflight_per_node: 2,
                    enabled: true,
                },
            ),
        ]);
        let models = HashMap::from([(
            "chat".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                enabled: true,
                targets: vec![
                    TargetConfig {
                        backend: "b1".to_string(),
                        model: "real-one".to_string(),
                        weight: 100,
                        supports_stream: true,
                        supports_tools: true,
                        supports_json_schema: true,
                    },
                    TargetConfig {
                        backend: "b2".to_string(),
                        model: "real-two".to_string(),
                        weight: 100,
                        supports_stream: false,
                        supports_tools: true,
                        supports_json_schema: false,
                    },
                ],
            },
        )]);
        (credentials, backends, models, RoutingConfig::default())
    }

    fn compiled(test: &str) -> RoutingTable {
        let key = env_key(test);
        std::env::set_var(&key, "sk-test-value");
        let (credentials, backends, models, routing) = fixture(&key);
        RoutingTable::compile(&credentials, &backends, &models, &routing, None).expect("compile")
    }

    #[test]
    fn secret_debug_is_redacted() {
        let secret = Secret::new("sk-super-secret".to_string());
        let formatted = format!("{secret:?}");
        assert!(!formatted.contains("sk-super-secret"));
        assert_eq!(formatted, "Secret(***)");
        assert_eq!(secret.expose(), "sk-super-secret");
    }

    #[test]
    fn backend_runtime_debug_does_not_leak_credentials() {
        let table = compiled("DEBUG_LEAK");
        let selection = table
            .select(
                "chat",
                ProviderProtocol::OpenaiCompatible,
                RequiredCapabilities::default(),
                &[],
            )
            .expect("selection");
        let formatted = format!("{:?}", selection.target.backend);
        assert!(
            !formatted.contains("sk-test-value"),
            "credential leaked into Debug output: {formatted}"
        );
    }

    #[test]
    fn missing_env_credential_fails_fast() {
        let (credentials, backends, models, routing) = fixture("SCOOTGATE_TEST_DEFINITELY_UNSET");
        let error = RoutingTable::compile(&credentials, &backends, &models, &routing, None)
            .expect_err("missing env must fail");
        assert!(error.to_string().contains("is not set"), "{error}");
    }

    #[test]
    fn file_credential_is_resolved_and_trimmed() {
        let dir = std::env::temp_dir().join(format!("scootgate-cred-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("key.txt");
        std::fs::write(&path, "sk-from-file\n").expect("write");
        let secret = resolve_credential(
            "c1",
            &CredentialConfig {
                env: None,
                file: Some(path.display().to_string()),
            },
        )
        .expect("resolve");
        assert_eq!(secret.expose(), "sk-from-file");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn unknown_model_and_protocol_mismatch_are_unknown() {
        let table = compiled("UNKNOWN");
        assert_eq!(
            table
                .select(
                    "ghost",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities::default(),
                    &[]
                )
                .unwrap_err(),
            SelectError::UnknownModel
        );
        assert_eq!(
            table
                .select(
                    "chat",
                    ProviderProtocol::AnthropicMessages,
                    RequiredCapabilities::default(),
                    &[]
                )
                .unwrap_err(),
            SelectError::UnknownModel
        );
    }

    #[test]
    fn capability_filter_rejects_unsupported_combination() {
        let table = compiled("CAPS");
        // json_schema+stream is only on b1; excluding b1 leaves no candidate.
        let required = RequiredCapabilities {
            stream: true,
            tools: false,
            json_schema: true,
        };
        let selection = table
            .select("chat", ProviderProtocol::OpenaiCompatible, required, &[])
            .expect("b1 supports it");
        assert_eq!(selection.target.backend.id, "b1");
        assert_eq!(
            table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    required,
                    &["b1"]
                )
                .unwrap_err(),
            SelectError::NoBackendAvailable
        );
        // No target at all supports this combination on a fresh model? All
        // targets support tools, so ask for something impossible via a
        // disabled capability instead: b2 lacks stream; requiring stream and
        // excluding nothing but disabling b1 leaves unsupported? Simpler:
        // a capability nobody supports cannot exist here, so assert the
        // 400-shaped error with a single-target model.
        let key = env_key("CAPS2");
        std::env::set_var(&key, "sk");
        let (credentials, mut backends, mut models, routing) = fixture(&key);
        backends.remove("b1");
        models
            .get_mut("chat")
            .unwrap()
            .targets
            .retain(|t| t.backend == "b2");
        let table =
            RoutingTable::compile(&credentials, &backends, &models, &routing, None).unwrap();
        assert_eq!(
            table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities {
                        stream: true,
                        ..Default::default()
                    },
                    &[]
                )
                .unwrap_err(),
            SelectError::UnsupportedCapability
        );
    }

    #[test]
    fn disabled_backend_is_never_selected() {
        let table = compiled("DISABLED");
        let first = table
            .select(
                "chat",
                ProviderProtocol::OpenaiCompatible,
                RequiredCapabilities::default(),
                &[],
            )
            .expect("selection");
        first.target.backend.disable();
        let survivor = if first.target.backend.id == "b1" {
            "b2"
        } else {
            "b1"
        };
        drop(first);
        for _ in 0..32 {
            let s = table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities::default(),
                    &[],
                )
                .expect("survivor still selectable");
            assert_eq!(s.target.backend.id, survivor);
        }
    }

    #[test]
    fn inflight_cap_spills_to_other_backend_then_exhausts() {
        let table = compiled("CAP");
        // Capacity is 2 per backend; hold all four permits.
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(
                table
                    .select(
                        "chat",
                        ProviderProtocol::OpenaiCompatible,
                        RequiredCapabilities::default(),
                        &[],
                    )
                    .expect("permit available"),
            );
        }
        assert_eq!(
            table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities::default(),
                    &[]
                )
                .unwrap_err(),
            SelectError::NoBackendAvailable
        );
        // Releasing one permit makes selection possible again.
        held.pop();
        table
            .select(
                "chat",
                ProviderProtocol::OpenaiCompatible,
                RequiredCapabilities::default(),
                &[],
            )
            .expect("slot freed");
    }

    #[test]
    fn exclusion_forces_the_other_backend() {
        let table = compiled("EXCLUDE");
        for _ in 0..32 {
            let s = table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities::default(),
                    &["b1"],
                )
                .expect("b2 available");
            assert_eq!(s.target.backend.id, "b2");
        }
    }

    #[test]
    fn openai_model_names_lists_enabled_openai_models_only() {
        let key = env_key("LISTING");
        std::env::set_var(&key, "sk");
        let (mut credentials, mut backends, mut models, routing) = fixture(&key);
        credentials.insert(
            "c2".to_string(),
            CredentialConfig {
                env: Some(key.clone()),
                file: None,
            },
        );
        backends.insert(
            "ba".to_string(),
            BackendConfig {
                protocol: ProviderProtocol::AnthropicMessages,
                upstream: "https://anthropic.example.com".to_string(),
                credential_ref: "c2".to_string(),
                max_inflight_per_node: 2,
                enabled: true,
            },
        );
        models.insert(
            "claude".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::AnthropicMessages,
                enabled: true,
                targets: vec![TargetConfig {
                    backend: "ba".to_string(),
                    model: "claude-real".to_string(),
                    weight: 100,
                    supports_stream: true,
                    supports_tools: true,
                    supports_json_schema: true,
                }],
            },
        );
        models.insert(
            "hidden".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                enabled: false,
                targets: vec![TargetConfig {
                    backend: "b1".to_string(),
                    model: "x".to_string(),
                    weight: 100,
                    supports_stream: true,
                    supports_tools: true,
                    supports_json_schema: true,
                }],
            },
        );
        let table =
            RoutingTable::compile(&credentials, &backends, &models, &routing, None).unwrap();
        assert_eq!(table.openai_model_names(), vec!["chat"]);
    }

    #[test]
    fn ewma_converges_toward_samples() {
        let ewma = Ewma::new(0.2, 1_000.0);
        assert_eq!(ewma.get(), 1_000.0);
        ewma.observe(100.0);
        assert_eq!(ewma.get(), 100.0);
        ewma.observe(200.0);
        assert!((ewma.get() - 120.0).abs() < 1e-9);
    }

    #[test]
    fn weighted_distribution_over_two_backends() {
        let key = env_key("DIST");
        std::env::set_var(&key, "sk");
        let (credentials, backends, mut models, mut routing) = fixture(&key);
        routing.load_balancing.slow_start_secs = 0;
        let targets = &mut models.get_mut("chat").unwrap().targets;
        targets[0].weight = 300; // b1
        targets[1].weight = 100; // b2
        let table =
            RoutingTable::compile(&credentials, &backends, &models, &routing, None).unwrap();
        table.reseed(4242);
        let mut b1_hits = 0u32;
        const DRAWS: u32 = 4_000;
        for _ in 0..DRAWS {
            let s = table
                .select(
                    "chat",
                    ProviderProtocol::OpenaiCompatible,
                    RequiredCapabilities::default(),
                    &[],
                )
                .expect("selection");
            if s.target.backend.id == "b1" {
                b1_hits += 1;
            }
            drop(s); // release the permit so inflight stays at zero
        }
        let observed = f64::from(b1_hits) / f64::from(DRAWS);
        // P2C with zero inflight everywhere still skews toward weight; only
        // assert the heavier backend clearly dominates.
        assert!(
            observed > 0.6,
            "b1 with 3x weight should dominate, observed {observed:.3}"
        );
    }
}
