//! Static routing configuration: credentials, backends, public models, and
//! targets, plus the load-balancing and circuit-breaker tuning knobs.
//!
//! This module only parses and statically validates configuration (draft
//! §12.2). Credential *resolution* (reading env vars / files) happens when the
//! runtime table is compiled, so parsing a config never touches secrets.

use serde::Deserialize;
use std::collections::HashMap;

pub const MAX_WEIGHT: u32 = 1_000_000;
pub const MAX_INFLIGHT_PER_NODE: usize = 65_536;
pub const MAX_PRE_SEND_ATTEMPTS_CEILING: u32 = 2;

/// Wire protocol a backend speaks and a public model exposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderProtocol {
    OpenaiCompatible,
    AnthropicMessages,
}

impl ProviderProtocol {
    pub fn label(self) -> &'static str {
        match self {
            ProviderProtocol::OpenaiCompatible => "openai_compatible",
            ProviderProtocol::AnthropicMessages => "anthropic_messages",
        }
    }
}

/// `[credentials.<id>]`: where the real secret lives. Exactly one source.
/// The secret value itself never appears in configuration files.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialConfig {
    #[serde(default)]
    pub env: Option<String>,
    #[serde(default)]
    pub file: Option<String>,
}

impl CredentialConfig {
    fn validate(&self, id: &str) -> anyhow::Result<()> {
        match (&self.env, &self.file) {
            (Some(env), None) => {
                anyhow::ensure!(
                    !env.trim().is_empty(),
                    "ScootGate credentials.{id}.env must not be empty"
                );
            }
            (None, Some(file)) => {
                anyhow::ensure!(
                    !file.trim().is_empty(),
                    "ScootGate credentials.{id}.file must not be empty"
                );
            }
            _ => {
                anyhow::bail!("ScootGate credentials.{id} must set exactly one of `env` or `file`")
            }
        }
        Ok(())
    }
}

/// `[backends.<id>]`: one concrete API origin with its credential reference
/// and per-node capacity bound.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendConfig {
    pub protocol: ProviderProtocol,
    /// Origin URL. `https` required; plain `http` is only accepted for
    /// loopback hosts (development mode).
    pub upstream: String,
    pub credential_ref: String,
    #[serde(default = "default_max_inflight_per_node")]
    pub max_inflight_per_node: usize,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// `[models.<name>]`: one public model and its target pool.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    pub protocol: ProviderProtocol,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub targets: Vec<TargetConfig>,
}

/// `[[models.<name>.targets]]`: binding of a public model to a backend's real
/// model name. Capabilities live here, not on the backend: the same origin
/// can host models with different capabilities (draft §6.3).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    pub backend: String,
    /// Real upstream model name written into the forwarded request.
    pub model: String,
    #[serde(default = "default_weight")]
    pub weight: u32,
    #[serde(default = "default_true")]
    pub supports_stream: bool,
    #[serde(default = "default_true")]
    pub supports_tools: bool,
    #[serde(default = "default_true")]
    pub supports_json_schema: bool,
}

/// `[routing]`: request selection bounds.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RoutingConfig {
    /// Total attempts including the first one; 2 means at most one safe
    /// reselect (draft §9.2). A reselect only ever happens while the attempt
    /// is provably `DefinitelyNotSent`.
    pub max_pre_send_attempts: u32,
    pub load_balancing: LoadBalancingConfig,
    pub circuit_breaker: CircuitBreakerConfig,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        RoutingConfig {
            max_pre_send_attempts: 2,
            load_balancing: LoadBalancingConfig::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalancingAlgorithm {
    WeightedP2c,
    /// Degraded fallback (draft §21): weight-only sampling, no inflight or
    /// latency awareness. Never falls back to fixed-order iteration.
    WeightedRandom,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadBalancingConfig {
    pub algorithm: BalancingAlgorithm,
    pub ewma_alpha: f64,
    pub initial_first_byte_ms: u64,
    pub slow_start_secs: u64,
}

impl Default for LoadBalancingConfig {
    fn default() -> Self {
        LoadBalancingConfig {
            algorithm: BalancingAlgorithm::WeightedP2c,
            ewma_alpha: 0.2,
            initial_first_byte_ms: 1_000,
            slow_start_secs: 30,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub failure_window_secs: u64,
    pub cooldown_secs: u64,
    pub half_open_max_requests: u32,
    pub throttle_cooldown_secs: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        CircuitBreakerConfig {
            failure_threshold: 3,
            failure_window_secs: 30,
            cooldown_secs: 30,
            half_open_max_requests: 1,
            throttle_cooldown_secs: 10,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_weight() -> u32 {
    100
}

fn default_max_inflight_per_node() -> usize {
    64
}

/// Stable identifier charset: ASCII alphanumerics plus `.`, `_`, `:`, `-`.
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-'))
}

fn ensure_id(kind: &str, id: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        valid_id(id),
        "ScootGate {kind} id {id:?} must be 1..=128 chars of [A-Za-z0-9._:-]"
    );
    Ok(())
}

/// Validates the routing tuning knobs and local credential declarations —
/// everything that must hold regardless of where backends/models come from.
/// In snapshot mode this is all the local TOML can be checked for.
pub fn validate_routing_params(
    credentials: &HashMap<String, CredentialConfig>,
    routing: &RoutingConfig,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=MAX_PRE_SEND_ATTEMPTS_CEILING).contains(&routing.max_pre_send_attempts),
        "ScootGate routing.max_pre_send_attempts must be in 1..={MAX_PRE_SEND_ATTEMPTS_CEILING}"
    );
    let lb = &routing.load_balancing;
    anyhow::ensure!(
        lb.ewma_alpha > 0.0 && lb.ewma_alpha <= 1.0,
        "ScootGate routing.load_balancing.ewma_alpha must be in (0, 1]"
    );
    anyhow::ensure!(
        (1..=600_000).contains(&lb.initial_first_byte_ms),
        "ScootGate routing.load_balancing.initial_first_byte_ms must be in 1..=600000"
    );
    anyhow::ensure!(
        lb.slow_start_secs <= 3_600,
        "ScootGate routing.load_balancing.slow_start_secs must be at most 3600"
    );
    let cb = &routing.circuit_breaker;
    anyhow::ensure!(
        (1..=1_000).contains(&cb.failure_threshold),
        "ScootGate routing.circuit_breaker.failure_threshold must be in 1..=1000"
    );
    anyhow::ensure!(
        (1..=3_600).contains(&cb.failure_window_secs),
        "ScootGate routing.circuit_breaker.failure_window_secs must be in 1..=3600"
    );
    anyhow::ensure!(
        (1..=3_600).contains(&cb.cooldown_secs),
        "ScootGate routing.circuit_breaker.cooldown_secs must be in 1..=3600"
    );
    anyhow::ensure!(
        cb.half_open_max_requests == 1,
        "ScootGate routing.circuit_breaker.half_open_max_requests must be 1 (single probe)"
    );
    anyhow::ensure!(
        cb.throttle_cooldown_secs <= 3_600,
        "ScootGate routing.circuit_breaker.throttle_cooldown_secs must be at most 3600"
    );
    for (id, credential) in credentials {
        ensure_id("credential", id)?;
        credential.validate(id)?;
    }
    Ok(())
}

/// Statically validates the routing data (draft §12.2). Does not read
/// credential values.
pub fn validate_routing_data(
    credentials: &HashMap<String, CredentialConfig>,
    backends: &HashMap<String, BackendConfig>,
    models: &HashMap<String, ModelConfig>,
    routing: &RoutingConfig,
) -> anyhow::Result<()> {
    validate_routing_params(credentials, routing)?;

    anyhow::ensure!(
        !backends.is_empty(),
        "ScootGate [backends] must define at least one backend"
    );
    anyhow::ensure!(
        !models.is_empty(),
        "ScootGate [models] must define at least one public model"
    );

    for (id, backend) in backends {
        ensure_id("backend", id)?;
        anyhow::ensure!(
            credentials.contains_key(&backend.credential_ref),
            "ScootGate backends.{id}.credential_ref {:?} does not exist in [credentials]",
            backend.credential_ref
        );
        anyhow::ensure!(
            (1..=MAX_INFLIGHT_PER_NODE).contains(&backend.max_inflight_per_node),
            "ScootGate backends.{id}.max_inflight_per_node must be in 1..={MAX_INFLIGHT_PER_NODE}"
        );
        parse_origin(id, &backend.upstream)?;
    }
    for (name, model) in models {
        ensure_id("model", name)?;
        anyhow::ensure!(
            !model.targets.is_empty(),
            "ScootGate models.{name} must declare at least one target"
        );
        for target in &model.targets {
            ensure_id("target model", &target.model)?;
            let backend = backends.get(&target.backend).ok_or_else(|| {
                anyhow::anyhow!(
                    "ScootGate models.{name} target backend {:?} does not exist in [backends]",
                    target.backend
                )
            })?;
            anyhow::ensure!(
                backend.protocol == model.protocol,
                "ScootGate models.{name} target backend {:?} speaks {}, model requires {}",
                target.backend,
                backend.protocol.label(),
                model.protocol.label()
            );
            anyhow::ensure!(
                (1..=MAX_WEIGHT).contains(&target.weight),
                "ScootGate models.{name} target {:?} weight must be in 1..={MAX_WEIGHT}",
                target.backend
            );
        }
    }
    Ok(())
}

/// Parsed upstream origin. `https` is required except for loopback hosts,
/// which may use plain `http` for development and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub host_header: String,
}

pub fn parse_origin(backend_id: &str, upstream: &str) -> anyhow::Result<Origin> {
    let url = url::Url::parse(upstream)
        .map_err(|e| anyhow::anyhow!("ScootGate backends.{backend_id}.upstream: {e}"))?;
    let tls = match url.scheme() {
        "https" => true,
        "http" => false,
        other => anyhow::bail!(
            "ScootGate backends.{backend_id}.upstream must use http or https, got {other:?}"
        ),
    };
    anyhow::ensure!(
        url.username().is_empty() && url.password().is_none(),
        "ScootGate backends.{backend_id}.upstream must not embed credentials"
    );
    anyhow::ensure!(
        (url.path() == "/" || url.path().is_empty())
            && url.query().is_none()
            && url.fragment().is_none(),
        "ScootGate backends.{backend_id}.upstream must be an origin without path or query"
    );
    let host = url
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("ScootGate backends.{backend_id}.upstream needs a host"))?
        .to_string();
    if !tls {
        let loopback = host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_loopback())
                .unwrap_or(false);
        anyhow::ensure!(
            loopback,
            "ScootGate backends.{backend_id}.upstream may only use plain http on loopback hosts"
        );
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| anyhow::anyhow!("ScootGate backends.{backend_id}.upstream needs a port"))?;
    let default_port = if tls { 443 } else { 80 };
    let host_header = if port == default_port {
        host.clone()
    } else {
        format!("{host}:{port}")
    };
    Ok(Origin {
        tls,
        host,
        port,
        host_header,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn credential(env: &str) -> CredentialConfig {
        CredentialConfig {
            env: Some(env.to_string()),
            file: None,
        }
    }

    fn backend(protocol: ProviderProtocol, upstream: &str, credential_ref: &str) -> BackendConfig {
        BackendConfig {
            protocol,
            upstream: upstream.to_string(),
            credential_ref: credential_ref.to_string(),
            max_inflight_per_node: 8,
            enabled: true,
        }
    }

    fn target(backend: &str, model: &str) -> TargetConfig {
        TargetConfig {
            backend: backend.to_string(),
            model: model.to_string(),
            weight: 100,
            supports_stream: true,
            supports_tools: true,
            supports_json_schema: true,
        }
    }

    type RoutingFixture = (
        HashMap<String, CredentialConfig>,
        HashMap<String, BackendConfig>,
        HashMap<String, ModelConfig>,
        RoutingConfig,
    );

    fn valid_fixture() -> RoutingFixture {
        let credentials = HashMap::from([("c1".to_string(), credential("KEY_ONE"))]);
        let backends = HashMap::from([(
            "b1".to_string(),
            backend(
                ProviderProtocol::OpenaiCompatible,
                "https://api.example.com",
                "c1",
            ),
        )]);
        let models = HashMap::from([(
            "chat-fast".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                enabled: true,
                targets: vec![target("b1", "real-model")],
            },
        )]);
        (credentials, backends, models, RoutingConfig::default())
    }

    #[test]
    fn valid_routing_data_passes() {
        let (credentials, backends, models, routing) = valid_fixture();
        validate_routing_data(&credentials, &backends, &models, &routing)
            .expect("valid routing data");
    }

    #[test]
    fn unknown_backend_reference_is_rejected() {
        let (credentials, backends, mut models, routing) = valid_fixture();
        models.get_mut("chat-fast").unwrap().targets[0].backend = "ghost".to_string();
        let error = validate_routing_data(&credentials, &backends, &models, &routing)
            .expect_err("unknown backend must fail");
        assert!(error.to_string().contains("ghost"), "{error}");
    }

    #[test]
    fn unknown_credential_reference_is_rejected() {
        let (credentials, mut backends, models, routing) = valid_fixture();
        backends.get_mut("b1").unwrap().credential_ref = "ghost".to_string();
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
    }

    #[test]
    fn empty_target_pool_is_rejected() {
        let (credentials, backends, mut models, routing) = valid_fixture();
        models.get_mut("chat-fast").unwrap().targets.clear();
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
    }

    #[test]
    fn protocol_mismatch_between_model_and_backend_is_rejected() {
        let (credentials, backends, mut models, routing) = valid_fixture();
        models.get_mut("chat-fast").unwrap().protocol = ProviderProtocol::AnthropicMessages;
        let error = validate_routing_data(&credentials, &backends, &models, &routing)
            .expect_err("protocol mismatch must fail");
        assert!(error.to_string().contains("anthropic_messages"), "{error}");
    }

    #[test]
    fn plain_http_upstream_requires_loopback() {
        assert!(parse_origin("b", "http://127.0.0.1:8080").is_ok());
        assert!(parse_origin("b", "http://localhost:8080").is_ok());
        assert!(parse_origin("b", "http://api.example.com").is_err());
        assert!(parse_origin("b", "https://api.example.com").is_ok());
    }

    #[test]
    fn upstream_must_be_bare_origin() {
        assert!(parse_origin("b", "https://api.example.com/v1").is_err());
        assert!(parse_origin("b", "https://api.example.com?x=1").is_err());
        assert!(parse_origin("b", "https://user:pw@api.example.com").is_err());
        assert!(parse_origin("b", "ftp://api.example.com").is_err());
    }

    #[test]
    fn credential_needs_exactly_one_source() {
        let both = CredentialConfig {
            env: Some("A".into()),
            file: Some("b".into()),
        };
        let neither = CredentialConfig {
            env: None,
            file: None,
        };
        assert!(both.validate("x").is_err());
        assert!(neither.validate("x").is_err());
        assert!(credential("A").validate("x").is_ok());
    }

    #[test]
    fn invalid_ids_are_rejected() {
        let (credentials, backends, mut models, routing) = valid_fixture();
        models.insert(
            "bad name".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                enabled: true,
                targets: vec![target("b1", "real-model")],
            },
        );
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
    }

    #[test]
    fn out_of_range_knobs_are_rejected() {
        let (credentials, backends, models, mut routing) = valid_fixture();
        routing.max_pre_send_attempts = 3;
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
        routing.max_pre_send_attempts = 0;
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
        routing = RoutingConfig::default();
        routing.load_balancing.ewma_alpha = 0.0;
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
        routing = RoutingConfig::default();
        routing.circuit_breaker.half_open_max_requests = 2;
        assert!(validate_routing_data(&credentials, &backends, &models, &routing).is_err());
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let parsed: Result<BackendConfig, _> = toml::from_str(
            r#"
protocol = "openai_compatible"
upstream = "https://api.example.com"
credential_ref = "c1"
surprise = true
"#,
        );
        assert!(parsed.is_err());
    }
}
