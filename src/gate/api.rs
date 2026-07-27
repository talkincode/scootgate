//! AI Provider API ingress with model routing and bounded streaming.
//!
//! The ScootGate exposes `POST /v1/chat/completions` (OpenAI-compatible),
//! `POST /v1/messages` (Anthropic Messages), `GET /v1/models` (public model
//! listing), and an opt-in `POST /v1/responses` adapter. Requests are authorized
//! upstream of this module, bodies are read with an explicit size bound, the
//! public `model` is resolved through the routing table (weighted P2C with
//! circuit breaking), and the provider hop always goes through the mandatory
//! `[egress]` tunnel.
//!
//! Retry discipline (draft §9.2): a request may be re-selected onto a
//! different backend at most once, and only while it is provably
//! `DefinitelyNotSent` (egress connect / provider TLS failed before any
//! request byte left). Once bytes may have reached a provider the failure
//! surfaces to the client — never a duplicate billing event.

use serde::Deserialize;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::rustls::pki_types::ServerName;
use tracing::{debug, warn};

use super::auth::AuthorizedKey;
use super::egress::EgressClient;
use super::responses_adapter::{self, ResponseContext};
use super::routing::config::ProviderProtocol;
use super::routing::snapshot::RoutingHandle;
use super::routing::{RequiredCapabilities, RoutingTable, SelectError, Selection};
use super::usage::{ProviderUsageCapture, UsageReporter, UsageSample};
use crate::io::IoStream;

#[cfg(test)]
use super::egress::test_tls;

const MAX_PROVIDER_RESPONSE_HEAD_BYTES: usize = 32 * 1024;
const MAX_REQUEST_BODY_BYTES_CEILING: usize = 64 * 1024 * 1024;
const MAX_RESPONSE_HEAD_TIMEOUT_MS: u64 = 300_000;
const MAX_STREAM_IDLE_TIMEOUT_MS: u64 = 3_600_000;

/// Request headers relayed to the provider. Everything else from the client —
/// notably its ScootGate API key, host, and connection framing — is dropped and
/// rebuilt by the ScootGate.
const RELAYED_REQUEST_HEADERS: &[&str] = &[
    "content-type",
    "accept",
    "anthropic-version",
    "anthropic-beta",
];

/// `[api]`: ingress relay bounds shared by every provider surface.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApiConfig {
    /// Upper bound for a single request body; larger requests get 413.
    pub max_request_body_bytes: usize,
    /// Budget for selection + egress + TLS + request write + provider
    /// response head, shared across all attempts of one request.
    pub response_head_timeout_ms: u64,
    /// Max quiet time between provider body bytes once streaming started.
    pub stream_idle_timeout_ms: u64,
    /// Explicitly expose `/v1/responses` by adapting it to an upstream
    /// OpenAI-compatible Chat Completions backend.
    pub responses_to_chat_completions: bool,
}

impl Default for ApiConfig {
    fn default() -> Self {
        ApiConfig {
            max_request_body_bytes: 1024 * 1024,
            response_head_timeout_ms: 30_000,
            stream_idle_timeout_ms: 300_000,
            responses_to_chat_completions: false,
        }
    }
}

impl ApiConfig {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=MAX_REQUEST_BODY_BYTES_CEILING).contains(&self.max_request_body_bytes),
            "ScootGate api.max_request_body_bytes must be in 1..={MAX_REQUEST_BODY_BYTES_CEILING}"
        );
        anyhow::ensure!(
            (1..=MAX_RESPONSE_HEAD_TIMEOUT_MS).contains(&self.response_head_timeout_ms),
            "ScootGate api.response_head_timeout_ms must be in 1..={MAX_RESPONSE_HEAD_TIMEOUT_MS}"
        );
        anyhow::ensure!(
            (1..=MAX_STREAM_IDLE_TIMEOUT_MS).contains(&self.stream_idle_timeout_ms),
            "ScootGate api.stream_idle_timeout_ms must be in 1..={MAX_STREAM_IDLE_TIMEOUT_MS}"
        );
        Ok(())
    }
}

/// Routing decision for one request line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    ChatCompletions,
    Responses,
    Messages,
    Models,
    MethodNotAllowed,
    NotFound,
}

enum ResponsesStreamRelay {
    Relayed(u64),
    Rejected(u64),
}

fn route(method: &str, path: &str) -> Route {
    match path {
        "/v1/chat/completions" if method.eq_ignore_ascii_case("POST") => Route::ChatCompletions,
        "/v1/chat/completions" => Route::MethodNotAllowed,
        "/v1/responses" if method.eq_ignore_ascii_case("POST") => Route::Responses,
        "/v1/responses" => Route::MethodNotAllowed,
        "/v1/messages" if method.eq_ignore_ascii_case("POST") => Route::Messages,
        "/v1/messages" => Route::MethodNotAllowed,
        "/v1/models" if method.eq_ignore_ascii_case("GET") => Route::Models,
        "/v1/models" => Route::MethodNotAllowed,
        _ => Route::NotFound,
    }
}

/// The provider API gateway: owns the routing handle and the bounded relay
/// parameters. One instance serves every API request. Each request clones
/// the current routing table `Arc` once and keeps it for its whole
/// lifetime, so a snapshot swap never disturbs an in-flight request.
pub struct ApiGateway {
    routing: Arc<RoutingHandle>,
    max_request_body_bytes: usize,
    response_head_timeout: Duration,
    stream_idle_timeout: Duration,
    responses_to_chat_completions: bool,
}

/// One authorized request as handed over by the listener: the parsed head,
/// any body bytes that arrived with it, and the authorized identity.
pub struct AcceptedRequest<'a> {
    pub head: &'a str,
    pub remainder: Vec<u8>,
    pub key: AuthorizedKey,
}

#[derive(Clone, Copy)]
enum ProviderBodyFraming {
    ContentLength(usize),
    Chunked { chunk_size: Option<usize> },
    UntilEof,
}

struct ProviderBodyReader {
    upstream: Box<dyn IoStream>,
    buffer: Vec<u8>,
    framing: ProviderBodyFraming,
    idle_timeout: Duration,
    done: bool,
}

impl ProviderBodyReader {
    fn new(
        upstream: Box<dyn IoStream>,
        response_head: &str,
        early_body: Vec<u8>,
        idle_timeout: Duration,
    ) -> io::Result<Self> {
        let transfer_encoding = header_value(response_head, "transfer-encoding");
        let content_length = header_value(response_head, "content-length");
        if transfer_encoding.is_some() && content_length.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider response has ambiguous body framing",
            ));
        }
        let framing = if transfer_encoding.is_some_and(|value| {
            value
                .split(',')
                .any(|coding| coding.trim().eq_ignore_ascii_case("chunked"))
        }) {
            ProviderBodyFraming::Chunked { chunk_size: None }
        } else if let Some(value) = content_length {
            let length = value.parse::<usize>().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid content-length")
            })?;
            if early_body.len() > length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider sent bytes beyond content-length",
                ));
            }
            ProviderBodyFraming::ContentLength(length)
        } else {
            ProviderBodyFraming::UntilEof
        };
        Ok(Self {
            upstream,
            buffer: early_body,
            framing,
            idle_timeout,
            done: false,
        })
    }

    async fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        if self.done {
            return Ok(None);
        }
        loop {
            match self.framing {
                ProviderBodyFraming::ContentLength(remaining) => {
                    if remaining == 0 {
                        self.done = true;
                        return Ok(None);
                    }
                    if self.buffer.is_empty() && !self.read_more().await? {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "provider response ended before content-length",
                        ));
                    }
                    let length = self.buffer.len().min(remaining);
                    let data: Vec<u8> = self.buffer.drain(..length).collect();
                    self.framing = ProviderBodyFraming::ContentLength(remaining - length);
                    return Ok(Some(data));
                }
                ProviderBodyFraming::UntilEof => {
                    if !self.buffer.is_empty() {
                        return Ok(Some(std::mem::take(&mut self.buffer)));
                    }
                    if !self.read_more().await? {
                        self.done = true;
                        return Ok(None);
                    }
                }
                ProviderBodyFraming::Chunked { chunk_size } => {
                    let size = if let Some(size) = chunk_size {
                        size
                    } else {
                        let Some(line_end) =
                            self.buffer.windows(2).position(|window| window == b"\r\n")
                        else {
                            if !self.read_more().await? {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "provider chunk size is incomplete",
                                ));
                            }
                            continue;
                        };
                        let line = std::str::from_utf8(&self.buffer[..line_end]).map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "provider chunk size is not ASCII",
                            )
                        })?;
                        let size = usize::from_str_radix(
                            line.split(';').next().unwrap_or_default().trim(),
                            16,
                        )
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "provider chunk size is invalid",
                            )
                        })?;
                        self.buffer.drain(..line_end + 2);
                        if size == 0 {
                            self.done = true;
                            return Ok(None);
                        }
                        self.framing = ProviderBodyFraming::Chunked {
                            chunk_size: Some(size),
                        };
                        size
                    };
                    if self.buffer.len() < size.saturating_add(2) {
                        if !self.read_more().await? {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "provider chunk body is incomplete",
                            ));
                        }
                        continue;
                    }
                    if &self.buffer[size..size + 2] != b"\r\n" {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "provider chunk has invalid terminator",
                        ));
                    }
                    let data: Vec<u8> = self.buffer.drain(..size).collect();
                    self.buffer.drain(..2);
                    self.framing = ProviderBodyFraming::Chunked { chunk_size: None };
                    return Ok(Some(data));
                }
            }
        }
    }

    async fn read_more(&mut self) -> io::Result<bool> {
        const MAX_ENCODED_BUFFER_BYTES: usize = 8 * 1024 * 1024;

        let mut bytes = [0u8; 16 * 1024];
        let read = tokio::time::timeout(self.idle_timeout, self.upstream.read(&mut bytes))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "provider response timed out")
            })??;
        if read == 0 {
            return Ok(false);
        }
        if self.buffer.len().saturating_add(read) > MAX_ENCODED_BUFFER_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider response framing buffer exceeded",
            ));
        }
        self.buffer.extend_from_slice(&bytes[..read]);
        Ok(true)
    }
}

/// Where an attempt died and whether any request byte may have left.
#[derive(Debug)]
struct AttemptFailure {
    stage: &'static str,
    /// True only while nothing was written toward the provider: the egress
    /// connect or the provider TLS handshake failed. Safe to reselect.
    definitely_not_sent: bool,
    timed_out: bool,
}

impl ApiGateway {
    pub fn new(config: &ApiConfig, routing: Arc<RoutingHandle>) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(ApiGateway {
            routing,
            max_request_body_bytes: config.max_request_body_bytes,
            response_head_timeout: Duration::from_millis(config.response_head_timeout_ms),
            stream_idle_timeout: Duration::from_millis(config.stream_idle_timeout_ms),
            responses_to_chat_completions: config.responses_to_chat_completions,
        })
    }

    /// Serves one authorized API request whose head is already read.
    /// `request.remainder` holds body bytes that arrived with the head; the
    /// rest of the body is read from `stream` bounded by `body_read_timeout`
    /// and the configured size limit.
    pub async fn serve(
        &self,
        mut stream: Box<dyn IoStream>,
        request: AcceptedRequest<'_>,
        egress: &EgressClient,
        reporter: &UsageReporter,
        body_read_timeout: Duration,
    ) -> io::Result<()> {
        let AcceptedRequest {
            head,
            remainder,
            key,
        } = request;
        let started = Instant::now();
        // Fail-closed: in snapshot mode no request is served until routing
        // data exists. The clone pins this request to one table for life.
        let Some(table) = self.routing.current() else {
            return respond_json(
                &mut stream,
                503,
                "Service Unavailable",
                br#"{"status":"not_ready"}"#,
            )
            .await;
        };
        let (method, path) = parse_request_line(head);
        let request_route = route(method, path);
        if request_route == Route::Responses && !self.responses_to_chat_completions {
            return respond_json(&mut stream, 404, "Not Found", br#"{"status":"not_found"}"#).await;
        }
        let protocol = match request_route {
            Route::ChatCompletions | Route::Responses => ProviderProtocol::OpenaiCompatible,
            Route::Messages => ProviderProtocol::AnthropicMessages,
            Route::Models => {
                return self.serve_models(&mut stream, &table).await;
            }
            Route::MethodNotAllowed => {
                return respond_json(
                    &mut stream,
                    405,
                    "Method Not Allowed",
                    br#"{"status":"method_not_allowed"}"#,
                )
                .await;
            }
            Route::NotFound => {
                return respond_json(&mut stream, 404, "Not Found", br#"{"status":"not_found"}"#)
                    .await;
            }
        };

        if !head_is_well_formed(head) {
            return respond_json(
                &mut stream,
                400,
                "Bad Request",
                br#"{"status":"bad_request"}"#,
            )
            .await;
        }

        let body = match self
            .read_request_body(&mut stream, head, remainder, body_read_timeout)
            .await
        {
            Ok(body) => body,
            Err(reject) => {
                return respond_json(&mut stream, reject.status, reject.reason, reject.body).await;
            }
        };

        let path_string = path.to_string();
        let usage = UsageBuilder {
            tenant_id: key.tenant_id.clone(),
            key_id: key.key_id.clone(),
            provider: protocol.label(),
            path: path_string,
            request_body_bytes: body.len() as u64,
            routing_version: table.version,
            started,
        };

        // Parse the body: the public `model` decides routing, and the
        // request shape decides which capabilities a target must have.
        let parsed: serde_json::Value = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(_) => {
                let body = protocol_error(protocol, "invalid_request_error", "body is not JSON");
                reporter.report(usage.rejected(400, "bad_request", None));
                return respond_json(&mut stream, 400, "Bad Request", &body).await;
            }
        };
        let Some(public_model) = parsed.get("model").and_then(|m| m.as_str()) else {
            let body = protocol_error(protocol, "invalid_request_error", "missing `model` field");
            reporter.report(usage.rejected(400, "bad_request", None));
            return respond_json(&mut stream, 400, "Bad Request", &body).await;
        };
        let public_model = public_model.to_string();
        let (provider_template, response_context) = if request_route == Route::Responses {
            match responses_adapter::to_chat_request(&parsed, &public_model) {
                Ok((request, context)) => (request, Some(context)),
                Err(error) => {
                    reporter.report(usage.rejected(
                        400,
                        "invalid_request",
                        Some(public_model.clone()),
                    ));
                    let body = serde_json::to_vec(&serde_json::json!({
                        "error": {
                            "message": error.message,
                            "type": "invalid_request_error",
                            "param": error.param,
                            "code": "unsupported_parameter",
                        }
                    }))
                    .unwrap_or_else(|_| br#"{"status":"bad_request"}"#.to_vec());
                    return respond_json(&mut stream, 400, "Bad Request", &body).await;
                }
            }
        } else {
            (parsed.clone(), None)
        };
        let required = required_capabilities(&provider_template);

        debug!(
            protocol = protocol.label(),
            model = %public_model,
            tenant_id = %key.tenant_id,
            key_id = %key.key_id,
            body_bytes = body.len(),
            "gate API request routed"
        );

        // Selection + attempt loop. All attempts share one head budget.
        let deadline = tokio::time::Instant::now() + self.response_head_timeout;
        let mut attempted: Vec<String> = Vec::new();
        loop {
            let excluded: Vec<&str> = attempted.iter().map(String::as_str).collect();
            let selection = match table.select(&public_model, protocol, required, &excluded) {
                Ok(selection) => selection,
                Err(SelectError::UnknownModel) => {
                    let message = format!("model `{public_model}` does not exist");
                    let body = protocol_error(protocol, "not_found_error", &message);
                    reporter.report(usage.rejected(
                        404,
                        "unknown_model",
                        Some(public_model.clone()),
                    ));
                    return respond_json(&mut stream, 404, "Not Found", &body).await;
                }
                Err(SelectError::UnsupportedCapability) => {
                    let message = format!(
                        "model `{public_model}` does not support the requested capabilities"
                    );
                    let body = protocol_error(protocol, "invalid_request_error", &message);
                    reporter.report(usage.rejected(
                        400,
                        "unsupported_model_capability",
                        Some(public_model.clone()),
                    ));
                    return respond_json(&mut stream, 400, "Bad Request", &body).await;
                }
                Err(SelectError::NoBackendAvailable) => {
                    if attempted.is_empty() {
                        let body = protocol_error(
                            protocol,
                            "overloaded_error",
                            "no backend available for this model",
                        );
                        reporter.report(usage.rejected(
                            503,
                            "no_backend_available",
                            Some(public_model.clone()),
                        ));
                        return respond_json(&mut stream, 503, "Service Unavailable", &body).await;
                    }
                    // A reselect found nothing: the first failure stands.
                    let sample = usage.failed(
                        502,
                        "bad_gateway",
                        &public_model,
                        None,
                        attempted.clone(),
                        "reselect_exhausted",
                        "definitely_not_sent",
                    );
                    reporter.report(sample);
                    return respond_json(
                        &mut stream,
                        502,
                        "Bad Gateway",
                        br#"{"status":"bad_gateway"}"#,
                    )
                    .await;
                }
            };

            let backend_id = selection.target.backend.id.clone();
            let upstream_model = selection.target.upstream_model.clone();
            attempted.push(backend_id.clone());
            let provider_body = rewrite_model(&provider_template, &upstream_model);
            let provider_path = if request_route == Route::Responses {
                "/v1/chat/completions"
            } else {
                path
            };

            let attempt_started = Instant::now();
            match self
                .attempt(
                    egress,
                    &selection,
                    provider_path,
                    head,
                    &provider_body,
                    deadline,
                )
                .await
            {
                Ok((upstream, response_head, early_body)) => {
                    let now = tokio::time::Instant::now();
                    let backend = &selection.target.backend;
                    let first_byte = attempt_started.elapsed();
                    let first_byte_ms = first_byte.as_millis() as u64;
                    backend.ewma.observe(first_byte.as_secs_f64() * 1_000.0);
                    let provider_status = parse_status_code(&response_head);

                    if provider_status == 401 || provider_status == 403 {
                        // The gate-held credential was rejected: the whole
                        // backend is unusable, and the client is not at
                        // fault. Fail closed instead of relaying provider
                        // auth errors as if the client caused them.
                        backend.disable();
                        warn!(
                            backend_id = %backend.id,
                            provider_status,
                            "backend credential rejected; backend disabled"
                        );
                        if selection.probe {
                            backend.circuit.on_success(now);
                        }
                        drop(upstream);
                        let mut sample = usage.failed(
                            502,
                            "upstream_auth_rejected",
                            &public_model,
                            Some(upstream_model),
                            attempted,
                            "provider_auth",
                            "response_received",
                        );
                        sample.first_byte_ms = Some(first_byte_ms);
                        reporter.report(sample);
                        return respond_json(
                            &mut stream,
                            502,
                            "Bad Gateway",
                            br#"{"status":"bad_gateway"}"#,
                        )
                        .await;
                    }

                    if provider_status == 429 {
                        // Cool the backend down; relay the 429 so the client
                        // backs off. Never counted as a transport failure.
                        backend.circuit.on_throttle(now);
                    } else if selection.probe {
                        backend.circuit.on_success(now);
                        backend.note_recovered(now);
                    } else {
                        backend.circuit.on_success(now);
                    }

                    let mut token_capture = ProviderUsageCapture::new(protocol);
                    if (200..300).contains(&provider_status) {
                        if let Some(context) = response_context.as_ref() {
                            if context.stream {
                                let relayed = self
                                    .relay_responses_stream(
                                        stream,
                                        upstream,
                                        &response_head,
                                        early_body,
                                        context,
                                        &mut token_capture,
                                    )
                                    .await;
                                let (result, mut sample, response_body_bytes) = match relayed {
                                    Ok(ResponsesStreamRelay::Relayed(bytes)) => {
                                        let mut sample = usage.failed(
                                            200,
                                            "relayed",
                                            &public_model,
                                            Some(upstream_model),
                                            attempted,
                                            "adapter_stream",
                                            "response_received",
                                        );
                                        sample.failure_stage = None;
                                        (Ok(()), sample, bytes)
                                    }
                                    Ok(ResponsesStreamRelay::Rejected(bytes)) => (
                                        Ok(()),
                                        usage.failed(
                                            502,
                                            "bad_gateway",
                                            &public_model,
                                            Some(upstream_model),
                                            attempted,
                                            "adapter_stream_preflight",
                                            "response_received",
                                        ),
                                        bytes,
                                    ),
                                    Err(error) => (
                                        Err(error),
                                        usage.failed(
                                            200,
                                            "stream_error",
                                            &public_model,
                                            Some(upstream_model),
                                            attempted,
                                            "adapter_stream",
                                            "response_received",
                                        ),
                                        0,
                                    ),
                                };
                                if result.is_ok() && sample.status == 200 {
                                    sample.failure_stage = None;
                                }
                                sample.response_body_bytes = response_body_bytes;
                                sample.token_usage = token_capture.finish();
                                sample.first_byte_ms = Some(first_byte_ms);
                                reporter.report(sample);
                                return result;
                            }
                            let provider_body = match self
                                .read_buffered_provider_body(upstream, &response_head, early_body)
                                .await
                            {
                                Ok(body) => body,
                                Err(_) => {
                                    let mut sample = usage.failed(
                                        502,
                                        "bad_gateway",
                                        &public_model,
                                        Some(upstream_model),
                                        attempted,
                                        "adapter_response_body",
                                        "response_received",
                                    );
                                    sample.first_byte_ms = Some(first_byte_ms);
                                    reporter.report(sample);
                                    return respond_json(
                                        &mut stream,
                                        502,
                                        "Bad Gateway",
                                        br#"{"status":"bad_gateway"}"#,
                                    )
                                    .await;
                                }
                            };
                            token_capture.observe(&provider_body);
                            let client_body = match responses_adapter::from_chat_response(
                                &provider_body,
                                context,
                            ) {
                                Ok(body) => body,
                                Err(_) => {
                                    let mut sample = usage.failed(
                                        502,
                                        "bad_gateway",
                                        &public_model,
                                        Some(upstream_model),
                                        attempted,
                                        "adapter_response_conversion",
                                        "response_received",
                                    );
                                    sample.response_body_bytes = provider_body.len() as u64;
                                    sample.token_usage = token_capture.finish();
                                    sample.first_byte_ms = Some(first_byte_ms);
                                    reporter.report(sample);
                                    return respond_json(
                                        &mut stream,
                                        502,
                                        "Bad Gateway",
                                        br#"{"status":"bad_gateway"}"#,
                                    )
                                    .await;
                                }
                            };
                            let result = respond_json(&mut stream, 200, "OK", &client_body).await;
                            let mut sample = usage.failed(
                                200,
                                "relayed",
                                &public_model,
                                Some(upstream_model),
                                attempted,
                                "",
                                "response_received",
                            );
                            sample.failure_stage = None;
                            sample.response_body_bytes = client_body.len() as u64;
                            sample.token_usage = token_capture.finish();
                            sample.first_byte_ms = Some(first_byte_ms);
                            reporter.report(sample);
                            return result;
                        }
                    }
                    let client_head = filter_response_head(&response_head);
                    token_capture.observe(&early_body);
                    stream.write_all(client_head.as_bytes()).await?;
                    if !early_body.is_empty() {
                        stream.write_all(&early_body).await?;
                    }
                    let relayed = self.relay_body(stream, upstream, &mut token_capture).await;
                    let body_bytes = early_body.len() as u64 + *relayed.as_ref().unwrap_or(&0);
                    let outcome = if provider_status == 429 {
                        "throttled"
                    } else {
                        "relayed"
                    };
                    let mut sample = usage.failed(
                        provider_status,
                        outcome,
                        &public_model,
                        Some(upstream_model),
                        attempted,
                        "",
                        "response_received",
                    );
                    sample.failure_stage = None;
                    sample.response_body_bytes = body_bytes;
                    sample.token_usage = token_capture.finish();
                    sample.first_byte_ms = Some(first_byte_ms);
                    reporter.report(sample);
                    return relayed.map(|_| ());
                }
                Err(failure) => {
                    let now = tokio::time::Instant::now();
                    let backend = &selection.target.backend;
                    let opened = backend.circuit.on_transport_failure(now);
                    if opened {
                        warn!(
                            backend_id = %backend.id,
                            stage = failure.stage,
                            "backend circuit opened after transport failures"
                        );
                    }
                    debug!(
                        backend_id = %backend.id,
                        stage = failure.stage,
                        definitely_not_sent = failure.definitely_not_sent,
                        "gate provider attempt failed"
                    );
                    drop(selection); // release the inflight permit

                    let can_reselect = failure.definitely_not_sent
                        && (attempted.len() as u32) < table.max_pre_send_attempts
                        && tokio::time::Instant::now() < deadline;
                    if can_reselect {
                        continue;
                    }

                    let (status, reason, outcome, body): (u16, &str, &'static str, &[u8]) =
                        if failure.timed_out {
                            (
                                504,
                                "Gateway Timeout",
                                "gateway_timeout",
                                br#"{"status":"gateway_timeout"}"#,
                            )
                        } else {
                            (
                                502,
                                "Bad Gateway",
                                "bad_gateway",
                                br#"{"status":"bad_gateway"}"#,
                            )
                        };
                    let send_state = if failure.definitely_not_sent {
                        "definitely_not_sent"
                    } else {
                        "possibly_sent"
                    };
                    reporter.report(usage.failed(
                        status,
                        outcome,
                        &public_model,
                        Some(upstream_model),
                        attempted,
                        failure.stage,
                        send_state,
                    ));
                    return respond_json(&mut stream, status, reason, body).await;
                }
            }
        }
    }

    /// One provider attempt: egress tunnel, optional provider TLS, request
    /// write, response head read. Classifies failures by send state.
    async fn attempt(
        &self,
        egress: &EgressClient,
        selection: &Selection,
        path: &str,
        client_head: &str,
        body: &[u8],
        deadline: tokio::time::Instant,
    ) -> Result<(Box<dyn IoStream>, String, Vec<u8>), AttemptFailure> {
        let backend = &selection.target.backend;
        let origin = &backend.origin;

        // Stage 1: mandatory egress tunnel. Nothing sent yet.
        let tunnel = match tokio::time::timeout_at(
            deadline,
            egress.connect(&origin.host, origin.port),
        )
        .await
        {
            Ok(Ok(tunnel)) => tunnel,
            Ok(Err(_)) => {
                return Err(AttemptFailure {
                    stage: "egress_connect",
                    definitely_not_sent: true,
                    timed_out: false,
                });
            }
            Err(_) => {
                return Err(AttemptFailure {
                    stage: "egress_connect",
                    definitely_not_sent: true,
                    timed_out: true,
                });
            }
        };

        // Stage 2: provider TLS. Certificate validation is mandatory — this
        // module can only reach the verifying connector. Still nothing sent.
        let mut upstream: Box<dyn IoStream> = if origin.tls {
            let connector = crate::tls::client_connector();
            let server_name = match ServerName::try_from(origin.host.as_str()) {
                Ok(name) => name.to_owned(),
                Err(_) => {
                    return Err(AttemptFailure {
                        stage: "provider_tls",
                        definitely_not_sent: true,
                        timed_out: false,
                    });
                }
            };
            match tokio::time::timeout_at(deadline, connector.connect(server_name, tunnel)).await {
                Ok(Ok(tls)) => Box::new(tls),
                Ok(Err(_)) => {
                    return Err(AttemptFailure {
                        stage: "provider_tls",
                        definitely_not_sent: true,
                        timed_out: false,
                    });
                }
                Err(_) => {
                    return Err(AttemptFailure {
                        stage: "provider_tls",
                        definitely_not_sent: true,
                        timed_out: true,
                    });
                }
            }
        } else {
            tunnel
        };

        // Stage 3: request write. From the first byte on, the request may
        // have reached the provider — no reselect past this point.
        let head = build_provider_head(
            backend.protocol,
            &origin.host_header,
            backend.credential.expose(),
            path,
            client_head,
            body.len(),
        );
        let write = async {
            upstream.write_all(head.as_bytes()).await?;
            upstream.write_all(body).await
        };
        match tokio::time::timeout_at(deadline, write).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                return Err(AttemptFailure {
                    stage: "provider_write",
                    definitely_not_sent: false,
                    timed_out: false,
                });
            }
            Err(_) => {
                return Err(AttemptFailure {
                    stage: "provider_write",
                    definitely_not_sent: false,
                    timed_out: true,
                });
            }
        }

        // Stage 4: response head.
        let read = crate::util::read_http_head_with_remainder(
            &mut upstream,
            MAX_PROVIDER_RESPONSE_HEAD_BYTES,
        );
        match tokio::time::timeout_at(deadline, read).await {
            Ok(Ok((head, early_body))) => {
                // EOF before a complete head yields a short read, not an
                // error: the provider hung up after possibly processing the
                // request. This must fail closed, never retry.
                if !head.ends_with(b"\r\n\r\n") {
                    return Err(AttemptFailure {
                        stage: "response_head",
                        definitely_not_sent: false,
                        timed_out: false,
                    });
                }
                Ok((
                    upstream,
                    String::from_utf8_lossy(&head).to_string(),
                    early_body,
                ))
            }
            Ok(Err(_)) => Err(AttemptFailure {
                stage: "response_head",
                definitely_not_sent: false,
                timed_out: false,
            }),
            Err(_) => Err(AttemptFailure {
                stage: "response_head",
                definitely_not_sent: false,
                timed_out: true,
            }),
        }
    }

    /// `GET /v1/models`: OpenAI-compatible listing of the public models this
    /// ScootGate serves. Real upstream names and backends are never exposed.
    async fn serve_models(
        &self,
        stream: &mut Box<dyn IoStream>,
        table: &RoutingTable,
    ) -> io::Result<()> {
        let data: Vec<serde_json::Value> = table
            .openai_model_names()
            .into_iter()
            .map(|name| {
                serde_json::json!({
                    "id": name,
                    "object": "model",
                    "owned_by": "scootgate",
                })
            })
            .collect();
        let body = serde_json::to_vec(&serde_json::json!({
            "object": "list",
            "data": data,
        }))
        .unwrap_or_else(|_| br#"{"object":"list","data":[]}"#.to_vec());
        respond_json(stream, 200, "OK", &body).await
    }

    /// Reads the bounded request body: `Content-Length` is required, the
    /// limit is enforced before reading, and the read is time-bounded.
    async fn read_request_body(
        &self,
        stream: &mut Box<dyn IoStream>,
        head: &str,
        remainder: Vec<u8>,
        body_read_timeout: Duration,
    ) -> Result<Vec<u8>, Reject> {
        let Some(content_length) = header_value(head, "content-length") else {
            return Err(Reject {
                status: 411,
                reason: "Length Required",
                body: br#"{"status":"length_required"}"#,
            });
        };
        let content_length: usize = content_length.parse().map_err(|_| Reject {
            status: 400,
            reason: "Bad Request",
            body: br#"{"status":"bad_request"}"#,
        })?;
        if content_length > self.max_request_body_bytes {
            return Err(Reject {
                status: 413,
                reason: "Payload Too Large",
                body: br#"{"status":"payload_too_large"}"#,
            });
        }
        let mut body = remainder;
        if body.len() > content_length {
            // Pipelined bytes beyond the declared body are a framing error.
            return Err(Reject {
                status: 400,
                reason: "Bad Request",
                body: br#"{"status":"bad_request"}"#,
            });
        }
        let offset = body.len();
        body.resize(content_length, 0);
        let read = tokio::time::timeout(body_read_timeout, stream.read_exact(&mut body[offset..]));
        match read.await {
            Ok(Ok(_)) => Ok(body),
            Ok(Err(_)) | Err(_) => Err(Reject {
                status: 400,
                reason: "Bad Request",
                body: br#"{"status":"bad_request"}"#,
            }),
        }
    }

    async fn read_buffered_provider_body(
        &self,
        upstream: Box<dyn IoStream>,
        response_head: &str,
        early_body: Vec<u8>,
    ) -> io::Result<Vec<u8>> {
        const MAX_BUFFERED_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

        let mut reader = ProviderBodyReader::new(
            upstream,
            response_head,
            early_body,
            self.stream_idle_timeout,
        )?;
        let mut body = Vec::new();
        while let Some(chunk) = reader.next_chunk().await? {
            if body.len().saturating_add(chunk.len()) > MAX_BUFFERED_RESPONSE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider response exceeds adapter buffer",
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }

    async fn relay_responses_stream(
        &self,
        mut stream: Box<dyn IoStream>,
        upstream: Box<dyn IoStream>,
        response_head: &str,
        early_body: Vec<u8>,
        context: &ResponseContext,
        token_capture: &mut ProviderUsageCapture,
    ) -> io::Result<ResponsesStreamRelay> {
        let mut provider = ProviderBodyReader::new(
            upstream,
            response_head,
            early_body,
            self.stream_idle_timeout,
        )?;
        let mut adapter = responses_adapter::StreamAdapter::new(context);
        let mut client_probe = [0u8; 512];

        let initial_events = loop {
            tokio::select! {
                next = provider.next_chunk() => {
                    let chunk = match next {
                        Ok(Some(chunk)) => chunk,
                        Ok(None) => {
                            match adapter.finish() {
                                Ok(events) if !events.is_empty() => break events,
                                Ok(_) | Err(_) => {
                                    return reject_uncommitted_responses_stream(&mut stream).await;
                                }
                            }
                        }
                        Err(_) => {
                            return reject_uncommitted_responses_stream(&mut stream).await;
                        }
                    };
                    token_capture.observe(&chunk);
                    match adapter.push(&chunk) {
                        Ok(events) if events.is_empty() => {}
                        Ok(events) => break events,
                        Err(_) => {
                            return reject_uncommitted_responses_stream(&mut stream).await;
                        }
                    }
                }
                read = stream.read(&mut client_probe) => {
                    match read {
                        Ok(0) | Err(_) => return Ok(ResponsesStreamRelay::Relayed(0)),
                        Ok(_) => return Ok(ResponsesStreamRelay::Relayed(0)),
                    }
                }
            }
        };

        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
            )
            .await?;
        let (mut client_read, mut client_write) = tokio::io::split(stream);
        let mut client_probe = [0u8; 512];
        let mut relayed = 0u64;

        for event in initial_events {
            tokio::time::timeout(self.stream_idle_timeout, client_write.write_all(&event))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "client stream write timed out")
                })??;
            relayed = relayed.saturating_add(event.len() as u64);
        }

        loop {
            tokio::select! {
                next = provider.next_chunk() => {
                    match next? {
                        Some(chunk) => {
                            token_capture.observe(&chunk);
                            for event in adapter.push(&chunk).map_err(adapter_io_error)? {
                                tokio::time::timeout(
                                    self.stream_idle_timeout,
                                    client_write.write_all(&event),
                                )
                                .await
                                .map_err(|_| {
                                    io::Error::new(io::ErrorKind::TimedOut, "client stream write timed out")
                                })??;
                                relayed = relayed.saturating_add(event.len() as u64);
                            }
                        }
                        None => {
                            for event in adapter.finish().map_err(adapter_io_error)? {
                                tokio::time::timeout(
                                    self.stream_idle_timeout,
                                    client_write.write_all(&event),
                                )
                                .await
                                .map_err(|_| {
                                    io::Error::new(io::ErrorKind::TimedOut, "client stream write timed out")
                                })??;
                                relayed = relayed.saturating_add(event.len() as u64);
                            }
                            return Ok(ResponsesStreamRelay::Relayed(relayed));
                        }
                    }
                }
                read = client_read.read(&mut client_probe) => {
                    match read {
                        Ok(0) | Err(_) => return Ok(ResponsesStreamRelay::Relayed(relayed)),
                        Ok(_) => return Ok(ResponsesStreamRelay::Relayed(relayed)),
                    }
                }
            }
        }
    }

    /// Pumps the provider body to the client and returns the bytes relayed.
    /// The upstream side is bounded by the stream idle timeout; a client
    /// disconnect (read of 0 / error) drops the tunnel immediately,
    /// propagating the cancel to the provider.
    async fn relay_body(
        &self,
        stream: Box<dyn IoStream>,
        mut upstream: Box<dyn IoStream>,
        token_capture: &mut ProviderUsageCapture,
    ) -> io::Result<u64> {
        let (mut client_read, mut client_write) = tokio::io::split(stream);
        let mut provider_buf = [0u8; 8 * 1024];
        let mut client_buf = [0u8; 512];
        let mut relayed: u64 = 0;
        loop {
            tokio::select! {
                read = tokio::time::timeout(self.stream_idle_timeout, upstream.read(&mut provider_buf)) => {
                    match read {
                        Ok(Ok(0)) => break,
                        Ok(Ok(n)) => {
                            token_capture.observe(&provider_buf[..n]);
                            // A stalled client must not hold the provider
                            // tunnel open forever: the write shares the idle
                            // budget, and a timeout tears the relay down.
                            let write = tokio::time::timeout(
                                self.stream_idle_timeout,
                                client_write.write_all(&provider_buf[..n]),
                            );
                            match write.await {
                                Ok(Ok(())) => relayed += n as u64,
                                Ok(Err(error)) => return Err(error),
                                Err(_) => {
                                    debug!("gate client write stalled past the idle timeout");
                                    break;
                                }
                            }
                        }
                        Ok(Err(error)) => {
                            debug!(%error, "gate provider stream failed mid-relay");
                            break;
                        }
                        Err(_) => {
                            debug!("gate provider stream idle timeout");
                            break;
                        }
                    }
                }
                read = client_read.read(&mut client_buf) => {
                    match read {
                        // Client went away (or sent bytes we don't serve on
                        // this connection): tear the tunnel down.
                        Ok(0) | Err(_) => break,
                        Ok(_) => break,
                    }
                }
            }
        }
        drop(upstream);
        Ok(relayed)
    }
}

/// Shared usage-sample scaffolding for one request.
struct UsageBuilder {
    tenant_id: String,
    key_id: String,
    provider: &'static str,
    path: String,
    request_body_bytes: u64,
    routing_version: u64,
    started: Instant,
}

impl UsageBuilder {
    /// Rejected before any backend was attempted.
    fn rejected(&self, status: u16, outcome: &'static str, model: Option<String>) -> UsageSample {
        UsageSample {
            tenant_id: self.tenant_id.clone(),
            key_id: self.key_id.clone(),
            provider: self.provider,
            path: self.path.clone(),
            status,
            outcome,
            public_model: model,
            upstream_model: None,
            backend_id: None,
            selection_attempts: 0,
            attempted_backend_ids: Vec::new(),
            failure_stage: Some("selection"),
            send_state: "not_sent",
            routing_version: self.routing_version,
            token_usage: None,
            request_body_bytes: self.request_body_bytes,
            response_body_bytes: 0,
            first_byte_ms: None,
            duration_ms: self.started.elapsed().as_millis() as u64,
        }
    }

    /// Outcome after at least one backend attempt (success or failure).
    #[allow(clippy::too_many_arguments)]
    fn failed(
        &self,
        status: u16,
        outcome: &'static str,
        public_model: &str,
        upstream_model: Option<String>,
        attempted: Vec<String>,
        failure_stage: &'static str,
        send_state: &'static str,
    ) -> UsageSample {
        UsageSample {
            tenant_id: self.tenant_id.clone(),
            key_id: self.key_id.clone(),
            provider: self.provider,
            path: self.path.clone(),
            status,
            outcome,
            public_model: Some(public_model.to_string()),
            upstream_model,
            backend_id: attempted.last().cloned(),
            selection_attempts: attempted.len() as u32,
            attempted_backend_ids: attempted,
            failure_stage: (!failure_stage.is_empty()).then_some(failure_stage),
            send_state,
            routing_version: self.routing_version,
            token_usage: None,
            request_body_bytes: self.request_body_bytes,
            response_body_bytes: 0,
            first_byte_ms: None,
            duration_ms: self.started.elapsed().as_millis() as u64,
        }
    }
}

struct Reject {
    status: u16,
    reason: &'static str,
    body: &'static [u8],
}

/// Capabilities a request body demands from a target (draft §7.2).
fn required_capabilities(body: &serde_json::Value) -> RequiredCapabilities {
    let stream = body
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let tools = match body.get("tools") {
        None => false,
        Some(serde_json::Value::Array(items)) => !items.is_empty(),
        Some(_) => true,
    };
    let json_schema = body
        .get("response_format")
        .and_then(|f| f.get("type"))
        .and_then(|t| t.as_str())
        == Some("json_schema");
    RequiredCapabilities {
        stream,
        tools,
        json_schema,
    }
}

/// Rewrites the public model name to the target's upstream model name.
/// `serde_json` runs with `preserve_order`, so every other field keeps its
/// original position and value.
fn rewrite_model(parsed: &serde_json::Value, upstream_model: &str) -> Vec<u8> {
    let mut rewritten = parsed.clone();
    if let Some(slot) = rewritten.get_mut("model") {
        *slot = serde_json::Value::String(upstream_model.to_string());
    }
    serde_json::to_vec(&rewritten).unwrap_or_default()
}

/// Protocol-shaped error body for model-level rejections.
fn protocol_error(protocol: ProviderProtocol, error_type: &str, message: &str) -> Vec<u8> {
    let body = match protocol {
        ProviderProtocol::OpenaiCompatible => serde_json::json!({
            "error": {
                "message": message,
                "type": error_type,
                "param": "model",
                "code": null,
            }
        }),
        ProviderProtocol::AnthropicMessages => serde_json::json!({
            "type": "error",
            "error": {
                "type": error_type,
                "message": message,
            }
        }),
    };
    serde_json::to_vec(&body).unwrap_or_default()
}

/// Rebuilds the request head for the provider: fresh request line and host,
/// the ScootGate-held backend credential, and only allowlisted client headers.
/// The client's ScootGate API key is never copied.
fn build_provider_head(
    protocol: ProviderProtocol,
    host_header: &str,
    credential: &str,
    path: &str,
    client_head: &str,
    body_len: usize,
) -> String {
    let auth_header = match protocol {
        ProviderProtocol::OpenaiCompatible => format!("Authorization: Bearer {credential}"),
        ProviderProtocol::AnthropicMessages => format!("x-api-key: {credential}"),
    };
    let mut head = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_header}\r\n{auth_header}\r\nContent-Length: {body_len}\r\nConnection: close\r\n",
    );
    for line in client_head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        if RELAYED_REQUEST_HEADERS
            .iter()
            .any(|allowed| name.eq_ignore_ascii_case(allowed))
        {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value.trim());
            head.push_str("\r\n");
        }
    }
    head.push_str("\r\n");
    head
}

/// Relays the provider status line and headers, dropping connection
/// management headers (the ScootGate closes after one response) while preserving
/// body framing headers like `Content-Length` / `Transfer-Encoding`.
fn filter_response_head(head: &str) -> String {
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("HTTP/1.1 502 Bad Gateway");
    let mut filtered = format!("{status_line}\r\n");
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let name = line.split(':').next().unwrap_or("").trim().to_lowercase();
        if matches!(
            name.as_str(),
            "connection" | "keep-alive" | "proxy-connection" | "proxy-authenticate" | "te"
        ) {
            continue;
        }
        filtered.push_str(line);
        filtered.push_str("\r\n");
    }
    filtered.push_str("Connection: close\r\n\r\n");
    filtered
}

fn parse_request_line(head: &str) -> (&str, &str) {
    let mut parts = head.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("");
    (method, path)
}

/// Rejects request heads that could change header interpretation somewhere
/// downstream: bare control characters inside header lines (header injection),
/// deprecated obs-fold continuation lines, and conflicting `Content-Length`
/// headers. The ScootGate rebuilds the provider head from these lines, so they must
/// be unambiguous before anything is relayed.
fn head_is_well_formed(head: &str) -> bool {
    let mut content_lengths = 0usize;
    for line in head.lines().skip(1) {
        if line.is_empty() {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            return false;
        }
        if line
            .chars()
            .any(|c| c.is_control() && c != '\t' || c == '\u{7f}')
        {
            return false;
        }
        if let Some((name, _)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_lengths += 1;
            }
        }
    }
    content_lengths <= 1
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (header, value) = line.split_once(':')?;
        header
            .trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim())
    })
}

fn adapter_io_error(error: responses_adapter::AdapterError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.message)
}

async fn reject_uncommitted_responses_stream(
    stream: &mut Box<dyn IoStream>,
) -> io::Result<ResponsesStreamRelay> {
    const BODY: &[u8] = br#"{"status":"bad_gateway"}"#;
    respond_json(stream, 502, "Bad Gateway", BODY).await?;
    Ok(ResponsesStreamRelay::Rejected(BODY.len() as u64))
}

/// Extracts the numeric status from a provider response head; a head that
/// does not parse reports as 502 (the relay itself already failed closed).
fn parse_status_code(head: &str) -> u16 {
    head.lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|status| status.parse().ok())
        .unwrap_or(502)
}

async fn respond_json(
    stream: &mut Box<dyn IoStream>,
    status: u16,
    reason: &str,
    body: &[u8],
) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gate::egress::{EgressConfig, EgressKind};
    use crate::gate::routing::config::{
        BackendConfig, CredentialConfig, ModelConfig, RoutingConfig, TargetConfig,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::net::TcpListener;

    fn routing_table(upstream: &str) -> Arc<RoutingHandle> {
        let env_key = format!("SCOOTGATE_API_UNIT_KEY_{}", std::process::id());
        std::env::set_var(&env_key, "sk-openai-unit");
        let credentials = HashMap::from([(
            "c1".to_string(),
            CredentialConfig {
                env: Some(env_key),
                file: None,
            },
        )]);
        let backends = HashMap::from([(
            "b1".to_string(),
            BackendConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                upstream: upstream.to_string(),
                credential_ref: "c1".to_string(),
                max_inflight_per_node: 8,
                enabled: true,
            },
        )]);
        let models = HashMap::from([(
            "chat-fast".to_string(),
            ModelConfig {
                protocol: ProviderProtocol::OpenaiCompatible,
                enabled: true,
                targets: vec![TargetConfig {
                    backend: "b1".to_string(),
                    model: "real-model".to_string(),
                    weight: 100,
                    supports_stream: true,
                    supports_tools: true,
                    supports_json_schema: true,
                }],
            },
        )]);
        RoutingHandle::new_static(
            RoutingTable::compile(
                &credentials,
                &backends,
                &models,
                &RoutingConfig::default(),
                None,
            )
            .expect("compile unit table"),
        )
    }

    fn gateway(upstream: &str) -> ApiGateway {
        ApiGateway::new(
            &ApiConfig {
                max_request_body_bytes: 4096,
                response_head_timeout_ms: 2_000,
                stream_idle_timeout_ms: 2_000,
                responses_to_chat_completions: false,
            },
            routing_table(upstream),
        )
        .expect("build unit gateway")
    }

    fn egress_client(addr: &str) -> EgressClient {
        EgressClient::new(EgressConfig {
            kind: EgressKind::HttpConnect,
            addr: addr.to_string(),
            username: "gate-egress-service".to_string(),
            password: "gate-egress-password".to_string(),
            tls: false,
            connect_timeout_ms: 1_000,
        })
    }

    fn key() -> AuthorizedKey {
        AuthorizedKey {
            key_id: "key-unit".to_string(),
            tenant_id: "tenant-unit".to_string(),
        }
    }

    /// Runs `serve` for one in-memory request and returns what the client saw.
    async fn drive_serve(
        gateway: &ApiGateway,
        egress: &EgressClient,
        head: &str,
        body: &[u8],
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let client = tokio::spawn(async move {
            let mut client = tokio::net::TcpStream::connect(addr).await.expect("connect");
            use tokio::io::AsyncReadExt;
            let mut bytes = Vec::new();
            let _ = client.read_to_end(&mut bytes).await;
            String::from_utf8_lossy(&bytes).to_string()
        });
        let (server, _) = listener.accept().await.expect("accept");
        gateway
            .serve(
                Box::new(server),
                AcceptedRequest {
                    head,
                    remainder: body.to_vec(),
                    key: key(),
                },
                egress,
                &UsageReporter::disabled(),
                Duration::from_millis(500),
            )
            .await
            .expect("serve");
        client.await.expect("client task")
    }

    #[test]
    fn routes_the_three_provider_surfaces() {
        assert_eq!(
            route("POST", "/v1/chat/completions"),
            Route::ChatCompletions
        );
        assert_eq!(route("POST", "/v1/responses"), Route::Responses);
        assert_eq!(route("POST", "/v1/messages"), Route::Messages);
        assert_eq!(route("GET", "/v1/models"), Route::Models);
        assert_eq!(route("GET", "/v1/messages"), Route::MethodNotAllowed);
        assert_eq!(route("POST", "/v1/models"), Route::MethodNotAllowed);
        assert_eq!(route("POST", "/"), Route::NotFound);
        assert_eq!(route("POST", "/v1/embeddings"), Route::NotFound);
    }

    #[test]
    fn build_provider_head_injects_gate_credentials_and_strips_client_secrets() {
        let client_head = "POST /v1/messages HTTP/1.1\r\n\
            Host: gate.internal:8081\r\n\
            x-api-key: client-gate-key\r\n\
            Authorization: Bearer client-bearer-key\r\n\
            Content-Type: application/json\r\n\
            Content-Length: 999\r\n\
            anthropic-version: 2023-06-01\r\n\
            X-Forwarded-For: 10.1.2.3\r\n\r\n";
        let head = build_provider_head(
            ProviderProtocol::AnthropicMessages,
            "api.anthropic.com",
            "sk-ant-unit",
            "/v1/messages",
            client_head,
            42,
        );

        assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(head.contains("Host: api.anthropic.com\r\n"));
        assert!(head.contains("x-api-key: sk-ant-unit\r\n"));
        assert!(head.contains("Content-Length: 42\r\n"));
        assert!(head.contains("anthropic-version: 2023-06-01\r\n"));
        assert!(head.contains("Content-Type: application/json\r\n"));
        assert!(
            !head.contains("client-gate-key"),
            "client key leaked: {head}"
        );
        assert!(
            !head.contains("gate.internal"),
            "client host leaked: {head}"
        );
        assert!(
            !head.contains("X-Forwarded-For"),
            "junk header relayed: {head}"
        );
        assert!(
            !head.contains("999"),
            "client content-length relayed: {head}"
        );

        let openai_head = build_provider_head(
            ProviderProtocol::OpenaiCompatible,
            "api.openai.com",
            "sk-openai-unit",
            "/v1/chat/completions",
            client_head,
            42,
        );
        assert!(openai_head.contains("Authorization: Bearer sk-openai-unit\r\n"));
        assert!(
            !openai_head.contains("client-bearer-key"),
            "client bearer leaked: {openai_head}"
        );
    }

    #[test]
    fn required_capabilities_are_probed_from_the_body() {
        let parse = |body: &str| required_capabilities(&serde_json::from_str(body).unwrap());
        assert_eq!(parse(r#"{"model":"m"}"#), RequiredCapabilities::default());
        assert!(parse(r#"{"model":"m","stream":true}"#).stream);
        assert!(!parse(r#"{"model":"m","stream":false}"#).stream);
        assert!(parse(r#"{"model":"m","tools":[{"type":"function"}]}"#).tools);
        assert!(!parse(r#"{"model":"m","tools":[]}"#).tools);
        assert!(parse(r#"{"model":"m","response_format":{"type":"json_schema"}}"#).json_schema);
        assert!(!parse(r#"{"model":"m","response_format":{"type":"json_object"}}"#).json_schema);
    }

    #[test]
    fn rewrite_model_replaces_only_the_model_and_keeps_field_order() {
        let parsed: serde_json::Value = serde_json::from_str(
            r#"{"zeta":1,"model":"chat-fast","alpha":{"nested":true},"messages":[{"role":"user"}]}"#,
        )
        .unwrap();
        let rewritten = rewrite_model(&parsed, "real-model");
        assert_eq!(
            String::from_utf8(rewritten).unwrap(),
            r#"{"zeta":1,"model":"real-model","alpha":{"nested":true},"messages":[{"role":"user"}]}"#
        );
    }

    #[test]
    fn filter_response_head_drops_connection_management_headers() {
        let filtered = filter_response_head(
            "HTTP/1.1 200 OK\r\n\
             Content-Type: text/event-stream\r\n\
             Transfer-Encoding: chunked\r\n\
             Connection: keep-alive\r\n\
             Keep-Alive: timeout=5\r\n\
             Proxy-Connection: keep-alive\r\n\r\n",
        );
        assert!(filtered.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(filtered.contains("Content-Type: text/event-stream\r\n"));
        assert!(
            filtered.contains("Transfer-Encoding: chunked\r\n"),
            "body framing must be preserved: {filtered}"
        );
        assert!(
            !filtered.contains("Keep-Alive"),
            "hop header kept: {filtered}"
        );
        assert!(
            !filtered.contains("keep-alive"),
            "hop header kept: {filtered}"
        );
        assert!(filtered.ends_with("Connection: close\r\n\r\n"));
    }

    #[tokio::test]
    async fn serve_requires_a_content_length_and_bounds_the_body() {
        let gateway = gateway("https://localhost");
        let egress = egress_client("127.0.0.1:1");

        let missing = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\n\r\n",
            b"",
        )
        .await;
        assert!(missing.starts_with("HTTP/1.1 411 "), "got {missing}");

        let oversized = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 999999\r\n\r\n",
            b"",
        )
        .await;
        assert!(oversized.starts_with("HTTP/1.1 413 "), "got {oversized}");
    }

    #[tokio::test]
    async fn serve_maps_unroutable_requests_to_stable_statuses() {
        let gateway = gateway("https://localhost");
        let egress = egress_client("127.0.0.1:1");

        let unknown_path = drive_serve(
            &gateway,
            &egress,
            "POST /v1/unknown HTTP/1.1\r\nHost: gate\r\nContent-Length: 0\r\n\r\n",
            b"",
        )
        .await;
        assert!(
            unknown_path.starts_with("HTTP/1.1 404 "),
            "got {unknown_path}"
        );

        let wrong_method = drive_serve(
            &gateway,
            &egress,
            "GET /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 0\r\n\r\n",
            b"",
        )
        .await;
        assert!(
            wrong_method.starts_with("HTTP/1.1 405 "),
            "got {wrong_method}"
        );
    }

    #[tokio::test]
    async fn serve_rejects_bodies_without_a_known_model() {
        let gateway = gateway("https://localhost");
        let egress = egress_client("127.0.0.1:1");

        let not_json = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 8\r\n\r\n",
            b"not json",
        )
        .await;
        assert!(not_json.starts_with("HTTP/1.1 400 "), "got {not_json}");

        let no_model = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 2\r\n\r\n",
            b"{}",
        )
        .await;
        assert!(no_model.starts_with("HTTP/1.1 400 "), "got {no_model}");
        assert!(no_model.contains("missing `model` field"), "got {no_model}");

        let unknown_model = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 17\r\n\r\n",
            br#"{"model":"ghost"}"#,
        )
        .await;
        assert!(
            unknown_model.starts_with("HTTP/1.1 404 "),
            "got {unknown_model}"
        );
        assert!(
            unknown_model.contains("does not exist"),
            "got {unknown_model}"
        );

        // Anthropic endpoint has no anthropic-protocol models configured.
        let wrong_protocol = drive_serve(
            &gateway,
            &egress,
            "POST /v1/messages HTTP/1.1\r\nHost: gate\r\nContent-Length: 21\r\n\r\n",
            br#"{"model":"chat-fast"}"#,
        )
        .await;
        assert!(
            wrong_protocol.starts_with("HTTP/1.1 404 "),
            "got {wrong_protocol}"
        );
    }

    #[tokio::test]
    async fn serve_lists_public_models_only() {
        let gateway = gateway("https://localhost");
        let egress = egress_client("127.0.0.1:1");
        let listing = drive_serve(
            &gateway,
            &egress,
            "GET /v1/models HTTP/1.1\r\nHost: gate\r\n\r\n",
            b"",
        )
        .await;
        assert!(listing.starts_with("HTTP/1.1 200 "), "got {listing}");
        assert!(listing.contains(r#""id":"chat-fast""#), "got {listing}");
        assert!(
            !listing.contains("real-model"),
            "upstream model name leaked: {listing}"
        );
    }

    #[tokio::test]
    async fn serve_refuses_https_providers_with_untrusted_certificates() {
        crate::tls::init_crypto();
        let dir = std::env::temp_dir().join(format!(
            "scootgate-api-tls-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("create tls dir");
        let cert_path = dir.join("cert.pem");
        let key_path = dir.join("key.pem");
        std::fs::write(&cert_path, test_tls::TEST_CERT).expect("write cert");
        std::fs::write(&key_path, test_tls::TEST_KEY).expect("write key");
        let acceptor = crate::tls::server_acceptor(
            cert_path.to_str().expect("cert path"),
            key_path.to_str().expect("key path"),
        )
        .expect("build self-signed acceptor");

        // Fake proxy that accepts CONNECT handshakes and then acts as the
        // TLS "provider" with an untrusted certificate on the same socket.
        // The gateway may retry the connect on a second backend-independent
        // attempt, so serve every tunnel the test produces.
        let proxy = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let proxy_addr = proxy.local_addr().expect("proxy addr");
        let served = Arc::new(AtomicU32::new(0));
        let touched = served.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = proxy.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let touched = touched.clone();
                tokio::spawn(async move {
                    let _ = crate::util::read_http_head(&mut stream, 8 * 1024)
                        .await
                        .expect("read CONNECT head");
                    stream
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await
                        .expect("confirm tunnel");
                    if acceptor.accept(stream).await.is_ok() {
                        // A completed handshake would mean the ScootGate
                        // trusted a self-signed certificate.
                        touched.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        });

        let gateway = gateway("https://localhost");
        let egress = egress_client(&proxy_addr.to_string());
        let refused = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 21\r\n\r\n",
            br#"{"model":"chat-fast"}"#,
        )
        .await;
        assert!(refused.starts_with("HTTP/1.1 502 "), "got {refused}");
        assert_eq!(
            served.load(Ordering::SeqCst),
            0,
            "gate completed a TLS handshake with an untrusted certificate"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_malformed_heads_that_could_smuggle_provider_headers() {
        let gateway = gateway("https://localhost");
        let egress = egress_client("127.0.0.1:9");

        // Bare CR inside an allowlisted header value: header injection attempt.
        let injected = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nAccept: a\rx-api-key: evil\r\nContent-Length: 0\r\n\r\n",
            b"",
        )
        .await;
        assert!(injected.starts_with("HTTP/1.1 400 "), "got {injected}");

        // Deprecated obs-fold continuation lines change header interpretation.
        let folded = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nX-Note: a\r\n content-length: 3\r\nContent-Length: 0\r\n\r\n",
            b"",
        )
        .await;
        assert!(folded.starts_with("HTTP/1.1 400 "), "got {folded}");

        // Conflicting Content-Length headers are a framing error, not a choice.
        let duplicated = drive_serve(
            &gateway,
            &egress,
            "POST /v1/chat/completions HTTP/1.1\r\nHost: gate\r\nContent-Length: 0\r\nContent-Length: 5\r\n\r\n",
            b"",
        )
        .await;
        assert!(duplicated.starts_with("HTTP/1.1 400 "), "got {duplicated}");
    }

    #[tokio::test]
    async fn relay_to_a_stalled_client_is_bounded_by_the_idle_timeout() {
        let gateway = gateway("https://localhost");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        // The client connects and then never reads: kernel buffers fill up and
        // the relay write stalls. The gateway must still finish in bounded time.
        let client = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");

        let (upstream, mut provider_side) = tokio::io::duplex(64 * 1024);
        let pump = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt;
            let chunk = [b'x'; 8 * 1024];
            // Keep pumping until the gateway drops its end of the duplex.
            while provider_side.write_all(&chunk).await.is_ok() {}
        });

        let started = std::time::Instant::now();
        let mut token_capture = ProviderUsageCapture::new(ProviderProtocol::OpenaiCompatible);
        gateway
            .relay_body(Box::new(server), Box::new(upstream), &mut token_capture)
            .await
            .expect("relay");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "stalled client held the relay for {:?}",
            started.elapsed()
        );
        drop(client);
        pump.await.expect("pump");
    }
}
