//! Process-level coverage for the independently deployed `scootgate` service.

mod common;

use serde_json::Value;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

const START_TIMEOUT: Duration = Duration::from_secs(30);
const SERVICE_TOKEN: &str = "gate-it-service-token";
const PRIMARY_KEY: &str = "gate-it-primary-key";
const PRIMARY_KEY_SHA256: &str = "954544ab94504166155bcf0ecedd1c4f1410d0f1f7d15cf3b7e35e0f04122aaf";
const REVOKED_KEY: &str = "gate-it-revoked-key";
const REVOKED_KEY_SHA256: &str = "315d4d22ac795df47732f7153d37edffdf77004e387cead9f99691be0d679c8f";
const EGRESS_USERNAME: &str = "gate-egress-service";
const EGRESS_PASSWORD: &str = "gate-egress-password";
/// base64("gate-egress-service:gate-egress-password"): the exact
/// Proxy-Authorization credential the egress proxy must observe.
const EGRESS_BASIC: &str = "Z2F0ZS1lZ3Jlc3Mtc2VydmljZTpnYXRlLWVncmVzcy1wYXNzd29yZA==";
const OPENAI_PROVIDER_KEY: &str = "gate-it-openai-provider-key";
const ANTHROPIC_PROVIDER_KEY: &str = "gate-it-anthropic-provider-key";
/// Environment variable the spawned gate resolves its OpenAI credential from.
const OPENAI_KEY_ENV: &str = "SCOOTGATE_IT_OPENAI_KEY";
/// Environment variable snapshot-mode gates resolve their routing control-plane
/// token from (always injected; only snapshot-mode tests reference it).
const ROUTING_TOKEN_ENV: &str = "SCOOTGATE_IT_ROUTING_TOKEN";

struct GateProcess {
    child: Child,
    api_addr: SocketAddr,
    health_addr: SocketAddr,
    workdir: PathBuf,
}

impl Drop for GateProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.workdir);
    }
}

#[test]
fn gate_starts_from_its_own_config_with_separate_api_and_health_listeners() {
    let gate = spawn_gate();

    let health = wait_for_response(gate.health_addr, "/healthz");
    assert_eq!(health.0, 200);
    assert!(health.1.contains(r#""service":"scootgate""#));
    assert!(health.1.contains(r#""status":"alive""#));
    assert!(health.1.contains(r#""ready":true"#));

    let ready = request(gate.health_addr, "/readyz").expect("ready response");
    assert_eq!(ready.0, 200);
    assert!(ready.1.contains(r#""status":"ready""#));
    assert!(ready.1.contains(r#""auth_snapshot_version":1"#));

    let missing_key = wait_for_response(gate.api_addr, "/not-implemented");
    assert_eq!(missing_key.0, 401);
    assert_eq!(missing_key.1, r#"{"status":"unauthorized"}"#);
    let raw = request_raw(gate.api_addr, "/not-implemented", None).expect("raw API response");
    assert!(
        raw.contains("WWW-Authenticate: Bearer"),
        "401 must carry WWW-Authenticate, got: {raw}"
    );

    let wrong_key = request_with_key(
        gate.api_addr,
        "/not-implemented",
        "authorization",
        "Bearer definitely-not-a-key",
    )
    .expect("wrong-key response");
    assert_eq!(wrong_key.0, 401);
    assert_eq!(wrong_key.1, r#"{"status":"unauthorized"}"#);

    let bearer = request_with_key(
        gate.api_addr,
        "/not-implemented",
        "authorization",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("bearer response");
    assert_eq!(bearer.0, 404);
    assert_eq!(bearer.1, r#"{"status":"not_found"}"#);

    let x_api_key = request_with_key(gate.api_addr, "/not-implemented", "x-api-key", PRIMARY_KEY)
        .expect("x-api-key response");
    assert_eq!(x_api_key.0, 404);

    let health_on_api = request(gate.api_addr, "/healthz").expect("API response");
    assert_eq!(health_on_api.0, 401);
}

#[test]
fn gate_rejects_api_keys_and_stays_unready_until_a_snapshot_loads() {
    let gate = spawn_gate_with(GateOptions {
        seed_cache: false,
        ..GateOptions::default()
    });

    let health = wait_for_response(gate.health_addr, "/healthz");
    assert_eq!(health.0, 200);
    assert!(health.1.contains(r#""status":"alive""#));

    let ready = request(gate.health_addr, "/readyz").expect("readyz response");
    assert_eq!(ready.0, 503);
    assert!(ready.1.contains(r#""status":"starting""#));
    assert!(ready.1.contains(r#""auth_snapshot_version":0"#));

    let valid_key = request_with_key(
        gate.api_addr,
        "/v1/anything",
        "authorization",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("API response");
    assert_eq!(valid_key.0, 401);
}

#[test]
fn gate_authorizes_keys_from_control_plane_snapshot_and_caches_digests_only() {
    let control_plane = spawn_control_plane(vec![auth_snapshot_json(
        2,
        &[
            (PRIMARY_KEY_SHA256, "active"),
            (REVOKED_KEY_SHA256, "revoked"),
        ],
    )]);
    let gate = spawn_gate_with(GateOptions {
        seed_cache: false,
        snapshot_url: format!("http://{control_plane}/auth-snapshot"),
        poll_interval_secs: 1,
        ..GateOptions::default()
    });

    let ready = poll_until("gate becomes ready from control-plane snapshot", || {
        request(gate.health_addr, "/readyz").filter(|response| response.0 == 200)
    });
    assert!(
        ready.1.contains(r#""auth_snapshot_version":2"#),
        "ready body: {}",
        ready.1
    );

    let primary = request_with_key(
        gate.api_addr,
        "/v1/anything",
        "authorization",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("primary response");
    assert_eq!(primary.0, 404);

    let revoked = request_with_key(
        gate.api_addr,
        "/v1/anything",
        "authorization",
        &format!("Bearer {REVOKED_KEY}"),
    )
    .expect("revoked response");
    assert_eq!(revoked.0, 401);

    // The cache is persisted after the snapshot is applied (readiness flips
    // first), so wait for the write instead of assuming ordering.
    let cache = poll_until("auth snapshot cache written", || {
        std::fs::read_to_string(gate.workdir.join("auth-cache.json")).ok()
    });
    assert!(cache.contains(PRIMARY_KEY_SHA256));
    assert!(!cache.contains(PRIMARY_KEY), "cache must not hold raw keys");
    assert!(!cache.contains(REVOKED_KEY), "cache must not hold raw keys");
    assert!(
        !cache.contains(SERVICE_TOKEN),
        "cache must not hold the service token"
    );
}

#[test]
fn gate_revokes_keys_when_the_control_plane_publishes_a_newer_snapshot() {
    let control_plane = spawn_control_plane(vec![
        auth_snapshot_json(2, &[(PRIMARY_KEY_SHA256, "active")]),
        auth_snapshot_json(3, &[(PRIMARY_KEY_SHA256, "revoked")]),
    ]);
    let gate = spawn_gate_with(GateOptions {
        seed_cache: false,
        snapshot_url: format!("http://{control_plane}/auth-snapshot"),
        poll_interval_secs: 1,
        ..GateOptions::default()
    });

    poll_until("gate becomes ready from control-plane snapshot", || {
        request(gate.health_addr, "/readyz").filter(|response| response.0 == 200)
    });

    poll_until("newer snapshot revokes the key", || {
        request_with_key(
            gate.api_addr,
            "/v1/anything",
            "authorization",
            &format!("Bearer {PRIMARY_KEY}"),
        )
        .filter(|response| response.0 == 401)
    });

    let ready = request(gate.health_addr, "/readyz").expect("readyz response");
    assert!(ready.1.contains(r#""auth_snapshot_version":3"#));
}

#[test]
fn gate_relays_openai_chat_completions_through_the_egress_proxy() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-1","usage":{"prompt_tokens":3,"completion_tokens":5}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}"#;
    let (status, body) = post_json(
        gate.api_addr,
        "/v1/chat/completions",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("openai relay response");
    assert_eq!(status, 200, "provider 200 must be relayed, got {body}");
    assert!(
        body.contains(r#""id":"chatcmpl-1""#),
        "provider body must be relayed verbatim, got {body}"
    );

    let connect_head = proxy.connects.lock().expect("proxy log").join("\n");
    assert!(
        connect_head.contains(&format!("CONNECT {} HTTP/1.1", provider.addr)),
        "tunnel must target the provider, got {connect_head}"
    );
    assert!(
        connect_head.contains(&format!("Proxy-Authorization: Basic {EGRESS_BASIC}")),
        "tunnel must present the dedicated egress identity, got {connect_head}"
    );

    let seen = provider.requests.lock().expect("provider log").join("\n");
    let seen_lower = seen.to_lowercase();
    assert!(
        seen.starts_with("POST /v1/chat/completions HTTP/1.1"),
        "provider must see the API request, got {seen}"
    );
    assert!(
        seen_lower.contains(&format!("authorization: Bearer {OPENAI_PROVIDER_KEY}").to_lowercase()),
        "provider must see the configured provider key, got {seen}"
    );
    assert!(
        !seen.contains(PRIMARY_KEY),
        "the client API key must never reach the provider, got {seen}"
    );
    assert!(
        seen.ends_with(request_body),
        "request body must be relayed verbatim, got {seen}"
    );
}

#[test]
fn gate_converts_responses_requests_to_chat_completions_and_back() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-adapter","object":"chat.completion","created":1784907000,"model":"upstream-chat","choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}"#,
    });
    let proxy = spawn_connect_proxy();
    let broker = spawn_mqtt_broker();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        mqtt_broker: broker.addr.to_string(),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    // `reasoning` is sent by OpenAI JS / agent clients and is ignored
    // (no Chat Completions equivalent) rather than fail-closed.
    let request_body = r#"{"model":"gpt-4o-mini","instructions":"Be concise.","input":[{"role":"user","content":[{"type":"input_text","text":"ping"}]}],"max_output_tokens":32,"temperature":0.2,"top_p":0.9,"stream":false,"reasoning":{"effort":"medium"}}"#;
    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("Responses adapter response");
    assert_eq!(status, 200, "converted response must succeed, got {body}");

    let response: Value = serde_json::from_str(&body).expect("Responses response JSON");
    assert_eq!(
        response["object"], "response",
        "response envelope: {response}"
    );
    assert_eq!(
        response["status"], "completed",
        "response status: {response}"
    );
    assert_eq!(
        response["model"], "gpt-4o-mini",
        "the public model name must be preserved: {response}"
    );
    assert!(
        response["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("resp_")),
        "Responses ID must use the resp_ namespace: {response}"
    );
    assert_eq!(
        response["output"][0]["type"], "message",
        "output: {response}"
    );
    assert_eq!(
        response["output"][0]["role"], "assistant",
        "output role: {response}"
    );
    assert_eq!(
        response["output"][0]["content"][0],
        serde_json::json!({
            "type": "output_text",
            "text": "PONG",
            "annotations": [],
            "logprobs": [],
        }),
        "output text: {response}"
    );
    assert_eq!(response["usage"]["input_tokens"], 3, "usage: {response}");
    assert_eq!(response["usage"]["output_tokens"], 5, "usage: {response}");
    assert_eq!(response["usage"]["total_tokens"], 8, "usage: {response}");

    let seen = provider.requests.lock().expect("provider log");
    assert_eq!(seen.len(), 1, "provider must receive exactly one request");
    let (head, body) = seen[0]
        .split_once("\r\n\r\n")
        .expect("provider request framing");
    assert!(
        head.starts_with("POST /v1/chat/completions HTTP/1.1"),
        "Responses must target the upstream Chat Completions route, got {head}"
    );
    let converted: Value = serde_json::from_str(body).expect("converted Chat request JSON");
    assert_eq!(
        converted,
        serde_json::json!({
            "model": "gpt-4o-mini",
            "messages": [
                {"role": "system", "content": "Be concise."},
                {"role": "user", "content": [{"type": "text", "text": "ping"}]},
            ],
            "max_tokens": 32,
            "temperature": 0.2,
            "top_p": 0.9,
            "stream": false,
        }),
        "unexpected Responses-to-Chat conversion"
    );
    drop(seen);

    let usage = poll_until("Responses usage reaches the broker", || {
        broker
            .published
            .lock()
            .expect("published")
            .iter()
            .find(|(topic, _)| topic == "scootgate/usage")
            .map(|(_, payload)| payload.clone())
    });
    let usage: Value = serde_json::from_slice(&usage).expect("Responses usage JSON");
    assert_eq!(usage["path"], "/v1/responses", "client path: {usage}");
    assert_eq!(usage["prompt_tokens"], 3, "provider usage: {usage}");
    assert_eq!(usage["completion_tokens"], 5, "provider usage: {usage}");
    assert_eq!(
        usage["charge_state"], "provider_reported",
        "charge state: {usage}"
    );
}

#[test]
fn gate_preserves_non_streaming_chat_refusals() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-refusal","object":"chat.completion","created":1784907007,"model":"upstream-chat","choices":[{"index":0,"message":{"role":"assistant","content":null,"refusal":"I cannot help with that."},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":6,"total_tokens":9}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("x-api-key", PRIMARY_KEY),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"unsafe request"}"#,
    )
    .expect("Responses refusal response");
    assert_eq!(status, 200, "valid refusal must not become a 502: {body}");

    let response: Value = serde_json::from_str(&body).expect("Responses refusal JSON");
    assert_eq!(response["output"][0]["content"][0]["type"], "refusal");
    assert_eq!(
        response["output"][0]["content"][0]["refusal"],
        "I cannot help with that."
    );
    assert!(
        response.pointer("/output/0/content/0/text").is_none(),
        "refusal must not be represented as output_text: {response}"
    );
}

#[test]
fn gate_converts_responses_function_tools_and_chat_tool_calls() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-tools","object":"chat.completion","created":1784907002,"model":"upstream-chat","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_weather","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":6,"total_tokens":14}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"gpt-4o-mini","input":"What is the weather?","tools":[{"type":"function","name":"get_weather","description":"Get the weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"],"additionalProperties":false},"strict":true}],"tool_choice":{"type":"function","name":"get_weather"},"parallel_tool_calls":false}"#;
    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("Responses function-call response");
    assert_eq!(status, 200, "function-call conversion failed: {body}");

    let response: Value = serde_json::from_str(&body).expect("Responses function-call JSON");
    assert_eq!(
        response["output"],
        serde_json::json!([{
            "id": "fc_weather",
            "type": "function_call",
            "status": "completed",
            "call_id": "call_weather",
            "name": "get_weather",
            "arguments": "{\"city\":\"Paris\"}",
        }]),
        "Chat tool calls must become Responses function_call items: {response}"
    );
    assert_eq!(
        response["parallel_tool_calls"], false,
        "request option must survive in the Responses envelope"
    );

    let seen = provider.requests.lock().expect("provider log");
    assert_eq!(seen.len(), 1, "provider request count");
    let (_, body) = seen[0]
        .split_once("\r\n\r\n")
        .expect("provider request framing");
    let converted: Value = serde_json::from_str(body).expect("converted tool request JSON");
    assert_eq!(
        converted["tools"],
        serde_json::json!([{
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "Get the weather",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"],
                    "additionalProperties": false,
                },
                "strict": true,
            },
        }]),
        "Responses function definitions must use the Chat tools envelope"
    );
    assert_eq!(
        converted["tool_choice"],
        serde_json::json!({
            "type": "function",
            "function": {"name": "get_weather"},
        }),
        "specific function choice must use the Chat shape"
    );
    assert_eq!(converted["parallel_tool_calls"], false);
}

#[test]
fn gate_converts_responses_function_call_history_into_chat_messages() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-followup","object":"chat.completion","created":1784907003,"model":"upstream-chat","choices":[{"index":0,"message":{"role":"assistant","content":"It is 18 C."},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"gpt-4o-mini","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"Weather in Paris?"}]},{"type":"function_call","id":"fc_previous","call_id":"call_previous","name":"get_weather","arguments":"{\"city\":\"Paris\"}"},{"type":"function_call_output","call_id":"call_previous","output":"{\"temperature_c\":18}"}]}"#;
    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("Responses function history response");
    assert_eq!(status, 200, "function history conversion failed: {body}");

    let seen = provider.requests.lock().expect("provider log");
    assert_eq!(seen.len(), 1, "provider request count");
    let (_, body) = seen[0]
        .split_once("\r\n\r\n")
        .expect("provider request framing");
    let converted: Value = serde_json::from_str(body).expect("converted history request JSON");
    assert_eq!(
        converted["messages"],
        serde_json::json!([
            {
                "role": "user",
                "content": [{"type": "text", "text": "Weather in Paris?"}],
            },
            {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_previous",
                    "type": "function",
                    "function": {
                        "name": "get_weather",
                        "arguments": "{\"city\":\"Paris\"}",
                    },
                }],
            },
            {
                "role": "tool",
                "tool_call_id": "call_previous",
                "content": "{\"temperature_c\":18}",
            },
        ]),
        "Responses function history must become ordered Chat messages"
    );
}

#[test]
fn gate_rejects_unconvertible_responses_fields_before_egress() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-must-not-run"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"continue","previous_response_id":"resp_previous"}"#,
    )
    .expect("unsupported Responses request");
    assert_eq!(status, 400, "unsupported field must be rejected: {body}");
    let error: Value = serde_json::from_str(&body).expect("OpenAI error JSON");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(error["error"]["param"], "previous_response_id");
    assert_eq!(error["error"]["code"], "unsupported_parameter");
    assert!(
        error["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("cannot be converted")),
        "error must explain the adapter boundary: {error}"
    );
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        provider.requests.lock().expect("provider log").is_empty(),
        "rejected fields must never reach a provider"
    );
    assert!(
        proxy.connects.lock().expect("proxy log").is_empty(),
        "rejected fields must never open an egress tunnel"
    );
}

#[test]
fn gate_rejects_invalid_responses_state_fields_before_egress() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-must-not-run"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    for (param, request_body) in [
        (
            "store",
            r#"{"model":"gpt-4o-mini","input":"continue","store":1}"#,
        ),
        (
            "truncation",
            r#"{"model":"gpt-4o-mini","input":"continue","truncation":1}"#,
        ),
    ] {
        let (status, body) = post_json(
            gate.api_addr,
            "/v1/responses",
            &[
                ("x-api-key", PRIMARY_KEY),
                ("content-type", "application/json"),
            ],
            request_body,
        )
        .expect("invalid Responses state field");
        assert_eq!(
            status, 400,
            "{param} must be rejected before egress: {body}"
        );
        let error: Value = serde_json::from_str(&body).expect("OpenAI error JSON");
        assert_eq!(error["error"]["param"], param);
        assert_eq!(error["error"]["code"], "unsupported_parameter");
    }

    std::thread::sleep(Duration::from_millis(100));
    assert!(
        provider.requests.lock().expect("provider log").is_empty(),
        "invalid state fields must never reach a provider"
    );
    assert!(
        proxy.connects.lock().expect("proxy log").is_empty(),
        "invalid state fields must never open an egress tunnel"
    );
}

#[test]
fn gate_rejects_invalid_responses_option_types_before_egress() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-must-not-run"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    for (param, request_body) in [
        (
            "stream",
            r#"{"model":"gpt-4o-mini","input":"continue","stream":"yes"}"#,
        ),
        (
            "parallel_tool_calls",
            r#"{"model":"gpt-4o-mini","input":"continue","parallel_tool_calls":1}"#,
        ),
        (
            "metadata",
            r#"{"model":"gpt-4o-mini","input":"continue","metadata":[]}"#,
        ),
        (
            "max_output_tokens",
            r#"{"model":"gpt-4o-mini","input":"continue","max_output_tokens":"32"}"#,
        ),
        (
            "temperature",
            r#"{"model":"gpt-4o-mini","input":"continue","temperature":"cold"}"#,
        ),
        (
            "top_p",
            r#"{"model":"gpt-4o-mini","input":"continue","top_p":false}"#,
        ),
        (
            "stream_options",
            r#"{"model":"gpt-4o-mini","input":"continue","stream_options":[]}"#,
        ),
    ] {
        let (status, body) = post_json(
            gate.api_addr,
            "/v1/responses",
            &[
                ("x-api-key", PRIMARY_KEY),
                ("content-type", "application/json"),
            ],
            request_body,
        )
        .expect("invalid Responses option type");
        assert_eq!(
            status, 400,
            "{param} must be rejected before egress: {body}"
        );
        let error: Value = serde_json::from_str(&body).expect("OpenAI error JSON");
        assert_eq!(error["error"]["param"], param);
        assert_eq!(error["error"]["code"], "unsupported_parameter");
    }

    std::thread::sleep(Duration::from_millis(100));
    assert!(
        provider.requests.lock().expect("provider log").is_empty(),
        "invalid option types must never reach a provider"
    );
    assert!(
        proxy.connects.lock().expect("proxy log").is_empty(),
        "invalid option types must never open an egress tunnel"
    );
}

#[test]
fn gate_authorizes_responses_requests_before_running_the_adapter() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-must-not-run"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");
    let request_body = r#"{"model":"gpt-4o-mini","input":"hi"}"#;

    let (missing_status, _) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[("content-type", "application/json")],
        request_body,
    )
    .expect("missing-key Responses response");
    assert_eq!(missing_status, 401);
    let (revoked_status, _) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {REVOKED_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("revoked-key Responses response");
    assert_eq!(revoked_status, 401);

    std::thread::sleep(Duration::from_millis(100));
    assert!(
        provider.requests.lock().expect("provider log").is_empty()
            && proxy.connects.lock().expect("proxy log").is_empty(),
        "unauthorized Responses requests must be rejected before conversion and egress"
    );
}

#[test]
fn gate_keeps_the_responses_adapter_disabled_by_default() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-must-not-run"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"hi"}"#,
    )
    .expect("disabled Responses route");
    assert_eq!(status, 404, "adapter must require explicit opt-in: {body}");
    assert!(
        provider.requests.lock().expect("provider log").is_empty()
            && proxy.connects.lock().expect("proxy log").is_empty(),
        "the disabled adapter must not open egress"
    );
}

#[test]
fn gate_fails_closed_and_recovers_responses_requests_with_the_egress_proxy() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-recovered","object":"chat.completion","created":1784907005,"model":"upstream-chat","choices":[{"index":0,"message":{"role":"assistant","content":"PONG"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}"#,
    });
    let proxy = spawn_connect_proxy();
    proxy.failing.store(true, Ordering::SeqCst);
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");
    let request_body = r#"{"model":"gpt-4o-mini","input":"ping"}"#;
    let headers = [
        ("authorization", format!("Bearer {PRIMARY_KEY}")),
        ("content-type", "application/json".to_string()),
    ];
    let header_refs: Vec<(&str, &str)> = headers
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect();

    let (failed_status, failed_body) =
        post_json(gate.api_addr, "/v1/responses", &header_refs, request_body)
            .expect("Responses proxy failure");
    assert_eq!(
        failed_status, 502,
        "the adapter must never bypass a failed proxy: {failed_body}"
    );
    assert!(
        provider.requests.lock().expect("provider log").is_empty(),
        "a failed CONNECT must not reach the provider"
    );

    proxy.failing.store(false, Ordering::SeqCst);
    let (recovered_status, recovered_body) =
        post_json(gate.api_addr, "/v1/responses", &header_refs, request_body)
            .expect("Responses proxy recovery");
    assert_eq!(
        recovered_status, 200,
        "adapter must recover after the mandatory proxy returns: {recovered_body}"
    );
    let recovered: Value = serde_json::from_str(&recovered_body).expect("recovered Responses JSON");
    assert_eq!(recovered["output"][0]["content"][0]["text"], "PONG");
    assert_eq!(
        provider.requests.lock().expect("provider log").len(),
        1,
        "only the post-recovery request may reach the provider"
    );
}

/// Ollama ships an OpenAI-compatible `POST /v1/chat/completions` surface
/// (see the upstream `docs/openai.md`), so a self-hosted Ollama daemon is
/// just another `openai_compatible` backend in `[backends]` -- no ScootGate
/// code change, no new provider kind. The response body below is a verbatim
/// capture from a real local `ollama serve` + `qwen2.5:0.5b` chat completion,
/// including Ollama-only fields (`system_fingerprint`, its particular
/// `usage` shape)
/// that a plain OpenAI response would not carry, to prove the ScootGate relays
/// bytes rather than assuming a literal OpenAI-only schema.
#[test]
fn gate_relays_ollama_openai_compatible_chat_completion_verbatim() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-714","object":"chat.completion","created":1783952021,"model":"qwen2.5:0.5b","system_fingerprint":"fp_ollama","choices":[{"index":0,"message":{"role":"assistant","content":"PONG!"},"finish_reason":"stop"}],"usage":{"prompt_tokens":36,"completion_tokens":4,"total_tokens":40}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"qwen2.5:0.5b","messages":[{"role":"user","content":"Reply with exactly the word: pong"}],"stream":false}"#;
    let (status, body) = post_json(
        gate.api_addr,
        "/v1/chat/completions",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    )
    .expect("ollama relay response");
    assert_eq!(status, 200, "provider 200 must be relayed, got {body}");
    assert!(
        body.contains(r#""content":"PONG!""#) && body.contains(r#""model":"qwen2.5:0.5b""#),
        "Ollama-shaped body must be relayed verbatim, including non-OpenAI fields, got {body}"
    );

    let connect_head = proxy.connects.lock().expect("proxy log").join("\n");
    assert!(
        connect_head.contains(&format!("CONNECT {} HTTP/1.1", provider.addr)),
        "the Ollama backend must only be reached through the mandatory egress tunnel, got {connect_head}"
    );

    let seen = provider.requests.lock().expect("provider log").join("\n");
    assert!(
        seen.starts_with("POST /v1/chat/completions HTTP/1.1"),
        "Ollama's OpenAI-compatible route must receive the request, got {seen}"
    );
    assert!(
        seen.to_lowercase()
            .contains(&format!("authorization: bearer {OPENAI_PROVIDER_KEY}").to_lowercase()),
        "provider must see the configured provider key, not the client key, got {seen}"
    );
    assert!(
        !seen.contains(PRIMARY_KEY),
        "the client ScootGate API key must never reach the Ollama backend, got {seen}"
    );
    assert!(
        seen.ends_with(request_body),
        "request body must reach Ollama verbatim, got {seen}"
    );
}

/// Complements the OpenAI happy-path test above with Ollama's streaming
/// mode: `stream: true` yields the same `data: {...}\n\n` ... `data:
/// [DONE]\n\n` SSE shape as OpenAI, but the provider ends the stream itself
/// instead of being held open by the client. This is also the first test
/// to exercise SSE over the `/v1/chat/completions` (OpenAI) route rather
/// than `/v1/messages` (Anthropic) -- the two routes share one relay path,
/// and both a client-driven cancel (tested above via `SseThenHold`) and a
/// provider-driven natural completion (tested here) must both propagate
/// cleanly.
#[test]
fn gate_streams_ollama_openai_compatible_sse_to_completion() {
    let provider = spawn_provider(ProviderScript::SseSequence {
        events: &[
            r#"{"id":"chatcmpl-907","object":"chat.completion.chunk","model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{"role":"assistant","content":"Sure"},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-907","object":"chat.completion.chunk","model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-907","object":"chat.completion.chunk","model":"qwen2.5:0.5b","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
        ],
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body =
        r#"{"model":"qwen2.5:0.5b","messages":[{"role":"user","content":"hi"}],"stream":true}"#;
    let mut stream = open_post(
        gate.api_addr,
        "/v1/chat/completions",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    );
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set stream read timeout");

    // The provider paces its writes 120ms apart and only closes after the
    // third event; observing the first chunk well inside that budget
    // proves the ScootGate relays incrementally instead of buffering the SSE
    // body until the provider closes.
    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    let first_chunk_deadline = Instant::now() + Duration::from_millis(300);
    while !String::from_utf8_lossy(&received).contains(r#""content":"Sure"#) {
        assert!(
            Instant::now() < first_chunk_deadline,
            "first SSE chunk was not relayed incrementally, got {:?}",
            String::from_utf8_lossy(&received)
        );
        let n = stream.read(&mut chunk).expect("read SSE stream");
        assert!(n > 0, "stream closed before the first chunk arrived");
        received.extend_from_slice(&chunk[..n]);
    }

    // The provider ends its own stream (no client cancel needed here);
    // drain to EOF and make sure every scripted event made it through.
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => received.extend_from_slice(&chunk[..n]),
            Err(error) => panic!("read remaining SSE stream: {error}"),
        }
    }

    let text = String::from_utf8_lossy(&received);
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "SSE response must relay provider status, got {text}"
    );
    assert!(
        text.to_lowercase()
            .contains("content-type: text/event-stream"),
        "SSE content type must be relayed, got {text}"
    );
    assert!(
        text.contains(r#""content":"Sure"#) && text.contains(r#""finish_reason":"stop"#),
        "every scripted SSE chunk must be relayed in order, got {text}"
    );
    assert!(
        text.trim_end().ends_with("data: [DONE]"),
        "the provider's own stream end must reach the client verbatim, got {text}"
    );

    let seen = provider.requests.lock().expect("provider log").join("\n");
    assert!(
        seen.contains(r#""stream":true"#),
        "provider must see the client's stream:true request, got {seen}"
    );
}

#[test]
fn gate_converts_chunked_chat_sse_into_responses_events_incrementally() {
    let provider = spawn_provider(ProviderScript::ChunkedSseSequence {
        events: &[
            r#"{"id":"chatcmpl-stream","object":"chat.completion.chunk","created":1784907001,"model":"upstream-chat","choices":[{"index":0,"delta":{"role":"assistant","content":"Sure"},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-stream","object":"chat.completion.chunk","created":1784907001,"model":"upstream-chat","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-stream","object":"chat.completion.chunk","created":1784907001,"model":"upstream-chat","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}"#,
        ],
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"gpt-4o-mini","input":"hi","stream":true}"#;
    let mut stream = open_post(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        request_body,
    );
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set stream read timeout");

    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    let first_delta_deadline = Instant::now() + Duration::from_millis(300);
    while !String::from_utf8_lossy(&received).contains(r#""delta":"Sure""#) {
        assert!(
            Instant::now() < first_delta_deadline,
            "first converted delta was not streamed incrementally: {}",
            String::from_utf8_lossy(&received)
        );
        let n = stream.read(&mut chunk).expect("read converted SSE");
        assert!(n > 0, "converted stream closed before the first delta");
        received.extend_from_slice(&chunk[..n]);
    }
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => received.extend_from_slice(&chunk[..n]),
            Err(error) => panic!("read remaining converted SSE: {error}"),
        }
    }

    let text = String::from_utf8(received).expect("converted SSE is UTF-8");
    assert!(
        text.starts_with("HTTP/1.1 200")
            && text
                .to_ascii_lowercase()
                .contains("content-type: text/event-stream"),
        "Responses SSE headers: {text}"
    );
    let expected_events = [
        "response.created",
        "response.in_progress",
        "response.output_item.added",
        "response.content_part.added",
        "response.output_text.delta",
        "response.output_text.done",
        "response.content_part.done",
        "response.output_item.done",
        "response.completed",
    ];
    let mut cursor = 0;
    for event in expected_events {
        let offset = text[cursor..]
            .find(&format!("event: {event}\n"))
            .unwrap_or_else(|| panic!("missing or out-of-order {event} event: {text}"));
        cursor += offset;
    }
    assert!(
        text.contains(r#""delta":"Sure""#)
            && text.contains(r#""delta":"!""#)
            && text.contains(r#""text":"Sure!""#),
        "converted text deltas and terminal value: {text}"
    );
    assert!(
        text.contains(r#""input_tokens":2"#)
            && text.contains(r#""output_tokens":2"#)
            && text.contains(r#""total_tokens":4"#),
        "completed event must carry mapped provider usage: {text}"
    );
    assert!(
        !text.contains("chat.completion.chunk") && !text.contains("data: [DONE]"),
        "Chat wire details must not leak through the Responses stream: {text}"
    );

    let seen = provider.requests.lock().expect("provider log").join("\n");
    assert!(
        seen.starts_with("POST /v1/chat/completions HTTP/1.1") && seen.contains(r#""stream":true"#),
        "the adapter must request an upstream Chat Completions stream: {seen}"
    );
}

#[test]
fn gate_returns_bad_gateway_before_committing_an_invalid_responses_stream() {
    let provider = spawn_provider(ProviderScript::ChatSseRaw {
        body: "data: not-json\n\n",
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("x-api-key", PRIMARY_KEY),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"hi","stream":true}"#,
    )
    .expect("invalid upstream Responses stream");

    assert_eq!(
        status, 502,
        "invalid first SSE event must fail before 200: {body}"
    );
    assert_eq!(body, r#"{"status":"bad_gateway"}"#);
}

#[test]
fn gate_never_completes_a_truncated_responses_stream() {
    let provider = spawn_provider(ProviderScript::ChatSseRaw {
        body: concat!(
            "data: {\"id\":\"chatcmpl-truncated\",\"object\":\"chat.completion.chunk\",\"created\":1784907008,\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: {\"id\":\"chatcmpl-truncated\""
        ),
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/responses",
        &[
            ("x-api-key", PRIMARY_KEY),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"hi","stream":true}"#,
    )
    .expect("truncated upstream Responses stream");

    assert_eq!(
        status, 200,
        "the first valid event commits the SSE response"
    );
    assert!(
        body.contains(r#""delta":"partial""#),
        "the valid prefix must remain incremental: {body}"
    );
    assert!(
        !body.contains("event: response.completed\n"),
        "truncated upstream data must never produce response.completed: {body}"
    );
}

#[test]
fn gate_converts_streaming_chat_tool_calls_into_responses_function_events() {
    let provider = spawn_provider(ProviderScript::ChunkedSseSequence {
        events: &[
            r#"{"id":"chatcmpl-stream-tools","object":"chat.completion.chunk","created":1784907004,"model":"upstream-chat","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_weather","type":"function","function":{"name":"get_weather","arguments":""}}]},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-stream-tools","object":"chat.completion.chunk","created":1784907004,"model":"upstream-chat","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"city\":"}}]},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-stream-tools","object":"chat.completion.chunk","created":1784907004,"model":"upstream-chat","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"Paris\"}"}}]},"finish_reason":null}]}"#,
            r#"{"id":"chatcmpl-stream-tools","object":"chat.completion.chunk","created":1784907004,"model":"upstream-chat","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":6,"total_tokens":14}}"#,
        ],
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let mut stream = open_post(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"Weather?","tools":[{"type":"function","name":"get_weather","parameters":{"type":"object"},"strict":false}],"stream":true}"#,
    );
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set stream read timeout");
    let mut received = Vec::new();
    stream
        .read_to_end(&mut received)
        .expect("read function-call SSE");
    let text = String::from_utf8(received).expect("function-call SSE is UTF-8");

    let expected_events = [
        "response.created",
        "response.in_progress",
        "response.output_item.added",
        "response.function_call_arguments.delta",
        "response.function_call_arguments.done",
        "response.output_item.done",
        "response.completed",
    ];
    let mut cursor = 0;
    for event in expected_events {
        let offset = text[cursor..]
            .find(&format!("event: {event}\n"))
            .unwrap_or_else(|| panic!("missing or out-of-order {event} event: {text}"));
        cursor += offset;
    }
    assert!(
        text.contains(r#""delta":"{\"city\":"#)
            && text.contains(r#""delta":"\"Paris\"}"#)
            && text.contains(r#""arguments":"{\"city\":\"Paris\"}"#),
        "function argument deltas must be accumulated into the terminal item: {text}"
    );
    assert!(
        text.contains(r#""call_id":"call_weather""#)
            && text.contains(r#""name":"get_weather""#)
            && text.contains(r#""id":"fc_weather""#),
        "function call identity must be stable across stream events: {text}"
    );
    assert!(
        !text.contains("response.content_part")
            && !text.contains("response.output_text")
            && !text.contains("chat.completion.chunk"),
        "a pure function call must not emit text-content events or Chat wire objects: {text}"
    );
}

#[test]
fn gate_propagates_responses_stream_cancellation_to_the_chat_provider() {
    let provider = spawn_provider(ProviderScript::ChatSseThenHold);
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        responses_to_chat_completions: true,
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let mut stream = open_post(
        gate.api_addr,
        "/v1/responses",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","input":"write forever","stream":true}"#,
    );
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set stream read timeout");
    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    while !String::from_utf8_lossy(&received).contains(r#""delta":"partial""#) {
        let read = stream.read(&mut chunk).expect("read converted stream");
        assert!(read > 0, "stream ended before the converted delta");
        received.extend_from_slice(&chunk[..read]);
    }
    drop(stream);

    poll_until("Responses cancellation reaches Chat provider", || {
        provider.cancelled.load(Ordering::SeqCst).then_some(())
    });
}

#[test]
fn gate_streams_anthropic_sse_incrementally_and_propagates_client_cancel() {
    let provider = spawn_provider(ProviderScript::SseThenHold);
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        anthropic_upstream: format!("http://{}", provider.addr),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"claude-3-5-haiku-latest","max_tokens":16,"messages":[{"role":"user","content":"hi"}],"stream":true}"#;
    let mut stream = open_post(
        gate.api_addr,
        "/v1/messages",
        &[
            ("x-api-key", PRIMARY_KEY),
            ("anthropic-version", "2023-06-01"),
            ("content-type", "application/json"),
        ],
        request_body,
    );

    // The provider holds the stream open after the first event, so receiving
    // it proves incremental relay rather than buffer-until-EOF.
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set stream read timeout");
    let mut received = Vec::new();
    let mut chunk = [0u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !String::from_utf8_lossy(&received).contains("event: message_start") {
        assert!(
            Instant::now() < deadline,
            "first SSE event was not relayed incrementally, got {:?}",
            String::from_utf8_lossy(&received)
        );
        let n = stream.read(&mut chunk).expect("read SSE stream");
        assert!(n > 0, "stream closed before the first SSE event arrived");
        received.extend_from_slice(&chunk[..n]);
    }
    let text = String::from_utf8_lossy(&received);
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "SSE response must relay provider status, got {text}"
    );
    assert!(
        text.to_lowercase()
            .contains("content-type: text/event-stream"),
        "SSE content type must be relayed, got {text}"
    );

    // Cancel mid-stream: dropping the client connection must tear down the
    // provider tunnel instead of retaining it.
    drop(stream);
    poll_until("provider observes the client cancel", || {
        provider.cancelled.load(Ordering::SeqCst).then_some(())
    });

    let seen = provider.requests.lock().expect("provider log").join("\n");
    let seen_lower = seen.to_lowercase();
    assert!(
        seen.starts_with("POST /v1/messages HTTP/1.1"),
        "provider must see the Messages request, got {seen}"
    );
    assert!(
        seen_lower.contains(&format!("x-api-key: {ANTHROPIC_PROVIDER_KEY}").to_lowercase()),
        "provider must see the configured provider key, got {seen}"
    );
    assert!(
        seen_lower.contains("anthropic-version: 2023-06-01"),
        "anthropic-version must be relayed, got {seen}"
    );
    assert!(
        !seen.contains(PRIMARY_KEY),
        "the client API key must never reach the provider, got {seen}"
    );
}

#[test]
fn gate_maps_unreachable_egress_to_bad_gateway_without_direct_fallback() {
    let gate = spawn_gate();
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_json(
        gate.api_addr,
        "/v1/chat/completions",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","messages":[]}"#,
    )
    .expect("bad gateway response");
    assert_eq!(status, 502, "dead egress must map to 502, got {body}");
    assert_eq!(body, r#"{"status":"bad_gateway"}"#);

    let unknown = post_json(
        gate.api_addr,
        "/v1/unknown",
        &[("authorization", &format!("Bearer {PRIMARY_KEY}"))],
        "{}",
    )
    .expect("unknown route response");
    assert_eq!(unknown.0, 404, "non-provider routes stay stable 404");
}

#[test]
fn gate_fails_startup_if_either_listener_cannot_bind() {
    let occupied_api = TcpListener::bind("127.0.0.1:0").expect("occupy API port");
    let mut gate = spawn_gate_for_failure(
        occupied_api.local_addr().expect("API address"),
        loopback_ephemeral(),
    );
    let status = wait_for_exit(&mut gate.child);
    assert!(
        !status.success(),
        "occupied API listener must fail startup, got {status:?}"
    );
    drop(occupied_api);

    let occupied_health = TcpListener::bind("127.0.0.1:0").expect("occupy health port");
    let mut gate = spawn_gate_for_failure(
        loopback_ephemeral(),
        occupied_health.local_addr().expect("health address"),
    );
    let status = wait_for_exit(&mut gate.child);
    assert!(
        !status.success(),
        "occupied health listener must fail startup, got {status:?}"
    );
}

#[test]
fn gate_bounds_slow_request_heads_and_in_flight_requests() {
    // 15s head budget: the permit-bounding probe below runs ~150ms in, so
    // even a heavily saturated machine cannot release a permit early via the
    // head deadline; the deadline-close assertion at the end waits it out.
    let gate = spawn_gate_with_limits(2, 15_000);
    let mut first = open_partial_request(gate.api_addr);
    let mut second = open_partial_request(gate.api_addr);
    std::thread::sleep(Duration::from_millis(100));

    let mut queued = TcpStream::connect(gate.api_addr).expect("connect queued request");
    queued
        .write_all(b"GET /queued HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write queued request");
    queued
        .set_read_timeout(Some(Duration::from_millis(150)))
        .expect("set short read timeout");
    let mut byte = [0u8; 1];
    match queued.read(&mut byte) {
        Err(blocked) => assert!(
            matches!(
                blocked.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ),
            "unexpected queued read error: {blocked}"
        ),
        Ok(n) => {
            // Diagnostic path: something answered while both permits should
            // still be held. Read what arrived so the failure explains itself.
            let mut rest = Vec::new();
            queued
                .set_read_timeout(Some(Duration::from_millis(500)))
                .ok();
            let _ = queued.read_to_end(&mut rest);
            let mut seen = byte[..n].to_vec();
            seen.extend_from_slice(&rest);
            let probe = |name: &str, stream: &mut TcpStream| {
                stream
                    .set_read_timeout(Some(Duration::from_millis(200)))
                    .ok();
                let mut data = Vec::new();
                let outcome = stream.read_to_end(&mut data);
                format!(
                    "{name}: read={outcome:?} data={:?}",
                    String::from_utf8_lossy(&data)
                )
            };
            let first_state = probe("first", &mut first);
            let second_state = probe("second", &mut second);
            let config = std::fs::read_to_string(gate.workdir.join("scootgate.toml"))
                .unwrap_or_else(|error| format!("<unreadable: {error}>"));
            let server_section: String = config
                .lines()
                .filter(|line| {
                    line.starts_with('[')
                        || line.starts_with("max_concurrent_requests")
                        || line.starts_with("request_head_timeout_ms")
                })
                .collect::<Vec<_>>()
                .join(" | ");
            panic!(
                "third request must wait for a permit, got: {:?}; {first_state}; {second_state}; {server_section}",
                String::from_utf8_lossy(&seen)
            );
        }
    }

    first.shutdown(std::net::Shutdown::Both).ok();
    drop(first);
    queued
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set response timeout");
    let mut response = Vec::new();
    queued
        .read_to_end(&mut response)
        .expect("read queued response after permit release");
    assert!(
        String::from_utf8(response)
            .expect("UTF-8 response")
            .starts_with("HTTP/1.1 401"),
        "queued request did not reach the API handler"
    );

    second
        .set_read_timeout(Some(Duration::from_secs(25)))
        .expect("set slow-client timeout");
    let mut byte = [0u8; 1];
    let closed = second.read(&mut byte);
    let closed_after_deadline = match &closed {
        Ok(0) => true,
        Err(error) => matches!(
            error.kind(),
            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
        ),
        _ => false,
    };
    assert!(
        closed_after_deadline,
        "slow request head was not closed after its deadline: {closed:?}"
    );
}

#[cfg(unix)]
#[test]
fn gate_exits_cleanly_on_sigterm() {
    let mut gate = spawn_gate();
    wait_for_response(gate.health_addr, "/readyz");

    send_signal(gate.child.id(), "TERM");
    let status = wait_for_exit(&mut gate.child);

    assert!(
        status.success(),
        "scootgate must exit cleanly on SIGTERM, got {status:?}"
    );
}

struct GateOptions {
    seed_cache: bool,
    snapshot_url: String,
    poll_interval_secs: u64,
    max_concurrent_requests: usize,
    request_head_timeout_ms: u64,
    egress_addr: String,
    openai_upstream: String,
    anthropic_upstream: String,
    mqtt_broker: String,
    /// Explicit opt-in for the Responses API to Chat Completions adapter.
    responses_to_chat_completions: bool,
    /// When set, replaces the default `[routing]`/`[credentials]`/
    /// `[backends]`/`[models]` block verbatim so tests can shape their own
    /// backend topology. Credentials may reference `OPENAI_KEY_ENV`.
    routing_toml: Option<String>,
    /// When set, replaces the default per-test `[usage]` outbox block.
    usage_toml: Option<String>,
    /// Terminate TLS natively on the API listener with the shared test
    /// certificate.
    tls: bool,
}

impl Default for GateOptions {
    fn default() -> Self {
        GateOptions {
            seed_cache: true,
            snapshot_url: "http://127.0.0.1:1/auth-snapshot".to_string(),
            poll_interval_secs: 300,
            max_concurrent_requests: 1024,
            request_head_timeout_ms: 5_000,
            // Dead loopback endpoints: tests that exercise the data path
            // override these with live fakes; everything else must fail
            // closed rather than fall back to a direct connection.
            egress_addr: "127.0.0.1:1".to_string(),
            openai_upstream: "http://127.0.0.1:1".to_string(),
            anthropic_upstream: "http://127.0.0.1:1".to_string(),
            mqtt_broker: "127.0.0.1:1".to_string(),
            responses_to_chat_completions: false,
            routing_toml: None,
            usage_toml: None,
            tls: false,
        }
    }
}

fn spawn_gate() -> GateProcess {
    spawn_gate_with(GateOptions::default())
}

fn spawn_gate_with_limits(
    max_concurrent_requests: usize,
    request_head_timeout_ms: u64,
) -> GateProcess {
    spawn_gate_with(GateOptions {
        max_concurrent_requests,
        request_head_timeout_ms,
        ..GateOptions::default()
    })
}

fn spawn_gate_with(options: GateOptions) -> GateProcess {
    let workdir = create_workdir();
    if options.seed_cache {
        std::fs::write(
            workdir.join("auth-cache.json"),
            auth_snapshot_json(
                1,
                &[
                    (PRIMARY_KEY_SHA256, "active"),
                    (REVOKED_KEY_SHA256, "revoked"),
                ],
            ),
        )
        .expect("seed auth snapshot cache");
    }
    let config_path = write_gate_config(
        &workdir,
        loopback_ephemeral(),
        loopback_ephemeral(),
        &options,
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_scootgate"))
        .arg("-c")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .env_remove("RUST_LOG")
        .env(OPENAI_KEY_ENV, OPENAI_PROVIDER_KEY)
        .env(ROUTING_TOKEN_ENV, SERVICE_TOKEN)
        .spawn()
        .expect("spawn scootgate");
    let stdout = child.stdout.take().expect("capture scootgate stdout");
    let (api_addr, health_addr) = match wait_for_bound_addresses(stdout) {
        Ok(addresses) => addresses,
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            panic!("scootgate did not report bound listeners: {error}");
        }
    };

    GateProcess {
        child,
        api_addr,
        health_addr,
        workdir,
    }
}

fn spawn_gate_for_failure(api_addr: SocketAddr, health_addr: SocketAddr) -> GateProcess {
    let workdir = create_workdir();
    let options = GateOptions {
        max_concurrent_requests: 8,
        request_head_timeout_ms: 500,
        ..GateOptions::default()
    };
    let config_path = write_gate_config(&workdir, api_addr, health_addr, &options);
    let child = Command::new(env!("CARGO_BIN_EXE_scootgate"))
        .arg("-c")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_remove("RUST_LOG")
        .env(OPENAI_KEY_ENV, OPENAI_PROVIDER_KEY)
        .spawn()
        .expect("spawn scootgate");

    GateProcess {
        child,
        api_addr,
        health_addr,
        workdir,
    }
}

fn create_workdir() -> PathBuf {
    // Nanosecond timestamps alone can collide when the parallel test
    // harness spawns many gates in the same clock tick, which would let
    // two tests share (and clobber) one config directory.
    static NEXT_WORKDIR: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = NEXT_WORKDIR.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let workdir = std::env::temp_dir().join(format!(
        "scootgate-it-{}-{}-{}",
        std::process::id(),
        sequence,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir(&workdir).expect("create ScootGate test directory");
    workdir
}

fn write_gate_config(
    workdir: &Path,
    api_addr: SocketAddr,
    health_addr: SocketAddr,
    options: &GateOptions,
) -> PathBuf {
    let config_path = workdir.join("scootgate.toml");
    let cache_path = workdir.join("auth-cache.json");
    // The Anthropic credential exercises the file source; the OpenAI one the
    // env source (injected when the gate process is spawned).
    let anthropic_key_path = workdir.join("anthropic.key");
    std::fs::write(&anthropic_key_path, format!("{ANTHROPIC_PROVIDER_KEY}\n"))
        .expect("write anthropic credential file");
    let tls_section = if options.tls {
        let cert_path = workdir.join("gate-cert.pem");
        let key_path = workdir.join("gate-key.pem");
        std::fs::write(&cert_path, common::TEST_CERT).expect("write gate TLS cert");
        std::fs::write(&key_path, common::TEST_KEY).expect("write gate TLS key");
        format!(
            "[server.tls]\ncert = \"{}\"\nkey = \"{}\"\n",
            cert_path.display(),
            key_path.display()
        )
    } else {
        String::new()
    };
    let routing_toml = options.routing_toml.clone().unwrap_or_else(|| {
        format!(
            r#"[credentials.openai-cred]
env = "{OPENAI_KEY_ENV}"

[credentials.anthropic-cred]
file = "{anthropic_key_path}"

[backends.openai-primary]
protocol = "openai_compatible"
upstream = "{openai_upstream}"
credential_ref = "openai-cred"

[backends.anthropic-primary]
protocol = "anthropic_messages"
upstream = "{anthropic_upstream}"
credential_ref = "anthropic-cred"

[models.gpt-4o-mini]
protocol = "openai_compatible"
targets = [{{ backend = "openai-primary", model = "gpt-4o-mini" }}]

[models."qwen2.5:0.5b"]
protocol = "openai_compatible"
targets = [{{ backend = "openai-primary", model = "qwen2.5:0.5b" }}]

[models.claude-3-5-haiku-latest]
protocol = "anthropic_messages"
targets = [{{ backend = "anthropic-primary", model = "claude-3-5-haiku-latest" }}]
"#,
            anthropic_key_path = anthropic_key_path.display(),
            openai_upstream = options.openai_upstream,
            anthropic_upstream = options.anthropic_upstream,
        )
    });
    let usage_toml = options.usage_toml.clone().unwrap_or_else(|| {
        format!(
            "[usage]\noutbox_path = \"{}\"\nflush_interval_ms = 10\n",
            workdir.join("usage-outbox").display()
        )
    });
    let responses_adapter_section = if options.responses_to_chat_completions {
        "[api]\nresponses_to_chat_completions = true\n"
    } else {
        ""
    };
    std::fs::write(
        &config_path,
        format!(
            r#"instance_id = "gate-it"

[server]
listen = "{api_addr}"
max_concurrent_requests = {max_concurrent_requests}
request_head_timeout_ms = {request_head_timeout_ms}

{tls_section}
[health]
listen = "{health_addr}"
max_concurrent_requests = 8
request_head_timeout_ms = {request_head_timeout_ms}

[auth]
snapshot_url = "{snapshot_url}"
token = "{SERVICE_TOKEN}"
cache_path = "{cache_path}"
poll_interval_secs = {poll_interval_secs}

# Dead loopback proxy by default: provider routes must fail rather than
# fall back to a direct connection.
[egress]
kind = "http_connect"
addr = "{egress_addr}"
username = "{EGRESS_USERNAME}"
password = "{EGRESS_PASSWORD}"

{routing_toml}
{usage_toml}
{responses_adapter_section}
[mqtt]
broker = "mqtt://{mqtt_broker}"

[shutdown]
grace_period_secs = 1

[log]
level = "info"
"#,
            max_concurrent_requests = options.max_concurrent_requests,
            request_head_timeout_ms = options.request_head_timeout_ms,
            snapshot_url = options.snapshot_url,
            cache_path = cache_path.display(),
            poll_interval_secs = options.poll_interval_secs,
            mqtt_broker = options.mqtt_broker,
            egress_addr = options.egress_addr,
        ),
    )
    .expect("write ScootGate config");
    config_path
}

fn auth_snapshot_json(version: u64, keys: &[(&str, &str)]) -> String {
    let entries: Vec<String> = keys
        .iter()
        .enumerate()
        .map(|(index, (digest, status))| {
            format!(
                r#"{{"key_id":"key-{index}","tenant_id":"tenant-{index}","key_sha256":"{digest}","status":"{status}"}}"#
            )
        })
        .collect();
    format!(r#"{{"version":{version},"keys":[{}]}}"#, entries.join(","))
}

/// Minimal fake control plane: serves each queued snapshot in order, honoring
/// the `since` query parameter and the ScootGate service token; replies 304 once
/// the newest queued version has been consumed.
fn spawn_control_plane(snapshots: Vec<String>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake control plane");
    let addr = listener.local_addr().expect("control plane address");
    std::thread::spawn(move || {
        let mut published = 0usize;
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                continue;
            };
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 16 * 1024 {
                match stream.read(&mut byte) {
                    Ok(1) => head.extend_from_slice(&byte),
                    _ => break,
                }
            }
            let head = String::from_utf8_lossy(&head).to_string();
            let authorized = head.lines().any(|line| {
                line.eq_ignore_ascii_case(&format!("authorization: Bearer {SERVICE_TOKEN}"))
            });
            if !authorized {
                let _ = stream.write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
                continue;
            }
            let since: u64 = head
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|target| target.split("since=").nth(1))
                .and_then(|value| value.split('&').next())
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            if published < snapshots.len() {
                published += 1;
            }
            let response = snapshots[..published]
                .iter()
                .rev()
                .find(|snapshot| snapshot_version(snapshot) > since);
            match response {
                Some(body) => {
                    let _ = stream.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    );
                }
                None => {
                    let _ = stream.write_all(
                        b"HTTP/1.1 304 Not Modified\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                }
            }
        }
    });
    addr
}

fn snapshot_version(snapshot: &str) -> u64 {
    serde_json::from_str::<Value>(snapshot)
        .ok()
        .and_then(|value| value.get("version").and_then(Value::as_u64))
        .unwrap_or(0)
}

fn poll_until<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: not observed within {START_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_bound_addresses(stdout: ChildStdout) -> Result<(SocketAddr, SocketAddr), String> {
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        let mut reported = false;
        for line in reader.lines() {
            let line = match line {
                Ok(line) => line,
                Err(error) => {
                    if !reported {
                        let _ = result_tx.send(Err(format!("read startup log: {error}")));
                    }
                    return;
                }
            };
            let Ok(event) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if event.get("message").and_then(Value::as_str) != Some("scootgate listeners bound") {
                continue;
            }
            let addresses = ["api_listen", "health_listen"].map(|field| {
                event
                    .get(field)
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("startup log omitted {field}"))?
                    .parse::<SocketAddr>()
                    .map_err(|error| format!("invalid {field}: {error}"))
            });
            let result = match addresses {
                [Ok(api), Ok(health)] => Ok((api, health)),
                [Err(error), _] | [_, Err(error)] => Err(error),
            };
            let _ = result_tx.send(result);
            reported = true;
        }
        if !reported {
            let _ = result_tx.send(Err("startup log ended before listeners bound".to_string()));
        }
    });

    result_rx
        .recv_timeout(START_TIMEOUT)
        .map_err(|error| format!("startup log timeout: {error}"))?
}

fn loopback_ephemeral() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

fn open_partial_request(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect partial request");
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost:")
        .expect("write partial request");
    stream
}

fn wait_for_response(addr: SocketAddr, path: &str) -> (u16, String) {
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(response) = request(addr, path) {
            return response;
        }
        assert!(
            Instant::now() < deadline,
            "scootgate did not respond on {addr} within {START_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn request(addr: SocketAddr, path: &str) -> Option<(u16, String)> {
    parse_response(request_raw(addr, path, None)?)
}

fn request_with_key(
    addr: SocketAddr,
    path: &str,
    header: &str,
    value: &str,
) -> Option<(u16, String)> {
    parse_response(request_raw(addr, path, Some((header, value)))?)
}

fn request_raw(addr: SocketAddr, path: &str, header: Option<(&str, &str)>) -> Option<String> {
    let mut stream = TcpStream::connect(addr).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let extra = header
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .unwrap_or_default();
    stream
        .write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{extra}\r\n").as_bytes())
        .ok()?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).ok()?;
    String::from_utf8(bytes).ok()
}

fn parse_response(response: String) -> Option<(u16, String)> {
    let status = response
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    Some((status, body))
}

#[cfg(unix)]
fn send_signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .expect("send signal");
    assert!(status.success(), "kill -{signal} {pid} failed");
}

fn wait_for_exit(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "scootgate did not exit within {START_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Records what the fake egress proxy observed for identity assertions.
struct FakeEgressProxy {
    addr: SocketAddr,
    connects: Arc<Mutex<Vec<String>>>,
    /// While set, the proxy refuses every CONNECT with 502 — the ScootGate
    /// observes an egress failure before any provider byte is sent.
    failing: Arc<AtomicBool>,
}

/// Minimal HTTP CONNECT proxy: verifies the tunnel handshake, records it, and
/// splices bytes between the ScootGate and the requested target. Closing either
/// side closes the other so cancellation propagates like the real upstream proxy.
fn spawn_connect_proxy() -> FakeEgressProxy {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake egress proxy");
    let addr = listener.local_addr().expect("egress proxy address");
    let connects = Arc::new(Mutex::new(Vec::new()));
    let failing = Arc::new(AtomicBool::new(false));
    let log = connects.clone();
    let refuse = failing.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut client) = stream else { continue };
            let log = log.clone();
            let refuse = refuse.clone();
            std::thread::spawn(move || {
                let head = read_head_blocking(&mut client);
                log.lock().expect("proxy log").push(head.clone());
                if refuse.load(Ordering::SeqCst) {
                    let _ = client.write_all(
                        b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    return;
                }
                let target = head
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or_default()
                    .to_string();
                let Ok(upstream) = TcpStream::connect(&target) else {
                    let _ = client.write_all(
                        b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    return;
                };
                if client
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .is_err()
                {
                    return;
                }
                splice_both_ways(client, upstream);
            });
        }
    });
    FakeEgressProxy {
        addr,
        connects,
        failing,
    }
}

fn splice_both_ways(client: TcpStream, upstream: TcpStream) {
    let client_reader = client.try_clone().expect("clone client stream");
    let upstream_writer = upstream.try_clone().expect("clone upstream stream");
    let forward = std::thread::spawn(move || copy_then_shutdown(client_reader, upstream_writer));
    copy_then_shutdown(upstream, client);
    let _ = forward.join();
}

fn copy_then_shutdown(mut from: TcpStream, mut to: TcpStream) {
    let mut buf = [0u8; 8192];
    loop {
        match from.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
        }
    }
    let _ = to.shutdown(std::net::Shutdown::Both);
    let _ = from.shutdown(std::net::Shutdown::Both);
}

#[derive(Clone, Copy)]
enum ProviderScript {
    /// Reply with a JSON body and close.
    Json { body: &'static str },
    /// Reply with a fixed non-200 status and JSON body, then close.
    Status {
        status: u16,
        reason: &'static str,
        body: &'static str,
    },
    /// Read the request, then close the connection without writing any
    /// response byte: the request was possibly processed upstream, so the
    /// ScootGate must never retry it.
    CloseWithoutResponse,
    /// Send one SSE event, then hold the stream open; set `cancelled` once
    /// the peer goes away.
    SseThenHold,
    /// Send one Chat Completions text delta and hold until the gateway
    /// propagates a Responses client cancellation.
    ChatSseThenHold,
    /// Send the provided Chat SSE bytes verbatim and close.
    ChatSseRaw { body: &'static str },
    /// Send a short sequence of SSE events with a small pacing gap between
    /// each, then close normally. Models a provider finishing its own
    /// stream (e.g. Ollama's OpenAI-compatible `stream: true` mode ending
    /// with `data: [DONE]`) -- the complementary case to `SseThenHold`,
    /// which models a client-driven cancel of a stream the provider never
    /// finishes on its own.
    SseSequence { events: &'static [&'static str] },
    /// Send an OpenAI-compatible SSE sequence using HTTP/1.1 chunked transfer
    /// framing, as real provider servers commonly do.
    ChunkedSseSequence { events: &'static [&'static str] },
}

/// Records what the fake provider observed: request heads + bodies, and
/// whether a held stream saw the client cancel propagate.
struct FakeProvider {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    cancelled: Arc<AtomicBool>,
}

fn spawn_provider(script: ProviderScript) -> FakeProvider {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake provider");
    let addr = listener.local_addr().expect("provider address");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let cancelled = Arc::new(AtomicBool::new(false));
    let log = requests.clone();
    let cancel_flag = cancelled.clone();
    std::thread::spawn(move || loop {
        // Transient accept errors under parallel test load must not kill the
        // fake; serve connections sequentially until the test ends.
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(_) => continue,
            }
        };
        let head = read_head_blocking(&mut stream);
        let content_length: usize = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().ok())?
            })
            .unwrap_or(0);
        let mut body = vec![0u8; content_length];
        if content_length > 0 {
            stream.read_exact(&mut body).expect("read provider body");
        }
        log.lock()
            .expect("provider log")
            .push(format!("{head}{}", String::from_utf8_lossy(&body)));
        match script {
            ProviderScript::Json { body } => {
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                );
            }
            ProviderScript::Status {
                status,
                reason,
                body,
            } => {
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                );
            }
            ProviderScript::CloseWithoutResponse => {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            ProviderScript::SseThenHold => {
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\nevent: message_start\ndata: {\"type\":\"message_start\"}\n\n",
                );
                // Hold the stream open; the only way this read finishes is the
                // ScootGate tearing the tunnel down after the client cancels.
                let mut byte = [0u8; 1];
                loop {
                    match stream.read(&mut byte) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                cancel_flag.store(true, Ordering::SeqCst);
            }
            ProviderScript::ChatSseThenHold => {
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {\"id\":\"chatcmpl-cancel\",\"object\":\"chat.completion.chunk\",\"created\":1784907006,\"model\":\"upstream-chat\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"partial\"},\"finish_reason\":null}]}\n\n",
                );
                let mut byte = [0u8; 1];
                loop {
                    match stream.read(&mut byte) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
                cancel_flag.store(true, Ordering::SeqCst);
            }
            ProviderScript::ChatSseRaw { body } => {
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                );
            }
            ProviderScript::SseSequence { events } => {
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                );
                for event in events {
                    let _ = stream.write_all(format!("data: {event}\n\n").as_bytes());
                    // Paced writes: a client reading incrementally must see
                    // the earlier events well before this loop -- and the
                    // provider's own close below -- complete.
                    std::thread::sleep(Duration::from_millis(120));
                }
                let _ = stream.write_all(b"data: [DONE]\n\n");
            }
            ProviderScript::ChunkedSseSequence { events } => {
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                );
                for event in events {
                    let payload = format!("data: {event}\n\n");
                    let _ = stream.write_all(format!("{:X}\r\n", payload.len()).as_bytes());
                    let _ = stream.write_all(payload.as_bytes());
                    let _ = stream.write_all(b"\r\n");
                    std::thread::sleep(Duration::from_millis(120));
                }
                let done = b"data: [DONE]\n\n";
                let _ = stream.write_all(format!("{:X}\r\n", done.len()).as_bytes());
                let _ = stream.write_all(done);
                let _ = stream.write_all(b"\r\n0\r\n\r\n");
            }
        }
    });
    FakeProvider {
        addr,
        requests,
        cancelled,
    }
}

/// Read one HTTP head (through `\r\n\r\n`) from a blocking stream.
fn read_head_blocking(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 16 * 1024 {
        match stream.read(&mut byte) {
            Ok(1) => head.extend_from_slice(&byte),
            _ => break,
        }
    }
    String::from_utf8_lossy(&head).to_string()
}

fn post_json(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Option<(u16, String)> {
    let mut stream = open_post(addr, path, headers, body);
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).ok()?;
    parse_response(String::from_utf8(bytes).ok()?)
}

fn open_post(addr: SocketAddr, path: &str, headers: &[(&str, &str)], body: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect POST request");
    let extra: String = headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    stream
        .write_all(
            format!(
                "POST {path} HTTP/1.1\r\nHost: gate\r\n{extra}Content-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .expect("write POST request");
    stream
}

#[test]
fn gate_publishes_idempotent_usage_events_for_relayed_requests() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-usage","usage":{"prompt_tokens":3,"completion_tokens":5}}"#,
    });
    let proxy = spawn_connect_proxy();
    let broker = spawn_mqtt_broker();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        mqtt_broker: broker.addr.to_string(),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let request_body = r#"{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hi"}]}"#;
    for _ in 0..2 {
        let (status, _) = post_json(
            gate.api_addr,
            "/v1/chat/completions",
            &[
                ("authorization", &format!("Bearer {PRIMARY_KEY}")),
                ("content-type", "application/json"),
            ],
            request_body,
        )
        .expect("openai relay response");
        assert_eq!(status, 200);
    }

    let events = poll_until("two usage events reach the broker", || {
        let published = broker.published.lock().expect("published");
        let events: Vec<(String, Vec<u8>)> = published
            .iter()
            .filter(|(topic, _)| topic == "scootgate/usage")
            .cloned()
            .collect();
        (events.len() >= 2).then_some(events)
    });

    let first: Value = serde_json::from_slice(&events[0].1).expect("usage event json");
    let second: Value = serde_json::from_slice(&events[1].1).expect("usage event json");
    for event in [&first, &second] {
        assert_eq!(event["schema"], 2, "usage event schema: {event}");
        assert_eq!(event["instance_id"], "gate-it", "instance: {event}");
        assert_eq!(event["tenant_id"], "tenant-0", "tenant: {event}");
        assert_eq!(event["key_id"], "key-0", "key id: {event}");
        assert_eq!(event["provider"], "openai_compatible", "provider: {event}");
        assert_eq!(event["path"], "/v1/chat/completions", "path: {event}");
        assert_eq!(event["status"], 200, "status: {event}");
        assert_eq!(event["outcome"], "relayed", "outcome: {event}");
        assert_eq!(event["public_model"], "gpt-4o-mini", "model: {event}");
        assert_eq!(event["upstream_model"], "gpt-4o-mini", "upstream: {event}");
        assert_eq!(event["backend_id"], "openai-primary", "backend: {event}");
        assert_eq!(event["selection_attempts"], 1, "attempts: {event}");
        assert_eq!(
            event["send_state"], "response_received",
            "send state: {event}"
        );
        assert_eq!(
            event["charge_state"], "provider_reported",
            "charge state: {event}"
        );
        assert_eq!(event["prompt_tokens"], 3, "prompt tokens: {event}");
        assert_eq!(event["completion_tokens"], 5, "completion tokens: {event}");
        assert!(
            event["first_byte_ms"].as_u64().is_some(),
            "first-byte latency: {event}"
        );
        assert!(
            event["routing_version"].as_u64().unwrap_or(0) > 0,
            "routing version: {event}"
        );
        assert!(
            event["request_body_bytes"].as_u64().unwrap_or(0) > 0,
            "request bytes: {event}"
        );
        assert!(
            event["response_body_bytes"].as_u64().unwrap_or(0) > 0,
            "response bytes: {event}"
        );
        assert!(
            !event["event_id"].as_str().unwrap_or("").is_empty(),
            "event id: {event}"
        );
    }
    assert_ne!(
        first["event_id"], second["event_id"],
        "usage events must carry unique idempotency keys"
    );
    let raw = String::from_utf8_lossy(&events[0].1);
    assert!(
        !raw.contains(PRIMARY_KEY),
        "usage event must never carry the raw API key: {raw}"
    );
    poll_until("PUBACK removes delivered usage records", || {
        let (_, body) = request(gate.health_addr, "/healthz")?;
        let health: Value = serde_json::from_str(&body).ok()?;
        (health["usage_outbox"]["pending_events"] == 0).then_some(())
    });
}

fn usage_outbox_toml(path: &Path, max_bytes: u64) -> String {
    format!(
        "[usage]\noutbox_path = \"{}\"\nmax_outbox_bytes = {max_bytes}\nflush_interval_ms = 10\n",
        path.display()
    )
}

fn usage_outbox_files(path: &Path) -> Vec<PathBuf> {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => panic!("read usage outbox {}: {error}", path.display()),
    };
    entries
        .map(|entry| entry.expect("usage outbox entry").path())
        .filter(|path| path.extension().and_then(|value| value.to_str()) == Some("json"))
        .collect()
}

#[test]
fn gate_replays_persisted_usage_after_restart_and_puback_removes_it() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-replay","usage":{"prompt_tokens":2,"completion_tokens":4}}"#,
    });
    let proxy = spawn_connect_proxy();
    let outbox_root = create_workdir();
    let outbox_path = outbox_root.join("usage-outbox");
    let usage_toml = usage_outbox_toml(&outbox_path, 64 * 1024);

    let persisted_event_id = {
        let gate = spawn_gate_with(GateOptions {
            egress_addr: proxy.addr.to_string(),
            openai_upstream: format!("http://{}", provider.addr),
            usage_toml: Some(usage_toml.clone()),
            ..GateOptions::default()
        });
        wait_for_response(gate.health_addr, "/readyz");
        let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
        assert_eq!(
            status, 200,
            "broker outage must not block the data path: {body}"
        );
        let file = poll_until("usage event persists while MQTT is unavailable", || {
            usage_outbox_files(&outbox_path).into_iter().next()
        });
        let persisted = std::fs::read(file).expect("read persisted usage event");
        let persisted_text = String::from_utf8_lossy(&persisted);
        assert!(
            !persisted_text.contains(PRIMARY_KEY) && !persisted_text.contains("\"messages\""),
            "outbox must not retain credentials or request bodies: {persisted_text}"
        );
        let event: Value = serde_json::from_slice(&persisted).expect("persisted usage JSON");
        event["event_id"]
            .as_str()
            .expect("persisted event id")
            .to_string()
    };

    let broker = spawn_mqtt_broker();
    let gate = spawn_gate_with(GateOptions {
        mqtt_broker: broker.addr.to_string(),
        usage_toml: Some(usage_toml),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");
    let replayed = poll_until("persisted usage event replays after restart", || {
        broker
            .published
            .lock()
            .expect("published")
            .iter()
            .find(|(topic, _)| topic == "scootgate/usage")
            .cloned()
    });
    let replayed: Value = serde_json::from_slice(&replayed.1).expect("replayed usage JSON");
    assert_eq!(
        replayed["event_id"], persisted_event_id,
        "replay must preserve the idempotency key"
    );
    poll_until("replayed record is removed only after PUBACK", || {
        usage_outbox_files(&outbox_path).is_empty().then_some(())
    });
    drop(gate);
    std::fs::remove_dir_all(outbox_root).expect("remove shared outbox directory");
}

#[test]
fn gate_drops_new_usage_when_the_outbox_is_full_but_keeps_serving() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"chatcmpl-full","usage":{"prompt_tokens":1,"completion_tokens":1}}"#,
    });
    let proxy = spawn_connect_proxy();
    let outbox_root = create_workdir();
    let outbox_path = outbox_root.join("usage-outbox");
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        openai_upstream: format!("http://{}", provider.addr),
        usage_toml: Some(usage_outbox_toml(&outbox_path, 1)),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 200,
        "a full non-authoritative outbox must not fail provider traffic: {body}"
    );
    poll_until("outbox-full drop is observable", || {
        let (_, body) = request(gate.health_addr, "/healthz")?;
        let health: Value = serde_json::from_str(&body).ok()?;
        (health["usage_outbox"]["dropped_events"].as_u64()? >= 1).then_some(())
    });
    assert!(
        usage_outbox_files(&outbox_path).is_empty(),
        "drop_newest must not exceed the configured disk bound"
    );
    drop(gate);
    std::fs::remove_dir_all(outbox_root).expect("remove shared outbox directory");
}

#[test]
fn gate_repolls_the_control_plane_when_mqtt_announces_a_newer_snapshot() {
    let control_plane = spawn_control_plane(vec![
        auth_snapshot_json(2, &[(PRIMARY_KEY_SHA256, "active")]),
        auth_snapshot_json(3, &[(PRIMARY_KEY_SHA256, "revoked")]),
    ]);
    let broker = spawn_mqtt_broker();
    let gate = spawn_gate_with(GateOptions {
        seed_cache: false,
        snapshot_url: format!("http://{control_plane}/auth-snapshot"),
        // The interval alone cannot explain convergence within this test.
        poll_interval_secs: 3600,
        mqtt_broker: broker.addr.to_string(),
        ..GateOptions::default()
    });

    poll_until("gate loads the initial snapshot", || {
        request(gate.health_addr, "/readyz").filter(|response| response.0 == 200)
    });
    let authorized = request_with_key(
        gate.api_addr,
        "/v1/anything",
        "authorization",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("authorized probe");
    assert_eq!(authorized.0, 404, "active key must pass authorization");

    poll_until("gate subscribes to the auth notify topic", || {
        broker
            .subscriptions
            .lock()
            .expect("subscriptions")
            .iter()
            .any(|filter| filter == "scootgate/auth/notify")
            .then_some(())
    });
    // At-least-once delivery: the broker fake keeps announcing until the
    // ScootGate converges, which also exercises duplicate-notification idempotency
    // (repeated kicks for the same version must coalesce, not double-fetch).
    poll_until("revocation converges ahead of the poll interval", || {
        broker.publish("scootgate/auth/notify", br#"{"version":3}"#);
        let response = request_with_key(
            gate.api_addr,
            "/v1/anything",
            "authorization",
            &format!("Bearer {PRIMARY_KEY}"),
        )?;
        (response.0 == 401).then_some(())
    });
}

/// A `(topic, payload)` MQTT message as recorded or fanned out by the fake.
type MqttMessage = (String, Vec<u8>);
type MessageLog = Arc<Mutex<Vec<MqttMessage>>>;

/// Minimal MQTT 3.1.1 broker fake: serves each connection on its own thread,
/// acks CONNECT/SUBSCRIBE/QoS1 PUBLISH/PINGREQ, records inbound publishes and
/// subscriptions, and fans test-injected broker->client publishes (QoS 0) out
/// to every live connection — a reconnecting client never strands a message
/// on a dead session.
struct FakeMqttBroker {
    addr: SocketAddr,
    published: MessageLog,
    subscriptions: Arc<Mutex<Vec<String>>>,
    outbound: Arc<Mutex<Vec<std::sync::mpsc::Sender<MqttMessage>>>>,
}

impl FakeMqttBroker {
    fn publish(&self, topic: &str, payload: &[u8]) {
        let message = (topic.to_string(), payload.to_vec());
        self.outbound
            .lock()
            .expect("outbound senders")
            .retain(|sender| sender.send(message.clone()).is_ok());
    }
}

fn spawn_mqtt_broker() -> FakeMqttBroker {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake mqtt broker");
    let addr = listener.local_addr().expect("mqtt broker address");
    let published = Arc::new(Mutex::new(Vec::new()));
    let subscriptions = Arc::new(Mutex::new(Vec::new()));
    let outbound: Arc<Mutex<Vec<std::sync::mpsc::Sender<MqttMessage>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let pub_log = published.clone();
    let sub_log = subscriptions.clone();
    let senders = outbound.clone();
    std::thread::spawn(move || loop {
        let Ok((stream, _)) = listener.accept() else {
            continue;
        };
        let pub_log = pub_log.clone();
        let sub_log = sub_log.clone();
        let (tx, rx) = std::sync::mpsc::channel::<MqttMessage>();
        senders.lock().expect("outbound senders").push(tx);
        std::thread::spawn(move || serve_mqtt_connection(stream, pub_log, sub_log, rx));
    });
    FakeMqttBroker {
        addr,
        published,
        subscriptions,
        outbound,
    }
}

fn serve_mqtt_connection(
    mut reader: TcpStream,
    published: MessageLog,
    subscriptions: Arc<Mutex<Vec<String>>>,
    outbound: std::sync::mpsc::Receiver<MqttMessage>,
) {
    let writer = Arc::new(Mutex::new(reader.try_clone().expect("clone mqtt stream")));
    let stop = Arc::new(AtomicBool::new(false));
    let forward_writer = writer.clone();
    let forward_stop = stop.clone();
    let forwarder = std::thread::spawn(move || {
        while !forward_stop.load(Ordering::SeqCst) {
            match outbound.recv_timeout(Duration::from_millis(50)) {
                Ok((topic, payload)) => {
                    let mut frame = Vec::new();
                    frame.push(0x30u8); // PUBLISH, QoS 0
                    let mut var = Vec::new();
                    var.extend_from_slice(&(topic.len() as u16).to_be_bytes());
                    var.extend_from_slice(topic.as_bytes());
                    var.extend_from_slice(&payload);
                    encode_mqtt_length(&mut frame, var.len());
                    frame.extend_from_slice(&var);
                    let mut writer = forward_writer.lock().expect("mqtt writer");
                    if writer.write_all(&frame).is_err() {
                        return;
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
            }
        }
    });

    while let Some((packet_type, flags, body)) = read_mqtt_packet(&mut reader) {
        match packet_type {
            1 => {
                // CONNECT -> CONNACK (session not present, accepted)
                let mut writer = writer.lock().expect("mqtt writer");
                if writer.write_all(&[0x20, 0x02, 0x00, 0x00]).is_err() {
                    break;
                }
            }
            8 => {
                // SUBSCRIBE -> record filters, grant QoS 1
                let pid = [body[0], body[1]];
                let mut cursor = 2usize;
                let mut granted = Vec::new();
                while cursor + 2 <= body.len() {
                    let len = u16::from_be_bytes([body[cursor], body[cursor + 1]]) as usize;
                    cursor += 2;
                    let filter = String::from_utf8_lossy(&body[cursor..cursor + len]).to_string();
                    cursor += len + 1; // skip requested qos
                    subscriptions.lock().expect("mqtt subs").push(filter);
                    granted.push(0x01u8);
                }
                let mut frame = vec![0x90u8];
                encode_mqtt_length(&mut frame, 2 + granted.len());
                frame.extend_from_slice(&pid);
                frame.extend_from_slice(&granted);
                let mut writer = writer.lock().expect("mqtt writer");
                if writer.write_all(&frame).is_err() {
                    break;
                }
            }
            3 => {
                // PUBLISH -> record, ack QoS 1
                let qos = (flags >> 1) & 0x03;
                let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
                let topic = String::from_utf8_lossy(&body[2..2 + topic_len]).to_string();
                let mut cursor = 2 + topic_len;
                let mut pid = [0u8; 2];
                if qos > 0 {
                    pid = [body[cursor], body[cursor + 1]];
                    cursor += 2;
                }
                published
                    .lock()
                    .expect("mqtt published")
                    .push((topic, body[cursor..].to_vec()));
                if qos == 1 {
                    let mut writer = writer.lock().expect("mqtt writer");
                    if writer.write_all(&[0x40, 0x02, pid[0], pid[1]]).is_err() {
                        break;
                    }
                }
            }
            12 => {
                // PINGREQ -> PINGRESP
                let mut writer = writer.lock().expect("mqtt writer");
                if writer.write_all(&[0xD0, 0x00]).is_err() {
                    break;
                }
            }
            14 => break, // DISCONNECT
            _ => {}
        }
    }
    stop.store(true, Ordering::SeqCst);
    let _ = forwarder.join();
}

fn encode_mqtt_length(frame: &mut Vec<u8>, mut length: usize) {
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length > 0 {
            byte |= 0x80;
        }
        frame.push(byte);
        if length == 0 {
            return;
        }
    }
}

fn read_mqtt_packet(stream: &mut TcpStream) -> Option<(u8, u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first).ok()?;
    let packet_type = first[0] >> 4;
    let flags = first[0] & 0x0F;
    let mut length = 0usize;
    let mut shift = 0u32;
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).ok()?;
        length |= ((byte[0] & 0x7F) as usize) << shift;
        if byte[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 21 {
            return None;
        }
    }
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).ok()?;
    Some((packet_type, flags, body))
}

// ---------------------------------------------------------------------------
// Model routing, load balancing, and resilience (roadmap: 分布式模型路由).
// ---------------------------------------------------------------------------

fn post_chat(gate: &GateProcess, body: &str) -> (u16, String) {
    post_json(
        gate.api_addr,
        "/v1/chat/completions",
        &[
            ("authorization", &format!("Bearer {PRIMARY_KEY}")),
            ("content-type", "application/json"),
        ],
        body,
    )
    .expect("chat completion response")
}

/// One credential, N openai-compatible backends for the same public model.
fn multi_backend_routing_toml(
    targets: &[(&str, SocketAddr, u32)],
    routing_section: &str,
) -> String {
    let mut toml = format!("{routing_section}\n[credentials.main]\nenv = \"{OPENAI_KEY_ENV}\"\n");
    for (id, addr, _) in targets {
        toml.push_str(&format!(
            "\n[backends.{id}]\nprotocol = \"openai_compatible\"\nupstream = \"http://{addr}\"\ncredential_ref = \"main\"\n"
        ));
    }
    toml.push_str("\n[models.gpt-4o-mini]\nprotocol = \"openai_compatible\"\ntargets = [\n");
    for (id, _, weight) in targets {
        toml.push_str(&format!(
            "  {{ backend = \"{id}\", model = \"gpt-4o-mini\", weight = {weight} }},\n"
        ));
    }
    toml.push_str("]\n");
    toml
}

#[test]
fn gate_serves_the_public_model_catalog_to_authorized_keys_only() {
    let gate = spawn_gate();
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = request_with_key(
        gate.api_addr,
        "/v1/models",
        "authorization",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("models response");
    assert_eq!(status, 200, "models listing must succeed, got {body}");
    let parsed: Value = serde_json::from_str(&body).expect("models JSON");
    assert_eq!(parsed["object"], "list", "models body: {body}");
    let ids: Vec<&str> = parsed["data"]
        .as_array()
        .expect("models data array")
        .iter()
        .filter_map(|entry| entry["id"].as_str())
        .collect();
    assert_eq!(
        ids,
        vec!["gpt-4o-mini", "qwen2.5:0.5b"],
        "only public openai-compatible models may be listed, got {body}"
    );
    assert!(
        !body.contains("openai-primary") && !body.contains("claude"),
        "backend ids and foreign-protocol models must stay hidden, got {body}"
    );

    let revoked = request_with_key(
        gate.api_addr,
        "/v1/models",
        "authorization",
        &format!("Bearer {REVOKED_KEY}"),
    )
    .expect("revoked models response");
    assert_eq!(revoked.0, 401, "revoked keys must not list models");
}

#[test]
fn gate_rejects_unknown_models_and_unsupported_capabilities_without_dialing() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"ok":true}"#,
    });
    let proxy = spawn_connect_proxy();
    let routing_toml = format!(
        r#"[credentials.main]
env = "{OPENAI_KEY_ENV}"

[backends.solo]
protocol = "openai_compatible"
upstream = "http://{provider_addr}"
credential_ref = "main"

[models.gpt-4o-mini]
protocol = "openai_compatible"
targets = [{{ backend = "solo", model = "gpt-4o-mini", supports_tools = false }}]
"#,
        provider_addr = provider.addr,
    );
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(routing_toml),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_chat(&gate, r#"{"model":"no-such-model","messages":[]}"#);
    assert_eq!(status, 404, "unknown public model must 404, got {body}");
    assert!(
        body.contains("does not exist"),
        "unknown model error must be protocol-shaped, got {body}"
    );

    // The model exists but only under the other protocol surface.
    let mismatch = post_json(
        gate.api_addr,
        "/v1/messages",
        &[
            ("x-api-key", PRIMARY_KEY),
            ("content-type", "application/json"),
        ],
        r#"{"model":"gpt-4o-mini","max_tokens":16,"messages":[]}"#,
    )
    .expect("protocol mismatch response");
    assert_eq!(
        mismatch.0, 404,
        "protocol mismatch must 404, got {}",
        mismatch.1
    );

    let (status, body) = post_chat(
        &gate,
        r#"{"model":"gpt-4o-mini","messages":[],"tools":[{"type":"function"}]}"#,
    );
    assert_eq!(status, 400, "unsupported capability must 400, got {body}");
    assert!(
        body.contains("does not support"),
        "capability error must name the mismatch, got {body}"
    );

    assert!(
        provider.requests.lock().expect("provider log").is_empty(),
        "rejected requests must never reach a provider"
    );
}

#[test]
fn gate_spreads_weighted_random_traffic_across_both_backends() {
    let first = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"from-first"}"#,
    });
    let second = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"from-second"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[("first", first.addr, 50), ("second", second.addr, 50)],
            "[routing.load_balancing]\nalgorithm = \"weighted_random\"\n",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    for _ in 0..40 {
        let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
        assert_eq!(status, 200, "every request must relay, got {body}");
    }

    let first_hits = first.requests.lock().expect("first log").len();
    let second_hits = second.requests.lock().expect("second log").len();
    assert_eq!(
        first_hits + second_hits,
        40,
        "every request must land on exactly one backend"
    );
    // P(all 40 on one side) = 2 * 0.5^40 ~= 2e-12: both must see traffic.
    assert!(
        first_hits > 0 && second_hits > 0,
        "equal weights must spread traffic, got {first_hits}/{second_hits}"
    );
}

#[test]
fn gate_reselects_once_when_the_first_backend_definitely_never_received_bytes() {
    let live = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"survivor"}"#,
    });
    let proxy = spawn_connect_proxy();
    // The dominant-weight backend is a dead port: the CONNECT to it fails
    // before any request byte leaves the gate, which is the only state that
    // permits one reselect.
    let dead_addr: SocketAddr = "127.0.0.1:1".parse().expect("dead addr");
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[("dead", dead_addr, 1000000), ("live", live.addr, 1)],
            "[routing.load_balancing]\nalgorithm = \"weighted_random\"\n",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 200,
        "a definitely-not-sent failure must reselect onto the healthy backend, got {body}"
    );
    assert!(body.contains("survivor"), "healthy backend body: {body}");
    assert_eq!(
        live.requests.lock().expect("live log").len(),
        1,
        "the healthy backend must see the request exactly once"
    );
}

#[test]
fn gate_never_retries_after_bytes_may_have_reached_a_provider() {
    // The dominant backend accepts the request then dies without a response:
    // the request was possibly processed, so retrying could double-bill.
    let flaky = spawn_provider(ProviderScript::CloseWithoutResponse);
    let untouched = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"untouched"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[
                ("flaky", flaky.addr, 1000000),
                ("untouched", untouched.addr, 1),
            ],
            "[routing.load_balancing]\nalgorithm = \"weighted_random\"\n",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 502,
        "a possibly-sent failure must fail closed, got {body}"
    );
    assert_eq!(body, r#"{"status":"bad_gateway"}"#);
    assert_eq!(
        flaky.requests.lock().expect("flaky log").len(),
        1,
        "the failing backend must see the request exactly once"
    );
    assert!(
        untouched.requests.lock().expect("untouched log").is_empty(),
        "no other backend may receive a possibly-sent request"
    );
}

#[test]
fn gate_opens_the_circuit_after_repeated_failures_and_recovers_after_cooldown() {
    let provider = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"recovered"}"#,
    });
    let proxy = spawn_connect_proxy();
    proxy.failing.store(true, Ordering::SeqCst);
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[("solo", provider.addr, 100)],
            "[routing.circuit_breaker]\nfailure_threshold = 3\nfailure_window_secs = 30\ncooldown_secs = 1\nhalf_open_max_requests = 1\nthrottle_cooldown_secs = 1\n",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    // Three transport failures (egress refuses the CONNECT) trip the breaker.
    for attempt in 0..3 {
        let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
        assert_eq!(status, 502, "failure {attempt} must map to 502, got {body}");
    }
    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 503,
        "an open circuit must shed load without dialing, got {body}"
    );

    // After the cooldown, a single half-open probe must restore service.
    proxy.failing.store(false, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(1_300));
    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(status, 200, "the half-open probe must recover, got {body}");
    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 200,
        "the circuit must close after recovery, got {body}"
    );
    assert!(body.contains("recovered"));
}

#[test]
fn gate_disables_a_backend_whose_credential_is_rejected_upstream() {
    let provider = spawn_provider(ProviderScript::Status {
        status: 401,
        reason: "Unauthorized",
        body: r#"{"error":{"message":"invalid api key"}}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[("solo", provider.addr, 100)],
            "",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    // The gate-held credential was rejected: that is a gate operations
    // problem, never the client's 401.
    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 502,
        "upstream auth rejection must map to 502, got {body}"
    );
    assert!(
        !body.contains("invalid api key"),
        "provider auth errors must not leak to clients, got {body}"
    );

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 503,
        "a disabled backend must stop receiving traffic, got {body}"
    );
    assert_eq!(
        provider.requests.lock().expect("provider log").len(),
        1,
        "the rejected credential must not be replayed"
    );
}

#[test]
fn gate_relays_provider_429_and_cools_the_backend_down() {
    let throttled = spawn_provider(ProviderScript::Status {
        status: 429,
        reason: "Too Many Requests",
        body: r#"{"error":{"message":"rate limited"}}"#,
    });
    let fallback = spawn_provider(ProviderScript::Json {
        body: r#"{"id":"fallback"}"#,
    });
    let proxy = spawn_connect_proxy();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(multi_backend_routing_toml(
            &[
                ("throttled", throttled.addr, 1000000),
                ("fallback", fallback.addr, 1),
            ],
            "[routing.load_balancing]\nalgorithm = \"weighted_random\"\n",
        )),
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(status, 429, "provider 429 must be relayed, got {body}");
    assert!(
        body.contains("rate limited"),
        "the provider's 429 body must reach the client verbatim, got {body}"
    );

    // While the throttled backend cools down, traffic must shift.
    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(
        status, 200,
        "traffic must shift off the cooling backend, got {body}"
    );
    assert!(body.contains("fallback"));
    assert_eq!(throttled.requests.lock().expect("throttled log").len(), 1);
    assert_eq!(fallback.requests.lock().expect("fallback log").len(), 1);
}

#[test]
fn gate_terminates_native_tls_at_the_api_listener() {
    let gate = spawn_gate_with(GateOptions {
        tls: true,
        ..GateOptions::default()
    });
    wait_for_response(gate.health_addr, "/readyz");

    // Plaintext HTTP against the TLS listener must not produce an HTTP
    // response: the handshake fails and the connection dies.
    assert!(
        request_with_key(
            gate.api_addr,
            "/v1/models",
            "authorization",
            &format!("Bearer {PRIMARY_KEY}"),
        )
        .is_none(),
        "plaintext requests must not be served on a TLS listener"
    );

    let (status, body) = tls_get(
        gate.api_addr,
        "/v1/models",
        &format!("Bearer {PRIMARY_KEY}"),
    )
    .expect("TLS models response");
    assert_eq!(status, 200, "TLS clients must be served, got {body}");
    assert!(body.contains("gpt-4o-mini"), "models over TLS: {body}");
}

/// Blocking TLS GET with certificate verification disabled (the gate serves
/// the self-signed shared test certificate).
fn tls_get(addr: SocketAddr, path: &str, authorization: &str) -> Option<(u16, String)> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("TLS protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert(provider)))
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").expect("server name");
    let connection =
        rustls::ClientConnection::new(Arc::new(config), server_name).expect("TLS client");
    let socket = TcpStream::connect(addr).ok()?;
    socket.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut tls = rustls::StreamOwned::new(connection, socket);
    tls.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nauthorization: {authorization}\r\n\r\n")
            .as_bytes(),
    )
    .ok()?;
    let mut bytes = Vec::new();
    // The server may close without a TLS close_notify; keep what was read.
    let _ = tls.read_to_end(&mut bytes);
    parse_response(String::from_utf8(bytes).ok()?)
}

/// Test-only verifier: trusts any certificate so the client can talk to the
/// self-signed test endpoint. Never use outside tests.
#[derive(Debug)]
struct AcceptAnyServerCert(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

// ---------------------------------------------------------------------------
// Versioned routing snapshots (roadmap: snapshot 路由快照模式).
// ---------------------------------------------------------------------------

/// One openai-compatible backend and one public model, as a control-plane
/// routing snapshot document.
fn routing_snapshot_json(version: u64, backend_addr: SocketAddr, credential_ref: &str) -> String {
    format!(
        r#"{{"schema":1,"version":{version},"backends":{{"cp-backend":{{"protocol":"openai_compatible","upstream":"http://{backend_addr}","credential_ref":"{credential_ref}"}}}},"models":{{"gpt-4o-mini":{{"protocol":"openai_compatible","targets":[{{"backend":"cp-backend","model":"gpt-4o-mini"}}]}}}}}}"#
    )
}

/// Snapshot-mode routing block: no local `[backends]`/`[models]`, only the
/// control-plane source and the credential store snapshots reference into.
fn snapshot_mode_routing_toml(control_plane: SocketAddr, cache_path: &Path) -> String {
    format!(
        r#"[routing_source]
mode = "snapshot"
snapshot_url = "http://{control_plane}/routing-snapshot"
token_env = "{ROUTING_TOKEN_ENV}"
cache_path = "{cache_path}"
poll_interval_secs = 1

[credentials.main]
env = "{OPENAI_KEY_ENV}"
"#,
        cache_path = cache_path.display(),
    )
}

fn health_routing_version(gate: &GateProcess) -> Option<u64> {
    let (status, body) = request(gate.health_addr, "/healthz")?;
    if status != 200 {
        return None;
    }
    serde_json::from_str::<Value>(&body)
        .ok()?
        .get("routing_snapshot_version")
        .and_then(Value::as_u64)
}

#[test]
fn gate_boots_from_a_routing_snapshot_and_hot_swaps_to_newer_versions() {
    let provider_a = spawn_provider(ProviderScript::Json {
        body: r#"{"served_by":"a"}"#,
    });
    let provider_b = spawn_provider(ProviderScript::Json {
        body: r#"{"served_by":"b"}"#,
    });
    let proxy = spawn_connect_proxy();
    let control_plane = spawn_control_plane(vec![
        routing_snapshot_json(1, provider_a.addr, "main"),
        routing_snapshot_json(2, provider_b.addr, "main"),
    ]);
    let cache_dir = create_workdir();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(snapshot_mode_routing_toml(
            control_plane,
            &cache_dir.join("routing-cache.json"),
        )),
        ..GateOptions::default()
    });
    // Readiness itself is part of the contract: with no cache, the gate must
    // stay unready until the first snapshot lands, then come up on it.
    poll_until("gate becomes ready on the first snapshot", || {
        matches!(request(gate.health_addr, "/readyz"), Some((200, _))).then_some(())
    });

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(status, 200, "snapshot-routed request failed: {body}");
    assert!(
        body.contains(r#""served_by":"a""#),
        "version 1 must route to backend a, got {body}"
    );

    // The next poll picks up version 2 and swaps the table atomically.
    poll_until("version 2 routes to backend b", || {
        let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
        assert_eq!(status, 200, "requests must keep succeeding during the swap");
        body.contains(r#""served_by":"b""#).then_some(())
    });
    assert_eq!(
        health_routing_version(&gate),
        Some(2),
        "health must expose the active control-plane snapshot version"
    );
}

#[test]
fn gate_keeps_the_last_good_snapshot_when_the_control_plane_serves_garbage() {
    let provider_a = spawn_provider(ProviderScript::Json {
        body: r#"{"served_by":"a"}"#,
    });
    let provider_b = spawn_provider(ProviderScript::Json {
        body: r#"{"served_by":"b"}"#,
    });
    let proxy = spawn_connect_proxy();
    // Version 2 references a credential this gate does not hold: it must be
    // rejected wholesale, leaving version 1 serving until version 3 lands.
    let control_plane = spawn_control_plane(vec![
        routing_snapshot_json(1, provider_a.addr, "main"),
        routing_snapshot_json(2, provider_b.addr, "ghost"),
        routing_snapshot_json(3, provider_b.addr, "main"),
    ]);
    let cache_dir = create_workdir();
    let gate = spawn_gate_with(GateOptions {
        egress_addr: proxy.addr.to_string(),
        routing_toml: Some(snapshot_mode_routing_toml(
            control_plane,
            &cache_dir.join("routing-cache.json"),
        )),
        ..GateOptions::default()
    });
    poll_until("gate becomes ready on the first snapshot", || {
        matches!(request(gate.health_addr, "/readyz"), Some((200, _))).then_some(())
    });

    let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
    assert_eq!(status, 200, "initial snapshot must serve: {body}");
    assert!(body.contains(r#""served_by":"a""#), "got {body}");

    // Drive polling through the bad version 2 to the recovery version 3. The
    // gate must never activate version 2 and must never drop a request.
    let mut saw_bad_version = false;
    poll_until("recovery snapshot version 3 takes over", || {
        let version = health_routing_version(&gate).expect("health snapshot");
        saw_bad_version |= version == 2;
        let (status, body) = post_chat(&gate, r#"{"model":"gpt-4o-mini","messages":[]}"#);
        assert_eq!(
            status, 200,
            "a rejected snapshot must not interrupt service: {body}"
        );
        (version == 3 && body.contains(r#""served_by":"b""#)).then_some(())
    });
    assert!(
        !saw_bad_version,
        "the invalid snapshot version must never become active"
    );
}
