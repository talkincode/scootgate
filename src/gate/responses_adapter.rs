use serde_json::{json, Map, Value};

#[derive(Debug)]
pub struct AdapterError {
    pub message: String,
    pub param: String,
}

impl AdapterError {
    fn invalid(param: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            param: param.into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResponseContext {
    pub public_model: String,
    pub stream: bool,
    instructions: Value,
    max_output_tokens: Value,
    metadata: Value,
    parallel_tool_calls: bool,
    store: bool,
    temperature: Value,
    text: Value,
    tool_choice: Value,
    tools: Value,
    top_p: Value,
    truncation: Value,
}

pub fn to_chat_request(
    request: &Value,
    public_model: &str,
) -> Result<(Value, ResponseContext), AdapterError> {
    let object = request
        .as_object()
        .ok_or_else(|| AdapterError::invalid("body", "request body must be a JSON object"))?;
    validate_request_fields(object)?;
    let model = object
        .get("model")
        .cloned()
        .ok_or_else(|| AdapterError::invalid("model", "model is required"))?;

    let mut messages = Vec::new();
    if let Some(instructions) = object.get("instructions").filter(|value| !value.is_null()) {
        let instructions = instructions.as_str().ok_or_else(|| {
            AdapterError::invalid("instructions", "instructions must be a string")
        })?;
        messages.push(json!({"role": "system", "content": instructions}));
    }

    let input = object
        .get("input")
        .ok_or_else(|| AdapterError::invalid("input", "input is required"))?;
    match input {
        Value::String(text) => messages.push(json!({"role": "user", "content": text})),
        Value::Array(items) => {
            for item in items {
                messages.push(convert_input_item(item)?);
            }
        }
        _ => {
            return Err(AdapterError::invalid(
                "input",
                "input must be a string or an array of messages",
            ));
        }
    }

    let mut chat = Map::new();
    chat.insert("model".to_string(), model);
    chat.insert("messages".to_string(), Value::Array(messages));
    copy_field(object, &mut chat, "temperature", "temperature");
    copy_field(object, &mut chat, "top_p", "top_p");
    copy_field(object, &mut chat, "stream", "stream");
    copy_field(object, &mut chat, "max_output_tokens", "max_tokens");
    if object.get("stream").and_then(Value::as_bool) == Some(true) {
        chat.insert("stream_options".to_string(), json!({"include_usage": true}));
    }
    copy_field(
        object,
        &mut chat,
        "parallel_tool_calls",
        "parallel_tool_calls",
    );
    if let Some(tools) = object.get("tools") {
        chat.insert("tools".to_string(), convert_tools(tools)?);
    }
    if let Some(tool_choice) = object.get("tool_choice") {
        chat.insert("tool_choice".to_string(), convert_tool_choice(tool_choice)?);
    }

    let context = ResponseContext {
        public_model: public_model.to_string(),
        stream: object
            .get("stream")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        instructions: object.get("instructions").cloned().unwrap_or(Value::Null),
        max_output_tokens: object
            .get("max_output_tokens")
            .cloned()
            .unwrap_or(Value::Null),
        metadata: object.get("metadata").cloned().unwrap_or_else(|| json!({})),
        parallel_tool_calls: object
            .get("parallel_tool_calls")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        store: object
            .get("store")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        temperature: object.get("temperature").cloned().unwrap_or(Value::Null),
        text: object
            .get("text")
            .cloned()
            .unwrap_or_else(default_text_config),
        tool_choice: object
            .get("tool_choice")
            .cloned()
            .unwrap_or_else(|| Value::String("auto".to_string())),
        tools: object
            .get("tools")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new())),
        top_p: object.get("top_p").cloned().unwrap_or(Value::Null),
        truncation: object
            .get("truncation")
            .cloned()
            .unwrap_or_else(|| Value::String("disabled".to_string())),
    };

    Ok((Value::Object(chat), context))
}

fn validate_request_fields(object: &Map<String, Value>) -> Result<(), AdapterError> {
    for (field, value) in object {
        if value.is_null() {
            continue;
        }
        // Fields that map into Chat Completions (or are preserved in the
        // synthetic Responses envelope without changing provider traffic).
        let convertible = matches!(
            field.as_str(),
            "model"
                | "input"
                | "instructions"
                | "max_output_tokens"
                | "temperature"
                | "top_p"
                | "stream"
                | "tools"
                | "tool_choice"
                | "parallel_tool_calls"
                | "store"
                | "metadata"
                | "truncation"
                | "text"
                | "stream_options"
        );
        // Client-sent Responses knobs with no Chat equivalent. Silently
        // ignored so OpenAI JS / agent runtimes that always attach them
        // (especially `reasoning`) still reach a Chat backend.
        let ignored = matches!(
            field.as_str(),
            "reasoning"
                | "include"
                | "service_tier"
                | "user"
                | "prompt_cache_key"
                | "safety_identifier"
                | "max_tool_calls"
                | "top_logprobs"
        );
        if convertible || ignored {
            continue;
        }
        return Err(AdapterError::invalid(
            field.clone(),
            format!("request field `{field}` cannot be converted to Chat Completions"),
        ));
    }
    validate_optional_field(object, "stream", "a boolean", Value::is_boolean)?;
    validate_optional_field(
        object,
        "parallel_tool_calls",
        "a boolean",
        Value::is_boolean,
    )?;
    validate_optional_field(object, "metadata", "an object", Value::is_object)?;
    validate_optional_field(object, "max_output_tokens", "a positive integer", |value| {
        value.as_u64().is_some_and(|tokens| tokens > 0)
    })?;
    validate_optional_field(object, "temperature", "a number", Value::is_number)?;
    validate_optional_field(object, "top_p", "a number", Value::is_number)?;
    if let Some(store) = object.get("store").filter(|value| !value.is_null()) {
        match store.as_bool() {
            Some(false) => {}
            Some(true) => {
                return Err(AdapterError::invalid(
                    "store",
                    "`store: true` cannot be converted because the Chat backend has no Responses state",
                ));
            }
            None => {
                return Err(AdapterError::invalid(
                    "store",
                    "`store` must be the boolean value false",
                ));
            }
        }
    }
    if let Some(truncation) = object.get("truncation").filter(|value| !value.is_null()) {
        match truncation.as_str() {
            Some("disabled") => {}
            Some(_) => {
                return Err(AdapterError::invalid(
                    "truncation",
                    "automatic Responses truncation cannot be converted to Chat Completions",
                ));
            }
            None => {
                return Err(AdapterError::invalid(
                    "truncation",
                    "`truncation` must be the string \"disabled\"",
                ));
            }
        }
    }
    if let Some(text) = object.get("text").filter(|value| !value.is_null()) {
        let default = text
            .get("format")
            .and_then(|format| format.get("type"))
            .and_then(Value::as_str)
            == Some("text");
        let only_format = text.as_object().is_some_and(|text| text.len() == 1)
            && text
                .get("format")
                .and_then(Value::as_object)
                .is_some_and(|format| format.len() == 1);
        if !default || !only_format {
            return Err(AdapterError::invalid(
                "text",
                "this Responses text configuration cannot be converted to Chat Completions",
            ));
        }
    }
    validate_stream_options(object)?;
    Ok(())
}

fn validate_optional_field(
    object: &Map<String, Value>,
    field: &str,
    expected: &str,
    is_valid: impl Fn(&Value) -> bool,
) -> Result<(), AdapterError> {
    if let Some(value) = object.get(field).filter(|value| !value.is_null()) {
        if !is_valid(value) {
            return Err(AdapterError::invalid(
                field,
                format!("`{field}` must be {expected}"),
            ));
        }
    }
    Ok(())
}

fn validate_stream_options(object: &Map<String, Value>) -> Result<(), AdapterError> {
    let Some(options) = object
        .get("stream_options")
        .filter(|value| !value.is_null())
    else {
        return Ok(());
    };
    let options = options.as_object().ok_or_else(|| {
        AdapterError::invalid("stream_options", "`stream_options` must be an object")
    })?;
    for (field, value) in options {
        if field != "include_obfuscation" && !value.is_null() {
            return Err(AdapterError::invalid(
                "stream_options",
                format!("stream option `{field}` cannot be converted to Chat Completions"),
            ));
        }
    }
    if let Some(include_obfuscation) = options
        .get("include_obfuscation")
        .filter(|value| !value.is_null())
    {
        match include_obfuscation.as_bool() {
            Some(false) => {}
            Some(true) => {
                return Err(AdapterError::invalid(
                    "stream_options",
                    "stream obfuscation cannot be converted to Chat Completions",
                ));
            }
            None => {
                return Err(AdapterError::invalid(
                    "stream_options",
                    "`stream_options.include_obfuscation` must be a boolean",
                ));
            }
        }
    }
    Ok(())
}

fn convert_input_item(item: &Value) -> Result<Value, AdapterError> {
    match item.get("type").and_then(Value::as_str) {
        None | Some("message") => convert_input_message(item),
        Some("function_call") => convert_function_call_input(item),
        Some("function_call_output") => convert_function_call_output(item),
        Some(item_type) => Err(AdapterError::invalid(
            "input",
            format!("input item type {item_type:?} cannot be converted to Chat Completions"),
        )),
    }
}

fn convert_input_message(item: &Value) -> Result<Value, AdapterError> {
    let message = item
        .as_object()
        .ok_or_else(|| AdapterError::invalid("input", "input items must be objects"))?;
    if let Some(item_type) = message.get("type").and_then(Value::as_str) {
        if item_type != "message" {
            return Err(AdapterError::invalid(
                "input",
                format!("input item type {item_type:?} cannot be converted to a chat message"),
            ));
        }
    }
    let role = message
        .get("role")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("input", "input messages require a role"))?;
    let content = message
        .get("content")
        .ok_or_else(|| AdapterError::invalid("input", "input messages require content"))?;
    let content = match content {
        Value::String(text) => Value::String(text.clone()),
        Value::Array(parts) => Value::Array(
            parts
                .iter()
                .map(convert_input_content)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        _ => {
            return Err(AdapterError::invalid(
                "input",
                "message content must be a string or an array",
            ));
        }
    };
    Ok(json!({"role": role, "content": content}))
}

fn convert_input_content(part: &Value) -> Result<Value, AdapterError> {
    let part = part
        .as_object()
        .ok_or_else(|| AdapterError::invalid("input", "content parts must be objects"))?;
    match part.get("type").and_then(Value::as_str) {
        Some("input_text" | "output_text") => {
            let text = part.get("text").and_then(Value::as_str).ok_or_else(|| {
                AdapterError::invalid("input", "input_text content requires text")
            })?;
            Ok(json!({"type": "text", "text": text}))
        }
        Some(other) => Err(AdapterError::invalid(
            "input",
            format!("content type {other:?} cannot be converted to Chat Completions"),
        )),
        None => Err(AdapterError::invalid(
            "input",
            "content parts require a type",
        )),
    }
}

fn convert_function_call_input(item: &Value) -> Result<Value, AdapterError> {
    let call_id = item
        .get("call_id")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("input", "function_call input requires call_id"))?;
    let name = item
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("input", "function_call input requires name"))?;
    let arguments = item
        .get("arguments")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("input", "function_call input requires arguments"))?;
    Ok(json!({
        "role": "assistant",
        "content": null,
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {
                "name": name,
                "arguments": arguments,
            },
        }],
    }))
}

fn convert_function_call_output(item: &Value) -> Result<Value, AdapterError> {
    let call_id = item
        .get("call_id")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("input", "function_call_output requires call_id"))?;
    let output = item.get("output").and_then(Value::as_str).ok_or_else(|| {
        AdapterError::invalid("input", "function_call_output requires string output")
    })?;
    Ok(json!({
        "role": "tool",
        "tool_call_id": call_id,
        "content": output,
    }))
}

fn copy_field(source: &Map<String, Value>, target: &mut Map<String, Value>, from: &str, to: &str) {
    if let Some(value) = source.get(from) {
        target.insert(to.to_string(), value.clone());
    }
}

fn convert_tools(tools: &Value) -> Result<Value, AdapterError> {
    let tools = tools
        .as_array()
        .ok_or_else(|| AdapterError::invalid("tools", "tools must be an array"))?;
    tools
        .iter()
        .map(|tool| {
            let tool = tool.as_object().ok_or_else(|| {
                AdapterError::invalid("tools", "tool definitions must be objects")
            })?;
            if tool.get("type").and_then(Value::as_str) != Some("function") {
                return Err(AdapterError::invalid(
                    "tools",
                    "only function tools can be converted to Chat Completions",
                ));
            }
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::invalid("tools", "function tools require a name"))?;
            let parameters = tool.get("parameters").cloned().unwrap_or_else(|| json!({}));
            let mut function = Map::from_iter([
                ("name".to_string(), Value::String(name.to_string())),
                ("parameters".to_string(), parameters),
            ]);
            if let Some(description) = tool.get("description") {
                function.insert("description".to_string(), description.clone());
            }
            if let Some(strict) = tool.get("strict") {
                function.insert("strict".to_string(), strict.clone());
            }
            Ok(json!({"type": "function", "function": function}))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

fn convert_tool_choice(tool_choice: &Value) -> Result<Value, AdapterError> {
    match tool_choice {
        Value::String(choice) if matches!(choice.as_str(), "auto" | "none" | "required") => {
            Ok(tool_choice.clone())
        }
        Value::Object(choice) if choice.get("type").and_then(Value::as_str) == Some("function") => {
            let name = choice.get("name").and_then(Value::as_str).ok_or_else(|| {
                AdapterError::invalid("tool_choice", "a function tool choice requires a name")
            })?;
            Ok(json!({
                "type": "function",
                "function": {"name": name},
            }))
        }
        _ => Err(AdapterError::invalid(
            "tool_choice",
            "tool_choice cannot be converted to Chat Completions",
        )),
    }
}

pub fn from_chat_response(body: &[u8], context: &ResponseContext) -> Result<Vec<u8>, AdapterError> {
    let chat: Value = serde_json::from_slice(body).map_err(|error| {
        AdapterError::invalid(
            "upstream_response",
            format!("upstream Chat Completions response is not valid JSON: {error}"),
        )
    })?;
    let chat_id = chat
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::invalid("upstream_response", "upstream response has no id"))?;
    let created_at = chat.get("created").cloned().unwrap_or_else(|| json!(0));
    let choice = chat
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .ok_or_else(|| {
            AdapterError::invalid("upstream_response", "upstream response has no choice")
        })?;
    let message = choice.get("message").ok_or_else(|| {
        AdapterError::invalid("upstream_response", "upstream choice has no message")
    })?;
    let finish_reason = choice
        .get("finish_reason")
        .and_then(Value::as_str)
        .unwrap_or("stop");
    let incomplete = finish_reason == "length";
    let status = if incomplete {
        "incomplete"
    } else {
        "completed"
    };
    let (response_id, message_id) = response_ids(chat_id)?;
    let usage = convert_usage(chat.get("usage"));

    let mut output = Vec::new();
    if let Some(text) = message.get("content").and_then(Value::as_str) {
        if !text.is_empty() {
            output.push(message_item(&message_id, status, text));
        }
    }
    if let Some(tool_calls) = message.get("tool_calls").and_then(Value::as_array) {
        for tool_call in tool_calls {
            output.push(function_call_item(tool_call, status)?);
        }
    }
    if output.is_empty() {
        // The upstream model may have refused to answer (e.g. safety
        // refusal).  Preserve the refusal text so the client can inspect
        // it; do not synthesize a spurious 502 error.
        if let Some(refusal) = message.get("refusal").and_then(Value::as_str) {
            output.push(refusal_message_item(&message_id, status, refusal));
        } else {
            return Err(AdapterError::invalid(
                "upstream_response",
                "upstream assistant message has neither text, function calls, nor a refusal",
            ));
        }
    }
    serde_json::to_vec(&context.response_value(
        &response_id,
        created_at,
        status,
        output,
        usage,
        incomplete,
    ))
    .map_err(|error| {
        AdapterError::invalid(
            "upstream_response",
            format!("could not encode Responses response: {error}"),
        )
    })
}

pub struct StreamAdapter {
    context: ResponseContext,
    decoder: SseDecoder,
    chat_id: Option<String>,
    response_id: Option<String>,
    message_id: Option<String>,
    created_at: Value,
    text: String,
    refusal: String,
    usage: Value,
    finish_reason: Option<String>,
    response_started: bool,
    message_content_kind: Option<StreamContentKind>,
    message_output_index: Option<usize>,
    tool_calls: Vec<StreamToolCall>,
    next_output_index: usize,
    completed: bool,
    sequence_number: u64,
}

#[derive(Clone)]
struct StreamToolCall {
    chat_index: usize,
    output_index: usize,
    item_id: String,
    call_id: String,
    name: String,
    arguments: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamContentKind {
    OutputText,
    Refusal,
}

struct SseDecoder {
    line: Vec<u8>,
    data: Vec<u8>,
    record_bytes: usize,
    pending_cr: bool,
}

impl SseDecoder {
    const MAX_RECORD_BYTES: usize = 256 * 1024;

    fn new() -> Self {
        Self {
            line: Vec::new(),
            data: Vec::new(),
            record_bytes: 0,
            pending_cr: false,
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<Vec<Vec<u8>>, AdapterError> {
        let mut records = Vec::new();
        for &byte in bytes {
            if self.pending_cr {
                self.pending_cr = false;
                if byte == b'\n' {
                    self.count_record_byte()?;
                    self.finish_line(&mut records);
                    continue;
                }
                self.finish_line(&mut records);
            }

            match byte {
                b'\r' => {
                    self.count_record_byte()?;
                    self.pending_cr = true;
                }
                b'\n' => {
                    self.count_record_byte()?;
                    self.finish_line(&mut records);
                }
                _ => {
                    self.count_record_byte()?;
                    self.line.push(byte);
                }
            }
        }
        Ok(records)
    }

    fn finish(&mut self) -> Result<Vec<Vec<u8>>, AdapterError> {
        let mut records = Vec::new();
        if self.pending_cr {
            self.pending_cr = false;
            self.finish_line(&mut records);
        }
        if self.record_bytes != 0 || !self.line.is_empty() || !self.data.is_empty() {
            return Err(AdapterError::invalid(
                "upstream_response",
                "upstream SSE stream ended in the middle of a record",
            ));
        }
        Ok(records)
    }

    fn count_record_byte(&mut self) -> Result<(), AdapterError> {
        let next = self.record_bytes.checked_add(1).ok_or_else(|| {
            AdapterError::invalid("upstream_response", "upstream SSE record size overflowed")
        })?;
        if next > Self::MAX_RECORD_BYTES {
            return Err(AdapterError::invalid(
                "upstream_response",
                format!(
                    "upstream SSE record exceeds the {} byte limit",
                    Self::MAX_RECORD_BYTES
                ),
            ));
        }
        self.record_bytes = next;
        Ok(())
    }

    fn finish_line(&mut self, records: &mut Vec<Vec<u8>>) {
        if self.line.is_empty() {
            if self.data.last() == Some(&b'\n') {
                self.data.pop();
            }
            records.push(std::mem::take(&mut self.data));
            self.record_bytes = 0;
            return;
        }

        if let Some(value) = self.line.strip_prefix(b"data:") {
            self.data
                .extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
            self.data.push(b'\n');
        }
        self.line.clear();
    }
}

impl StreamAdapter {
    pub fn new(context: &ResponseContext) -> Self {
        Self {
            context: context.clone(),
            decoder: SseDecoder::new(),
            chat_id: None,
            response_id: None,
            message_id: None,
            created_at: json!(0),
            text: String::new(),
            refusal: String::new(),
            usage: Value::Null,
            finish_reason: None,
            response_started: false,
            message_content_kind: None,
            message_output_index: None,
            tool_calls: Vec::new(),
            next_output_index: 0,
            completed: false,
            sequence_number: 0,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Vec<u8>>, AdapterError> {
        let records = self.decoder.push(bytes)?;
        self.accept_sse_records(records)
    }

    fn accept_sse_records(&mut self, records: Vec<Vec<u8>>) -> Result<Vec<Vec<u8>>, AdapterError> {
        let mut encoded = Vec::new();
        for data in records {
            if data.is_empty() {
                continue;
            }
            if self.completed {
                return Err(AdapterError::invalid(
                    "upstream_response",
                    "upstream SSE stream emitted data after the [DONE] event",
                ));
            }
            if data == b"[DONE]" {
                self.complete(&mut encoded)?;
                continue;
            }
            let chunk: Value = serde_json::from_slice(&data).map_err(|error| {
                AdapterError::invalid(
                    "upstream_response",
                    format!("upstream Chat SSE event is not valid JSON: {error}"),
                )
            })?;
            self.accept_chat_chunk(&chunk, &mut encoded)?;
        }
        Ok(encoded)
    }

    pub fn finish(&mut self) -> Result<Vec<Vec<u8>>, AdapterError> {
        let records = self.decoder.finish()?;
        let mut encoded = self.accept_sse_records(records)?;
        if self.completed {
            return Ok(encoded);
        }
        if self.finish_reason.is_none() {
            return Err(AdapterError::invalid(
                "upstream_response",
                "upstream SSE stream ended without a terminal finish reason or [DONE] event",
            ));
        }
        self.complete(&mut encoded)?;
        Ok(encoded)
    }

    fn accept_chat_chunk(
        &mut self,
        chunk: &Value,
        encoded: &mut Vec<Vec<u8>>,
    ) -> Result<(), AdapterError> {
        if let Some(usage) = chunk.get("usage").filter(|usage| !usage.is_null()) {
            self.usage = convert_usage(Some(usage));
        }
        let chunk_chat_id = match chunk.get("id") {
            Some(Value::String(chat_id)) => Some(chat_id.as_str()),
            Some(_) => {
                return Err(AdapterError::invalid(
                    "upstream_response",
                    "upstream stream event id is not a string",
                ));
            }
            None => None,
        };
        if let Some(expected) = self.chat_id.as_deref() {
            if chunk_chat_id.is_some_and(|actual| actual != expected) {
                return Err(AdapterError::invalid(
                    "upstream_response",
                    "upstream stream response id changed between events",
                ));
            }
        } else {
            let chat_id = chunk_chat_id.ok_or_else(|| {
                AdapterError::invalid("upstream_response", "upstream stream event has no id")
            })?;
            let (response_id, message_id) = response_ids(chat_id)?;
            self.chat_id = Some(chat_id.to_string());
            self.response_id = Some(response_id);
            self.message_id = Some(message_id);
            self.created_at = chunk.get("created").cloned().unwrap_or_else(|| json!(0));
        }
        self.start_response(encoded)?;

        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
        else {
            return Ok(());
        };
        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            self.finish_reason = Some(reason.to_string());
        }
        let Some(delta) = choice.get("delta") else {
            return Ok(());
        };
        if let Some(text) = delta.get("content").and_then(Value::as_str) {
            self.start_message(StreamContentKind::OutputText, encoded)?;
            if !text.is_empty() {
                self.text.push_str(text);
                let item_id = self.message_id()?.to_string();
                let output_index = self
                    .message_output_index
                    .expect("started message has an output index");
                self.emit(
                    json!({
                        "type": "response.output_text.delta",
                        "item_id": item_id,
                        "output_index": output_index,
                        "content_index": 0,
                        "delta": text,
                        "logprobs": [],
                    }),
                    encoded,
                )?;
            }
        }
        if let Some(refusal) = delta.get("refusal").and_then(Value::as_str) {
            self.start_message(StreamContentKind::Refusal, encoded)?;
            if !refusal.is_empty() {
                self.refusal.push_str(refusal);
                let item_id = self.message_id()?.to_string();
                let output_index = self
                    .message_output_index
                    .expect("started message has an output index");
                self.emit(
                    json!({
                        "type": "response.refusal.delta",
                        "item_id": item_id,
                        "output_index": output_index,
                        "content_index": 0,
                        "delta": refusal,
                    }),
                    encoded,
                )?;
            }
        }
        if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
            for tool_call in tool_calls {
                self.accept_tool_call(tool_call, encoded)?;
            }
        }
        Ok(())
    }

    fn start_response(&mut self, encoded: &mut Vec<Vec<u8>>) -> Result<(), AdapterError> {
        if self.response_started {
            return Ok(());
        }
        self.response_started = true;
        let response = self.context.response_value(
            self.response_id()?,
            self.created_at.clone(),
            "in_progress",
            Vec::new(),
            Value::Null,
            false,
        );
        self.emit(
            json!({"type": "response.created", "response": response}),
            encoded,
        )?;
        let response = self.context.response_value(
            self.response_id()?,
            self.created_at.clone(),
            "in_progress",
            Vec::new(),
            Value::Null,
            false,
        );
        self.emit(
            json!({"type": "response.in_progress", "response": response}),
            encoded,
        )
    }

    fn start_message(
        &mut self,
        kind: StreamContentKind,
        encoded: &mut Vec<Vec<u8>>,
    ) -> Result<(), AdapterError> {
        if let Some(existing) = self.message_content_kind {
            if existing != kind {
                return Err(AdapterError::invalid(
                    "upstream_response",
                    "upstream stream changed assistant content between text and refusal",
                ));
            }
            return Ok(());
        }
        self.message_content_kind = Some(kind);
        let output_index = self.next_output_index;
        self.next_output_index += 1;
        self.message_output_index = Some(output_index);
        let item_id = self.message_id()?.to_string();
        self.emit(
            json!({
                "type": "response.output_item.added",
                "output_index": output_index,
                "item": {
                    "id": item_id,
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                },
            }),
            encoded,
        )?;
        let item_id = self.message_id()?.to_string();
        let part = match kind {
            StreamContentKind::OutputText => output_text_part(""),
            StreamContentKind::Refusal => refusal_part(""),
        };
        self.emit(
            json!({
                "type": "response.content_part.added",
                "item_id": item_id,
                "output_index": output_index,
                "content_index": 0,
                "part": part,
            }),
            encoded,
        )
    }

    fn accept_tool_call(
        &mut self,
        delta: &Value,
        encoded: &mut Vec<Vec<u8>>,
    ) -> Result<(), AdapterError> {
        let chat_index = delta.get("index").and_then(Value::as_u64).ok_or_else(|| {
            AdapterError::invalid("upstream_response", "streaming function call has no index")
        })? as usize;
        let existing = self
            .tool_calls
            .iter()
            .position(|call| call.chat_index == chat_index);
        let call_position = if let Some(position) = existing {
            let call = &self.tool_calls[position];
            if let Some(call_id) = delta.get("id") {
                let call_id = call_id.as_str().ok_or_else(|| {
                    AdapterError::invalid(
                        "upstream_response",
                        "streaming tool-call identity changed to a non-string id",
                    )
                })?;
                if call_id != call.call_id {
                    return Err(AdapterError::invalid(
                        "upstream_response",
                        "streaming tool-call identity changed between events",
                    ));
                }
            }
            if let Some(name) = delta.pointer("/function/name") {
                let name = name.as_str().ok_or_else(|| {
                    AdapterError::invalid(
                        "upstream_response",
                        "streaming tool-call identity changed to a non-string name",
                    )
                })?;
                if name != call.name {
                    return Err(AdapterError::invalid(
                        "upstream_response",
                        "streaming tool-call identity changed between events",
                    ));
                }
            }
            position
        } else {
            let call_id = delta.get("id").and_then(Value::as_str).ok_or_else(|| {
                AdapterError::invalid("upstream_response", "streaming function call has no id")
            })?;
            let name = delta
                .pointer("/function/name")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    AdapterError::invalid(
                        "upstream_response",
                        "streaming function call has no name",
                    )
                })?;
            let call_suffix = required_id_suffix(call_id, "call_", "streaming function call")?;
            let output_index = self.next_output_index;
            self.next_output_index += 1;
            self.tool_calls.push(StreamToolCall {
                chat_index,
                output_index,
                item_id: format!("fc_{call_suffix}"),
                call_id: call_id.to_string(),
                name: name.to_string(),
                arguments: String::new(),
            });
            let call = self.tool_calls.last().expect("function call inserted");
            let item = stream_function_call_item(call, "in_progress");
            self.emit(
                json!({
                    "type": "response.output_item.added",
                    "output_index": output_index,
                    "item": item,
                }),
                encoded,
            )?;
            self.tool_calls.len() - 1
        };

        let arguments_delta = delta
            .pointer("/function/arguments")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !arguments_delta.is_empty() {
            let (item_id, output_index) = {
                let call = &mut self.tool_calls[call_position];
                call.arguments.push_str(arguments_delta);
                (call.item_id.clone(), call.output_index)
            };
            self.emit(
                json!({
                    "type": "response.function_call_arguments.delta",
                    "item_id": item_id,
                    "output_index": output_index,
                    "delta": arguments_delta,
                }),
                encoded,
            )?;
        }
        Ok(())
    }

    fn complete(&mut self, encoded: &mut Vec<Vec<u8>>) -> Result<(), AdapterError> {
        if self.completed {
            return Ok(());
        }
        if !self.response_started {
            return Err(AdapterError::invalid(
                "upstream_response",
                "upstream stream ended before a response event",
            ));
        }
        if self.message_content_kind.is_none() && self.tool_calls.is_empty() {
            self.start_message(StreamContentKind::OutputText, encoded)?;
        }
        self.completed = true;
        let incomplete = self.finish_reason.as_deref() == Some("length");
        let status = if incomplete {
            "incomplete"
        } else {
            "completed"
        };
        let mut output = Vec::new();
        if let Some(kind) = self.message_content_kind {
            let output_index = self
                .message_output_index
                .expect("started message has an output index");
            let item = match kind {
                StreamContentKind::OutputText => {
                    let item_id = self.message_id()?.to_string();
                    let text = self.text.clone();
                    self.emit(
                        json!({
                            "type": "response.output_text.done",
                            "item_id": item_id,
                            "output_index": output_index,
                            "content_index": 0,
                            "text": text,
                            "logprobs": [],
                        }),
                        encoded,
                    )?;
                    let item_id = self.message_id()?.to_string();
                    let text = self.text.clone();
                    self.emit(
                        json!({
                            "type": "response.content_part.done",
                            "item_id": item_id,
                            "output_index": output_index,
                            "content_index": 0,
                            "part": output_text_part(&text),
                        }),
                        encoded,
                    )?;
                    message_item(self.message_id()?, status, &self.text)
                }
                StreamContentKind::Refusal => {
                    let item_id = self.message_id()?.to_string();
                    let refusal = self.refusal.clone();
                    self.emit(
                        json!({
                            "type": "response.refusal.done",
                            "item_id": item_id,
                            "output_index": output_index,
                            "content_index": 0,
                            "refusal": refusal,
                        }),
                        encoded,
                    )?;
                    let item_id = self.message_id()?.to_string();
                    let refusal = self.refusal.clone();
                    self.emit(
                        json!({
                            "type": "response.content_part.done",
                            "item_id": item_id,
                            "output_index": output_index,
                            "content_index": 0,
                            "part": refusal_part(&refusal),
                        }),
                        encoded,
                    )?;
                    refusal_message_item(self.message_id()?, status, &self.refusal)
                }
            };
            self.emit(
                json!({
                    "type": "response.output_item.done",
                    "output_index": output_index,
                    "item": item.clone(),
                }),
                encoded,
            )?;
            output.push((output_index, item));
        }
        for call in self.tool_calls.clone() {
            self.emit(
                json!({
                    "type": "response.function_call_arguments.done",
                    "item_id": call.item_id,
                    "output_index": call.output_index,
                    "name": call.name,
                    "arguments": call.arguments,
                }),
                encoded,
            )?;
            let item = stream_function_call_item(&call, status);
            self.emit(
                json!({
                    "type": "response.output_item.done",
                    "output_index": call.output_index,
                    "item": item,
                }),
                encoded,
            )?;
            output.push((call.output_index, stream_function_call_item(&call, status)));
        }
        output.sort_by_key(|(index, _)| *index);
        let output = output.into_iter().map(|(_, item)| item).collect();
        let response = self.context.response_value(
            self.response_id()?,
            self.created_at.clone(),
            status,
            output,
            self.usage.clone(),
            incomplete,
        );
        self.emit(
            json!({"type": "response.completed", "response": response}),
            encoded,
        )
    }

    fn response_id(&self) -> Result<&str, AdapterError> {
        self.response_id.as_deref().ok_or_else(|| {
            AdapterError::invalid("upstream_response", "upstream stream has no response id")
        })
    }

    fn message_id(&self) -> Result<&str, AdapterError> {
        self.message_id.as_deref().ok_or_else(|| {
            AdapterError::invalid("upstream_response", "upstream stream has no message id")
        })
    }

    fn emit(&mut self, mut event: Value, encoded: &mut Vec<Vec<u8>>) -> Result<(), AdapterError> {
        let sequence_number = self.sequence_number;
        let next_sequence_number = sequence_number.checked_add(1).ok_or_else(|| {
            AdapterError::invalid(
                "upstream_response",
                "Responses stream sequence number is exhausted",
            )
        })?;
        event
            .as_object_mut()
            .expect("adapter events are objects")
            .insert("sequence_number".to_string(), json!(sequence_number));
        let event_type = event
            .get("type")
            .and_then(Value::as_str)
            .expect("adapter events have a type");
        let data = serde_json::to_string(&event).map_err(|error| {
            AdapterError::invalid(
                "upstream_response",
                format!("could not encode Responses stream event: {error}"),
            )
        })?;
        self.sequence_number = next_sequence_number;
        encoded.push(format!("event: {event_type}\ndata: {data}\n\n").into_bytes());
        Ok(())
    }
}

impl ResponseContext {
    fn response_value(
        &self,
        response_id: &str,
        created_at: Value,
        status: &str,
        output: Vec<Value>,
        usage: Value,
        incomplete: bool,
    ) -> Value {
        json!({
            "id": response_id,
            "object": "response",
            "created_at": created_at.clone(),
            "status": status,
            "completed_at": if status == "completed" {
                created_at
            } else {
                Value::Null
            },
            "error": null,
            "incomplete_details": if incomplete {
                json!({"reason": "max_output_tokens"})
            } else {
                Value::Null
            },
            "instructions": self.instructions,
            "max_output_tokens": self.max_output_tokens,
            "metadata": self.metadata,
            "model": self.public_model,
            "output": output,
            "parallel_tool_calls": self.parallel_tool_calls,
            "previous_response_id": null,
            "reasoning": null,
            "store": self.store,
            "temperature": self.temperature,
            "text": self.text,
            "tool_choice": self.tool_choice,
            "tools": self.tools,
            "top_p": self.top_p,
            "truncation": self.truncation,
            "usage": usage,
        })
    }
}

fn message_item(message_id: &str, status: &str, text: &str) -> Value {
    message_content_item(message_id, status, vec![output_text_part(text)])
}

fn refusal_message_item(message_id: &str, status: &str, refusal: &str) -> Value {
    message_content_item(message_id, status, vec![refusal_part(refusal)])
}

fn message_content_item(message_id: &str, status: &str, content: Vec<Value>) -> Value {
    json!({
        "id": message_id,
        "type": "message",
        "status": status,
        "role": "assistant",
        "content": content,
    })
}

fn output_text_part(text: &str) -> Value {
    json!({
        "type": "output_text",
        "text": text,
        "annotations": [],
        "logprobs": [],
    })
}

fn refusal_part(refusal: &str) -> Value {
    json!({
        "type": "refusal",
        "refusal": refusal,
    })
}

fn function_call_item(tool_call: &Value, status: &str) -> Result<Value, AdapterError> {
    let call_id = tool_call.get("id").and_then(Value::as_str).ok_or_else(|| {
        AdapterError::invalid("upstream_response", "upstream function call has no id")
    })?;
    let function = tool_call.get("function").ok_or_else(|| {
        AdapterError::invalid(
            "upstream_response",
            "upstream function call has no function",
        )
    })?;
    let name = function
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AdapterError::invalid("upstream_response", "upstream function call has no name")
        })?;
    let arguments = function
        .get("arguments")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AdapterError::invalid(
                "upstream_response",
                "upstream function call has no arguments",
            )
        })?;
    let call_suffix = required_id_suffix(call_id, "call_", "upstream function call")?;
    Ok(json!({
        "id": format!("fc_{call_suffix}"),
        "type": "function_call",
        "status": status,
        "call_id": call_id,
        "name": name,
        "arguments": arguments,
    }))
}

fn stream_function_call_item(call: &StreamToolCall, status: &str) -> Value {
    json!({
        "id": call.item_id,
        "type": "function_call",
        "status": status,
        "call_id": call.call_id,
        "name": call.name,
        "arguments": call.arguments,
    })
}

fn convert_usage(usage: Option<&Value>) -> Value {
    let Some(usage) = usage else {
        return Value::Null;
    };
    let input_tokens = usage
        .get("prompt_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output_tokens = usage
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total_tokens = usage
        .get("total_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(input_tokens.saturating_add(output_tokens));
    let cached_tokens = usage
        .pointer("/prompt_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning_tokens = usage
        .pointer("/completion_tokens_details/reasoning_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    json!({
        "input_tokens": input_tokens,
        "input_tokens_details": {
            "cache_write_tokens": 0,
            "cached_tokens": cached_tokens,
        },
        "output_tokens": output_tokens,
        "output_tokens_details": {
            "reasoning_tokens": reasoning_tokens,
        },
        "total_tokens": total_tokens,
    })
}

fn response_ids(chat_id: &str) -> Result<(String, String), AdapterError> {
    let suffix = required_id_suffix(chat_id, "chatcmpl-", "upstream Chat response")?;
    Ok((format!("resp_{suffix}"), format!("msg_{suffix}")))
}

fn required_id_suffix<'a>(id: &'a str, prefix: &str, kind: &str) -> Result<&'a str, AdapterError> {
    id.strip_prefix(prefix)
        .filter(|suffix| !suffix.is_empty())
        .ok_or_else(|| {
            AdapterError::invalid(
                "upstream_response",
                format!("{kind} id {id:?} does not have the expected {prefix} prefix"),
            )
        })
}

fn default_text_config() -> Value {
    json!({"format": {"type": "text"}})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream_context() -> ResponseContext {
        let request = json!({
            "model": "public-model",
            "input": "hello",
            "stream": true,
        });
        to_chat_request(&request, "public-model")
            .expect("valid Responses request")
            .1
    }

    #[test]
    fn request_and_response_conversion_preserve_the_supported_contract() {
        let request = json!({
            "model": "public-model",
            "instructions": "Be concise.",
            "input": [
                {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "Weather?"}],
                },
                {
                    "type": "function_call",
                    "call_id": "call_previous",
                    "name": "lookup",
                    "arguments": "{\"city\":\"Paris\"}",
                },
                {
                    "type": "function_call_output",
                    "call_id": "call_previous",
                    "output": "{\"temperature\":18}",
                },
            ],
            "max_output_tokens": 32,
            "temperature": 0.2,
            "top_p": 0.9,
            "stream": true,
            "parallel_tool_calls": false,
            "store": false,
            "metadata": {"request_id": "req-1"},
            "truncation": "disabled",
            "text": {"format": {"type": "text"}},
            "stream_options": {"include_obfuscation": false},
            "reasoning": {"effort": "medium"},
            "tools": [{
                "type": "function",
                "name": "lookup",
                "description": "Look up weather",
                "parameters": {"type": "object"},
                "strict": true,
            }],
            "tool_choice": {"type": "function", "name": "lookup"},
        });

        let (chat, context) =
            to_chat_request(&request, "public-model").expect("supported Responses request");

        assert_eq!(chat["model"], "public-model");
        assert_eq!(
            chat["messages"],
            json!([
                {"role": "system", "content": "Be concise."},
                {"role": "user", "content": [{"type": "text", "text": "Weather?"}]},
                {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_previous",
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "arguments": "{\"city\":\"Paris\"}",
                        },
                    }],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_previous",
                    "content": "{\"temperature\":18}",
                },
            ])
        );
        assert_eq!(chat["max_tokens"], 32);
        assert_eq!(chat["stream_options"], json!({"include_usage": true}));
        assert_eq!(
            chat["tools"][0],
            json!({
                "type": "function",
                "function": {
                    "name": "lookup",
                    "description": "Look up weather",
                    "parameters": {"type": "object"},
                    "strict": true,
                },
            })
        );
        assert_eq!(
            chat["tool_choice"],
            json!({"type": "function", "function": {"name": "lookup"}})
        );
        assert!(chat.get("metadata").is_none());
        assert!(chat.get("reasoning").is_none());

        let upstream = br#"{
            "id":"chatcmpl-contract",
            "created":1784907001,
            "choices":[{
                "message":{
                    "content":"Partial answer",
                    "tool_calls":[{
                        "id":"call_weather",
                        "function":{"name":"lookup","arguments":"{\"city\":\"Paris\"}"}
                    }]
                },
                "finish_reason":"length"
            }],
            "usage":{
                "prompt_tokens":8,
                "completion_tokens":6,
                "total_tokens":14,
                "prompt_tokens_details":{"cached_tokens":2},
                "completion_tokens_details":{"reasoning_tokens":3}
            }
        }"#;
        let converted = from_chat_response(upstream, &context).expect("supported Chat response");
        let response: Value = serde_json::from_slice(&converted).expect("Responses JSON");

        assert_eq!(response["id"], "resp_contract");
        assert_eq!(response["status"], "incomplete");
        assert_eq!(
            response["incomplete_details"],
            json!({"reason": "max_output_tokens"})
        );
        assert_eq!(response["metadata"], json!({"request_id": "req-1"}));
        assert_eq!(response["parallel_tool_calls"], false);
        assert_eq!(
            response["output"][0]["content"][0]["text"],
            "Partial answer"
        );
        assert_eq!(response["output"][1]["id"], "fc_weather");
        assert_eq!(response["output"][1]["call_id"], "call_weather");
        assert_eq!(
            response["usage"]["input_tokens_details"]["cached_tokens"],
            2
        );
        assert_eq!(
            response["usage"]["output_tokens_details"]["reasoning_tokens"],
            3
        );
    }

    #[test]
    fn minimal_request_uses_documented_defaults() {
        let request = json!({"model": "public-model", "input": "hello"});
        let (chat, context) =
            to_chat_request(&request, "public-model").expect("minimal Responses request");

        assert_eq!(
            chat,
            json!({
                "model": "public-model",
                "messages": [{"role": "user", "content": "hello"}],
            })
        );

        let converted = from_chat_response(
            br#"{"id":"chatcmpl-defaults","choices":[{"message":{"content":"hi"},"finish_reason":"stop"}]}"#,
            &context,
        )
        .expect("minimal Chat response");
        let response: Value = serde_json::from_slice(&converted).expect("Responses JSON");
        assert_eq!(response["status"], "completed");
        assert_eq!(response["completed_at"], 0);
        assert_eq!(response["parallel_tool_calls"], true);
        assert_eq!(response["store"], false);
        assert_eq!(response["truncation"], "disabled");
        assert_eq!(response["tool_choice"], "auto");
        assert_eq!(response["tools"], json!([]));
        assert_eq!(response["text"], default_text_config());
        assert!(response["usage"].is_null());
    }

    #[test]
    fn request_conversion_rejects_invalid_supported_shapes() {
        let cases = [
            (json!([]), "body"),
            (json!({"input": "hello"}), "model"),
            (json!({"model": "m"}), "input"),
            (json!({"model": "m", "input": 1}), "input"),
            (
                json!({"model": "m", "input": "hello", "unknown": true}),
                "unknown",
            ),
            (
                json!({"model": "m", "input": "hello", "store": true}),
                "store",
            ),
            (
                json!({"model": "m", "input": "hello", "truncation": "auto"}),
                "truncation",
            ),
            (
                json!({"model": "m", "input": "hello", "text": {"format": {"type": "json_schema"}}}),
                "text",
            ),
            (
                json!({"model": "m", "input": "hello", "stream_options": {"include_obfuscation": true}}),
                "stream_options",
            ),
            (
                json!({"model": "m", "input": "hello", "stream_options": {"other": true}}),
                "stream_options",
            ),
            (
                json!({"model": "m", "input": "hello", "stream_options": {"include_obfuscation": "no"}}),
                "stream_options",
            ),
            (
                json!({"model": "m", "input": "hello", "max_output_tokens": 0}),
                "max_output_tokens",
            ),
        ];

        for (request, expected_param) in cases {
            let error = to_chat_request(&request, "m")
                .expect_err("invalid supported request shape must fail");
            assert_eq!(error.param, expected_param, "request: {request}");
        }
    }

    #[test]
    fn request_conversion_rejects_invalid_messages_tools_and_choices() {
        let invalid_inputs = [
            json!([null]),
            json!([{"type": "image_generation_call"}]),
            json!([{"type": "message", "content": "missing role"}]),
            json!([{"type": "message", "role": "user"}]),
            json!([{"type": "message", "role": "user", "content": 1}]),
            json!([{"type": "message", "role": "user", "content": [null]}]),
            json!([{"type": "message", "role": "user", "content": [{}]}]),
            json!([{"type": "message", "role": "user", "content": [{"type": "image"}]}]),
            json!([{"type": "message", "role": "user", "content": [{"type": "input_text"}]}]),
            json!([{"type": "function_call", "name": "lookup", "arguments": "{}"}]),
            json!([{"type": "function_call", "call_id": "call_1", "arguments": "{}"}]),
            json!([{"type": "function_call", "call_id": "call_1", "name": "lookup"}]),
            json!([{"type": "function_call_output", "output": "{}"}]),
            json!([{"type": "function_call_output", "call_id": "call_1", "output": {}}]),
        ];
        for input in invalid_inputs {
            let request = json!({"model": "m", "input": input});
            let error =
                to_chat_request(&request, "m").expect_err("invalid input item must be rejected");
            assert_eq!(error.param, "input", "request: {request}");
        }

        let invalid_tools = [
            json!({}),
            json!([null]),
            json!([{"type": "file_search"}]),
            json!([{"type": "function"}]),
        ];
        for tools in invalid_tools {
            let request = json!({"model": "m", "input": "hello", "tools": tools});
            let error = to_chat_request(&request, "m").expect_err("invalid tools must be rejected");
            assert_eq!(error.param, "tools", "request: {request}");
        }

        for tool_choice in [
            json!("invalid"),
            json!({"type": "function"}),
            json!({"type": "file_search", "name": "lookup"}),
        ] {
            let request = json!({"model": "m", "input": "hello", "tool_choice": tool_choice});
            let error =
                to_chat_request(&request, "m").expect_err("invalid tool choice must be rejected");
            assert_eq!(error.param, "tool_choice", "request: {request}");
        }
    }

    #[test]
    fn response_conversion_rejects_malformed_upstream_shapes() {
        let context = stream_context();
        let cases: &[&[u8]] = &[
            b"not-json",
            br#"{"choices":[]}"#,
            br#"{"id":"chatcmpl-empty","choices":[]}"#,
            br#"{"id":"chatcmpl-empty","choices":[{}]}"#,
            br#"{"id":"chatcmpl-empty","choices":[{"message":{}}]}"#,
            br#"{"id":"wrong-prefix","choices":[{"message":{"content":"hi"}}]}"#,
            br#"{"id":"chatcmpl-tool","choices":[{"message":{"tool_calls":[{}]}}]}"#,
            br#"{"id":"chatcmpl-tool","choices":[{"message":{"tool_calls":[{"id":"call_1"}]}}]}"#,
            br#"{"id":"chatcmpl-tool","choices":[{"message":{"tool_calls":[{"id":"call_1","function":{}}]}}]}"#,
            br#"{"id":"chatcmpl-tool","choices":[{"message":{"tool_calls":[{"id":"call_1","function":{"name":"lookup"}}]}}]}"#,
            br#"{"id":"chatcmpl-tool","choices":[{"message":{"tool_calls":[{"id":"wrong","function":{"name":"lookup","arguments":"{}"}}]}}]}"#,
        ];

        for body in cases {
            let error = from_chat_response(body, &context)
                .expect_err("malformed upstream response must fail closed");
            assert_eq!(error.param, "upstream_response");
        }
    }

    #[test]
    fn stream_adapter_accepts_all_sse_line_endings_across_chunks() {
        let chat_event = r#"{"id":"chatcmpl-lines","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}"#;
        let delimiters: &[&[u8]] = &[
            b"\n\n",
            b"\n\r",
            b"\n\r\n",
            b"\r\r",
            b"\r\r\n",
            b"\r\n\n",
            b"\r\n\r",
            b"\r\n\r\n",
        ];

        for delimiter in delimiters {
            let mut wire = Vec::new();
            wire.extend_from_slice(b"data: ");
            wire.extend_from_slice(chat_event.as_bytes());
            wire.extend_from_slice(delimiter);
            wire.extend_from_slice(b"data: [DONE]");
            wire.extend_from_slice(delimiter);

            let mut adapter = StreamAdapter::new(&stream_context());
            let mut events = Vec::new();
            for byte in wire {
                events.extend(adapter.push(&[byte]).expect("valid SSE byte"));
            }
            events.extend(adapter.finish().expect("completed SSE stream"));

            let output = String::from_utf8(events.concat()).expect("Responses events are UTF-8");
            assert!(
                output.contains("event: response.output_text.delta\n")
                    && output.contains(r#""delta":"ok""#)
                    && output.contains("event: response.completed\n"),
                "delimiter {delimiter:?} did not produce a completed response: {output}"
            );
        }
    }

    #[test]
    fn stream_adapter_rejects_an_oversized_sse_record_with_a_delimiter() {
        let chat_event = json!({
            "id": "chatcmpl-large",
            "object": "chat.completion.chunk",
            "created": 1784907001u64,
            "choices": [{
                "index": 0,
                "delta": {"content": "x".repeat(256 * 1024)},
                "finish_reason": null,
            }],
        });
        let wire = format!("data: {chat_event}\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let error = adapter
            .push(wire.as_bytes())
            .expect_err("oversized SSE record must be rejected");

        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("exceeds"),
            "error must explain the bounded SSE record: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_rejects_clean_eof_without_a_terminal_signal() {
        let chat_event = r#"{"id":"chatcmpl-truncated","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}"#;
        let wire = format!("data: {chat_event}\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let emitted = adapter
            .push(wire.as_bytes())
            .expect("complete non-terminal SSE record");
        assert!(
            !String::from_utf8(emitted.concat())
                .expect("Responses events are UTF-8")
                .contains("response.completed"),
            "a delta must not complete the response"
        );

        let error = adapter
            .finish()
            .expect_err("EOF without a terminal signal must fail");
        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("terminal"),
            "error must explain the missing terminal signal: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_rejects_events_after_done() {
        let terminal = r#"{"id":"chatcmpl-done","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}"#;
        let late = r#"{"id":"chatcmpl-done","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"late"},"finish_reason":null}]}"#;
        let wire = format!("data: {terminal}\n\ndata: [DONE]\n\ndata: {late}\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let error = adapter
            .push(wire.as_bytes())
            .expect_err("events after [DONE] must be rejected");

        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("[DONE]"),
            "error must explain the terminal stream boundary: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_rejects_a_partial_record_at_eof() {
        let terminal = r#"{"id":"chatcmpl-partial","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}"#;
        let wire = format!("data: {terminal}\n\ndata: {{\"id\"");
        let mut adapter = StreamAdapter::new(&stream_context());

        adapter
            .push(wire.as_bytes())
            .expect("complete terminal record before truncated record");
        let error = adapter
            .finish()
            .expect_err("partial SSE record must not be discarded at EOF");

        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("middle of a record"),
            "error must explain the truncated record: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_rejects_response_id_changes() {
        let first = r#"{"id":"chatcmpl-first","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":null}]}"#;
        let changed = r#"{"id":"chatcmpl-other","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"content":"b"},"finish_reason":"stop"}]}"#;
        let wire = format!("data: {first}\n\ndata: {changed}\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let error = adapter
            .push(wire.as_bytes())
            .expect_err("response ID changes must be rejected");

        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("changed"),
            "error must explain the response identity mismatch: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_rejects_tool_call_identity_changes() {
        let first = r#"{"id":"chatcmpl-tools","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_first","type":"function","function":{"name":"lookup","arguments":""}}]},"finish_reason":null}]}"#;
        let changed = r#"{"id":"chatcmpl-tools","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_other","function":{"name":"replace","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#;
        let wire = format!("data: {first}\n\ndata: {changed}\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let error = adapter
            .push(wire.as_bytes())
            .expect_err("tool-call identity changes must be rejected");

        assert_eq!(error.param, "upstream_response");
        assert!(
            error.message.contains("tool-call identity changed"),
            "error must explain the tool-call identity mismatch: {error:?}"
        );
    }

    #[test]
    fn stream_adapter_preserves_streaming_refusals() {
        let first = r#"{"id":"chatcmpl-refusal","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"refusal":"I cannot"},"finish_reason":null}]}"#;
        let second = r#"{"id":"chatcmpl-refusal","object":"chat.completion.chunk","created":1784907001,"choices":[{"index":0,"delta":{"refusal":" help."},"finish_reason":"stop"}]}"#;
        let wire = format!("data: {first}\n\ndata: {second}\n\ndata: [DONE]\n\n");
        let mut adapter = StreamAdapter::new(&stream_context());

        let mut events = adapter
            .push(wire.as_bytes())
            .expect("valid streaming refusal");
        events.extend(adapter.finish().expect("completed streaming refusal"));
        let output = String::from_utf8(events.concat()).expect("Responses events are UTF-8");

        assert!(
            output.matches("event: response.refusal.delta\n").count() == 2
                && output.contains(r#""delta":"I cannot""#)
                && output.contains(r#""delta":" help.""#)
                && output.contains("event: response.refusal.done\n")
                && output.contains(r#""refusal":"I cannot help.""#),
            "refusal deltas and terminal value must be preserved: {output}"
        );
        assert!(
            !output.contains("response.output_text"),
            "refusal must not emit output-text events: {output}"
        );
    }
}
