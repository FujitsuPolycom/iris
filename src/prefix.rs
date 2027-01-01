use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Mutex;

use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};

/// Fixed canonical block size (~64 tokens, matching Flare's `page_tokens = 64`).
pub const BLOCK_BYTES: usize = 256;

/// Estimated tokens per full canonical block.
pub const TOKENS_PER_BLOCK: u64 = 64;

/// Default bounded LRU capacity for prefix block hashes.
pub const DEFAULT_PREFIX_LRU_ENTRIES: usize = 32_768;

/// Default bounded LRU capacity for stateful `/v1/responses` replica pins.
pub const DEFAULT_RESPONSE_PIN_LRU_ENTRIES: usize = 8_192;

/// Default bounded LRU capacity for `flare.continuations.v1.ContinuationService` pins.
pub const DEFAULT_CONTINUATION_PIN_LRU_ENTRIES: usize = 8_192;

/// Maximum accepted `/v1/responses` ID length for replica pinning.
pub const MAX_RESPONSE_ID_LEN: usize = 256;

/// Validate an OpenAI/HyperFlare `/v1/responses` identifier (`1..=256` printable
/// non-whitespace ASCII bytes without path/URL delimiters or dot segments).
pub fn is_valid_response_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_RESPONSE_ID_LEN
        && !matches!(id, "." | "..")
        && id
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'/' | b'\\' | b'?' | b'#' | b'%' | b';'))
}

fn normalize_response_id(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if is_valid_response_id(trimmed) {
        Some(trimmed.to_owned())
    } else {
        None
    }
}

/// Conservative estimated prefill tokens per multimodal image block.
const ESTIMATED_TOKENS_PER_IMAGE: u64 = 256;

/// Upper bound on canonical bytes hashed per request (4 MiB ~ 1M tokens).
const MAX_CANONICAL_BYTES: usize = 4 * 1024 * 1024;

/// Maximum number of backends representable in the zero-alloc `u64` bitmask.
pub const MAX_BACKENDS: usize = 64;

/// Extracted canonical prefix representation for an inference request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrefixAnalysis {
    pub model: Option<String>,
    /// Optional stateful `/v1/responses` parent response ID (`previous_response_id`).
    pub previous_response_id: Option<String>,
    /// Chained 64-bit hashes of full 256-byte canonical blocks (`H_0, H_1, ...`).
    pub blocks: Vec<u64>,
    /// Message-boundary fallback anchors `(hash, byte_len)` for short multi-turn stickiness.
    pub anchors: Vec<(u64, usize)>,
    pub total_bytes: usize,
    pub estimated_tokens: u64,
}

impl PrefixAnalysis {
    pub fn has_prefix(&self) -> bool {
        !self.blocks.is_empty() || !self.anchors.is_empty()
    }
}

/// Per-backend match summary returned by [`PrefixIndex::match_backends`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrefixMatch {
    pub matched_blocks: usize,
    pub total_blocks: usize,
    pub matched_bytes: usize,
    pub estimated_uncached_tokens: u64,
}

/// Zero-copy string digest: hashes borrowed JSON `&str` directly into BLAKE3 without
/// copying multi-megabyte base64 image payloads into heap `String`s.
#[derive(Debug, Clone, Copy)]
struct HashedStr([u8; 16]);

impl<'de> Deserialize<'de> for HashedStr {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = HashedStr;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(HashedStr(hash_slice_16(v.as_bytes())))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(HashedStr(hash_slice_16(b"")))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// `image_url` field supporting `"data:image/..."` or `{"url": "...", "detail": "..."}`
/// with zero-copy BLAKE3 hashing of the URL string.
#[derive(Debug, Clone, Copy)]
struct HashedImageUrl([u8; 16]);

impl<'de> Deserialize<'de> for HashedImageUrl {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = HashedImageUrl;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("image_url string or object")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(HashedImageUrl(hash_slice_16(v.as_bytes())))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut url_hash: Option<HashedStr> = None;
                let mut detail: Option<String> = None;
                while let Some(k) = map.next_key::<String>()? {
                    match k.as_str() {
                        "url" => url_hash = map.next_value()?,
                        "detail" => detail = map.next_value()?,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                let base = url_hash.map(|h| h.0).unwrap_or_else(|| hash_slice_16(b""));
                if let Some(d) = detail.as_deref() {
                    let mut h = blake3::Hasher::new();
                    h.update(&base);
                    h.update(&[0]);
                    h.update(d.as_bytes());
                    let mut out = [0u8; 16];
                    out.copy_from_slice(&h.finalize().as_bytes()[..16]);
                    Ok(HashedImageUrl(out))
                } else {
                    Ok(HashedImageUrl(base))
                }
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(HashedImageUrl(hash_slice_16(b"")))
            }
        }
        deserializer.deserialize_any(V)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawReasoning {
    Str(String),
    Obj { effort: Option<String> },
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawPrompt {
    Str(String),
    Arr(Vec<RawPromptElem>),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawPromptElem {
    Str(String),
    Int(i64),
}

enum RawInput {
    Str(String),
    Arr(Vec<RawMessage>),
}

impl<'de> Deserialize<'de> for RawInput {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = RawInput;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("input string or array")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RawInput::Str(v.to_owned()))
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut items = Vec::new();
                while let Some(m) = seq.next_element()? {
                    items.push(m);
                }
                Ok(RawInput::Arr(items))
            }
        }
        deserializer.deserialize_any(V)
    }
}

enum RawMessage {
    Obj {
        role: Option<String>,
        name: Option<String>,
        content: Option<RawContent>,
        text: Option<String>,
        output: Option<RawContent>,
        tool_calls: Option<serde_json::Value>,
        tool_call_id: Option<String>,
        call_id: Option<String>,
    },
    Str(String),
}

impl<'de> Deserialize<'de> for RawMessage {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = RawMessage;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("message object or string")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RawMessage::Str(v.to_owned()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let (mut role, mut name, mut content, mut text, mut output) =
                    (None, None, None, None, None);
                let (mut tool_calls, mut tool_call_id, mut call_id) = (None, None, None);
                while let Some(k) = map.next_key::<String>()? {
                    match k.as_str() {
                        "role" => role = map.next_value()?,
                        "name" => name = map.next_value()?,
                        "content" => content = map.next_value()?,
                        "text" => text = map.next_value()?,
                        "output" => output = map.next_value()?,
                        "tool_calls" => tool_calls = map.next_value()?,
                        "tool_call_id" => tool_call_id = map.next_value()?,
                        "call_id" => call_id = map.next_value()?,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(RawMessage::Obj {
                    role,
                    name,
                    content,
                    text,
                    output,
                    tool_calls,
                    tool_call_id,
                    call_id,
                })
            }
        }
        deserializer.deserialize_any(V)
    }
}

enum RawContent {
    Str(String),
    Parts(Vec<RawContentPart>),
}

impl<'de> Deserialize<'de> for RawContent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = RawContent;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("content string or parts array")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RawContent::Str(v.to_owned()))
            }
            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut parts = Vec::new();
                while let Some(p) = seq.next_element()? {
                    parts.push(p);
                }
                Ok(RawContent::Parts(parts))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(RawContent::Str(String::new()))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(RawContent::Str(String::new()))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(RawContent::Str(String::new()))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(RawContent::Str(String::new()))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(RawContent::Str(String::new()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(RawContent::Str(String::new()))
            }
        }
        deserializer.deserialize_any(V)
    }
}

enum RawContentPart {
    Obj {
        kind: Option<String>,
        text: Option<String>,
        image_url: Option<HashedImageUrl>,
        data: Option<HashedStr>,
    },
    Str(String),
}

impl<'de> Deserialize<'de> for RawContentPart {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = RawContentPart;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("content part object or string")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RawContentPart::Str(v.to_owned()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let (mut kind, mut text, mut image_url, mut data) = (None, None, None, None);
                while let Some(k) = map.next_key::<String>()? {
                    match k.as_str() {
                        "type" => kind = map.next_value()?,
                        "text" => text = map.next_value()?,
                        "image_url" => image_url = map.next_value()?,
                        "data" => data = map.next_value()?,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(RawContentPart::Obj {
                    kind,
                    text,
                    image_url,
                    data,
                })
            }
        }
        deserializer.deserialize_any(V)
    }
}

fn deserialize_opt_string_tolerant<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an optional string")
        }
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(v.to_owned()))
        }
        fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }
    deserializer.deserialize_any(V)
}

#[derive(Deserialize, Default)]
struct RawRequest {
    model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_tolerant")]
    previous_response_id: Option<String>,
    reasoning_effort: Option<String>,
    reasoning: Option<RawReasoning>,
    tools: Option<serde_json::Value>,
    functions: Option<serde_json::Value>,
    core_parameters: Option<serde_json::Value>,
    instructions: Option<String>,
    messages: Option<Vec<RawMessage>>,
    input: Option<RawInput>,
    prompt: Option<RawPrompt>,
}

#[derive(Deserialize, Default)]
struct MinimalRequestMeta {
    #[serde(default, deserialize_with = "deserialize_opt_string_tolerant")]
    model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_tolerant")]
    previous_response_id: Option<String>,
}

/// Extract canonical prefix hashes and estimated prompt tokens directly from raw OpenAI JSON.
///
/// Supports `/v1/chat/completions`, `/v1/completions`, and `/v1/responses`.
/// Multimodal `image_url` / `input_image` values (including multi-megabyte base64 data URIs)
/// are hashed directly from the borrowed JSON slice into BLAKE3 without copying the payload.
pub fn extract_request_prefix(body: &[u8]) -> PrefixAnalysis {
    if body.is_empty() {
        return PrefixAnalysis::default();
    }
    match serde_json::from_slice::<RawRequest>(body) {
        Ok(req) => extract_from_raw_request(req),
        Err(_) => {
            // Tolerant fallback: unexpected item schemas never silently drop model or response pinning.
            serde_json::from_slice::<MinimalRequestMeta>(body)
                .ok()
                .map(|m| PrefixAnalysis {
                    model: m.model,
                    previous_response_id: normalize_response_id(m.previous_response_id.as_deref()),
                    ..Default::default()
                })
                .unwrap_or_default()
        }
    }
}

#[derive(Deserialize, Default)]
struct ModelOnlyRequest {
    model: Option<String>,
}

/// Lightweight streaming extraction of only the top-level `"model"` field from raw JSON
/// without allocating `messages`, `tools`, or multimodal payloads.
pub fn extract_request_model(body: &[u8]) -> Option<String> {
    if body.is_empty() {
        return None;
    }
    serde_json::from_slice::<ModelOnlyRequest>(body)
        .ok()
        .and_then(|r| r.model)
}

/// Extract canonical prefix hashes directly from an already-parsed [`serde_json::Value`]
/// by borrowing `&str` and `&Value` slices in place (zero cloning of messages, prompts,
/// tools, or base64 image payloads), producing bit-for-bit identical hashes to
/// [`extract_request_prefix`].
pub fn extract_request_prefix_from_value(val: &serde_json::Value) -> PrefixAnalysis {
    let Some(obj) = val.as_object() else {
        return PrefixAnalysis::default();
    };
    let model = obj.get("model").and_then(|v| v.as_str()).map(str::to_owned);
    let previous_response_id =
        normalize_response_id(obj.get("previous_response_id").and_then(|v| v.as_str()));
    let reasoning_effort = obj
        .get("reasoning_effort")
        .and_then(|v| v.as_str())
        .or_else(|| {
            obj.get("reasoning").and_then(|r| match r {
                serde_json::Value::String(s) => Some(s.as_str()),
                serde_json::Value::Object(m) => m.get("effort").and_then(|v| v.as_str()),
                _ => None,
            })
        });
    let tools_hash = obj
        .get("tools")
        .filter(|v| !v.is_null())
        .or_else(|| obj.get("functions").filter(|v| !v.is_null()))
        .and_then(hash_canonical_json);
    let core_params_hash = obj.get("core_parameters").and_then(hash_canonical_json);

    let mut canonical = Vec::new();
    let mut boundaries: Vec<(usize, bool, bool)> = Vec::new();
    let mut image_count = 0u64;
    let mut has_messages = false;

    if let Some(instr) = obj.get("instructions").and_then(|v| v.as_str())
        && !instr.is_empty()
    {
        push_bounded(&mut canonical, b"system:");
        push_bounded(&mut canonical, instr.as_bytes());
        push_bounded(&mut canonical, b"\n");
        boundaries.push((canonical.len(), true, false));
    }

    if let Some(msgs) = obj.get("messages").and_then(|v| v.as_array()) {
        has_messages = true;
        for msg in msgs {
            append_message_value(&mut canonical, &mut boundaries, &mut image_count, msg);
        }
    } else if let Some(input) = obj.get("input").filter(|v| !v.is_null()) {
        match input {
            serde_json::Value::String(s) => {
                has_messages = true;
                push_bounded(&mut canonical, b"user:");
                push_bounded(&mut canonical, s.as_bytes());
                push_bounded(&mut canonical, b"\n");
                boundaries.push((canonical.len(), false, true));
            }
            serde_json::Value::Array(items) => {
                has_messages = true;
                for msg in items {
                    append_message_value(&mut canonical, &mut boundaries, &mut image_count, msg);
                }
            }
            _ => {}
        }
    } else if let Some(prompt) = obj.get("prompt").filter(|v| !v.is_null()) {
        match prompt {
            serde_json::Value::String(s) => push_bounded(&mut canonical, s.as_bytes()),
            serde_json::Value::Array(elems) => {
                for (i, e) in elems.iter().enumerate() {
                    if i > 0 {
                        push_bounded(&mut canonical, b"\n");
                    }
                    match e {
                        serde_json::Value::String(s) => push_bounded(&mut canonical, s.as_bytes()),
                        serde_json::Value::Number(n) => {
                            if let Some(iv) = n.as_i64() {
                                push_bounded(&mut canonical, iv.to_string().as_bytes());
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    finalize_prefix_analysis(
        model,
        previous_response_id,
        tools_hash.as_ref(),
        reasoning_effort.unwrap_or(""),
        core_params_hash.as_ref(),
        &canonical,
        &boundaries,
        image_count,
        has_messages,
    )
}

fn extract_from_raw_request(req: RawRequest) -> PrefixAnalysis {
    let previous_response_id = normalize_response_id(req.previous_response_id.as_deref());
    let reasoning_effort = req.reasoning_effort.or(match req.reasoning {
        Some(RawReasoning::Str(s)) => Some(s),
        Some(RawReasoning::Obj { effort }) => effort,
        None => None,
    });
    let tools_hash = req
        .tools
        .as_ref()
        .or(req.functions.as_ref())
        .and_then(hash_canonical_json);
    let core_params_hash = req.core_parameters.as_ref().and_then(hash_canonical_json);

    let mut canonical = Vec::new();
    let mut boundaries: Vec<(usize, bool, bool)> = Vec::new();
    let mut image_count = 0u64;
    let mut has_messages = false;

    if let Some(instr) = req.instructions.as_deref()
        && !instr.is_empty()
    {
        push_bounded(&mut canonical, b"system:");
        push_bounded(&mut canonical, instr.as_bytes());
        push_bounded(&mut canonical, b"\n");
        boundaries.push((canonical.len(), true, false));
    }

    if let Some(msgs) = req.messages {
        has_messages = true;
        for msg in msgs {
            append_message(&mut canonical, &mut boundaries, &mut image_count, msg);
        }
    } else if let Some(input) = req.input {
        has_messages = true;
        match input {
            RawInput::Str(s) => {
                push_bounded(&mut canonical, b"user:");
                push_bounded(&mut canonical, s.as_bytes());
                push_bounded(&mut canonical, b"\n");
                boundaries.push((canonical.len(), false, true));
            }
            RawInput::Arr(items) => {
                for msg in items {
                    append_message(&mut canonical, &mut boundaries, &mut image_count, msg);
                }
            }
        }
    } else if let Some(prompt) = req.prompt {
        match prompt {
            RawPrompt::Str(s) => push_bounded(&mut canonical, s.as_bytes()),
            RawPrompt::Arr(elems) => {
                for (i, e) in elems.into_iter().enumerate() {
                    if i > 0 {
                        push_bounded(&mut canonical, b"\n");
                    }
                    match e {
                        RawPromptElem::Str(s) => push_bounded(&mut canonical, s.as_bytes()),
                        RawPromptElem::Int(n) => {
                            push_bounded(&mut canonical, n.to_string().as_bytes())
                        }
                    }
                }
            }
        }
    }

    finalize_prefix_analysis(
        req.model,
        previous_response_id,
        tools_hash.as_ref(),
        reasoning_effort.as_deref().unwrap_or(""),
        core_params_hash.as_ref(),
        &canonical,
        &boundaries,
        image_count,
        has_messages,
    )
}

#[allow(clippy::too_many_arguments)]
fn finalize_prefix_analysis(
    model: Option<String>,
    previous_response_id: Option<String>,
    tools_hash: Option<&[u8; 16]>,
    reasoning_effort: &str,
    core_params_hash: Option<&[u8; 16]>,
    canonical: &[u8],
    boundaries: &[(usize, bool, bool)],
    image_count: u64,
    has_messages: bool,
) -> PrefixAnalysis {
    let total_bytes = canonical.len();
    let estimated_tokens = (total_bytes as u64)
        .div_ceil(4)
        .saturating_add(image_count.saturating_mul(ESTIMATED_TOKENS_PER_IMAGE))
        .max(u64::from(total_bytes > 0 || image_count > 0));

    if total_bytes == 0 {
        return PrefixAnalysis {
            model,
            previous_response_id,
            blocks: Vec::new(),
            anchors: Vec::new(),
            total_bytes: 0,
            estimated_tokens,
        };
    }

    let ns_seed = compute_namespace_seed(
        model.as_deref().unwrap_or(""),
        tools_hash,
        reasoning_effort,
        core_params_hash,
    );

    let (chunks, _) = canonical.as_chunks::<BLOCK_BYTES>();
    let mut blocks = Vec::with_capacity(chunks.len());
    let mut prev_hash: Option<u64> = None;
    for chunk in chunks {
        let mut h = blake3::Hasher::new();
        h.update(&[0x01]);
        match prev_hash {
            None => h.update(&ns_seed),
            Some(prev) => h.update(&prev.to_le_bytes()),
        };
        h.update(chunk);
        let digest = hash_to_u64(h.finalize());
        blocks.push(digest);
        prev_hash = Some(digest);
    }

    let mut anchors: Vec<(u64, usize)> = Vec::new();
    let mut push_anchor = |end: usize| {
        if end == 0 || end > canonical.len() {
            return;
        }
        let mut h = blake3::Hasher::new();
        h.update(&[0x02]);
        h.update(&ns_seed);
        h.update(&canonical[..end]);
        let digest = hash_to_u64(h.finalize());
        if !anchors.iter().any(|(existing, _)| *existing == digest) {
            anchors.push((digest, end));
        }
    };

    if has_messages && !boundaries.is_empty() {
        let mut sys_end = 0usize;
        for &(end, is_sys, _) in boundaries {
            if is_sys {
                sys_end = end;
            } else {
                break;
            }
        }
        if sys_end > 0 {
            push_anchor(sys_end);
        }
        let n = boundaries.len();
        let prefix_len = if n > 1 && boundaries[n - 1].2 {
            n - 1
        } else {
            n
        };
        if prefix_len >= 3 {
            push_anchor(boundaries[prefix_len - 2].0);
        }
        if prefix_len >= 2 {
            push_anchor(boundaries[prefix_len - 1].0);
        }
        if n >= 2 {
            push_anchor(boundaries[1].0);
        }
        push_anchor(boundaries[0].0);
        if blocks.is_empty() || total_bytes < BLOCK_BYTES * 2 {
            push_anchor(canonical.len());
        }
    } else if blocks.is_empty() {
        push_anchor(canonical.len());
    }
    anchors.sort_by_key(|&(_, len)| len);

    PrefixAnalysis {
        model,
        previous_response_id,
        blocks,
        anchors,
        total_bytes,
        estimated_tokens,
    }
}

fn push_bounded(buf: &mut Vec<u8>, bytes: &[u8]) {
    let rem = MAX_CANONICAL_BYTES.saturating_sub(buf.len());
    if rem > 0 {
        buf.extend_from_slice(&bytes[..bytes.len().min(rem)]);
    }
}

fn append_message(
    buf: &mut Vec<u8>,
    boundaries: &mut Vec<(usize, bool, bool)>,
    image_count: &mut u64,
    msg: RawMessage,
) {
    match msg {
        RawMessage::Str(s) => {
            push_bounded(buf, s.as_bytes());
            push_bounded(buf, b"\n");
            boundaries.push((buf.len(), false, false));
        }
        RawMessage::Obj {
            role,
            name,
            content,
            text,
            output,
            tool_calls,
            tool_call_id,
            call_id,
        } => {
            let role_str = role.as_deref().unwrap_or("");
            push_bounded(buf, role_str.as_bytes());
            if let Some(n) = name.as_deref().filter(|s| !s.is_empty()) {
                push_bounded(buf, b"(");
                push_bounded(buf, n.as_bytes());
                push_bounded(buf, b")");
            }
            push_bounded(buf, b":");
            if let Some(c) = content.or(output) {
                append_content(buf, image_count, c);
            } else if let Some(t) = text {
                push_bounded(buf, t.as_bytes());
            }
            if let Some(tc_hash) = tool_calls.as_ref().and_then(hash_canonical_json) {
                push_bounded(buf, b"[tc:");
                push_bounded(buf, &encode_hex_16(&tc_hash));
                push_bounded(buf, b"]");
            }
            if let Some(tcid) = tool_call_id
                .as_deref()
                .or(call_id.as_deref())
                .filter(|s| !s.is_empty())
            {
                push_bounded(buf, b"[tcid:");
                push_bounded(buf, tcid.as_bytes());
                push_bounded(buf, b"]");
            }
            push_bounded(buf, b"\n");
            let is_sys = matches!(role_str, "system" | "developer");
            let is_user = role_str == "user";
            boundaries.push((buf.len(), is_sys, is_user));
        }
    }
}

fn append_content(buf: &mut Vec<u8>, image_count: &mut u64, content: RawContent) {
    match content {
        RawContent::Str(s) => push_bounded(buf, s.as_bytes()),
        RawContent::Parts(parts) => {
            for part in parts {
                match part {
                    RawContentPart::Str(s) => push_bounded(buf, s.as_bytes()),
                    RawContentPart::Obj {
                        kind,
                        text,
                        image_url,
                        data,
                    } => {
                        let k = kind.as_deref().unwrap_or("");
                        if matches!(k, "text" | "input_text" | "output_text") {
                            if let Some(t) = text {
                                push_bounded(buf, t.as_bytes());
                            }
                        } else if matches!(k, "image_url" | "input_image") || image_url.is_some() {
                            *image_count = image_count.saturating_add(1);
                            let digest = image_url
                                .map(|u| u.0)
                                .or_else(|| data.map(|d| d.0))
                                .unwrap_or_else(|| hash_slice_16(b""));
                            push_bounded(buf, b"<img:");
                            push_bounded(buf, &encode_hex_16(&digest));
                            push_bounded(buf, b">");
                        } else if let Some(t) = text {
                            push_bounded(buf, t.as_bytes());
                        } else {
                            let tag = if k.is_empty() { "part" } else { k };
                            let digest = data
                                .map(|d| d.0)
                                .unwrap_or_else(|| hash_slice_16(k.as_bytes()));
                            push_bounded(buf, b"<");
                            push_bounded(buf, tag.as_bytes());
                            push_bounded(buf, b":");
                            push_bounded(buf, &encode_hex_16(&digest));
                            push_bounded(buf, b">");
                        }
                    }
                }
            }
        }
    }
}

fn append_message_value(
    buf: &mut Vec<u8>,
    boundaries: &mut Vec<(usize, bool, bool)>,
    image_count: &mut u64,
    msg: &serde_json::Value,
) {
    match msg {
        serde_json::Value::String(s) => {
            push_bounded(buf, s.as_bytes());
            push_bounded(buf, b"\n");
            boundaries.push((buf.len(), false, false));
        }
        serde_json::Value::Object(m) => {
            let role_str = m.get("role").and_then(|v| v.as_str()).unwrap_or("");
            push_bounded(buf, role_str.as_bytes());
            if let Some(n) = m
                .get("name")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                push_bounded(buf, b"(");
                push_bounded(buf, n.as_bytes());
                push_bounded(buf, b")");
            }
            push_bounded(buf, b":");
            if let Some(c) = m
                .get("content")
                .filter(|v| !v.is_null())
                .or_else(|| m.get("output").filter(|v| !v.is_null()))
            {
                append_content_value(buf, image_count, c);
            } else if let Some(t) = m.get("text").and_then(|v| v.as_str()) {
                push_bounded(buf, t.as_bytes());
            }
            if let Some(tc_hash) = m.get("tool_calls").and_then(hash_canonical_json) {
                push_bounded(buf, b"[tc:");
                push_bounded(buf, &encode_hex_16(&tc_hash));
                push_bounded(buf, b"]");
            }
            if let Some(tcid) = m
                .get("tool_call_id")
                .and_then(|v| v.as_str())
                .or_else(|| m.get("call_id").and_then(|v| v.as_str()))
                .filter(|s| !s.is_empty())
            {
                push_bounded(buf, b"[tcid:");
                push_bounded(buf, tcid.as_bytes());
                push_bounded(buf, b"]");
            }
            push_bounded(buf, b"\n");
            let is_sys = matches!(role_str, "system" | "developer");
            let is_user = role_str == "user";
            boundaries.push((buf.len(), is_sys, is_user));
        }
        _ => {}
    }
}

fn append_content_value(buf: &mut Vec<u8>, image_count: &mut u64, content: &serde_json::Value) {
    match content {
        serde_json::Value::String(s) => push_bounded(buf, s.as_bytes()),
        serde_json::Value::Array(parts) => {
            for part in parts {
                match part {
                    serde_json::Value::String(s) => push_bounded(buf, s.as_bytes()),
                    serde_json::Value::Object(pm) => {
                        let k = pm.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        let text = pm.get("text").and_then(|v| v.as_str());
                        let image_url = pm
                            .get("image_url")
                            .filter(|v| !v.is_null())
                            .and_then(hash_image_url_value);
                        let data = pm
                            .get("data")
                            .filter(|v| !v.is_null())
                            .and_then(|v| v.as_str().map(|s| hash_slice_16(s.as_bytes())));
                        if matches!(k, "text" | "input_text" | "output_text") {
                            if let Some(t) = text {
                                push_bounded(buf, t.as_bytes());
                            }
                        } else if matches!(k, "image_url" | "input_image") || image_url.is_some() {
                            *image_count = image_count.saturating_add(1);
                            let digest = image_url.or(data).unwrap_or_else(|| hash_slice_16(b""));
                            push_bounded(buf, b"<img:");
                            push_bounded(buf, &encode_hex_16(&digest));
                            push_bounded(buf, b">");
                        } else if let Some(t) = text {
                            push_bounded(buf, t.as_bytes());
                        } else {
                            let tag = if k.is_empty() { "part" } else { k };
                            let digest = data.unwrap_or_else(|| hash_slice_16(k.as_bytes()));
                            push_bounded(buf, b"<");
                            push_bounded(buf, tag.as_bytes());
                            push_bounded(buf, b":");
                            push_bounded(buf, &encode_hex_16(&digest));
                            push_bounded(buf, b">");
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn hash_image_url_value(val: &serde_json::Value) -> Option<[u8; 16]> {
    match val {
        serde_json::Value::String(s) => Some(hash_slice_16(s.as_bytes())),
        serde_json::Value::Object(m) => {
            let base = m
                .get("url")
                .and_then(|u| u.as_str())
                .map(|s| hash_slice_16(s.as_bytes()))
                .unwrap_or_else(|| hash_slice_16(b""));
            if let Some(d) = m.get("detail").and_then(|v| v.as_str()) {
                let mut h = blake3::Hasher::new();
                h.update(&base);
                h.update(&[0]);
                h.update(d.as_bytes());
                let mut out = [0u8; 16];
                out.copy_from_slice(&h.finalize().as_bytes()[..16]);
                Some(out)
            } else {
                Some(base)
            }
        }
        _ => None,
    }
}

/// Key-order-independent canonical BLAKE3 digest of a non-empty `serde_json::Value`.
fn hash_canonical_json(val: &serde_json::Value) -> Option<[u8; 16]> {
    match val {
        serde_json::Value::Null => None,
        serde_json::Value::Array(a) if a.is_empty() => None,
        serde_json::Value::Object(m) if m.is_empty() => None,
        _ => {
            let mut h = blake3::Hasher::new();
            feed_canonical_json(&mut h, val);
            let mut out = [0u8; 16];
            out.copy_from_slice(&h.finalize().as_bytes()[..16]);
            Some(out)
        }
    }
}

fn feed_canonical_json(h: &mut blake3::Hasher, val: &serde_json::Value) {
    match val {
        serde_json::Value::Null => {
            h.update(b"null");
        }
        serde_json::Value::Bool(b) => {
            h.update(if *b { b"b:1" } else { b"b:0" });
        }
        serde_json::Value::Number(n) => {
            h.update(b"n:");
            if let Some(f) = n.as_f64() {
                let norm = if f == 0.0 { 0.0 } else { f };
                h.update(&norm.to_bits().to_le_bytes());
            } else {
                h.update(n.to_string().as_bytes());
            }
        }
        serde_json::Value::String(s) => {
            h.update(b"s:");
            h.update(s.as_bytes());
        }
        serde_json::Value::Array(arr) => {
            h.update(b"[");
            for v in arr {
                feed_canonical_json(h, v);
                h.update(&[0x1f]);
            }
            h.update(b"]");
        }
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<&str, &serde_json::Value> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            h.update(b"{");
            for (k, v) in sorted {
                h.update(k.as_bytes());
                h.update(b":");
                feed_canonical_json(h, v);
                h.update(&[0x1e]);
            }
            h.update(b"}");
        }
    }
}

fn compute_namespace_seed(
    model: &str,
    tools_hash: Option<&[u8; 16]>,
    reasoning_effort: &str,
    core_params_hash: Option<&[u8; 16]>,
) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"iris-v1\0");
    h.update(model.as_bytes());
    h.update(&[0]);
    if let Some(th) = tools_hash {
        h.update(b"tools:");
        h.update(th);
    }
    h.update(&[0]);
    if !reasoning_effort.is_empty() {
        h.update(b"effort:");
        h.update(reasoning_effort.as_bytes());
    }
    h.update(&[0]);
    if let Some(cp) = core_params_hash {
        h.update(b"cp:");
        h.update(cp);
    }
    *h.finalize().as_bytes()
}

#[inline]
fn hash_to_u64(hash: blake3::Hash) -> u64 {
    let b = hash.as_bytes();
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

fn hash_slice_16(data: &[u8]) -> [u8; 16] {
    let mut out = [0u8; 16];
    out.copy_from_slice(&blake3::hash(data).as_bytes()[..16]);
    out
}

fn encode_hex_16(bytes: &[u8; 16]) -> [u8; 32] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 32];
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX[(b >> 4) as usize];
        out[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
    out
}

// ---------------------------------------------------------------------------
// Bounded O(1) LRU Prefix Index (zero unsafe, bitmask backend sets)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct IdentityU64Hasher(u64);

impl Hasher for IdentityU64Hasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.wrapping_mul(0x517cc1b727220a95) ^ u64::from(b);
        }
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

type FastU64Map<V> = HashMap<u64, V, BuildHasherDefault<IdentityU64Hasher>>;

struct LruNode {
    key: u64,
    backend_mask: u64,
    prev: Option<usize>,
    next: Option<usize>,
}

struct LruTable {
    capacity: usize,
    nodes: Vec<LruNode>,
    index: FastU64Map<usize>,
    free_list: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl LruTable {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            nodes: Vec::with_capacity(cap.min(4096)),
            index: FastU64Map::default(),
            free_list: Vec::new(),
            head: None,
            tail: None,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn get_mask(&self, key: u64) -> u64 {
        self.index
            .get(&key)
            .map(|&idx| self.nodes[idx].backend_mask)
            .unwrap_or(0)
    }

    fn insert_backend(&mut self, key: u64, bit: u64) {
        if bit == 0 {
            return;
        }
        if let Some(&idx) = self.index.get(&key) {
            self.nodes[idx].backend_mask |= bit;
            self.move_to_front(idx);
            return;
        }
        let idx = if let Some(free_idx) = self.free_list.pop() {
            let node = &mut self.nodes[free_idx];
            node.key = key;
            node.backend_mask = bit;
            node.prev = None;
            node.next = self.head;
            free_idx
        } else if self.nodes.len() < self.capacity {
            let idx = self.nodes.len();
            self.nodes.push(LruNode {
                key,
                backend_mask: bit,
                prev: None,
                next: self.head,
            });
            idx
        } else {
            let evict_idx = self.tail.expect("non-empty LRU must have a tail");
            let old_key = self.nodes[evict_idx].key;
            self.index.remove(&old_key);
            self.detach(evict_idx);
            let node = &mut self.nodes[evict_idx];
            node.key = key;
            node.backend_mask = bit;
            node.prev = None;
            node.next = self.head;
            evict_idx
        };
        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
        self.index.insert(key, idx);
    }

    fn clear_mask_bits(&mut self, keep_mask: u64) {
        for idx in 0..self.nodes.len() {
            let mask = self.nodes[idx].backend_mask;
            if mask == 0 {
                continue;
            }
            let updated = mask & keep_mask;
            self.nodes[idx].backend_mask = updated;
            if updated == 0 {
                let key = self.nodes[idx].key;
                self.index.remove(&key);
                self.detach(idx);
                self.nodes[idx].key = 0;
                self.free_list.push(idx);
            }
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.detach(idx);
        self.nodes[idx].prev = None;
        self.nodes[idx].next = self.head;
        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn detach(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
        match prev {
            Some(p) => self.nodes[p].next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.nodes[n].prev = prev,
            None => self.tail = prev,
        }
        self.nodes[idx].prev = None;
        self.nodes[idx].next = None;
    }
}

/// Thread-safe bounded LRU prefix index mapping chained block hashes to backend bitmasks.
pub struct PrefixIndex {
    inner: Mutex<LruTable>,
}

impl PrefixIndex {
    pub fn new(max_entries: usize) -> Self {
        Self {
            inner: Mutex::new(LruTable::new(max_entries)),
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity
    }

    /// Match a request's chained prefix blocks against all backends in O(blocks).
    pub fn match_backends(
        &self,
        analysis: &PrefixAnalysis,
        num_backends: usize,
    ) -> Vec<PrefixMatch> {
        let n = num_backends.min(MAX_BACKENDS);
        let total_blocks = if !analysis.blocks.is_empty() {
            analysis.blocks.len()
        } else if !analysis.anchors.is_empty() {
            1
        } else {
            0
        };
        let mut results = vec![
            PrefixMatch {
                matched_blocks: 0,
                total_blocks,
                matched_bytes: 0,
                estimated_uncached_tokens: analysis.estimated_tokens,
            };
            n
        ];
        if n == 0 || !analysis.has_prefix() {
            return results;
        }

        let table = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let all_mask = if n == 64 { u64::MAX } else { (1u64 << n) - 1 };

        let mut found_mask = 0u64;
        for (idx, &block_hash) in analysis.blocks.iter().enumerate().rev() {
            let mask = table.get_mask(block_hash) & all_mask & !found_mask;
            if mask != 0 {
                let mut m = mask;
                while m != 0 {
                    let b = m.trailing_zeros() as usize;
                    let mb = idx + 1;
                    results[b].matched_blocks = mb;
                    results[b].matched_bytes = mb * BLOCK_BYTES;
                    m &= m - 1;
                }
                found_mask |= mask;
                if found_mask == all_mask {
                    break;
                }
            }
        }

        for &(anchor_hash, anchor_bytes) in analysis.anchors.iter().rev() {
            let mask = table.get_mask(anchor_hash) & all_mask;
            if mask != 0 {
                let mut m = mask;
                while m != 0 {
                    let b = m.trailing_zeros() as usize;
                    if anchor_bytes > results[b].matched_bytes {
                        results[b].matched_bytes = anchor_bytes;
                        if results[b].matched_blocks == 0 {
                            results[b].matched_blocks = 1;
                        }
                    }
                    m &= m - 1;
                }
            }
        }
        drop(table);

        for r in &mut results {
            let matched_tokens = (r.matched_bytes as u64 / 4).min(analysis.estimated_tokens);
            r.estimated_uncached_tokens = analysis.estimated_tokens.saturating_sub(matched_tokens);
        }
        results
    }

    /// Record a request's chained prefix blocks and anchors as warm on `backend_idx`.
    pub fn record(&self, analysis: &PrefixAnalysis, backend_idx: usize) {
        if backend_idx >= MAX_BACKENDS || !analysis.has_prefix() {
            return;
        }
        let bit = 1u64 << backend_idx;
        let mut table = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for &(anchor_hash, _) in &analysis.anchors {
            table.insert_backend(anchor_hash, bit);
        }
        for &block_hash in &analysis.blocks {
            table.insert_backend(block_hash, bit);
        }
    }

    /// Clear `backend_idx`'s warm-prefix bit from all retained LRU entries, reclaiming
    /// any entries whose backend mask drops to zero without evicting live peer prefixes.
    pub fn clear_backend(&self, backend_idx: usize) {
        if backend_idx >= MAX_BACKENDS {
            return;
        }
        let keep_mask = !(1u64 << backend_idx);
        let mut table = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        table.clear_mask_bits(keep_mask);
    }
}

// ---------------------------------------------------------------------------
// Bounded O(1) LRU Response-ID Replica Pin Index (zero unsafe)
// ---------------------------------------------------------------------------

struct ResponsePinNode {
    key: String,
    backend_idx: usize,
    active: bool,
    prev: Option<usize>,
    next: Option<usize>,
}

struct ResponsePinTable {
    capacity: usize,
    nodes: Vec<ResponsePinNode>,
    index: HashMap<String, usize>,
    free_list: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl ResponsePinTable {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            capacity: cap,
            nodes: Vec::with_capacity(cap.min(1024)),
            index: HashMap::new(),
            free_list: Vec::new(),
            head: None,
            tail: None,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.index.len()
    }

    fn get(&mut self, response_id: &str) -> Option<usize> {
        let &idx = self.index.get(response_id)?;
        let backend_idx = self.nodes[idx].backend_idx;
        self.move_to_front(idx);
        Some(backend_idx)
    }

    fn insert(&mut self, response_id: &str, backend_idx: usize) {
        if let Some(&idx) = self.index.get(response_id) {
            self.nodes[idx].backend_idx = backend_idx;
            self.move_to_front(idx);
            return;
        }
        let owned_key = response_id.to_owned();
        let idx = if let Some(free_idx) = self.free_list.pop() {
            let node = &mut self.nodes[free_idx];
            node.key = owned_key.clone();
            node.backend_idx = backend_idx;
            node.active = true;
            node.prev = None;
            node.next = self.head;
            free_idx
        } else if self.nodes.len() < self.capacity {
            let idx = self.nodes.len();
            self.nodes.push(ResponsePinNode {
                key: owned_key.clone(),
                backend_idx,
                active: true,
                prev: None,
                next: self.head,
            });
            idx
        } else {
            let evict_idx = self.tail.expect("non-empty LRU must have a tail");
            let old_key = std::mem::take(&mut self.nodes[evict_idx].key);
            self.index.remove(&old_key);
            self.detach(evict_idx);
            let node = &mut self.nodes[evict_idx];
            node.key = owned_key.clone();
            node.backend_idx = backend_idx;
            node.active = true;
            node.prev = None;
            node.next = self.head;
            evict_idx
        };
        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
        self.index.insert(owned_key, idx);
    }

    fn remove(&mut self, response_id: &str) -> bool {
        let Some(idx) = self.index.remove(response_id) else {
            return false;
        };
        self.detach(idx);
        let node = &mut self.nodes[idx];
        node.key.clear();
        node.active = false;
        self.free_list.push(idx);
        true
    }

    fn clear_backend(&mut self, backend_idx: usize) {
        for idx in 0..self.nodes.len() {
            if !self.nodes[idx].active || self.nodes[idx].backend_idx != backend_idx {
                continue;
            }
            let key = std::mem::take(&mut self.nodes[idx].key);
            self.index.remove(&key);
            self.detach(idx);
            self.nodes[idx].active = false;
            self.free_list.push(idx);
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        if self.head == Some(idx) {
            return;
        }
        self.detach(idx);
        self.nodes[idx].prev = None;
        self.nodes[idx].next = self.head;
        if let Some(old_head) = self.head {
            self.nodes[old_head].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }
        self.head = Some(idx);
    }

    fn detach(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;
        match prev {
            Some(p) => self.nodes[p].next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.nodes[n].prev = prev,
            None => self.tail = prev,
        }
        self.nodes[idx].prev = None;
        self.nodes[idx].next = None;
    }
}

/// Thread-safe bounded LRU mapping stateful `/v1/responses` IDs to owning backend indices.
pub struct ResponsePinIndex {
    inner: Mutex<ResponsePinTable>,
}

impl ResponsePinIndex {
    pub fn new(max_entries: usize) -> Self {
        Self {
            inner: Mutex::new(ResponsePinTable::new(max_entries)),
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity
    }

    pub fn get(&self, response_id: &str) -> Option<usize> {
        if !is_valid_response_id(response_id) {
            return None;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(response_id)
    }

    /// Check whether `response_id` is present without mutating LRU recency order.
    pub fn contains(&self, response_id: &str) -> bool {
        if !is_valid_response_id(response_id) {
            return false;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .index
            .contains_key(response_id)
    }

    pub fn insert(&self, response_id: &str, backend_idx: usize) {
        if backend_idx >= MAX_BACKENDS || !is_valid_response_id(response_id) {
            return;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(response_id, backend_idx);
    }

    pub fn remove(&self, response_id: &str) -> bool {
        if !is_valid_response_id(response_id) {
            return false;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(response_id)
    }

    pub fn clear_backend(&self, backend_idx: usize) {
        if backend_idx >= MAX_BACKENDS {
            return;
        }
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_backend(backend_idx);
    }
}
