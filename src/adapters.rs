use std::collections::HashSet;

use serde::{Deserialize, Serialize};

fn default_adapter_scale() -> f32 {
    1.0
}

/// Normalize a nonzero adapter scale cleanly; `0.0` / `-0.0` canonicalizes to `0.0`.
#[inline]
fn canonical_f32_scale(v: f32) -> f32 {
    if v == 0.0 { 0.0 } else { v }
}

/// Normalize a descriptor `default_scale` matching Helios (`0.0` -> `1.0`).
#[inline]
fn effective_default_scale(v: f32) -> f32 {
    if !v.is_finite() || v == 0.0 { 1.0 } else { v }
}

/// Signed weight-patching adapter descriptor advertised by Helios `GET /v1/adapters` (`data[]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterDescriptor {
    pub id: String,
    #[serde(default)]
    pub adapter_name: String,
    pub core_id: String,
    #[serde(default)]
    pub base_model_identity: String,
    #[serde(default = "default_adapter_scale")]
    pub default_scale: f32,
    #[serde(default)]
    pub phases: Vec<String>,
    #[serde(default)]
    pub touched_bytes: u64,
    #[serde(default)]
    pub weight_bytes: u64,
    #[serde(default)]
    pub loaded: bool,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub active_scale: Option<f32>,
}

/// Active cohort entry advertised by Helios `GET /v1/adapters` (`active_cohort[]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActiveCohortEntry {
    pub id: String,
    #[serde(default)]
    pub adapter_name: String,
    pub core_id: String,
    pub scale: f32,
}

/// Canonical, order-independent representation of a Helios `AdapterCohort`, matching Helios's
/// `PartialEq`/`Eq`/`Hash` rules strictly: sorted by lowercase `core_id`, storing `(core_id, f32::to_bits())`
/// with zero scales (`+0.0`/`-0.0`) dropped. An empty `entries` vec represents the unpatched Base core.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct CanonicalCohort {
    entries: Vec<(String, u32)>,
}

impl CanonicalCohort {
    pub fn base() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn is_base(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn entries(&self) -> &[(String, u32)] {
        &self.entries
    }

    /// Build a canonical cohort from Helios `GET /v1/adapters` `active_cohort[]` entries.
    pub fn from_active_entries(items: &[ActiveCohortEntry]) -> Self {
        let mut seen = HashSet::with_capacity(items.len());
        let mut entries = Vec::with_capacity(items.len());
        for item in items {
            let core_id = item.core_id.trim();
            if core_id.is_empty() || !item.scale.is_finite() || item.scale == 0.0 {
                continue;
            }
            let norm = canonical_f32_scale(item.scale);
            if seen.insert(core_id.to_owned()) {
                entries.push((core_id.to_owned(), norm.to_bits()));
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Self { entries }
    }
}

/// Single adapter entry parsed from a client request's `"adapters"` array.
#[derive(Debug, Clone, PartialEq)]
pub struct RequestAdapterSpec {
    pub id: String,
    pub scale: Option<f32>,
}

/// Per-backend cached state scraped from Helios `GET /v1/adapters`.
#[derive(Debug, Clone, Default)]
pub struct AdaptersCache {
    /// `true` once the backend returned `200 OK` with a valid `object: "list"` payload.
    pub supported: bool,
    pub raw_payload: Option<serde_json::Value>,
    pub descriptors: Vec<AdapterDescriptor>,
    pub active_cohort_raw: Vec<ActiveCohortEntry>,
    pub active_cohort: CanonicalCohort,
}

impl AdaptersCache {
    /// Parse a Helios `GET /v1/adapters` JSON response body.
    pub fn from_json(payload: serde_json::Value) -> Option<Self> {
        let obj = payload.as_object()?;
        if obj.get("object").and_then(|v| v.as_str()) != Some("list") {
            return None;
        }
        let descriptors: Vec<AdapterDescriptor> = obj
            .get("data")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let active_cohort_raw: Vec<ActiveCohortEntry> = obj
            .get("active_cohort")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let active_cohort = CanonicalCohort::from_active_entries(&active_cohort_raw);
        Some(Self {
            supported: true,
            raw_payload: Some(payload),
            descriptors,
            active_cohort_raw,
            active_cohort,
        })
    }

    /// Resolve a request's adapter specs against this backend's discovered adapters using exact
    /// Helios resolution rules (case-sensitive `id`/`adapter_name`/`core_id`, default scale
    /// substitution, duplicate `core_id` rejection BEFORE zero-scale drop, `+0.0`/`-0.0` drop,
    /// and canonical `core_id` sorting).
    ///
    /// Returns `None` if this backend does not advertise a required adapter or if the request
    /// contains duplicate `core_id`s or non-finite scales.
    pub fn resolve_cohort(&self, specs: &[RequestAdapterSpec]) -> Option<CanonicalCohort> {
        if specs.is_empty() {
            return Some(CanonicalCohort::base());
        }
        if self.descriptors.is_empty() {
            return None;
        }
        let mut seen = HashSet::with_capacity(specs.len());
        let mut entries = Vec::with_capacity(specs.len());
        for spec in specs {
            let desc = self
                .descriptors
                .iter()
                .find(|d| d.id == spec.id || d.adapter_name == spec.id || d.core_id == spec.id)?;
            let scale = spec
                .scale
                .unwrap_or_else(|| effective_default_scale(desc.default_scale));
            if !scale.is_finite() {
                return None;
            }
            // Match Helios: duplicate `core_id` is rejected even when scale == 0.0.
            if !seen.insert(desc.core_id.as_str()) {
                return None;
            }
            if scale == 0.0 {
                continue;
            }
            entries.push((desc.core_id.clone(), canonical_f32_scale(scale).to_bits()));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Some(CanonicalCohort { entries })
    }

    /// Return `true` when every entry in `cohort` already has its CUDA module loaded (`loaded == true`).
    pub fn all_modules_loaded(&self, cohort: &CanonicalCohort) -> bool {
        if cohort.is_base() {
            return true;
        }
        cohort.entries().iter().all(|(cid, _)| {
            self.descriptors
                .iter()
                .any(|d| d.core_id == *cid && d.loaded)
        })
    }
}

/// Returns `true` when `path` is a Helios diffusion endpoint accepting per-request `"adapters"`.
pub fn is_adapter_endpoint(path: &str) -> bool {
    matches!(
        path,
        "/v1/images/generations" | "/v1/images/edits" | "/v1/videos"
    )
}

/// Parse a JSON `"adapters"` field value (`null`, `[]`, or array of `{"id", "scale"?}`)
/// matching Helios's exact validation rules (rejects unknown keys, empty IDs, non-finite
/// scales, FP32 overflow, and subnormal-to-zero underflow).
pub fn parse_request_adapters_value(val: &serde_json::Value) -> Option<Vec<RequestAdapterSpec>> {
    match val {
        serde_json::Value::Null => Some(Vec::new()),
        serde_json::Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let obj = item.as_object()?;
                if obj.keys().any(|k| k != "id" && k != "scale") {
                    return None;
                }
                let id_raw = obj.get("id")?.as_str()?;
                let id = id_raw.trim();
                if id.is_empty() {
                    return None;
                }
                let scale = match obj.get("scale") {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::Number(num)) => {
                        let raw_f64 = num.as_f64()?;
                        if !raw_f64.is_finite() {
                            return None;
                        }
                        let narrowed = raw_f64 as f32;
                        if !narrowed.is_finite() || (raw_f64 != 0.0 && narrowed == 0.0) {
                            return None;
                        }
                        Some(canonical_f32_scale(narrowed))
                    }
                    Some(_) => return None,
                };
                out.push(RequestAdapterSpec {
                    id: id.to_owned(),
                    scale,
                });
            }
            Some(out)
        }
        _ => None,
    }
}

#[derive(Deserialize, Default)]
struct AdaptersOnlyJson {
    #[serde(default)]
    adapters: Option<serde_json::Value>,
    #[serde(default)]
    model: Option<String>,
}

/// Extracted request metadata for diffusion adapter-aware routing.
#[derive(Debug, Clone, PartialEq)]
pub struct AdapterRequestInfo {
    pub model: Option<String>,
    /// `Ok(specs)` when parsed cleanly (`vec![]` = Base cohort); `Err(())` when client sent
    /// malformed `"adapters"` syntax (still routed so upstream returns its canonical HTTP 400).
    pub adapters: Result<Vec<RequestAdapterSpec>, ()>,
    /// `true` when extracted from a `multipart/form-data` payload (where JSON `--alias`
    /// rewriting does not apply).
    pub is_multipart: bool,
}

/// Extract [`AdapterRequestInfo`] from an already-parsed JSON request value (zero re-parse).
pub fn extract_adapter_request_info_from_value(val: &serde_json::Value) -> AdapterRequestInfo {
    let model = val.get("model").and_then(|v| v.as_str()).map(str::to_owned);
    let adapters = match val.get("adapters") {
        None => Ok(Vec::new()),
        Some(v) => parse_request_adapters_value(v).ok_or(()),
    };
    AdapterRequestInfo {
        model,
        adapters,
        is_multipart: false,
    }
}

/// Lightweight single-pass JSON extraction of `"model"` and `"adapters"` (ignoring large
/// base64 fields via serde default ignore).
pub fn extract_adapter_request_info_json(body: &[u8]) -> Option<AdapterRequestInfo> {
    if body.is_empty() {
        return None;
    }
    let parsed: AdaptersOnlyJson = serde_json::from_slice(body).ok()?;
    let adapters = match parsed.adapters {
        None => Ok(Vec::new()),
        Some(ref val) => parse_request_adapters_value(val).ok_or(()),
    };
    Some(AdapterRequestInfo {
        model: parsed.model,
        adapters,
        is_multipart: false,
    })
}

/// Extract optional `"model"` and `"adapters"` from JSON or `multipart/form-data` bodies
/// for `/v1/images/generations`, `/v1/images/edits`, and `/v1/videos` with zero extra crates.
///
/// Returns `None` when `path` is not an adapter-capable endpoint or the body uses a
/// non-identity `Content-Encoding` (compressed payload).
pub fn extract_adapter_request_info(
    path: &str,
    content_type: Option<&str>,
    has_non_identity_encoding: bool,
    body: &[u8],
) -> Option<AdapterRequestInfo> {
    if !is_adapter_endpoint(path) || has_non_identity_encoding || body.is_empty() {
        return None;
    }

    let is_multipart = content_type
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("multipart/form-data"));

    if is_multipart {
        if path == "/v1/images/generations" {
            // Generations endpoint is JSON-only in Helios.
            return None;
        }
        let boundary = content_type.and_then(extract_multipart_boundary)?;
        let ignore_empty_adapters = path == "/v1/images/edits";
        let (model, adapters) = extract_multipart_fields(body, boundary, ignore_empty_adapters);
        return Some(AdapterRequestInfo {
            model,
            adapters,
            is_multipart: true,
        });
    }

    extract_adapter_request_info_json(body)
}

/// Split `;`-delimited MIME header parameters without splitting inside quoted strings (`"..."`).
fn split_header_params(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let bytes = s.as_bytes();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_quotes {
            if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b';' {
            parts.push(&s[start..i]);
            start = i + 1;
        }
    }
    parts.push(&s[start..]);
    parts
}

/// Extract the `boundary` parameter from a `multipart/form-data` `Content-Type` header.
fn extract_multipart_boundary(content_type: &str) -> Option<&str> {
    for param in split_header_params(content_type).into_iter().skip(1) {
        let p = param.trim();
        let Some((k, v)) = p.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("boundary") {
            continue;
        }
        let v = v.trim();
        let unquoted = if v.len() >= 2 && v.starts_with('"') && v.ends_with('"') {
            &v[1..v.len() - 1]
        } else {
            v
        };
        if !unquoted.is_empty() && unquoted.len() <= 200 {
            return Some(unquoted);
        }
    }
    None
}

/// Check if bytes starting at `after` represent a valid RFC 2046 §5.1.1 boundary suffix:
/// either `--` (closing boundary) or optional horizontal LWSP (`[ \t]*`) followed by
/// `\r\n`, `\n`, or EOF. Returns `Some((is_closing, next_part_start))`.
fn match_boundary_suffix(body: &[u8], after: usize) -> Option<(bool, usize)> {
    if body[after..].starts_with(b"--") {
        return Some((true, after + 2));
    }
    let mut i = after;
    while i < body.len() && matches!(body[i], b' ' | b'\t') {
        i += 1;
    }
    if i >= body.len() {
        Some((true, i))
    } else if body[i..].starts_with(b"\r\n") {
        Some((false, i + 2))
    } else if body[i] == b'\n' {
        Some((false, i + 1))
    } else {
        None
    }
}

/// Locate the next valid line-anchored `--<boundary>` delimiter at or after `search_from`.
/// Returns `(delim_start, is_closing, next_part_start)` while skipping accidental binary collisions.
fn find_next_boundary(
    body: &[u8],
    search_from: usize,
    delim: &[u8],
) -> Option<(usize, bool, usize)> {
    let mut cursor = search_from;
    while cursor + delim.len() <= body.len() {
        let rel = find_subslice(&body[cursor..], delim)?;
        let idx = cursor + rel;
        let line_anchored = idx == 0 || body[idx - 1] == b'\n';
        if line_anchored
            && let Some((is_closing, next_start)) = match_boundary_suffix(body, idx + delim.len())
        {
            return Some((idx, is_closing, next_start));
        }
        cursor = idx + 1;
    }
    None
}

/// Zero-copy `&[u8]` multipart/form-data scanner extracting `"model"` and validating every
/// non-ignored `"adapters"` form field while skipping multi-MB binary image/video parts
/// without UTF-8 validation.
fn extract_multipart_fields(
    body: &[u8],
    boundary: &str,
    ignore_empty_adapters: bool,
) -> (Option<String>, Result<Vec<RequestAdapterSpec>, ()>) {
    let mut delim = Vec::with_capacity(boundary.len() + 2);
    delim.extend_from_slice(b"--");
    delim.extend_from_slice(boundary.as_bytes());

    let Some((_, mut is_closing, mut pos)) = find_next_boundary(body, 0, &delim) else {
        return (None, Ok(Vec::new()));
    };

    let mut model: Option<String> = None;
    let mut adapters: Result<Vec<RequestAdapterSpec>, ()> = Ok(Vec::new());

    while !is_closing && pos < body.len() {
        // Locate the earliest header/body separator (`\r\n\r\n` or `\n\n`).
        let crlf = find_subslice(&body[pos..], b"\r\n\r\n").map(|rel| (rel, 4usize));
        let lf = find_subslice(&body[pos..], b"\n\n").map(|rel| (rel, 2usize));
        let (hdr_bytes, content_start) = match (crlf, lf) {
            (Some((rc, lc)), Some((rl, ll))) => {
                if rc <= rl {
                    (&body[pos..pos + rc], pos + rc + lc)
                } else {
                    (&body[pos..pos + rl], pos + rl + ll)
                }
            }
            (Some((r, l)), None) | (None, Some((r, l))) => (&body[pos..pos + r], pos + r + l),
            (None, None) => break,
        };

        // Locate next line-anchored boundary delimiter (ignores binary collisions).
        let Some((delim_idx, next_closing, next_pos)) =
            find_next_boundary(body, content_start, &delim)
        else {
            break;
        };
        let mut content_end = delim_idx;
        // Trim the single CRLF/LF preceding `--<boundary>`.
        if content_end >= content_start + 2 && &body[content_end - 2..content_end] == b"\r\n" {
            content_end -= 2;
        } else if content_end > content_start && body[content_end - 1] == b'\n' {
            content_end -= 1;
        }

        if let Some(field_name) = parse_part_field_name(hdr_bytes) {
            let part_body = &body[content_start..content_end];
            if field_name == "adapters" {
                let is_empty_ws = part_body.iter().all(|b| b.is_ascii_whitespace());
                if !(ignore_empty_adapters && is_empty_ws) && adapters.is_ok() {
                    let parsed = std::str::from_utf8(part_body)
                        .ok()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                        .and_then(|v| parse_request_adapters_value(&v));
                    adapters = parsed.ok_or(());
                }
            } else if field_name == "model"
                && let Ok(s) = std::str::from_utf8(part_body)
            {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    model = Some(trimmed.to_owned());
                }
            }
        }

        is_closing = next_closing;
        pos = next_pos;
    }

    (model, adapters)
}

fn parse_part_field_name(hdr_bytes: &[u8]) -> Option<&str> {
    let hdr_str = std::str::from_utf8(hdr_bytes).ok()?;
    for line in hdr_str.lines() {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        if !name.trim().eq_ignore_ascii_case("content-disposition") {
            continue;
        }
        for param in split_header_params(val).into_iter().skip(1) {
            let p = param.trim();
            let Some((k, v)) = p.split_once('=') else {
                continue;
            };
            if k.trim().eq_ignore_ascii_case("name") {
                let v = v.trim();
                let unquoted = if v.len() >= 2 && v.starts_with('"') && v.ends_with('"') {
                    &v[1..v.len() - 1]
                } else {
                    v
                };
                return Some(unquoted);
            }
        }
    }
    None
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || needle.len() > haystack.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}
