//! Telemetry-aware object partitioning.
//!
//! Objects are laid out by tenant, source, format, and time so the archive is
//! useful for any downstream consumer (log analytics, observability, audit,
//! compliance, SIEM, ...). The scheme is general-purpose, not tied to any one
//! domain.
//!
//! Resolves a path template into a concrete storage prefix and builds object /
//! manifest URIs. Source names are never hardcoded — everything is derived from
//! config and the batch.

use crate::types::{CompressionType, TelemetryFormat};
use chrono::{DateTime, Utc};
use std::collections::HashMap;

/// Default partition path template.
pub const DEFAULT_TEMPLATE: &str =
    "tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/";

/// Context used to resolve a path template. Includes the required partition
/// fields plus optional extension fields (environment, facility, severity,
/// retention_class, region, site).
#[derive(Debug, Clone)]
pub struct PartitionContext {
    pub tenant: String,
    pub source: String,
    pub format: TelemetryFormat,
    pub timestamp: DateTime<Utc>,
    pub extra: HashMap<String, String>,
}

impl PartitionContext {
    pub fn new(
        tenant: impl Into<String>,
        source: impl Into<String>,
        format: TelemetryFormat,
        timestamp: DateTime<Utc>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            source: source.into(),
            format,
            timestamp,
            extra: HashMap::new(),
        }
    }

    /// Add a future / optional field such as `environment`, `facility`,
    /// `severity`, `retention_class`, `region`, or `site`.
    pub fn with(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra.insert(key.into(), value.into());
        self
    }

    fn lookup(&self, key: &str) -> Option<String> {
        Some(match key {
            "tenant" => self.tenant.clone(),
            "source" => self.source.clone(),
            "format" => self.format.extension().to_string(),
            "yyyy" => self.timestamp.format("%Y").to_string(),
            "mm" => self.timestamp.format("%m").to_string(),
            "dd" => self.timestamp.format("%d").to_string(),
            "hh" => self.timestamp.format("%H").to_string(),
            other => self.extra.get(other).cloned()?,
        })
    }
}

/// The placeholders of `template` that no batch has a value for: not one that
/// `PartitionContext::lookup` knows, nor the one the engine adds.
pub fn unknown_placeholders(template: &str) -> Vec<&str> {
    const KNOWN: [&str; 8] = [
        "tenant",
        "source",
        "format",
        "yyyy",
        "mm",
        "dd",
        "hh",
        "retention_class",
    ];
    let keys = template.split('{').skip(1);
    keys.map(|rest| rest.split('}').next().unwrap_or(rest))
        .filter(|key| !KNOWN.contains(key))
        .collect()
}

/// The instant that picks a batch's time partition under `policy` (#559):
/// its seal time, or the earliest record time it carries when the policy asks
/// for event time and the source reported one.
pub fn partition_time(
    policy: crate::config::PartitionTime,
    sealed_at: DateTime<Utc>,
    earliest_event: Option<&str>,
) -> DateTime<Utc> {
    match policy {
        crate::config::PartitionTime::Seal => sealed_at,
        crate::config::PartitionTime::Event => earliest_event
            .and_then(crate::event_time::parse)
            .unwrap_or(sealed_at),
    }
}

/// Resolve `{placeholder}` tokens in `template` against `ctx`. Unknown tokens
/// resolve to empty (and collapse cleanly). The result never contains leading
/// or doubled slashes.
pub fn resolve_template(template: &str, ctx: &PartitionContext) -> String {
    let mut out = String::with_capacity(template.len() * 2);
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '{' {
            let mut key = String::new();
            for k in chars.by_ref() {
                if k == '}' {
                    break;
                }
                key.push(k);
            }
            if let Some(val) = ctx.lookup(&key) {
                // Sanitize each resolved VALUE so a hostile/odd tenant or source
                // name can't inject path separators or `..` traversal into the
                // object key (and, via the local-fs backend, escape the root).
                out.push_str(&sanitize_segment(&val));
            }
        } else {
            out.push(c);
        }
    }
    normalize_prefix(&bound_components(&out))
}

/// The longest path component, in bytes, a partition prefix may carry: POSIX
/// `NAME_MAX`. A directory name gets no extension or staging suffix, so 255
/// itself is usable.
pub const MAX_PATH_COMPONENT_BYTES: usize = 255;

/// Readable prefix kept from an over-long component; the rest of the budget
/// is `-` and 16 hex digits of the SHA-256 of the whole component.
const COMPONENT_PREFIX_BYTES: usize = 200;

/// Shorten every `/`-separated component longer than
/// [`MAX_PATH_COMPONENT_BYTES`] to a readable prefix plus a hash of the whole
/// component, so a source named by a long path (`source={source}` carries the
/// full path of a file source) cannot make the object key a name the
/// filesystem refuses. A component that fits is left byte for byte as it was,
/// so existing archives keep their prefixes; the cut is a pure function of
/// the component, so a replay resolves to the same prefix.
fn bound_components(path: &str) -> String {
    if path.split('/').all(|c| c.len() <= MAX_PATH_COMPONENT_BYTES) {
        return path.to_string();
    }
    path.split('/')
        .map(|component| {
            if component.len() <= MAX_PATH_COMPONENT_BYTES {
                return component.to_string();
            }
            let digest = crate::checksum::sha256_bytes(component.as_bytes());
            // Cut on a char boundary: a literal template segment may be
            // non-ASCII, a resolved value never is.
            let mut cut = COMPONENT_PREFIX_BYTES;
            while !component.is_char_boundary(cut) {
                cut -= 1;
            }
            format!("{}-{}", &component[..cut], &digest[..16])
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Sanitize a single resolved template value for safe use inside an object key
/// path segment: keep `[A-Za-z0-9._=-]`, replace everything else (incl. `/` and
/// `\`) with `_`, and neutralize any `..` so it cannot traverse directories.
pub fn sanitize_segment(s: &str) -> String {
    let mut out: String = s
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-' | '=' => c,
            _ => '_',
        })
        .collect();
    while out.contains("..") {
        out = out.replace("..", "_");
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// Collapse duplicate slashes and trim leading/trailing slashes.
pub fn normalize_prefix(p: &str) -> String {
    let mut parts: Vec<&str> = p.split('/').filter(|s| !s.is_empty()).collect();
    parts.retain(|s| !s.is_empty());
    parts.join("/")
}

/// Resolve a bucket name template against `ctx` and sanitize it to valid
/// S3 bucket characters. Supports the same placeholders as [`resolve_template`]
/// (`{format}`, `{tenant}`, `{source}`, ...), enabling **one bucket per data
/// format** with e.g. `bucket: "telemetry-{format}"` → `telemetry-cef`,
/// `telemetry-json`, `telemetry-syslog`, ...
///
/// Sanitization: lowercased; characters outside `[a-z0-9-]` become `-`;
/// repeated/edge `-` are trimmed; empty falls back to `vtop`.
pub fn resolve_bucket(template: &str, ctx: &PartitionContext) -> String {
    let mut out = String::with_capacity(template.len() * 2);
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '{' {
            let mut key = String::new();
            for k in chars.by_ref() {
                if k == '}' {
                    break;
                }
                key.push(k);
            }
            if let Some(val) = ctx.lookup(&key) {
                out.push_str(&val);
            }
        } else {
            out.push(c);
        }
    }
    sanitize_bucket(&out)
}

/// Lowercase + restrict to S3-safe bucket characters `[a-z0-9-]`.
pub fn sanitize_bucket(name: &str) -> String {
    let mut s = String::with_capacity(name.len());
    let mut prev_dash = false;
    for ch in name.to_ascii_lowercase().chars() {
        let mapped = if ch.is_ascii_alphanumeric() { ch } else { '-' };
        if mapped == '-' {
            if prev_dash {
                continue;
            }
            prev_dash = true;
        } else {
            prev_dash = false;
        }
        s.push(mapped);
    }
    let trimmed = s.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "vtop".to_string()
    } else {
        trimmed
    }
}

/// The object file name: `{name}.{format}.{compression_ext}` (compression
/// extension omitted when [`CompressionType::None`]). `name` is the batch's
/// derived object name ([`crate::batch::build_object_name`]) or, when no
/// digest names it, its batch id.
pub fn object_file_name(
    name: &str,
    format: TelemetryFormat,
    compression: CompressionType,
) -> String {
    match compression.extension() {
        Some(ext) => format!("{name}.{}.{ext}", format.extension()),
        None => format!("{name}.{}", format.extension()),
    }
}

/// The manifest file name: `{batch_id}.manifest.json`.
pub fn manifest_file_name(batch_id: &str) -> String {
    format!("{batch_id}.manifest.json")
}

/// The verification receipt's file name (#671 release B):
/// `{batch_id}.receipt.json`, beside `{batch_id}.manifest.json`.
pub fn receipt_file_name(batch_id: &str) -> String {
    format!("{batch_id}.receipt.json")
}

/// The URI of the verification receipt beside the manifest at
/// `manifest_uri`: the same key with `.manifest.json` replaced by
/// `.receipt.json`. `None` for a URI that does not end in `.manifest.json`,
/// which no engine writes.
pub fn receipt_uri(manifest_uri: &str) -> Option<String> {
    manifest_uri
        .strip_suffix(".manifest.json")
        .filter(|stem| !stem.is_empty() && !stem.ends_with('/'))
        .map(|stem| format!("{stem}.receipt.json"))
}

/// Build a full object URI:
/// `s3://{bucket}/{prefix}/{resolved}/{object_file_name}`.
pub fn object_uri(
    bucket: &str,
    prefix: &str,
    resolved_prefix: &str,
    name: &str,
    format: TelemetryFormat,
    compression: CompressionType,
) -> String {
    let key = join_key(&[
        prefix,
        resolved_prefix,
        &object_file_name(name, format, compression),
    ]);
    format!("s3://{bucket}/{key}")
}

/// Build a full manifest URI alongside the object.
pub fn manifest_uri(bucket: &str, prefix: &str, resolved_prefix: &str, batch_id: &str) -> String {
    let key = join_key(&[prefix, resolved_prefix, &manifest_file_name(batch_id)]);
    format!("s3://{bucket}/{key}")
}

/// Whether `uri` names a key under `bucket` and the configured `prefix`: the
/// place [`object_uri`] writes to, whatever the partition below it. A string
/// prefix test on whole path segments, so `a` does not cover `ab/`; nothing
/// parses the key (#688).
pub fn is_under_prefix(uri: &str, bucket: &str, prefix: &str) -> bool {
    let base = join_key(&[prefix]);
    let root = if base.is_empty() {
        format!("s3://{bucket}/")
    } else {
        format!("s3://{bucket}/{base}/")
    };
    uri.len() > root.len() && uri.starts_with(&root)
}

fn join_key(parts: &[&str]) -> String {
    parts
        .iter()
        .flat_map(|p| p.split('/'))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn a_key_is_under_a_prefix_only_on_whole_segments() {
        assert!(is_under_prefix("s3://b/a/x.raw", "b", "a"));
        assert!(is_under_prefix("s3://b/a/x.raw", "b", "/a/"));
        assert!(is_under_prefix("s3://b/x.raw", "b", ""));
        assert!(!is_under_prefix("s3://b/ab/x.raw", "b", "a"));
        assert!(!is_under_prefix("s3://other/a/x.raw", "b", "a"));
        assert!(!is_under_prefix("s3://bb/a/x.raw", "b", "a"));
        assert!(!is_under_prefix("s3://b/", "b", ""));
    }

    fn ctx() -> PartitionContext {
        let ts = Utc.with_ymd_and_hms(2026, 6, 18, 15, 0, 0).unwrap();
        PartitionContext::new("default", "app_events", TelemetryFormat::Cef, ts)
    }

    #[test]
    fn resolves_default_template() {
        let resolved = resolve_template(DEFAULT_TEMPLATE, &ctx());
        assert_eq!(
            resolved,
            "tenant=default/source=app_events/format=cef/year=2026/month=06/day=18/hour=15"
        );
    }

    #[test]
    fn supports_future_fields() {
        let c = ctx()
            .with("retention_class", "standard")
            .with("region", "us-east-1");
        let tpl = "tenant={tenant}/retention={retention_class}/region={region}/";
        let resolved = resolve_template(tpl, &c);
        assert_eq!(
            resolved,
            "tenant=default/retention=standard/region=us-east-1"
        );
    }

    #[test]
    fn object_uri_has_compression_extension() {
        let resolved = resolve_template(DEFAULT_TEMPLATE, &ctx());
        let uri = object_uri(
            "telemetry-data",
            "telemetry-data",
            &resolved,
            "vtop-b1",
            TelemetryFormat::Cef,
            CompressionType::Gzip,
        );
        assert!(uri.ends_with("vtop-b1.cef.gz"));
        assert!(uri.starts_with("s3://telemetry-data/telemetry-data/tenant=default/"));
        assert!(!uri.contains("//tenant")); // no doubled slash
    }

    #[test]
    fn manifest_uri_matches_object_prefix() {
        let resolved = resolve_template(DEFAULT_TEMPLATE, &ctx());
        let m = manifest_uri("telemetry-data", "telemetry-data", &resolved, "vtop-b1");
        assert!(m.ends_with("vtop-b1.manifest.json"));
        assert_eq!(
            receipt_uri(&m).unwrap(),
            m.replace("vtop-b1.manifest.json", "vtop-b1.receipt.json")
        );
        assert_eq!(receipt_uri("s3://b/x/obj.raw.gz"), None);
        assert_eq!(receipt_uri("s3://b/x/.manifest.json"), None);
    }

    #[test]
    fn resolves_per_format_bucket() {
        assert_eq!(
            resolve_bucket("telemetry-{format}", &ctx()),
            "telemetry-cef"
        );
        assert_eq!(
            resolve_bucket("{tenant}-{format}-archive", &ctx()),
            "default-cef-archive"
        );
        // plain name passes through (lowercased)
        assert_eq!(resolve_bucket("telemetry-data", &ctx()), "telemetry-data");
    }

    #[test]
    fn sanitizes_path_segment_values() {
        assert_eq!(sanitize_segment("app_events"), "app_events");
        // path separators become underscores; no traversal survives
        assert_eq!(sanitize_segment("/data/in/x.log"), "_data_in_x.log");
        let evil = sanitize_segment("../../etc/passwd");
        assert!(!evil.contains(".."), "no traversal: {evil}");
        assert!(!evil.contains('/'), "no separators: {evil}");
        assert!(evil.ends_with("etc_passwd"));
        assert!(!sanitize_segment("a/../b").contains(".."));
        assert_eq!(sanitize_segment(""), "_");
    }

    #[test]
    fn resolve_template_neutralizes_traversal_in_values() {
        let ts = Utc.with_ymd_and_hms(2026, 6, 18, 15, 0, 0).unwrap();
        let c = PartitionContext::new("default", "../../evil", TelemetryFormat::Cef, ts);
        let resolved = resolve_template("tenant={tenant}/source={source}/", &c);
        assert!(
            !resolved.contains(".."),
            "traversal must be neutralized: {resolved}"
        );
        assert!(resolved.starts_with("tenant=default/source="));
    }

    #[test]
    fn a_long_source_cannot_make_a_path_component_too_long() {
        let ts = Utc.with_ymd_and_hms(2026, 6, 18, 15, 0, 0).unwrap();
        let long = |tail: &str| format!("/srv/{}{tail}", "customer-data-archive/".repeat(14));
        let resolve = |source: &str| {
            let c = PartitionContext::new("default", source, TelemetryFormat::Cef, ts);
            resolve_template(DEFAULT_TEMPLATE, &c)
        };
        let a = resolve(&long("a.log"));
        let b = resolve(&long("b.log"));
        for part in a.split('/') {
            assert!(part.len() <= MAX_PATH_COMPONENT_BYTES, "{part}");
        }
        assert_eq!(
            a,
            resolve(&long("a.log")),
            "the same source, the same prefix"
        );
        assert_ne!(
            a, b,
            "sources sharing their first bytes get separate prefixes"
        );
        assert!(a.starts_with("tenant=default/source=_srv_customer-data-archive"));
        // A component that fits is left exactly as it was, at the limit too.
        let at_limit = "s".repeat(MAX_PATH_COMPONENT_BYTES - "source=".len());
        assert_eq!(
            resolve(&at_limit),
            format!(
                "tenant=default/source={at_limit}/format=cef/year=2026/month=06/day=18/hour=15"
            )
        );
    }

    #[test]
    fn sanitizes_bucket_names() {
        assert_eq!(sanitize_bucket("Telemetry_CEF!!"), "telemetry-cef");
        assert_eq!(sanitize_bucket("__weird__"), "weird");
        assert_eq!(sanitize_bucket(""), "vtop");
    }

    #[test]
    fn none_compression_omits_extension() {
        assert_eq!(
            object_file_name("b1", TelemetryFormat::Jsonl, CompressionType::None),
            "b1.jsonl"
        );
    }

    /// #559: the seal time is the default and does not move with the upload;
    /// event time is opt-in, uses the earliest record time, and falls back to
    /// the seal time when the source reported none (or a malformed one).
    #[test]
    fn the_partition_clock_is_seal_time_by_default_and_event_time_on_request() {
        use crate::config::PartitionTime;
        let sealed = Utc.with_ymd_and_hms(2026, 3, 1, 12, 59, 0).unwrap();
        let event = "2026-02-28T23:10:00.000Z";
        assert_eq!(
            partition_time(PartitionTime::default(), sealed, Some(event)),
            sealed
        );
        assert_eq!(
            partition_time(PartitionTime::Event, sealed, Some(event)),
            Utc.with_ymd_and_hms(2026, 2, 28, 23, 10, 0).unwrap()
        );
        assert_eq!(partition_time(PartitionTime::Event, sealed, None), sealed);
        assert_eq!(
            partition_time(PartitionTime::Event, sealed, Some("soon")),
            sealed
        );
        // The hour the template sees is the chosen instant's.
        let ctx = PartitionContext::new(
            "t",
            "s",
            TelemetryFormat::Cef,
            partition_time(PartitionTime::Event, sealed, Some(event)),
        );
        assert!(resolve_template(DEFAULT_TEMPLATE, &ctx).contains("day=28/hour=23"));
    }
}
