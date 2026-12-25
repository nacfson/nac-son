use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use nacson_proto::Etag;
use serde::Serialize;

const ZSTD_LEVEL: i32 = 3;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("failed to encode postcard payload: {0}")]
    Postcard(#[from] postcard::Error),
    #[error("failed to encode json payload: {0}")]
    Json(#[from] serde_json::Error),
    #[error("failed to compress payload with {codec}: {source}")]
    Compress {
        codec: &'static str,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentEncoding {
    IdentityJson,
    ZstdJson,
    GzipJson,
    Postcard,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayloadSelection {
    NotModified {
        etag: Etag,
    },
    Hit {
        bytes: Bytes,
        encoding: ContentEncoding,
        etag: Etag,
    },
}

#[derive(Debug, Clone)]
pub struct PrebuiltPayload {
    pub postcard_bytes: Bytes,
    pub json_bytes: Bytes,
    pub zstd_bytes: Bytes,
    pub gzip_bytes: Bytes,
    pub etag: Etag,
}

impl PrebuiltPayload {
    pub fn build<T: Serialize>(value: &T) -> Result<Arc<Self>, SnapshotError> {
        Self::build_inner(value, None)
    }

    pub fn build_with_etag<T: Serialize>(value: &T, etag: Etag) -> Result<Arc<Self>, SnapshotError> {
        Self::build_inner(value, Some(etag))
    }

    fn build_inner<T: Serialize>(
        value: &T,
        explicit_etag: Option<Etag>,
    ) -> Result<Arc<Self>, SnapshotError> {
        let postcard_bytes = Bytes::from(postcard::to_allocvec(value)?);
        let json_bytes = Bytes::from(serde_json::to_vec(value)?);

        let zstd_bytes =
            Bytes::from(zstd::encode_all(json_bytes.as_ref(), ZSTD_LEVEL).map_err(|source| {
                SnapshotError::Compress {
                    codec: "zstd",
                    source,
                }
            })?);

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(&json_bytes)
            .map_err(|source| SnapshotError::Compress {
                codec: "gzip",
                source,
            })?;
        let gzip_bytes = Bytes::from(encoder.finish().map_err(|source| {
            SnapshotError::Compress {
                codec: "gzip",
                source,
            }
        })?);

        let etag = explicit_etag
            .unwrap_or_else(|| Etag::from_hash_hex(blake3::hash(&json_bytes).to_hex().as_str()));

        Ok(Arc::new(Self {
            postcard_bytes,
            json_bytes,
            zstd_bytes,
            gzip_bytes,
            etag,
        }))
    }

    pub fn select(
        &self,
        if_none_match: Option<&str>,
        accept_encoding: Option<&str>,
        prefer_postcard: bool,
    ) -> PayloadSelection {
        if if_none_match.is_some_and(|header| if_none_match_matches(header, self.etag.as_str())) {
            return PayloadSelection::NotModified {
                etag: self.etag.clone(),
            };
        }

        if prefer_postcard {
            return PayloadSelection::Hit {
                bytes: self.postcard_bytes.clone(),
                encoding: ContentEncoding::Postcard,
                etag: self.etag.clone(),
            };
        }

        let encoding = accept_encoding
            .map(negotiate_encoding)
            .unwrap_or(ContentEncoding::IdentityJson);
        let bytes = match encoding {
            ContentEncoding::ZstdJson => self.zstd_bytes.clone(),
            ContentEncoding::GzipJson => self.gzip_bytes.clone(),
            ContentEncoding::IdentityJson => self.json_bytes.clone(),
            ContentEncoding::Postcard => self.postcard_bytes.clone(),
        };

        PayloadSelection::Hit {
            bytes,
            encoding,
            etag: self.etag.clone(),
        }
    }
}

fn if_none_match_matches(header: &str, etag: &str) -> bool {
    let trimmed = header.trim();
    if trimmed == "*" {
        return true;
    }
    let target = weak_compare_tag(etag).unwrap_or(etag);
    let mut start = 0;
    let mut in_quotes = false;
    for (idx, byte) in trimmed.bytes().enumerate() {
        match byte {
            b'"' => in_quotes = !in_quotes,
            b',' if !in_quotes => {
                if weak_compare_tag(&trimmed[start..idx])
                    .is_some_and(|candidate| candidate == target)
                {
                    return true;
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    weak_compare_tag(&trimmed[start..]).is_some_and(|candidate| candidate == target)
}

fn weak_compare_tag(token: &str) -> Option<&str> {
    let token = token.trim();
    let opaque = token.strip_prefix("W/").unwrap_or(token);
    if opaque.len() >= 2 && opaque.starts_with('"') && opaque.ends_with('"') {
        Some(opaque)
    } else {
        None
    }
}

fn negotiate_encoding(header: &str) -> ContentEncoding {
    if header.trim().is_empty() {
        return ContentEncoding::IdentityJson;
    }

    let mut zstd_q: Option<u16> = None;
    let mut gzip_q: Option<u16> = None;
    let mut identity_q: Option<u16> = None;
    let mut wildcard_q: Option<u16> = None;

    for raw_item in header.split(',') {
        let mut parts = raw_item.split(';');
        let Some(coding) = parts.next().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(q) = parse_item_qvalue(parts) else {
            continue;
        };
        if coding.eq_ignore_ascii_case("zstd") {
            merge_q(&mut zstd_q, q);
        } else if coding.eq_ignore_ascii_case("gzip") {
            merge_q(&mut gzip_q, q);
        } else if coding.eq_ignore_ascii_case("identity") {
            merge_q(&mut identity_q, q);
        } else if coding == "*" {
            merge_q(&mut wildcard_q, q);
        }
    }

    let candidates = [
        (ContentEncoding::ZstdJson, zstd_q.or(wildcard_q).unwrap_or(0)),
        (ContentEncoding::GzipJson, gzip_q.or(wildcard_q).unwrap_or(0)),
        (
            ContentEncoding::IdentityJson,
            identity_q.or(wildcard_q).unwrap_or(0),
        ),
    ];

    let mut best = (ContentEncoding::IdentityJson, 0u16);
    for (encoding, q) in candidates {
        if q > best.1 {
            best = (encoding, q);
        }
    }
    best.0
}

fn merge_q(slot: &mut Option<u16>, q: u16) {
    *slot = Some(slot.map_or(q, |prev| prev.min(q)));
}

fn parse_item_qvalue<'a>(params: impl Iterator<Item = &'a str>) -> Option<u16> {
    let mut qvalue = None;
    for param in params {
        let Some((name, value)) = param.split_once('=') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("q") {
            if qvalue.is_some() {
                return None;
            }
            qvalue = Some(parse_qvalue(value)?);
        }
    }
    Some(qvalue.unwrap_or(1000))
}

// RFC 9110 qvalue in integer thousandths (0..=1000) to avoid float rounding drift.
fn parse_qvalue(raw: &str) -> Option<u16> {
    let raw = raw.trim();
    if raw == "1" {
        return Some(1000);
    }
    if let Some(frac) = raw.strip_prefix("1.") {
        return (frac.len() <= 3 && frac.bytes().all(|b| b == b'0')).then_some(1000);
    }
    if raw == "0" {
        return Some(0);
    }
    let frac = raw.strip_prefix("0.")?;
    if frac.len() > 3 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut value = 0u16;
    let mut scale = 100u16;
    for byte in frac.bytes() {
        value += u16::from(byte - b'0') * scale;
        scale /= 10;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use flate2::read::GzDecoder;
    use serde::Deserialize;

    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct Sample {
        count: u32,
        label: String,
    }

    fn sample() -> Sample {
        Sample {
            count: 7,
            label: "sidebar".to_owned(),
        }
    }

    #[test]
    fn prebuilt_payload_matches_multi_value_if_none_match_and_negotiates_zstd() {
        let snap = PrebuiltPayload::build(&sample()).unwrap();
        let header = format!("\"stale\", {}", snap.etag.as_str());
        assert!(matches!(
            snap.select(Some(&header), Some("zstd, gzip"), false),
            PayloadSelection::NotModified { .. }
        ));
        match snap.select(Some("\"other\""), Some("br, zstd;q=1.0, gzip;q=0.8"), false) {
            PayloadSelection::Hit {
                bytes, encoding, ..
            } => {
                assert_eq!(encoding, ContentEncoding::ZstdJson);
                let decoded = zstd::decode_all(bytes.as_ref()).unwrap();
                assert_eq!(decoded, snap.json_bytes.as_ref());
            }
            _ => panic!("expected zstd cache hit"),
        }
    }

    #[test]
    fn prebuilt_payload_etag_is_deterministic_blake3_of_json() {
        let first = PrebuiltPayload::build(&sample()).unwrap();
        let second = PrebuiltPayload::build(&sample()).unwrap();
        let expected = format!(
            "\"blake3:{}\"",
            blake3::hash(first.json_bytes.as_ref()).to_hex()
        );
        assert_eq!(first.etag.as_str(), expected);
        assert_eq!(first.etag, second.etag);
    }

    #[test]
    fn prebuilt_payload_handles_weak_quoted_comma_and_wildcard_if_none_match() {
        let snap = PrebuiltPayload::build(&sample()).unwrap();
        let weak = format!("\"a,b\", W/{}", snap.etag.as_str());
        assert_eq!(
            snap.select(Some(&weak), Some("zstd"), false),
            PayloadSelection::NotModified {
                etag: snap.etag.clone()
            }
        );
        assert_eq!(
            snap.select(Some(" * "), Some("gzip"), false),
            PayloadSelection::NotModified {
                etag: snap.etag.clone()
            }
        );
        let lowercase_weak = format!("w/{}", snap.etag.as_str());
        assert!(matches!(
            snap.select(Some(&lowercase_weak), None, false),
            PayloadSelection::Hit {
                encoding: ContentEncoding::IdentityJson,
                ..
            }
        ));
        let quoted_star = "\"*\"";
        assert!(matches!(
            snap.select(Some(quoted_star), None, false),
            PayloadSelection::Hit {
                encoding: ContentEncoding::IdentityJson,
                ..
            }
        ));
    }

    #[test]
    fn prebuilt_payload_postcard_respects_if_none_match_and_returns_wire_bytes() {
        let value = sample();
        let snap = PrebuiltPayload::build(&value).unwrap();
        assert_eq!(
            snap.select(Some(snap.etag.as_str()), Some("zstd, gzip"), true),
            PayloadSelection::NotModified {
                etag: snap.etag.clone()
            }
        );
        match snap.select(Some("\"old\""), Some("zstd;q=0, gzip;q=0"), true) {
            PayloadSelection::Hit {
                bytes,
                encoding,
                etag,
            } => {
                assert_eq!(encoding, ContentEncoding::Postcard);
                assert_eq!(etag, snap.etag);
                let decoded: Sample = postcard::from_bytes(&bytes).unwrap();
                assert_eq!(decoded, value);
            }
            _ => panic!("expected postcard hit"),
        }
    }

    #[test]
    fn prebuilt_payload_negotiates_gzip_and_identity_with_q_values() {
        let snap = PrebuiltPayload::build(&sample()).unwrap();

        match snap.select(None, Some("zstd;q=0, gzip;q=0.5"), false) {
            PayloadSelection::Hit {
                bytes, encoding, ..
            } => {
                assert_eq!(encoding, ContentEncoding::GzipJson);
                let mut decoded = Vec::new();
                GzDecoder::new(bytes.as_ref())
                    .read_to_end(&mut decoded)
                    .unwrap();
                assert_eq!(decoded, snap.json_bytes.as_ref());
            }
            _ => panic!("expected gzip hit"),
        }

        match snap.select(None, Some("zstd;q=0.0, gzip;q=0.000, *;q=0.5"), false) {
            PayloadSelection::Hit {
                bytes, encoding, ..
            } => {
                assert_eq!(encoding, ContentEncoding::IdentityJson);
                assert_eq!(bytes, snap.json_bytes);
            }
            _ => panic!("expected identity hit from wildcard after q=0 exclusions"),
        }

        match snap.select(None, Some("zstd;q=0, *"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::GzipJson);
            }
            _ => panic!("expected gzip hit from wildcard with zstd excluded"),
        }

        match snap.select(None, Some("gzip;q=0.4, identity;q=0.9"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::IdentityJson);
            }
            _ => panic!("expected identity hit when identity q exceeds gzip q"),
        }

        match snap.select(None, None, false) {
            PayloadSelection::Hit {
                bytes, encoding, ..
            } => {
                assert_eq!(encoding, ContentEncoding::IdentityJson);
                assert_eq!(bytes, snap.json_bytes);
            }
            _ => panic!("expected identity hit when accept-encoding absent"),
        }

        match snap.select(None, Some("br"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::IdentityJson);
            }
            _ => panic!("expected identity fallback when only unsupported coding offered"),
        }

        match snap.select(None, Some("gzip;Q=0.9, ZSTD;Q=0.9"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::ZstdJson);
            }
            _ => panic!("expected zstd to win tie case-insensitively"),
        }

        match snap.select(None, Some("zstd;q=1.5, gzip;q=0.2"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::GzipJson);
            }
            _ => panic!("expected invalid qvalue entry to be ignored"),
        }

        match snap.select(None, Some("zstd;q=0, zstd;q=1, gzip;q=0.5"), false) {
            PayloadSelection::Hit { encoding, .. } => {
                assert_eq!(encoding, ContentEncoding::GzipJson);
            }
            _ => panic!("expected duplicate q=0 exclusion to win"),
        }
    }
}
