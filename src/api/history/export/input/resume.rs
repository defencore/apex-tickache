//! Resume only the exact compressed representation already being hashed.
//! A 200 response to If-Range is a replacement, never a continuation.
use super::{ApiError, Archive, Client, Job, Transfer, upstream};
use reqwest::{
    Response, StatusCode,
    header::{self, HeaderMap, HeaderValue},
};
use std::time::Duration;

pub(super) const MAX_RESUMES: usize = 2;

fn strong_etag(headers: &HeaderMap) -> Option<&HeaderValue> {
    let mut tags = headers.get_all(header::ETAG).iter();
    let tag = tags.next()?;
    let bytes = tag.as_bytes().strip_prefix(b"\"")?.strip_suffix(b"\"")?;
    if tags.next().is_some()
        || !bytes
            .iter()
            .all(|c| matches!(c, 0x21 | 0x23..=0x7e | 0x80..=0xff))
        || headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|encoding| !encoding.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return None;
    }
    Some(tag)
}

pub(super) fn validator(response: &Response) -> Option<HeaderValue> {
    strong_etag(response.headers()).cloned()
}

fn matches_range(headers: &HeaderMap, tag: &HeaderValue, next: u64, length: u64) -> bool {
    let mut ranges = headers.get_all(header::CONTENT_RANGE).iter();
    next > 0
        && next < length
        && strong_etag(headers) == Some(tag)
        && ranges
            .next()
            .is_some_and(|r| r == &format!("bytes {next}-{}/{length}", length - 1))
        && ranges.next().is_none()
}

pub(super) async fn request(
    client: &Client,
    job: &Job,
    file: &Archive,
    tag: &HeaderValue,
    next: u64,
    length: u64,
) -> Result<Transfer, ApiError> {
    let request = client
        .http
        .get(&file.url)
        .header(header::ACCEPT_ENCODING, "identity")
        .header(header::RANGE, format!("bytes={next}-"))
        .header(header::IF_RANGE, tag);
    let permit = client.acquire(&file.url, job).await?;
    let response = tokio::time::timeout(Duration::from_secs(30), request.send())
        .await
        .map_err(|_| upstream(file, "Archive resume timed out."))?
        .map_err(|_| upstream(file, "Failed to resume archive transfer."))?;
    client.limits.observe(&response).await?;
    if response.status() != StatusCode::PARTIAL_CONTENT
        || !matches_range(response.headers(), tag, next, length)
        || response
            .content_length()
            .is_some_and(|n| n != length - next)
    {
        return Err(upstream(
            file,
            "Cannot safely resume this archive. Retry the export.",
        ));
    }
    Ok((response, permit))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_matching_byte_ranges_with_strong_identity_can_be_appended() {
        // Metadata from Binance Vision SOLUSDT metrics, 2025-05-05.
        let tag = HeaderValue::from_static("\"b8b14f7536f312a69152897bcb9dd7b6\"");
        let mut headers = HeaderMap::new();
        headers.insert(header::ETAG, tag.clone());
        headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_static("bytes 2048-11697/11698"),
        );
        assert!(matches_range(&headers, &tag, 2048, 11698));
        for (start, length) in [(2049, 11698), (2047, 11698), (2048, 11699), (0, 0)] {
            assert!(!matches_range(&headers, &tag, start, length));
        }
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(!matches_range(&headers, &tag, 2048, 11698));
        headers.remove(header::CONTENT_ENCODING);
        headers.append(header::ETAG, tag.clone());
        assert!(strong_etag(&headers).is_none());
        for invalid in ["W/\"abc\"", "abc", "\"a\", \"b\""] {
            headers.insert(header::ETAG, invalid.parse().unwrap());
            assert!(strong_etag(&headers).is_none());
        }
        headers.insert(header::ETAG, HeaderValue::from_static("\"changed\""));
        assert!(!matches_range(&headers, &tag, 2048, 11698));
    }
}
