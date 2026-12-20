//! Revalidate public, unversioned dashboard assets after each upgrade.
//! Protected API responses keep their separate no-store policy.
use axum::{
    extract::Request,
    http::{HeaderValue, StatusCode, header},
    response::IntoResponse,
    routing::{MethodRouter, get},
};
use sha2::{Digest, Sha256};

pub(super) struct Asset {
    bytes: &'static [u8],
    mime: &'static str,
    length: HeaderValue,
    tag: HeaderValue,
}

impl Asset {
    // Each embedded file is hashed once at router construction, never on GET.
    pub(super) fn new(bytes: &'static [u8], mime: &'static str) -> Self {
        let tag = format!("\"{:x}\"", Sha256::digest(bytes));
        Self {
            bytes,
            mime,
            length: bytes.len().into(),
            tag: HeaderValue::from_str(&tag).expect("quoted hex digest"),
        }
    }

    fn matches(&self, field: &HeaderValue) -> bool {
        let value = field.as_bytes().trim_ascii();
        // Our opaque tag contains only hex. A wildcard must be the whole field
        // since commas and asterisks are legal inside another quoted tag.
        value == b"*"
            || value.split(|&b| b == b',').any(|candidate| {
                let tag = candidate.trim_ascii();
                tag.strip_prefix(b"W/").unwrap_or(tag) == self.tag.as_bytes()
            })
    }

    pub(super) fn route<S: Clone + Send + Sync + 'static>(&'static self) -> MethodRouter<S> {
        get(move |request: Request| async move {
            let cached = request
                .headers()
                .get_all(header::IF_NONE_MATCH)
                .iter()
                .any(|field| self.matches(field));
            let mut response = if cached {
                StatusCode::NOT_MODIFIED.into_response()
            } else {
                self.bytes.into_response()
            };
            let headers = response.headers_mut();
            // A 304 with Content-Length describes the full representation.
            headers.insert(header::CONTENT_LENGTH, self.length.clone());
            headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(self.mime));
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            headers.insert(header::ETAG, self.tag.clone());
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
            response
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::{Body, to_bytes},
        http::Method,
    };
    use std::sync::LazyLock;
    use tower::ServiceExt;

    #[tokio::test]
    async fn public_assets_revalidate_without_resending_content() {
        static FILE: LazyLock<Asset> = LazyLock::new(|| {
            Asset::new(
                include_bytes!("../../web/history-schemas.json"),
                "application/json",
            )
        });
        let app = Router::new().route("/", FILE.route());
        let tag = FILE.tag.to_str().unwrap();
        let stale = Asset::new(include_bytes!("../../web/schemas.json"), "application/json");
        let other = stale.tag.to_str().unwrap();
        assert_ne!(tag, other);
        for method in [Method::GET, Method::HEAD] {
            for (fields, expected) in [
                (vec![], 200),
                (vec![other], 200),
                (vec!["\"a,*,b\""], 200),
                (vec![tag], 304),
                (vec!["*"], 304),
                (vec![other, tag], 304),
                (vec![&format!("{other}, W/{tag}")], 304),
            ] {
                let mut req = Request::builder().uri("/").method(method.clone());
                for field in fields {
                    req = req.header(header::IF_NONE_MATCH, field);
                }
                let res = app
                    .clone()
                    .oneshot(req.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(res.status(), expected);
                assert_eq!(res.headers()[header::CACHE_CONTROL], "no-cache");
                assert_eq!(res.headers()[header::ETAG], tag);
                assert_eq!(
                    res.headers()[header::CONTENT_LENGTH],
                    FILE.bytes.len().to_string()
                );
                let body = to_bytes(res.into_body(), FILE.bytes.len()).await.unwrap();
                if method == Method::GET && expected == 200 {
                    assert_eq!(body, FILE.bytes);
                } else {
                    assert!(body.is_empty());
                }
            }
        }
    }
}
