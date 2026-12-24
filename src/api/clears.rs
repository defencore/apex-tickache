//! A disconnected HTTP client cannot cancel a clear already accepted by
//! the engine. Keep bounded receipts so it can learn the result safely.
use super::{ApiError, App, Change, StatusCode, mutate};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const LIMIT: usize = 16;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    clear_id: Option<String>,
}

struct Receipt {
    id: String,
    target: Option<String>,
    tag: String,
    result: Option<Result<(), ApiError>>,
}

#[derive(Clone, Default)]
pub(super) struct Tracker(Arc<Mutex<VecDeque<Receipt>>>);

struct Pending {
    tracker: Tracker,
    id: String,
    result: Option<Result<(), ApiError>>,
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut entries = self.tracker.0.lock().unwrap();
        if let Some(entry) = entries.iter_mut().find(|e| e.id == self.id) {
            entry.result = self.result.take().or_else(|| {
                Some(Err(ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Clear interrupted. Review the current cache.",
                )))
            });
        }
    }
}

impl Tracker {
    pub fn report(&self) -> Value {
        let entries = self.0.lock().unwrap();
        Value::Array(
            entries
                .iter()
                .map(|entry| {
                    let mut item = json!({"clear_id":entry.id,"stream_id":entry.target});
                    let state = match &entry.result {
                        None => "running",
                        Some(Ok(())) => "completed",
                        Some(Err(error)) => {
                            item["error"] = json!(error.1);
                            item["error_status"] = json!(error.0.as_u16());
                            "failed"
                        }
                    };
                    item["state"] = state.into();
                    item
                })
                .collect(),
        )
    }

    // None indicates a previously completed request. Never run it again.
    fn begin(
        &self,
        instance: u128,
        id: String,
        target: &Option<String>,
        tag: &str,
    ) -> Result<Option<Pending>, ApiError> {
        let invalid = || {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "Use a clear_id of instance_id followed by a dash and 32 lowercase hex digits",
            )
        };
        let (owner, nonce) = id.split_once('-').ok_or_else(invalid)?;
        if nonce.len() != 32
            || owner.len() != 32
            || !owner
                .bytes()
                .chain(nonce.bytes())
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(invalid());
        }
        if owner != format!("{instance:032x}") {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "Recorder restarted. Review the cache before clearing.",
            ));
        }
        let mut entries = self.0.lock().unwrap();
        if let Some(found) = entries.iter().find(|e| e.id == id) {
            if &found.target != target || found.tag != tag {
                return Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "clear_id belongs to another request",
                ));
            }
            return match &found.result {
                Some(result) => result.clone().map(|_| None),
                None => Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "Cache clear in progress. Check status.",
                )),
            };
        }
        if entries.len() >= LIMIT {
            let i = entries
                .iter()
                .position(|e| e.result.is_some())
                .ok_or_else(|| {
                    ApiError::new(StatusCode::CONFLICT, "Too many active cache clears")
                })?;
            entries.remove(i);
        }
        entries.push_back(Receipt {
            id: id.clone(),
            target: target.clone(),
            tag: tag.to_owned(),
            result: None,
        });
        Ok(Some(Pending {
            tracker: self.clone(),
            id,
            result: None,
        }))
    }

    pub async fn clear(
        self,
        app: App,
        target: Option<String>,
        expected: Option<String>,
        options: Options,
    ) -> Result<StatusCode, ApiError> {
        let Some(id) = options.clear_id else {
            return mutate(app, Change::Clear(target), expected).await;
        };
        let tag = expected.as_deref().ok_or_else(|| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "Tracked cache clears require If-Match",
            )
        })?;
        let Some(mut pending) = self.begin(app.engine.instance_id, id, &target, tag)? else {
            return Ok(StatusCode::NO_CONTENT);
        };
        let engine = app.engine;
        // The tracked task owns both the deletion and its final status.
        app.jobs
            .spawn(async move {
                let result = engine
                    .change_checked(Change::Clear(target), expected)
                    .await
                    .map_err(ApiError::from);
                pending.result = Some(result.clone());
                drop(pending);
                result.map(|_| StatusCode::NO_CONTENT)
            })
            .await
            .map_err(anyhow::Error::from)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_clears_are_never_evicted_and_replays_are_scoped() {
        let tracker = Tracker::default();
        let begin = |n, target| tracker.begin(1, format!("{:032x}-{n:032x}", 1), &target, "tag");
        let mut active: Vec<_> = (0..LIMIT)
            .map(|n| begin(n, None).unwrap().unwrap())
            .collect();
        assert!(begin(0, None).is_err());
        assert!(begin(0, Some("different".to_owned())).is_err());
        assert!(begin(LIMIT, None).is_err());
        assert_eq!(tracker.report()[0]["state"], "running");
        drop(active.pop());
        assert_eq!(tracker.report()[LIMIT - 1]["state"], "failed");
        let _next = begin(LIMIT, None).unwrap().unwrap();
        assert_eq!(tracker.report().as_array().unwrap().len(), LIMIT);
        assert!(begin(0, None).is_err());
    }
}
