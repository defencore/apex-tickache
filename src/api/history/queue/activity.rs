//! Transient work on a running archive job. Only file transitions take the
//! lock. No URLs, per-row updates or operation state enter the queue journal.
use super::Job;
use crate::exchange::archives::Archive;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Serialize)]
struct Period {
    date: String,
    start_ms: u64,
    end_ms: u64,
}

impl From<&Archive> for Period {
    fn from(file: &Archive) -> Self {
        Self {
            date: file.date.clone(),
            start_ms: file.start_ms,
            end_ms: file.end_ms,
        }
    }
}

#[derive(Serialize)]
struct Checks {
    checks_done: usize,
    checks_total: usize,
    checking: Vec<Period>,
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::api::history) enum Stage {
    Downloading,
    Scanning,
    Converting,
    Reusing,
}

#[derive(Default)]
pub(super) struct Activity {
    checks: Option<Checks>,
    // A parallel transfer can fetch the next file or count multipart rows
    // while the converter is still processing its predecessor.
    stages: BTreeMap<Stage, Period>,
}

impl Activity {
    pub(super) fn view(&self) -> Option<Value> {
        if let Some(checks) = &self.checks {
            Some(json!(checks))
        } else {
            (!self.stages.is_empty()).then(|| json!(self.stages))
        }
    }
}

// Clearing on drop also covers cancellation, a probe timeout, and a
// failed conversion. A suspended job only reports work on re-dispatch.
struct Preflight<'a>(&'a Job);

impl Drop for Preflight<'_> {
    fn drop(&mut self) {
        self.0.activity.lock().unwrap().checks = None;
    }
}

struct Operation<'a>(&'a Job, Stage);

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        self.0.activity.lock().unwrap().stages.remove(&self.1);
    }
}

impl Job {
    pub(in crate::api::history) fn begin_checks(&self, total: usize) -> impl Drop + '_ {
        self.activity.lock().unwrap().checks = Some(Checks {
            checks_done: 0,
            checks_total: total,
            checking: Vec::new(),
        });
        Preflight(self)
    }

    pub(in crate::api::history) fn checking(&self, file: &Archive) {
        if let Some(checks) = &mut self.activity.lock().unwrap().checks {
            checks.checking.push(file.into());
        }
    }

    pub(in crate::api::history) fn checked(&self, file: &Archive) {
        if let Some(checks) = &mut self.activity.lock().unwrap().checks {
            // Cache hits count towards the plan but require no HTTP probe.
            checks.checks_done += 1;
            checks.checking.retain(|p| p.start_ms != file.start_ms);
        }
    }

    pub(in crate::api::history) fn stage<'a>(
        &'a self,
        stage: Stage,
        file: &Archive,
    ) -> impl Drop + use<'a> {
        self.activity
            .lock()
            .unwrap()
            .stages
            .insert(stage, file.into());
        Operation(self, stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::history::{
            client, cooldown, preflight,
            queue::{Queue, tests::history_test_app},
        },
        exchange::archives::{Plan, Request},
        model::now_ms,
    };
    use tokio_util::sync::CancellationToken;

    fn calendar() -> anyhow::Result<Plan> {
        let q: Request = serde_json::from_value(json!({
            "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
            "feed":"trades", "source":"archive", "conversion":"parallel",
            "from_ms":1_746_403_200_000u64, "to_ms":1_746_748_800_000u64
        }))?;
        q.plan(now_ms())
    }

    #[tokio::test]
    async fn report_pending_periods_until_probe_cancellation() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let app = history_test_app(dir.path(), Queue::open(dir.path())?).await?;
        let mut plan = calendar()?;
        let slot = app.history.submit(&plan, true).unwrap();
        let http = client(&app.history).unwrap();
        let revoked = CancellationToken::new();
        // Hold all permits before polling the real preflight. No request leaves the process.
        let mut held = Vec::new();
        for _ in 0..cooldown::PER_HOST {
            held.push(
                app.history
                    .cooldowns
                    .acquire(&plan.archives[0].url)
                    .await
                    .unwrap(),
            );
        }
        let total = plan.archives.len();
        let batch = plan.archives[..cooldown::PER_HOST].to_vec();
        let mut checks = Box::pin(preflight(&app, &revoked, &http, &mut plan, &slot));
        assert!(futures_util::poll!(&mut checks).is_pending());
        let activity = &slot.view().unwrap()["activity"];
        assert_eq!(activity["checks_done"], 0);
        assert_eq!(activity["checks_total"], total);
        let pending = activity["checking"].as_array().unwrap();
        assert_eq!(pending.len(), batch.len());
        for file in &batch {
            assert!(pending.contains(&json!(Period::from(file))));
        }
        revoked.cancel();
        assert_eq!(
            checks.await.unwrap_err().0,
            axum::http::StatusCode::UNAUTHORIZED
        );
        assert!(slot.view().unwrap().get("activity").is_none());
        drop(slot);
        app.stop.cancel();
        app.engine.shutdown().await
    }

    #[tokio::test]
    async fn parallel_stages_follow_the_execution_slot() -> anyhow::Result<()> {
        let queue = Queue::configured()?;
        let plan = calendar()?;
        let slot = queue.submit(&plan, true).unwrap();
        slot.job.wait_turn().await;
        let a = &plan.archives[0];
        let b = &plan.archives[1];
        {
            let _checks = slot.job.begin_checks(plan.archives.len());
            slot.job.checking(a);
            slot.job.checking(b);
            slot.job.checked(b);
            let activity = &slot.view().unwrap()["activity"];
            assert_eq!(activity["checks_done"], 1);
            assert_eq!(activity["checking"], json!([Period::from(a)]));
        }
        let conversion = slot.job.stage(Stage::Converting, a);
        let download = slot.job.stage(Stage::Downloading, b);
        let active = json!({"converting":Period::from(a),"downloading":Period::from(b)});
        assert_eq!(queue.list()["jobs"][0]["activity"], active);
        queue.wait_for_reader(&slot.job)?;
        assert!(slot.view().unwrap().get("activity").is_none());
        queue.reader_ready(&slot.job).await?;
        assert_eq!(slot.view().unwrap()["activity"], active);
        drop(download);
        assert_eq!(
            slot.view().unwrap()["activity"],
            json!({"converting":Period::from(a)})
        );
        drop(conversion);
        assert!(slot.view().unwrap().get("activity").is_none());
        Ok(())
    }
}
