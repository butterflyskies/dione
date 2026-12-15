//! Fixed-origin, bounded Forgejo v16 reads; event payloads are not authorities.
use super::model::{
    CiScope, CommitSha, JobId, JobStatus, Observation, Pins, PullNumber, RunId, Selection,
    SourceLabel, TaskId,
};
use futures_util::future::BoxFuture;
use reqwest::{Client, Url};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, de::DeserializeOwned};
use std::{
    future::Future,
    time::{Duration, Instant},
};
use thiserror::Error;

const MAX_RESPONSE: usize = 1024 * 1024;

pub(super) trait JobSource: Send + Sync {
    fn observe<'a>(
        &'a self,
        selection: &'a Selection,
    ) -> BoxFuture<'a, Result<Observation, SourceError>>;
}

pub(super) struct ForgejoSource {
    client: Client,
    base: Url,
    repository: [String; 2],
    token: SecretString,
    label: SourceLabel,
}
impl ForgejoSource {
    pub(super) fn new(
        base: &str,
        repository: &str,
        token: SecretString,
    ) -> Result<Self, SourceError> {
        let base = Url::parse(base).map_err(|_| SourceError::Configuration)?;
        let repository: Vec<_> = repository.split('/').collect();
        if base.scheme() != "https"
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.path() != "/"
            || base.query().is_some()
            || base.fragment().is_some()
            || repository.len() != 2
            || repository.iter().any(|s| {
                s.is_empty()
                    || s.len() > 100
                    || *s == "."
                    || *s == ".."
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
            || token.expose_secret().is_empty()
        {
            return Err(SourceError::Configuration);
        }
        let label = SourceLabel::parse(format!("{}{}/{}", base, repository[0], repository[1]))
            .map_err(|_| SourceError::Configuration)?;
        Ok(Self {
            client: Client::builder()
                .https_only(true)
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()?,
            base,
            repository: [repository[0].into(), repository[1].into()],
            token,
            label,
        })
    }
    pub(super) fn label(&self) -> SourceLabel {
        self.label.clone()
    }
    pub(super) fn scope(&self) -> CiScope {
        CiScope::from_source(self.base.as_str(), &self.repository)
    }
    async fn get<T: DeserializeOwned>(
        &self,
        operation: GetOperation,
        suffix: &[String],
    ) -> Result<T, SourceError> {
        logged_get(operation, async {
            let mut url = self.base.clone();
            url.path_segments_mut()
                .map_err(|_| SourceError::Configuration)?
                .extend([
                    "api",
                    "v1",
                    "repos",
                    &self.repository[0],
                    &self.repository[1],
                ])
                .extend(suffix);
            let mut response = self
                .client
                .get(url)
                .bearer_auth(self.token.expose_secret())
                .send()
                .await?
                .error_for_status()?;
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if chunk.len() > MAX_RESPONSE - bytes.len() {
                    return Err(SourceError::ResponseLimit);
                }
                bytes.extend_from_slice(&chunk);
            }
            let mut decoder = serde_json::Deserializer::from_slice(&bytes);
            let value =
                serde_path_to_error::deserialize(&mut decoder).map_err(|_| SourceError::Shape)?;
            decoder.end().map_err(|_| SourceError::Shape)?;
            Ok(value)
        })
        .await
    }
}
#[derive(Clone, Copy)]
enum GetOperation {
    PrBefore,
    Run,
    Jobs,
    PrAfter,
}
impl GetOperation {
    fn as_str(self) -> &'static str {
        match self {
            Self::PrBefore => "pr_before",
            Self::Run => "run",
            Self::Jobs => "jobs",
            Self::PrAfter => "pr_after",
        }
    }
}
struct GetTiming {
    operation: GetOperation,
    started: Instant,
    outcome: &'static str,
}
impl Drop for GetTiming {
    fn drop(&mut self) {
        tracing::debug!(
            operation = self.operation.as_str(),
            outcome = self.outcome,
            elapsed_ms = self.started.elapsed().as_millis(),
            "CI GET completed"
        );
    }
}
async fn logged_get<T>(
    operation: GetOperation,
    request: impl Future<Output = Result<T, SourceError>>,
) -> Result<T, SourceError> {
    let mut timing = GetTiming {
        operation,
        started: Instant::now(),
        outcome: "cancelled",
    };
    let result = request.await;
    timing.outcome = match &result {
        Ok(_) => "ok",
        Err(SourceError::Configuration) => "configuration_error",
        Err(SourceError::Http(_)) => "http_error",
        Err(SourceError::ResponseLimit) => "response_limit",
        Err(SourceError::Shape) => "invalid_response",
        Err(SourceError::Unbound) => "unbound",
    };
    result
}
#[derive(Deserialize)]
struct Ref {
    sha: CommitSha,
}
#[derive(Deserialize)]
struct Pull {
    number: PullNumber,
    state: String,
    head: Ref,
    base: Ref,
}
#[derive(Deserialize)]
struct Run {
    id: RunId,
    event: String,
    trigger_event: String,
    event_payload: String,
}
#[derive(Deserialize)]
struct RunPull {
    number: PullNumber,
    pull_request: Pull,
}
#[derive(Deserialize)]
struct Job {
    id: JobId,
    run_id: RunId,
    task_id: u64,
    status: JobStatus,
}

impl JobSource for ForgejoSource {
    fn observe<'a>(
        &'a self,
        selection: &'a Selection,
    ) -> BoxFuture<'a, Result<Observation, SourceError>> {
        Box::pin(async move {
            let pull: Pull = self
                .get(
                    GetOperation::PrBefore,
                    &["pulls".into(), selection.pull.get().to_string()],
                )
                .await?;
            let run: Run = self
                .get(
                    GetOperation::Run,
                    &[
                        "actions".into(),
                        "runs".into(),
                        selection.run.get().to_string(),
                    ],
                )
                .await?;
            let jobs: Vec<Job> = self
                .get(
                    GetOperation::Jobs,
                    &[
                        "actions".into(),
                        "runs".into(),
                        selection.run.get().to_string(),
                        "jobs".into(),
                    ],
                )
                .await?;
            let verified: Pull = self
                .get(
                    GetOperation::PrAfter,
                    &["pulls".into(), selection.pull.get().to_string()],
                )
                .await?;
            if pull.head.sha != verified.head.sha
                || pull.base.sha != verified.base.sha
                || verified.state != "open"
            {
                return Err(SourceError::Unbound);
            }
            bind(selection, pull, run, jobs)
        })
    }
}
fn bind(
    selection: &Selection,
    pull: Pull,
    run: Run,
    jobs: Vec<Job>,
) -> Result<Observation, SourceError> {
    if !matches!(
        run.event.as_str(),
        "pull_request"
            | "pull_request_sync"
            | "pull_request_label"
            | "pull_request_assign"
            | "pull_request_milestone"
    ) || !matches!(
        run.trigger_event.as_str(),
        "pull_request" | "pull_request_target"
    ) {
        return Err(SourceError::Unbound);
    }
    let payload: RunPull =
        serde_json::from_str(&run.event_payload).map_err(|_| SourceError::Shape)?;
    let mut selected = jobs.iter().filter(|j| j.id == selection.job);
    let job = selected.next().ok_or(SourceError::Unbound)?;
    if selected.next().is_some()
        || pull.state != "open"
        || pull.number != selection.pull
        || run.id != selection.run
        || job.run_id != run.id
        || payload.number != pull.number
        || payload.pull_request.number != pull.number
        || payload.pull_request.head.sha != pull.head.sha
        || payload.pull_request.base.sha != pull.base.sha
    {
        return Err(SourceError::Unbound);
    }
    Ok(Observation {
        pins: Pins {
            selection: selection.clone(),
            head: pull.head.sha,
            base: pull.base.sha,
            task: TaskId::parse(job.task_id).map_err(|_| SourceError::Unbound)?,
        },
        status: job.status,
    })
}
#[derive(Debug, Error)]
/// A typed failure at the CI api boundary.
pub enum SourceError {
    #[error("invalid fixed CI source configuration")]
    Configuration,
    #[error("CI source HTTP request failed")]
    Http(#[from] reqwest::Error),
    #[error("CI source response exceeds the byte limit")]
    ResponseLimit,
    #[error("invalid CI source response")]
    Shape,
    #[error("selected job is not bound to the current open PR")]
    Unbound,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    fn wire() -> (Selection, Value, Value, Value) {
        let pull = json!({"number":1,"state":"open","head":{"sha":"a".repeat(40)},"base":{"sha":"b".repeat(40)}});
        (
            serde_json::from_value(json!({"pull":1,"run":2,"job":3})).unwrap(),
            pull.clone(),
            json!({"id":2,"event":"pull_request_sync","trigger_event":"pull_request_target","event_payload":json!({"number":1,"pull_request":pull}).to_string(),"commit_sha":"b".repeat(40)}),
            json!([{ "id":3,"run_id":2,"task_id":4,"status":"success" }, {"id":5,"run_id":2,"task_id":0,"status":"waiting"}]),
        )
    }
    fn observed(s: &Selection, p: Value, r: Value, j: Value) -> Result<Observation, SourceError> {
        bind(
            s,
            serde_json::from_value(p).unwrap(),
            serde_json::from_value(r).unwrap(),
            serde_json::from_value(j).unwrap(),
        )
    }
    #[test]
    fn target_workflow_binds_payload_head_not_source_commit_and_ignores_unselected_zero_task() {
        let (s, p, r, j) = wire();
        let observation = observed(&s, p, r, j).unwrap();
        assert_eq!(observation.pins.task.get(), 4);
        assert_eq!(observation.pins.head.as_str(), "a".repeat(40));
        assert_eq!(observation.status, JobStatus::Success);
    }
    #[test]
    fn wrong_or_closed_pr_old_payload_wrong_run_and_duplicate_job_refuse() {
        for change in 0..7 {
            let (s, mut p, mut r, mut j) = wire();
            match change {
                0 => p["state"] = "closed".into(),
                1 => p["number"] = 8.into(),
                2 => p["head"]["sha"] = "c".repeat(40).into(),
                3 => p["base"]["sha"] = "c".repeat(40).into(),
                4 => r["id"] = 8.into(),
                5 => j[0]["run_id"] = 8.into(),
                6 => {
                    let duplicate = j[0].clone();
                    j.as_array_mut().unwrap().push(duplicate);
                }
                _ => unreachable!(),
            }
            assert!(matches!(observed(&s, p, r, j), Err(SourceError::Unbound)));
        }
        let (s, p, r, mut j) = wire();
        j[0]["task_id"] = 0.into();
        assert!(matches!(observed(&s, p, r, j), Err(SourceError::Unbound)));
    }
    #[test]
    fn fixed_origin_and_repo_configuration_has_no_path_or_redirect_escape() {
        for (origin, repo) in [
            ("http://forgejo.test/", "a/b"),
            ("https://u:p@forgejo.test/", "a/b"),
            ("https://forgejo.test/path", "a/b"),
            ("https://forgejo.test/?x=y", "a/b"),
            ("https://forgejo.test/", "a/../b"),
            ("https://forgejo.test/", "a/%2f"),
        ] {
            assert!(
                ForgejoSource::new(origin, repo, SecretString::from("token".to_owned())).is_err()
            );
        }
        assert!(
            ForgejoSource::new(
                "https://forgejo.test/",
                "a/b",
                SecretString::from("token".to_owned())
            )
            .is_ok()
        );
    }
    struct LogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for LogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn get_boundary_debug_logs_closed_operation_outcome_elapsed_without_sensitive_values() {
        let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_writer(move || LogWriter(writer.clone()))
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let source = ForgejoSource::new(
            "https://forgejo.test/",
            "owner/repo",
            SecretString::from("TOKEN_CANARY_DO_NOT_LOG\n".to_owned()),
        )
        .unwrap();
        let failure = source
            .get::<Value>(
                GetOperation::Run,
                &["actions".to_owned(), "runs".to_owned(), "1".to_owned()],
            )
            .await;
        match failure {
            Err(SourceError::Http(cause)) => assert!(cause.is_builder()),
            other => panic!("typed builder cause lost: {other:?}"),
        }
        let value = logged_get(GetOperation::PrBefore, async {
            Ok(json!({"title":"TITLE_BODY_CANARY_DO_NOT_LOG"}))
        })
        .await
        .unwrap();
        assert_eq!(value["title"], "TITLE_BODY_CANARY_DO_NOT_LOG");
        assert!(matches!(
            logged_get::<u8>(GetOperation::PrAfter, async { Err(SourceError::Shape) }).await,
            Err(SourceError::Shape)
        ));
        let mut pending = Box::pin(logged_get(
            GetOperation::Jobs,
            std::future::pending::<Result<u8, SourceError>>(),
        ));
        assert!(futures_util::poll!(pending.as_mut()).is_pending());
        drop(pending);
        let text = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        for (operation, outcome) in [
            ("run", "http_error"),
            ("pr_before", "ok"),
            ("pr_after", "invalid_response"),
            ("jobs", "cancelled"),
        ] {
            let expected_operation = format!("operation=\"{operation}\"");
            let expected_outcome = format!("outcome=\"{outcome}\"");
            assert!(
                text.lines().any(|line| line.contains(&expected_operation)
                    && line.contains(&expected_outcome)
                    && line.contains("elapsed_ms=")),
                "missing closed timing event: {operation}/{outcome}: {text}"
            );
        }
        assert!(!text.contains("CANARY"));
        assert!(!text.contains("https://"));
        assert!(!text.contains("authorization"));
    }
}
