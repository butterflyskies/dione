//! Validated coordinates and the selected-job completion predicate.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::num::NonZeroU64;
use thiserror::Error;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(crate) struct WaitId(String);
impl TryFrom<String> for WaitId {
    type Error = InvalidCoordinate;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        let parsed = Uuid::parse_str(&value).map_err(|_| InvalidCoordinate)?;
        if parsed.is_nil() || parsed.to_string() != value {
            return Err(InvalidCoordinate);
        }
        Ok(Self(value))
    }
}
impl From<WaitId> for String {
    fn from(value: WaitId) -> Self {
        value.0
    }
}

/// Hash of the fixed Forgejo origin and repository; never a credential.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(crate) struct CiScope(String);
impl TryFrom<String> for CiScope {
    type Error = InvalidCoordinate;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() != 64
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(InvalidCoordinate);
        }
        Ok(Self(value))
    }
}
impl From<CiScope> for String {
    fn from(value: CiScope) -> Self {
        value.0
    }
}
impl CiScope {
    pub(super) fn from_source(origin: &str, repository: &[String; 2]) -> Self {
        let source = format!(
            "{}{}{}/{}",
            origin.len(),
            origin,
            repository[0],
            repository[1]
        );
        Self(format!("{:x}", Sha256::digest(source.as_bytes())))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct PullNumber(NonZeroU64);
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct RunId(NonZeroU64);
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct JobId(NonZeroU64);
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct TaskId(NonZeroU64);

impl PullNumber {
    pub(super) fn get(self) -> u64 {
        self.0.get()
    }
}
impl RunId {
    pub(super) fn get(self) -> u64 {
        self.0.get()
    }
}
impl JobId {
    pub(super) fn get(self) -> u64 {
        self.0.get()
    }
}
impl TaskId {
    pub(super) fn get(self) -> u64 {
        self.0.get()
    }
    pub(super) fn parse(value: u64) -> Result<Self, InvalidCoordinate> {
        NonZeroU64::new(value).map(Self).ok_or(InvalidCoordinate)
    }
}
impl WaitId {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug)]
pub(super) struct SourceLabel(String);
impl SourceLabel {
    pub(super) fn parse(value: String) -> Result<Self, InvalidCoordinate> {
        if value.len() > 512 || !value.is_ascii() {
            return Err(InvalidCoordinate);
        }
        let url = url::Url::parse(&value).map_err(|_| InvalidCoordinate)?;
        let parts: Vec<_> = url.path().split('/').skip(1).collect();
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.as_str() != value
            || parts.len() != 2
            || parts.iter().any(|part| {
                part.is_empty()
                    || part.len() > 100
                    || *part == "."
                    || *part == ".."
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            })
        {
            return Err(InvalidCoordinate);
        }
        Ok(Self(value))
    }
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(crate) struct CommitSha(String);
impl TryFrom<String> for CommitSha {
    type Error = InvalidCoordinate;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        if !matches!(value.len(), 40 | 64)
            || !value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(InvalidCoordinate);
        }
        Ok(Self(value))
    }
}
impl From<CommitSha> for String {
    fn from(value: CommitSha) -> Self {
        value.0
    }
}
impl CommitSha {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    pub(crate) pull: PullNumber,
    pub(crate) run: RunId,
    pub(crate) job: JobId,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pins {
    pub(crate) selection: Selection,
    pub(crate) head: CommitSha,
    pub(crate) base: CommitSha,
    pub(crate) task: TaskId,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum JobStatus {
    Unknown,
    Waiting,
    Running,
    Blocked,
    Success,
    Failure,
    Cancelled,
    Skipped,
}
impl JobStatus {
    pub(crate) fn terminal(self) -> bool {
        match self {
            Self::Success | Self::Failure | Self::Cancelled | Self::Skipped => true,
            Self::Unknown | Self::Waiting | Self::Running | Self::Blocked => false,
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct Observation {
    pub(crate) pins: Pins,
    pub(crate) status: JobStatus,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Decision {
    Pending,
    Stale,
    Finished(JobStatus),
}
pub(crate) fn decide(pins: &Pins, fresh: &Observation) -> Decision {
    if pins != &fresh.pins {
        return Decision::Stale;
    }
    if fresh.status.terminal() {
        Decision::Finished(fresh.status)
    } else {
        Decision::Pending
    }
}
#[derive(Debug, Error)]
#[error("invalid CI coordinate")]
pub(crate) struct InvalidCoordinate;

#[cfg(test)]
mod tests {
    use super::*;
    fn pins() -> Pins {
        Pins {
            selection: Selection {
                pull: PullNumber(NonZeroU64::new(1).unwrap()),
                run: RunId(NonZeroU64::new(2).unwrap()),
                job: JobId(NonZeroU64::new(3).unwrap()),
            },
            head: CommitSha::try_from("a".repeat(40)).unwrap(),
            base: CommitSha::try_from("b".repeat(40)).unwrap(),
            task: TaskId(NonZeroU64::new(4).unwrap()),
        }
    }
    #[test]
    fn terminal_and_pending_outcomes_are_not_merge_readiness() {
        for status in [
            JobStatus::Success,
            JobStatus::Failure,
            JobStatus::Cancelled,
            JobStatus::Skipped,
        ] {
            assert_eq!(
                decide(
                    &pins(),
                    &Observation {
                        pins: pins(),
                        status
                    }
                ),
                Decision::Finished(status)
            );
        }
        for status in [
            JobStatus::Unknown,
            JobStatus::Waiting,
            JobStatus::Running,
            JobStatus::Blocked,
        ] {
            assert_eq!(
                decide(
                    &pins(),
                    &Observation {
                        pins: pins(),
                        status
                    }
                ),
                Decision::Pending
            );
        }
    }
    #[test]
    fn head_base_task_and_selected_job_are_all_bound() {
        for field in 0..4 {
            let mut fresh = pins();
            match field {
                0 => fresh.head = CommitSha::try_from("c".repeat(40)).unwrap(),
                1 => fresh.base = CommitSha::try_from("c".repeat(40)).unwrap(),
                2 => fresh.task = TaskId(NonZeroU64::new(5).unwrap()),
                3 => fresh.selection.job = JobId(NonZeroU64::new(6).unwrap()),
                _ => unreachable!(),
            }
            assert_eq!(
                decide(
                    &pins(),
                    &Observation {
                        pins: fresh,
                        status: JobStatus::Success
                    }
                ),
                Decision::Stale
            );
        }
    }
    #[test]
    fn persisted_coordinates_preserve_validation() {
        let valid = serde_json::to_value(pins()).unwrap();
        assert_eq!(
            serde_json::from_value::<Pins>(valid.clone()).unwrap(),
            pins()
        );
        for value in ["", "main", "A", "../private", &"f".repeat(41)] {
            let mut invalid = valid.clone();
            invalid["head"] = value.into();
            assert!(serde_json::from_value::<Pins>(invalid).is_err());
        }
        let mut zero = valid;
        zero["task"] = 0.into();
        assert!(serde_json::from_value::<Pins>(zero).is_err());
        assert!(
            serde_json::from_str::<WaitId>("\"00000000-0000-0000-0000-000000000000\"").is_err()
        );
        assert!(serde_json::from_str::<WaitId>("\"a68e0022-3afe-414b-9e02-e5c7e9fad72c\"").is_ok());
    }
    #[test]
    fn typed_provider_key_roundtrips_and_rejects_empty_source_scope() {
        let scope = CiScope::from_source("https://forgejo.test/", &["owner".into(), "repo".into()]);
        let request: WaitId = "a68e0022-3afe-414b-9e02-e5c7e9fad701"
            .to_owned()
            .try_into()
            .unwrap();
        let key = crate::delivery::ProviderEventKey::ForgejoCi { scope, request };
        let value = serde_json::to_value(&key).unwrap();
        assert_eq!(
            serde_json::from_value::<crate::delivery::ProviderEventKey>(value.clone()).unwrap(),
            key
        );
        let mut invalid = value;
        invalid["id"]["scope"] = "".into();
        assert!(serde_json::from_value::<crate::delivery::ProviderEventKey>(invalid).is_err());
    }
    #[test]
    fn source_label_is_bounded_canonical_and_cannot_carry_credentials_query_or_payload_path() {
        assert!(SourceLabel::parse("https://forgejo.test:443/owner/repo".to_owned()).is_err());
        assert_eq!(
            SourceLabel::parse("https://forgejo.test/owner/repo".to_owned())
                .unwrap()
                .as_str(),
            "https://forgejo.test/owner/repo"
        );
        for value in [
            "http://forgejo.test/owner/repo".to_owned(),
            "https://user:secret@forgejo.test/owner/repo".to_owned(),
            "https://forgejo.test/owner/repo?token=secret".to_owned(),
            "https://forgejo.test/owner/repo#secret".to_owned(),
            "https://forgejo.test/owner/../repo".to_owned(),
            "https://forgejo.test/owner/repo/extra".to_owned(),
            "https://forgejo.test/ownér/repo".to_owned(),
            format!("https://{}.test/owner/repo", "a".repeat(520)),
        ] {
            assert!(SourceLabel::parse(value).is_err());
        }
    }
}
