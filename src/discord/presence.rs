//! Requested Discord presence and reconnect replay.

use chrono::{DateTime, Utc};
use std::{fmt, str::FromStr, sync::Arc};
use thiserror::Error;
use tokio::sync::Mutex;

/// Bot online status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnlineStatus {
    /// Available.
    Online,
    /// Away.
    Idle,
    /// Do not disturb.
    Dnd,
    /// Hidden from others.
    Invisible,
}

impl OnlineStatus {
    /// All accepted protocol values.
    pub const ALL: &[OnlineStatus] = &[
        OnlineStatus::Online,
        OnlineStatus::Idle,
        OnlineStatus::Dnd,
        OnlineStatus::Invisible,
    ];
}

impl fmt::Display for OnlineStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Online => write!(f, "online"),
            Self::Idle => write!(f, "idle"),
            Self::Dnd => write!(f, "dnd"),
            Self::Invisible => write!(f, "invisible"),
        }
    }
}

impl FromStr for OnlineStatus {
    type Err = InvalidOnlineStatus;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "online" => Ok(Self::Online),
            "idle" => Ok(Self::Idle),
            "dnd" => Ok(Self::Dnd),
            "invisible" => Ok(Self::Invisible),
            other => Err(InvalidOnlineStatus {
                input: other.to_owned(),
            }),
        }
    }
}

/// Bot activity type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityType {
    /// Playing a game.
    Playing,
    /// Watching an activity.
    Watching,
    /// Listening to an activity.
    Listening,
    /// Competing in an activity.
    Competing,
    /// Custom status text.
    Custom,
}

impl ActivityType {
    /// All accepted protocol values.
    pub const ALL: &[ActivityType] = &[
        ActivityType::Playing,
        ActivityType::Watching,
        ActivityType::Listening,
        ActivityType::Competing,
        ActivityType::Custom,
    ];
}

impl fmt::Display for ActivityType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Playing => write!(f, "playing"),
            Self::Watching => write!(f, "watching"),
            Self::Listening => write!(f, "listening"),
            Self::Competing => write!(f, "competing"),
            Self::Custom => write!(f, "custom"),
        }
    }
}

impl FromStr for ActivityType {
    type Err = InvalidActivityType;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "playing" => Ok(Self::Playing),
            "watching" => Ok(Self::Watching),
            "listening" => Ok(Self::Listening),
            "competing" => Ok(Self::Competing),
            "custom" => Ok(Self::Custom),
            other => Err(InvalidActivityType {
                input: other.to_owned(),
            }),
        }
    }
}

/// An unsupported online status token.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("invalid online_status: {input}; must be one of: online, idle, dnd, invisible")]
pub struct InvalidOnlineStatus {
    input: String,
}
/// An unsupported activity kind token.
#[derive(Debug, Error, PartialEq, Eq)]
#[error(
    "invalid activity_type: {input}; must be one of: playing, watching, listening, competing, custom"
)]
pub struct InvalidActivityType {
    input: String,
}

/// An activity kind paired with unrestricted display text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceActivity {
    kind: ActivityType,
    name: String,
}
impl PresenceActivity {
    /// Pairs an activity kind with its text, including empty text.
    pub fn new(kind: ActivityType, name: String) -> Self {
        Self { kind, name }
    }
    /// Returns the activity kind.
    pub fn kind(&self) -> ActivityType {
        self.kind
    }
    /// Returns the original display text.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// One complete presence request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceRequest {
    status: OnlineStatus,
    activity: Option<PresenceActivity>,
}
impl PresenceRequest {
    /// Creates a request from domain values.
    pub fn new(status: OnlineStatus, activity: Option<PresenceActivity>) -> Self {
        Self { status, activity }
    }
    /// Returns the requested online status.
    pub fn status(&self) -> OnlineStatus {
        self.status
    }
    /// Returns the requested activity, if any.
    pub fn activity(&self) -> Option<&PresenceActivity> {
        self.activity.as_ref()
    }
}

/// Gateway delivery of a complete domain request.
pub trait PresenceSink: Send + Sync {
    /// Sends the request to this gateway connection.
    fn set_presence(&self, request: &PresenceRequest);
}

/// The last request and its original decision timestamp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DesiredPresence {
    request: PresenceRequest,
    set_at: DateTime<Utc>,
}
impl DesiredPresence {
    /// Returns the original request.
    pub fn request(&self) -> &PresenceRequest {
        &self.request
    }
    /// Returns when the request was stored, unchanged by replay.
    pub fn set_at(&self) -> DateTime<Utc> {
        self.set_at
    }
}

/// A coherent observation of requested state and sink installation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceSnapshot {
    desired: Option<DesiredPresence>,
    sink_installed: bool,
}
impl PresenceSnapshot {
    /// Returns the last request, if one was made during this process.
    pub fn desired(&self) -> Option<&DesiredPresence> {
        self.desired.as_ref()
    }
    /// Reports installation since gateway ready, without probing the connection.
    pub fn sink_installed(&self) -> bool {
        self.sink_installed
    }
}
struct PresenceState {
    sink: Option<Arc<dyn PresenceSink>>,
    desired: Option<DesiredPresence>,
}

/// The shared authority for requested presence and reconnect replay.
///
/// One lock covers the state and the sink call, so delivery is ordered with
/// writes and replay. A snapshot waits for a sink call in progress; a sink
/// must not block or wait for another mutation.
#[derive(Clone)]
pub struct SharedPresence {
    state: Arc<Mutex<PresenceState>>,
}
impl SharedPresence {
    /// Creates an authority with no request or sink.
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(PresenceState {
                sink: None,
                desired: None,
            })),
        }
    }
    /// Tests whether two handles refer to the same authority.
    pub fn is_same_authority(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }
    /// Replaces the sink and replays the stored request without restamping it.
    pub async fn install(&self, new_sink: Arc<dyn PresenceSink>) {
        let mut state = self.state.lock().await;
        state.sink = Some(Arc::clone(&new_sink));
        if let Some(desired) = &state.desired {
            tracing::info!("replaying desired presence on reconnect");
            new_sink.set_presence(&desired.request);
        }
    }
    /// Stores a request before delivering it to the currently installed sink.
    pub async fn set_presence(&self, request: PresenceRequest) {
        let mut state = self.state.lock().await;
        state.desired = Some(DesiredPresence {
            request: request.clone(),
            set_at: Utc::now(),
        });
        if let Some(sink) = &state.sink {
            sink.set_presence(&request);
        } else {
            tracing::warn!(
                "presence command accepted but shard messenger unavailable (reconnecting); will replay on next ready"
            );
        }
    }
    /// Reads requested state and sink installation under one lock.
    pub async fn snapshot(&self) -> PresenceSnapshot {
        let state = self.state.lock().await;
        PresenceSnapshot {
            desired: state.desired.clone(),
            sink_installed: state.sink.is_some(),
        }
    }
}
impl Default for SharedPresence {
    fn default() -> Self {
        Self::new()
    }
}

/// The presence operation available to a transport.
#[derive(Clone, Default)]
pub enum PresenceCapability {
    /// This transport has no gateway presence connection.
    #[default]
    Unavailable,
    /// Immediate requested-state updates and reads.
    Direct(SharedPresence),
}
/// Failure to submit a presence request.
#[derive(Debug, Error)]
pub enum PresenceSetError {
    /// No gateway connection is available.
    #[error("presence updates require the discord gateway command channel")]
    Unavailable,
}
/// Requested state cannot be read through this transport.
#[derive(Debug, Error)]
#[error("presence state is not wired on this transport")]
pub struct PresenceUnavailable;
impl PresenceCapability {
    /// Stores a valid request in the authority, without asserting Discord delivery.
    pub async fn set(&self, request: PresenceRequest) -> Result<(), PresenceSetError> {
        match self {
            Self::Unavailable => Err(PresenceSetError::Unavailable),
            Self::Direct(authority) => {
                authority.set_presence(request).await;
                Ok(())
            }
        }
    }
    /// Reads the direct authority, rejecting an unavailable connection.
    pub async fn snapshot(&self) -> Result<PresenceSnapshot, PresenceUnavailable> {
        match self {
            Self::Direct(authority) => Ok(authority.snapshot().await),
            Self::Unavailable => Err(PresenceUnavailable),
        }
    }
}
/// Gives the gateway and tool transport handles onto one authority.
pub fn wire_shared_presence() -> (SharedPresence, PresenceCapability) {
    let authority = SharedPresence::new();
    (authority.clone(), PresenceCapability::Direct(authority))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{slice, sync::Mutex as StdMutex};

    #[derive(Default)]
    struct RecordingSink {
        calls: StdMutex<Vec<PresenceRequest>>,
    }
    impl PresenceSink for RecordingSink {
        fn set_presence(&self, request: &PresenceRequest) {
            self.calls.lock().unwrap().push(request.clone());
        }
    }
    fn request(status: OnlineStatus, name: &str) -> PresenceRequest {
        PresenceRequest::new(
            status,
            Some(PresenceActivity::new(
                ActivityType::Playing,
                name.to_owned(),
            )),
        )
    }

    #[tokio::test]
    async fn wired_presence_handles_share_one_authority() {
        let (gateway, capability) = wire_shared_presence();
        let PresenceCapability::Direct(server) = &capability else {
            panic!("direct production authority");
        };
        assert!(gateway.is_same_authority(server));
        assert!(!gateway.is_same_authority(&SharedPresence::new()));
        let expected = request(OnlineStatus::Dnd, "shared");
        capability.set(expected.clone()).await.unwrap();
        assert_eq!(
            gateway.snapshot().await.desired().unwrap().request(),
            &expected
        );
        let sink = Arc::new(RecordingSink::default());
        gateway.install(sink.clone()).await;
        assert_eq!(*sink.calls.lock().unwrap(), [expected]);
    }

    #[tokio::test]
    async fn presence_reconnect_replays_to_new_sink_not_old() {
        let authority = SharedPresence::new();
        let sink_a = Arc::new(RecordingSink::default());
        authority.install(sink_a.clone()).await;
        let first = request(OnlineStatus::Idle, "first");
        authority.set_presence(first.clone()).await;
        let original = authority.snapshot().await;
        let sink_b = Arc::new(RecordingSink::default());
        authority.install(sink_b.clone()).await;
        assert_eq!(authority.snapshot().await.desired(), original.desired());
        assert_eq!(
            sink_b.calls.lock().unwrap().as_slice(),
            slice::from_ref(&first)
        );
        let later = request(OnlineStatus::Dnd, "after reconnect");
        authority.set_presence(later.clone()).await;
        assert_eq!(
            sink_a.calls.lock().unwrap().as_slice(),
            slice::from_ref(&first)
        );
        assert_eq!(*sink_b.calls.lock().unwrap(), [first, later.clone()]);
        assert_eq!(
            authority.snapshot().await.desired().unwrap().request(),
            &later
        );
    }
}
