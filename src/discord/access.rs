//! Pending Discord and Slack access requests and configuration-backed
//! decisions. Both platforms share one queue and these decisions.

use crate::{
    config::{Config, ConfigDurability, ConfigRuntime, LoadedConfig, SlackConfig},
    config_store::BoxError,
    queue::{AccessQueue, AccessRequester},
    slack::SlackUserId,
    timestamp::Timestamp,
};
use camino::Utf8PathBuf;
use serenity::model::id::UserId;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;

impl From<UserId> for AccessRequester {
    fn from(user_id: UserId) -> Self {
        Self::Discord(user_id.get())
    }
}

/// A pending request localized to the caller's configuration snapshot.
pub(crate) struct PendingAccessRequest {
    user_id: AccessRequester,
    username: String,
    message_preview: String,
    timestamp: Timestamp,
}

impl PendingAccessRequest {
    /// The user ID observed in the persisted request, including historical
    /// zero values.
    pub(crate) fn user_id(&self) -> &AccessRequester {
        &self.user_id
    }

    /// The requesting user's recorded name.
    pub(crate) fn username(&self) -> &str {
        &self.username
    }

    /// The recorded message preview.
    pub(crate) fn message_preview(&self) -> &str {
        &self.message_preview
    }

    /// The localized request timestamp.
    pub(crate) fn timestamp(&self) -> &Timestamp {
        &self.timestamp
    }
}

/// An applied access grant and its configuration durability.
pub(crate) struct AccessApproval {
    user_id: AccessRequester,
    username: String,
    generation: u64,
    durability: ConfigDurability,
}

impl AccessApproval {
    /// The user whose access was granted.
    pub(crate) fn user_id(&self) -> &AccessRequester {
        &self.user_id
    }

    /// The name recorded on the pending request.
    pub(crate) fn username(&self) -> &str {
        &self.username
    }

    /// The published configuration generation.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// The durability of the configuration mutation.
    pub(crate) fn durability(&self) -> &ConfigDurability {
        &self.durability
    }
}

/// A request removed from the in-memory queue with best-effort persistence.
pub(crate) struct AccessDenial {
    user_id: AccessRequester,
    username: String,
}

impl AccessDenial {
    /// The user whose request was denied.
    pub(crate) fn user_id(&self) -> &AccessRequester {
        &self.user_id
    }

    /// The name recorded on the removed request.
    pub(crate) fn username(&self) -> &str {
        &self.username
    }
}

/// A failed access decision with its requested user ID.
#[derive(Debug, Error)]
#[error("access decision failed for user {user_id}: {kind}")]
pub(crate) struct AccessError {
    pub(crate) user_id: AccessRequester,
    #[source]
    pub(crate) kind: AccessErrorKind,
}

/// The reason an access decision failed.
#[derive(Debug, Error)]
pub(crate) enum AccessErrorKind {
    #[error("no pending request")]
    NoPendingRequest,
    #[error("failed to persist config: {0}")]
    PersistConfig(#[source] BoxError),
    /// Approving would put a second user's Slack DMs into this process's
    /// one host context (#807). Only Slack DM users are counted.
    #[error(
        "this Dione already answers Slack DMs from {existing}, and one Dione has one host context; run a separate Dione, with its own Slack app and DIONE_STATE_DIR, for this user. This limit counts Slack DM users only: Discord DMs and Teams personal chats on this Dione share the same context"
    )]
    SlackSeatTaken { existing: String },
    /// Slack DMs are turned off, so no DM user can be approved.
    #[error(
        "Slack DMs are turned off by slack.dm_policy = disabled or an empty slack.direct_message_users"
    )]
    SlackDirectMessagesOff,
}

/// Owns access-request decisions across the queue and configuration store.
pub(crate) struct AccessCtx {
    queue: Arc<Mutex<AccessQueue>>,
    config: Arc<LoadedConfig>,
    state_dir: Utf8PathBuf,
}

impl AccessCtx {
    /// Construct an access owner using the caller's configuration snapshot.
    pub(crate) fn new(
        queue: Arc<Mutex<AccessQueue>>,
        config: Arc<LoadedConfig>,
        state_dir: Utf8PathBuf,
    ) -> Self {
        Self {
            queue,
            config,
            state_dir,
        }
    }

    /// List pending requests in the queue's existing chronological order.
    pub(crate) async fn list(&self) -> Vec<PendingAccessRequest> {
        let queue = self.queue.lock().await;
        queue
            .list()
            .iter()
            .map(|request| PendingAccessRequest {
                user_id: request.user_id.clone(),
                username: request.username.clone(),
                message_preview: request.message_preview.clone(),
                timestamp: self.config.localize_utc(&request.timestamp),
            })
            .collect()
    }

    /// Apply an access grant, retaining the request when durability is unknown.
    ///
    /// A Discord user joins `access.allow_from`. A Slack user becomes this
    /// process's Slack DM user, which is refused when it already has one.
    pub(crate) async fn approve(
        &self,
        user_id: impl Into<AccessRequester>,
    ) -> Result<AccessApproval, AccessError> {
        let user_id = user_id.into();
        let request = {
            let queue = self.queue.lock().await;
            queue.peek(user_id.clone()).cloned()
        }
        .ok_or_else(|| AccessError {
            user_id: user_id.clone(),
            kind: AccessErrorKind::NoPendingRequest,
        })?;
        let mutation_user_id = user_id.to_string();
        let runtime = ConfigRuntime::new(self.state_dir.clone());
        let outcome = match &user_id {
            AccessRequester::Discord(_) => {
                runtime
                    .mutate(move |editor| editor.ensure_in_allow_from(&mutation_user_id))
                    .await
            }
            AccessRequester::Slack(user) => {
                // Checked against the document this mutation writes, under the
                // config writer lock, so two approvals cannot both pass.
                let user = user.clone();
                runtime
                    .mutate(move |editor| {
                        let current: Config = toml::from_str(&editor.document())?;
                        slack_seat_admits(&current.slack, &user)?;
                        editor.make_slack_dm_user(&mutation_user_id)
                    })
                    .await
            }
        }
        .map_err(|error| match error.downcast::<AccessErrorKind>() {
            Ok(refused) => AccessError {
                user_id: user_id.clone(),
                kind: *refused,
            },
            Err(error) => {
                tracing::warn!(%user_id, error = %error, "failed to persist access approval");
                AccessError {
                    user_id: user_id.clone(),
                    kind: AccessErrorKind::PersistConfig(error),
                }
            }
        })?;

        match &outcome.durability {
            ConfigDurability::Unknown { warning } => {
                tracing::warn!(
                    %user_id,
                    generation = outcome.generation,
                    warning,
                    "access approval applied with unknown durability; retaining pending request"
                );
            }
            ConfigDurability::Durable => {
                let mut queue = self.queue.lock().await;
                queue.approve(user_id.clone());
            }
        }
        Ok(AccessApproval {
            user_id,
            username: request.username,
            generation: outcome.generation,
            durability: outcome.durability,
        })
    }

    /// Deny a request with the queue's existing best-effort persistence.
    pub(crate) async fn deny(
        &self,
        user_id: impl Into<AccessRequester>,
    ) -> Result<AccessDenial, AccessError> {
        let user_id = user_id.into();
        let removed = {
            let mut queue = self.queue.lock().await;
            queue.deny(user_id.clone())
        };
        let Some(request) = removed else {
            return Err(AccessError {
                user_id,
                kind: AccessErrorKind::NoPendingRequest,
            });
        };
        Ok(AccessDenial {
            user_id,
            username: request.username,
        })
    }
}

/// Whether `user` may become the Slack DM user under `slack`: DMs are on, and
/// no other user has them already (#807).
fn slack_seat_admits(slack: &SlackConfig, user: &SlackUserId) -> Result<(), AccessErrorKind> {
    if slack.direct_messages_off() {
        return Err(AccessErrorKind::SlackDirectMessagesOff);
    }
    let existing = slack.direct_message_users();
    if existing.iter().any(|existing| existing != user) {
        return Err(AccessErrorKind::SlackSeatTaken {
            existing: existing
                .iter()
                .map(SlackUserId::as_str)
                .collect::<Vec<_>>()
                .join(", "),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{error::Error as _, io};

    #[test]
    fn access_error_retains_config_source() {
        let error = AccessError {
            user_id: UserId::new(42).into(),
            kind: AccessErrorKind::PersistConfig(Box::new(io::Error::other(
                "config source fixture",
            ))),
        };
        assert_eq!(error.user_id, AccessRequester::Discord(42));
        let source = error.source().unwrap().source().unwrap();
        let source = source.downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), io::ErrorKind::Other);
        assert_eq!(source.to_string(), "config source fixture");
    }
}

