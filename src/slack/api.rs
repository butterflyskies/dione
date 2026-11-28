//! The Slack Web API methods Dione calls, with bot and app tokens kept secret.

use super::{SlackInstallation, SlackTeamId, SlackTs, SlackUserId, event::SlackDestination};
use reqwest::{StatusCode, header::RETRY_AFTER};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use thiserror::Error;
use url::Url;

/// Where Dione reaches Slack. Production uses `https://slack.com/api/` and `wss`.
#[derive(Clone, Debug)]
pub(crate) struct SlackEndpoints {
    pub(crate) api_base: Url,
    /// Accept `http` and `ws` peers; only local test peers set this.
    pub(crate) allow_plaintext: bool,
}

impl SlackEndpoints {
    pub(crate) fn production() -> Result<Self, url::ParseError> {
        Ok(Self {
            api_base: Url::parse("https://slack.com/api/")?,
            allow_plaintext: false,
        })
    }
}

/// One message of a thread, projected for the host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadMessage {
    pub(crate) ts: SlackTs,
    #[serde(default)]
    pub(crate) user: Option<SlackUserId>,
    #[serde(default)]
    pub(crate) bot_id: Option<String>,
    #[serde(default)]
    pub(crate) text: String,
}

const NO_FIELDS: [(&str, &str); 0] = [];

pub(crate) struct SlackApi {
    http: reqwest::Client,
    endpoints: SlackEndpoints,
    app_token: SecretString,
    bot_token: SecretString,
}

#[derive(Deserialize)]
struct ConnectionsOpen {
    url: String,
}
#[derive(Deserialize)]
struct AuthTest {
    team_id: SlackTeamId,
    user_id: SlackUserId,
}
#[derive(Deserialize)]
struct PostMessage {
    ts: SlackTs,
}
#[derive(Deserialize)]
struct Replies {
    messages: Vec<ThreadMessage>,
}

impl SlackApi {
    pub(crate) fn new(
        endpoints: SlackEndpoints,
        app_token: SecretString,
        bot_token: SecretString,
    ) -> Result<Self, SlackApiError> {
        let http = reqwest::Client::builder()
            .use_rustls_tls()
            .https_only(!endpoints.allow_plaintext)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|source| SlackApiError {
                method: "client",
                kind: SlackApiErrorKind::Transport(source),
            })?;
        Ok(Self {
            http,
            endpoints,
            app_token,
            bot_token,
        })
    }

    pub(crate) fn endpoints(&self) -> &SlackEndpoints {
        &self.endpoints
    }

    /// Requests a fresh Socket Mode WebSocket URL with the app-level token.
    pub(crate) async fn open_connection(&self) -> Result<Url, SlackApiError> {
        const METHOD: &str = "apps.connections.open";
        let response: ConnectionsOpen = self
            .send(METHOD, &self.app_token, |request| request.form(&NO_FIELDS))
            .await?;
        Url::parse(&response.url).map_err(|_| SlackApiError {
            method: METHOD,
            kind: SlackApiErrorKind::InvalidUrl,
        })
    }

    /// Learns the workspace and bot user the bot token belongs to.
    pub(crate) async fn auth_test(&self) -> Result<SlackInstallation, SlackApiError> {
        let response: AuthTest = self
            .send("auth.test", &self.bot_token, |request| {
                request.form(&NO_FIELDS)
            })
            .await?;
        Ok(SlackInstallation {
            team_id: response.team_id,
            bot_user_id: response.user_id,
        })
    }

    pub(crate) async fn post_message(
        &self,
        destination: &SlackDestination,
        text: &str,
    ) -> Result<SlackTs, SlackApiError> {
        let body = json!({
            "channel": destination.channel_id,
            "thread_ts": destination.thread_ts,
            "text": text,
        });
        let response: PostMessage = self
            .send("chat.postMessage", &self.bot_token, |request| {
                request.json(&body)
            })
            .await?;
        Ok(response.ts)
    }

    pub(crate) async fn replies(
        &self,
        destination: &SlackDestination,
        limit: u16,
    ) -> Result<Vec<ThreadMessage>, SlackApiError> {
        let query = [
            ("channel", destination.channel_id.as_str().to_owned()),
            ("ts", destination.thread_ts.as_str().to_owned()),
            ("limit", limit.to_string()),
        ];
        let response: Replies = self
            .send("conversations.replies", &self.bot_token, |request| {
                request.form(&query)
            })
            .await?;
        Ok(response.messages)
    }

    async fn send<T: DeserializeOwned>(
        &self,
        method: &'static str,
        token: &SecretString,
        build: impl FnOnce(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
    ) -> Result<T, SlackApiError> {
        let error = |kind| SlackApiError { method, kind };
        let url = self
            .endpoints
            .api_base
            .join(method)
            .map_err(|_| error(SlackApiErrorKind::InvalidUrl))?;
        let started = Instant::now();
        let request = build(self.http.post(url).bearer_auth(token.expose_secret()));
        let response = request
            .send()
            .await
            .map_err(|source| error(SlackApiErrorKind::Transport(source)))?;
        let status = response.status();
        tracing::debug!(method, %status, elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX), "Slack API call");
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse().ok())
                .map(Duration::from_secs);
            return Err(error(SlackApiErrorKind::RateLimited { retry_after }));
        }
        if !status.is_success() {
            return Err(error(SlackApiErrorKind::Status(status)));
        }
        let body = response
            .bytes()
            .await
            .map_err(|source| error(SlackApiErrorKind::Transport(source)))?;
        let value: Value = serde_json::from_slice(&body)
            .map_err(|source| error(SlackApiErrorKind::Json(source)))?;
        if value.get("ok") != Some(&Value::Bool(true)) {
            let code = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("unknown_error")
                .chars()
                .take(64)
                .collect();
            return Err(error(SlackApiErrorKind::Rejected(code)));
        }
        serde_path_to_error::deserialize(value)
            .map_err(|source| error(SlackApiErrorKind::Decode(Box::new(source))))
    }
}

/// A Slack Web API call failed.
#[derive(Debug, Error)]
#[error("Slack {method} failed")]
pub struct SlackApiError {
    /// The Web API method.
    pub method: &'static str,
    /// What went wrong.
    #[source]
    pub kind: SlackApiErrorKind,
}

impl SlackApiError {
    /// Whether retrying with the same credentials cannot help.
    pub(crate) fn is_credential_failure(&self) -> bool {
        matches!(&self.kind, SlackApiErrorKind::Rejected(code) if matches!(code.as_str(), "invalid_auth" | "not_authed" | "account_inactive" | "token_revoked" | "token_expired" | "not_allowed_token_type"))
    }
}

/// Web API failure categories.
#[derive(Debug, Error)]
pub enum SlackApiErrorKind {
    /// The request did not complete; a send may or may not have happened.
    #[error("request failed")]
    Transport(#[source] reqwest::Error),
    /// Slack answered with a non-success HTTP status.
    #[error("unexpected HTTP status {0}")]
    Status(StatusCode),
    /// Slack rate limited the call.
    #[error("rate limited")]
    RateLimited {
        /// How long Slack asked Dione to wait.
        retry_after: Option<Duration>,
    },
    /// Slack answered `ok: false` with this error code.
    #[error("Slack returned `{0}`")]
    Rejected(String),
    /// The response body was not JSON.
    #[error("response was not JSON")]
    Json(#[source] serde_json::Error),
    /// The response body did not have the documented shape.
    #[error("unexpected response shape")]
    Decode(#[source] Box<serde_path_to_error::Error<serde_json::Error>>),
    /// A URL could not be formed or Slack returned an unusable one.
    #[error("invalid URL")]
    InvalidUrl,
}
