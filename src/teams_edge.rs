//! Minimal live Microsoft Bot Connector edge used by the Teams canary.

use crate::teams::{
    AdmissionPolicy, ProbeError, authenticate_activity, correlated_reply, parse_connector_metadata,
};
use reqwest::{Client, Url};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};
use thiserror::Error;

const OPENID_URL: &str = "https://login.botframework.com/v1/.well-known/openidconfiguration";
const SCOPE: &str = "https://api.botframework.com/.default";

#[derive(Clone, Debug)]
pub struct BotAccessToken {
    value: SecretString,
    pub expires_in: Duration,
}

pub trait BotTokenProvider: Send + Sync {
    fn access_token(&self) -> impl Future<Output = Result<BotAccessToken, TeamsEdgeError>> + Send;
}

#[derive(Clone, Debug)]
pub struct ClientSecretTokenProvider {
    client: Client,
    endpoint: Url,
    client_id: String,
    client_secret: SecretString,
}

impl ClientSecretTokenProvider {
    pub fn new(
        client: Client,
        tenant_id: &str,
        client_id: String,
        client_secret: SecretString,
    ) -> Result<Self, TeamsEdgeError> {
        let mut endpoint = Url::parse("https://login.microsoftonline.com/")?;
        endpoint
            .path_segments_mut()
            .map_err(|_| TeamsEdgeError::InvalidTokenEndpoint)?
            .extend([tenant_id, "oauth2", "v2.0", "token"]);
        Ok(Self {
            client,
            endpoint,
            client_id,
            client_secret,
        })
    }

    #[cfg(test)]
    fn with_endpoint(
        client: Client,
        endpoint: Url,
        client_id: String,
        client_secret: SecretString,
    ) -> Self {
        Self {
            client,
            endpoint,
            client_id,
            client_secret,
        }
    }
}

#[derive(Serialize)]
struct TokenForm<'a> {
    grant_type: &'static str,
    client_id: &'a str,
    client_secret: &'a str,
    scope: &'static str,
}
#[derive(Deserialize)]
struct TokenResponse {
    access_token: SecretString,
    expires_in: u64,
}

impl BotTokenProvider for ClientSecretTokenProvider {
    async fn access_token(&self) -> Result<BotAccessToken, TeamsEdgeError> {
        let body = self
            .client
            .post(self.endpoint.clone())
            .form(&TokenForm {
                grant_type: "client_credentials",
                client_id: &self.client_id,
                client_secret: self.client_secret.expose_secret(),
                scope: SCOPE,
            })
            .send()
            .await?
            .error_for_status()?
            .json::<TokenResponse>()
            .await?;
        Ok(BotAccessToken {
            value: body.access_token,
            expires_in: Duration::from_secs(body.expires_in),
        })
    }
}

#[derive(Clone)]
pub struct TeamsEdge<P> {
    client: Client,
    token_provider: P,
    policy: AdmissionPolicy,
}

impl<P: BotTokenProvider> TeamsEdge<P> {
    pub fn new(client: Client, token_provider: P, policy: AdmissionPolicy) -> Self {
        Self {
            client,
            token_provider,
            policy,
        }
    }

    pub async fn authenticate_and_reply(
        &self,
        authorization: &str,
        raw_activity: &[u8],
        now: u64,
        reply_text: &str,
    ) -> Result<LiveReplyReceipt, TeamsEdgeError> {
        let openid = self
            .client
            .get(OPENID_URL)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        let value: serde_json::Value = serde_json::from_slice(&openid)?;
        let jwks_uri = value
            .get("jwks_uri")
            .and_then(serde_json::Value::as_str)
            .ok_or(TeamsEdgeError::MissingJwksUri)?;
        let jwks_url = Url::parse(jwks_uri)?;
        if jwks_url.scheme() != "https" || jwks_url.host_str() != Some("login.botframework.com") {
            return Err(TeamsEdgeError::InvalidJwksUri);
        }
        let jwks = self
            .client
            .get(jwks_url)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        let metadata = parse_connector_metadata(&openid, &jwks)?;
        let envelope =
            authenticate_activity(authorization, raw_activity, &metadata, &self.policy, now)?;
        let request = correlated_reply(&envelope, reply_text)?;
        let token = self.token_provider.access_token().await?;
        let response = self
            .client
            .request(request.method, request.url)
            .bearer_auth(token.value.expose_secret())
            .json(&request.body)
            .send()
            .await?
            .error_for_status()?
            .json::<ConnectorReceipt>()
            .await?;
        Ok(LiveReplyReceipt {
            incoming_activity_id: envelope.reference.incoming_activity_id,
            outgoing_activity_id: response.id,
            conversation_id: envelope.reference.conversation_id,
        })
    }
}

#[derive(Deserialize)]
struct ConnectorReceipt {
    id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct LiveReplyReceipt {
    pub incoming_activity_id: String,
    pub outgoing_activity_id: String,
    pub conversation_id: String,
}

#[derive(Debug, Error)]
pub enum TeamsEdgeError {
    #[error("Teams authentication or correlation failed")]
    Probe(#[from] ProbeError),
    #[error("Microsoft HTTP request failed")]
    Http(#[from] reqwest::Error),
    #[error("Microsoft URL is invalid")]
    Url(#[from] url::ParseError),
    #[error("token endpoint cannot be constructed")]
    InvalidTokenEndpoint,
    #[error("OpenID metadata has no JWKS URI")]
    MissingJwksUri,
    #[error("OpenID metadata supplied an untrusted JWKS URI")]
    InvalidJwksUri,
    #[error("OpenID metadata JSON is invalid")]
    MetadataJson(#[from] serde_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Form, Json, Router, routing::post};
    use serde_json::json;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn client_secret_provider_uses_single_tenant_v2_scope_without_exposing_secret() {
        let (captured_tx, mut captured_rx) = mpsc::unbounded_channel();
        let app = Router::new().route(
            "/tenant/oauth2/v2.0/token",
            post(
                move |Form(form): Form<std::collections::HashMap<String, String>>| async move {
                    captured_tx.send(form).expect("capture token form");
                    Json(json!({
                        "access_token": "test-access-token",
                        "expires_in": 3599
                    }))
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fixture server");
        let address = listener.local_addr().expect("fixture address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let endpoint =
            Url::parse(&format!("http://{address}/tenant/oauth2/v2.0/token")).expect("fixture URL");
        let provider = ClientSecretTokenProvider::with_endpoint(
            Client::new(),
            endpoint,
            "app-id".to_owned(),
            SecretString::from("short-lived-secret".to_owned()),
        );

        assert!(!format!("{provider:?}").contains("short-lived-secret"));
        let token = provider
            .access_token()
            .await
            .expect("token acquisition succeeds");
        assert_eq!(token.value.expose_secret(), "test-access-token");
        assert_eq!(token.expires_in, Duration::from_secs(3599));
        let form = captured_rx.recv().await.expect("token form captured");
        assert_eq!(
            form.get("grant_type").map(String::as_str),
            Some("client_credentials")
        );
        assert_eq!(form.get("client_id").map(String::as_str), Some("app-id"));
        assert_eq!(
            form.get("client_secret").map(String::as_str),
            Some("short-lived-secret")
        );
        assert_eq!(form.get("scope").map(String::as_str), Some(SCOPE));
        server.abort();
    }
}
