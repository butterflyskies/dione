//! Disabled-by-default, authenticated native action hints; no payload routing authority.
use super::{
    api::ForgejoSource,
    bridge::{Bridge, Command},
    model::RunId,
    store::Store,
    tools,
};
use crate::{
    delivery::Inbox,
    mcp::tool_registry::{RegisteredTool, ToolNameError},
};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    routing::post,
};
use camino::Utf8Path;
use ring::hmac;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use std::{env, net::SocketAddr, sync::Arc};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

pub(crate) struct PreparedCi {
    bridge: Arc<Bridge>,
    secret: SecretString,
    listen: SocketAddr,
}
impl PreparedCi {
    pub(crate) async fn prepare(
        directory: &Utf8Path,
        inbox: Inbox,
    ) -> Result<Option<Self>, PrepareError> {
        let Some(url) = env::var_os("DIONE_CI_URL") else {
            return Ok(None);
        };
        let url = url.into_string().map_err(|_| PrepareError::Configuration)?;
        let repository =
            env::var("DIONE_CI_REPOSITORY").map_err(|_| PrepareError::Configuration)?;
        let token = SecretString::from(
            env::var("DIONE_CI_READ_TOKEN").map_err(|_| PrepareError::Configuration)?,
        );
        let secret = SecretString::from(
            env::var("DIONE_CI_WEBHOOK_SECRET").map_err(|_| PrepareError::Configuration)?,
        );
        if secret.expose_secret().len() < 32 {
            return Err(PrepareError::Configuration);
        }
        let listen: SocketAddr = env::var("DIONE_CI_LISTEN_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:3981".into())
            .parse()
            .map_err(|_| PrepareError::Configuration)?;
        let source = ForgejoSource::new(&url, &repository, token)?;
        let scope = source.scope();
        let label = source.label();
        let directory = directory.to_owned();
        let stored_scope = scope.clone();
        let store = tokio::task::spawn_blocking(move || Store::load(&directory, stored_scope))
            .await
            .map_err(PrepareError::Worker)??;
        Ok(Some(Self {
            bridge: Arc::new(Bridge::new(Arc::new(source), inbox, scope, label, store)),
            secret,
            listen,
        }))
    }
    pub(crate) fn tools(&self) -> Result<Vec<RegisteredTool>, ToolNameError> {
        tools::tools(Some(self.bridge.clone()))
    }
    pub(crate) async fn run(
        self: Arc<Self>,
        cancel: CancellationToken,
    ) -> Result<(), std::io::Error> {
        let result = self.serve(cancel.clone()).await;
        self.bridge.stop_admission();
        cancel.cancel();
        self.bridge.drain().await;
        result
    }
    async fn serve(self: &Arc<Self>, cancel: CancellationToken) -> Result<(), std::io::Error> {
        let listener = tokio::net::TcpListener::bind(self.listen).await?;
        let router = Router::new()
            .route("/forgejo/ci", post(hint))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .with_state(self.clone());
        axum::serve(listener, router)
            .with_graceful_shutdown(cancel.cancelled_owned())
            .await?;
        Ok(())
    }
}
#[derive(Deserialize)]
struct Hint {
    run: HintRun,
}
#[derive(Deserialize)]
struct HintRun {
    id: RunId,
}
async fn hint(
    State(runtime): State<Arc<PreparedCi>>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let run = match authenticate_hint(&headers, &body, &runtime.secret) {
        Ok(run) => run,
        Err(status) => return status,
    };
    match runtime.bridge.execute(Command::Hint(run)).await {
        Ok(_) => StatusCode::NO_CONTENT,
        Err(error) => {
            tracing::warn!(%error, "CI hint was not completed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}
fn authenticate_hint(
    headers: &HeaderMap,
    body: &[u8],
    secret: &SecretString,
) -> Result<RunId, StatusCode> {
    if body.len() > 64 * 1024 {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    let signature = headers
        .get("x-forgejo-signature")
        .and_then(|v| v.to_str().ok())
        .and_then(decode_signature);
    let Some(signature) = signature else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret.expose_secret().as_bytes());
    if hmac::verify(&key, body, &signature).is_err() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let event = headers
        .get("x-forgejo-event-type")
        .and_then(|v| v.to_str().ok());
    if !matches!(
        event,
        Some("action_run_success" | "action_run_failure" | "action_run_recover")
    ) {
        return Err(StatusCode::UNPROCESSABLE_ENTITY);
    }
    let Ok(hint) = serde_json::from_slice::<Hint>(body) else {
        return Err(StatusCode::BAD_REQUEST);
    };
    Ok(hint.run.id)
}
fn decode_signature(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut decoded = [0; 32];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let nibble = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        };
        decoded[index] = nibble(pair[0])? * 16 + nibble(pair[1])?;
    }
    Some(decoded)
}
#[derive(Debug, Error)]
/// A typed failure at the CI runtime boundary.
pub enum PrepareError {
    #[error("invalid CI endpoint configuration")]
    Configuration,
    #[error(transparent)]
    Source(#[from] super::api::SourceError),
    #[error(transparent)]
    Store(#[from] super::store::StoreError),
    #[error("CI store preparation failed")]
    Worker(#[source] tokio::task::JoinError),
}

#[cfg(test)]
mod tests {
    use super::*;
    fn signed(body: &[u8], secret: &SecretString) -> HeaderMap {
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret.expose_secret().as_bytes());
        let signature: String = hmac::sign(&key, body)
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let mut headers = HeaderMap::new();
        headers.insert("x-forgejo-signature", signature.parse().unwrap());
        headers.insert(
            "x-forgejo-event-type",
            "action_run_success".parse().unwrap(),
        );
        headers
    }
    #[test]
    fn native_signatures_accept_valid_hints_but_never_unsigned_or_modified_bodies() {
        let secret = SecretString::from("a".repeat(32));
        let body = br#"{"run":{"id":2},"action":"success","recipient":"ignored"}"#;
        let mut headers = signed(body, &secret);
        assert_eq!(authenticate_hint(&headers, body, &secret).unwrap().get(), 2);
        for event in [
            "action_run_success",
            "action_run_failure",
            "action_run_recover",
        ] {
            headers.insert("x-forgejo-event-type", event.parse().unwrap());
            assert!(authenticate_hint(&headers, body, &secret).is_ok());
        }
        assert_eq!(
            authenticate_hint(&headers, br#"{"run":{"id":3}}"#, &secret),
            Err(StatusCode::UNAUTHORIZED)
        );
        headers.remove("x-forgejo-signature");
        assert_eq!(
            authenticate_hint(&headers, body, &secret),
            Err(StatusCode::UNAUTHORIZED)
        );
    }
    #[test]
    fn unknown_events_invalid_ids_trailing_json_and_body_cap_refuse_before_source_effects() {
        let secret = SecretString::from("a".repeat(32));
        for body in [
            br#"{"run":{"id":0}}"#.as_slice(),
            br#"{"run":{"id":2}} {}"#,
            br#"{}"#,
        ] {
            assert_eq!(
                authenticate_hint(&signed(body, &secret), body, &secret),
                Err(StatusCode::BAD_REQUEST)
            );
        }
        let body = br#"{"run":{"id":2}}"#;
        let mut headers = signed(body, &secret);
        headers.insert("x-forgejo-event-type", "push".parse().unwrap());
        assert_eq!(
            authenticate_hint(&headers, body, &secret),
            Err(StatusCode::UNPROCESSABLE_ENTITY)
        );
        let oversized = vec![b' '; 65537];
        assert_eq!(
            authenticate_hint(&signed(&oversized, &secret), &oversized, &secret),
            Err(StatusCode::PAYLOAD_TOO_LARGE)
        );
    }
    #[tokio::test]
    async fn signed_hints_use_the_owned_seat_inbox_not_payload_recipient_and_deduplicate_recover() {
        use crate::ci::{
            bridge::tests::{fixture, register},
            model::JobStatus,
        };
        use std::sync::atomic::Ordering;
        let f = fixture(true).await;
        register(&f, 1).await;
        f.source.fresh.lock().unwrap().status = JobStatus::Failure;
        let secret = SecretString::from("a".repeat(32));
        let runtime = Arc::new(PreparedCi {
            bridge: f.bridge.clone(),
            secret,
            listen: "127.0.0.1:3981".parse().unwrap(),
        });
        let body = br#"{"run":{"id":2},"recipient":"another-principal","outcome":"success"}"#;
        let before = f.source.calls.load(Ordering::SeqCst);
        assert_eq!(
            hint(
                State(runtime.clone()),
                HeaderMap::new(),
                Bytes::from_static(body)
            )
            .await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(before, f.source.calls.load(Ordering::SeqCst));
        let mut headers = signed(body, &runtime.secret);
        assert_eq!(
            hint(
                State(runtime.clone()),
                headers.clone(),
                Bytes::from_static(body)
            )
            .await,
            StatusCode::NO_CONTENT
        );
        headers.insert(
            "x-forgejo-event-type",
            "action_run_recover".parse().unwrap(),
        );
        assert_eq!(
            hint(State(runtime), headers, Bytes::from_static(body)).await,
            StatusCode::NO_CONTENT
        );
        assert_eq!(f.queue.status().await.queued, 1);
    }
    #[tokio::test]
    async fn listener_failure_seals_ingress_and_cancels_before_waiting_for_accepted_work() {
        use crate::ci::bridge::{
            CiError,
            tests::{fixture, selection},
        };
        let f = fixture(true).await;
        let selected = selection(&f);
        let guard = f.bridge.store.lock().await;
        let bridge = f.bridge.clone();
        let caller = tokio::spawn(async move {
            bridge
                .execute(Command::Register(
                    "a68e0022-3afe-414b-9e02-e5c7e9fad701"
                        .to_owned()
                        .try_into()
                        .unwrap(),
                    selected,
                ))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while f.bridge.slots.available_permits() == 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let occupied = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let runtime = Arc::new(PreparedCi {
            bridge: f.bridge.clone(),
            secret: SecretString::from("a".repeat(32)),
            listen: occupied.local_addr().unwrap(),
        });
        let cancel = CancellationToken::new();
        let running_cancel = cancel.clone();
        let running = tokio::spawn(async move { runtime.run(running_cancel).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), cancel.cancelled())
            .await
            .unwrap();
        assert!(!running.is_finished());
        assert!(matches!(
            f.bridge.execute(Command::Hint(selection(&f).run)).await,
            Err(CiError::Stopped)
        ));
        drop(guard);
        caller.await.unwrap().unwrap();
        assert_eq!(
            running.await.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        assert_eq!(f.source.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}
