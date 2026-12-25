//! Disabled-by-default, authenticated native action hints; no payload routing authority.
use super::{
    api::ForgejoSource,
    bridge::{Bridge, Command},
    config::CiConfig,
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
use std::{env, future::IntoFuture, net::SocketAddr, sync::Arc};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

pub(crate) struct PreparedCi {
    bridge: Arc<Bridge>,
    secret: SecretString,
    listen: SocketAddr,
    #[cfg(test)]
    requests: std::sync::atomic::AtomicUsize,
}
impl PreparedCi {
    pub(crate) async fn prepare(
        directory: &Utf8Path,
        inbox: Inbox,
        config: &CiConfig,
        environment: impl Fn(&str) -> Result<String, env::VarError>,
    ) -> Result<Self, PrepareError> {
        let token = SecretString::from(
            environment("DIONE_CI_READ_TOKEN").map_err(|_| PrepareErrorKind::Configuration)?,
        );
        let secret = SecretString::from(
            environment("DIONE_CI_WEBHOOK_SECRET").map_err(|_| PrepareErrorKind::Configuration)?,
        );
        if secret.expose_secret().len() < 32 {
            return Err(PrepareError {
                kind: PrepareErrorKind::Configuration,
            });
        }
        let listen = config.listen();
        let source = ForgejoSource::new(config, token)?;
        let scope = source.scope();
        let label = source.label();
        let directory = directory.to_owned();
        let stored_scope = scope.clone();
        let store = tokio::task::spawn_blocking(move || Store::load(&directory, stored_scope))
            .await
            .map_err(PrepareErrorKind::Worker)??;
        Ok(Self {
            bridge: Arc::new(Bridge::new(Arc::new(source), inbox, scope, label, store)),
            secret,
            listen,
            #[cfg(test)]
            requests: std::sync::atomic::AtomicUsize::new(0),
        })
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
        self.serve_listener(listener, cancel).await
    }
    async fn serve_listener(
        self: &Arc<Self>,
        listener: tokio::net::TcpListener,
        cancel: CancellationToken,
    ) -> Result<(), std::io::Error> {
        tracing::info!("CI hint listener bound");
        let router = self.router();
        let serving = axum::serve(listener, router)
            .with_graceful_shutdown(cancel.clone().cancelled_owned())
            .into_future();
        tokio::pin!(serving);
        tokio::select! {
            result = &mut serving => result?,
            () = cancel.cancelled() => {
                // Bound the listener join, not the lifetime of axum's detached
                // connection tasks. They may retain sockets until runtime shutdown.
                // Bridge-owned accepted work is drained separately by run().
                match tokio::time::timeout(std::time::Duration::from_secs(5), &mut serving).await {
                    Ok(result) => result?,
                    Err(_) => tracing::warn!("CI listener join deadline exceeded"),
                }
            }
        }
        tracing::info!("CI hint listener stopped");
        Ok(())
    }
    fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route("/forgejo/ci", post(hint))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .with_state(self.clone())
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
    #[cfg(test)]
    runtime
        .requests
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
#[error(transparent)]
/// A typed failure at the CI runtime boundary.
pub struct PrepareError {
    #[from]
    pub kind: PrepareErrorKind,
}
impl From<super::api::SourceError> for PrepareError {
    fn from(source: super::api::SourceError) -> Self {
        Self {
            kind: PrepareErrorKind::Source(source),
        }
    }
}
impl From<super::store::StoreError> for PrepareError {
    fn from(source: super::store::StoreError) -> Self {
        Self {
            kind: PrepareErrorKind::Store(source),
        }
    }
}
#[derive(Debug, Error)]
/// A typed failure at the CI runtime boundary.
pub enum PrepareErrorKind {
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
    #[tokio::test]
    async fn actual_router_rejects_oversized_body_before_authentication_or_observation() {
        use crate::ci::bridge::tests::fixture;
        use std::sync::atomic::Ordering;
        let f = fixture(true).await;
        let runtime = Arc::new(PreparedCi {
            bridge: f.bridge.clone(),
            secret: SecretString::from("a".repeat(32)),
            listen: "127.0.0.1:0".parse().unwrap(),
            requests: std::sync::atomic::AtomicUsize::new(0),
        });
        let listener = tokio::net::TcpListener::bind(runtime.listen).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(axum::serve(listener, runtime.router()).into_future());
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://{address}/forgejo/ci"))
            .body(vec![b' '; 65537])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(runtime.requests.load(Ordering::SeqCst), 0);
        assert_eq!(f.source.calls.load(Ordering::SeqCst), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn cancelled_listener_bounds_join_wait_for_a_stalled_unauthenticated_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let f = crate::ci::bridge::tests::fixture(true).await;
        let runtime = Arc::new(PreparedCi {
            bridge: f.bridge.clone(),
            secret: SecretString::from("a".repeat(32)),
            listen: "127.0.0.1:0".parse().unwrap(),
            requests: std::sync::atomic::AtomicUsize::new(0),
        });
        let listener = tokio::net::TcpListener::bind(runtime.listen).await.unwrap();
        let address = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let stopped = cancel.clone();
        let server = tokio::spawn(async move { runtime.serve_listener(listener, stopped).await });
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        // Expect/continue acknowledges that the actual handler is waiting for the
        // incomplete body before cancellation, without a timing sleep.
        stream.write_all(b"POST /forgejo/ci HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
        let mut acknowledgement = [0; 25];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            stream.read_exact(&mut acknowledgement),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&acknowledgement, b"HTTP/1.1 100 Continue\r\n\r\n");
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(7), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(f.source.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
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
            requests: std::sync::atomic::AtomicUsize::new(0),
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
            CiError, CiErrorKind,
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
            requests: std::sync::atomic::AtomicUsize::new(0),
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
            Err(CiError {
                kind: CiErrorKind::Stopped
            })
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
