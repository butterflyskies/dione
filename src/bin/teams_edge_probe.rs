use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use dione::teams::{
    AdmissionPolicy,
    edge::{TeamsEdge, TeamsEdgeError},
    runtime::{messages_router, read_request, reject},
};
use secrecy::SecretString;
use std::{collections::BTreeSet, env, net::SocketAddr, sync::Arc};

#[derive(Clone)]
struct AppState {
    edge: Arc<TeamsEdge>,
    reply_text: Arc<str>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .try_init()
        .map_err(|error| format!("failed to initialize tracing: {error}"))?;

    let app_id = dione::teams::ApplicationId::parse(required("TEAMS_APP_ID")?)?;
    let tenant_id = dione::teams::TenantId::parse(required("TEAMS_TENANT_ID")?)?;
    let client_secret = SecretString::from(required("TEAMS_CLIENT_SECRET")?);
    let allowed_host = required("TEAMS_ALLOWED_SERVICE_HOST")?;
    let allowed_conversation =
        dione::teams::ConversationId::parse(required("TEAMS_ALLOWED_CONVERSATION")?)?;
    let listen: SocketAddr = env::var("TEAMS_LISTEN_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3978".to_owned())
        .parse()?;
    let reply_text = env::var("TEAMS_REPLY_TEXT")
        .unwrap_or_else(|_| "Dione Teams edge canary received this message.".to_owned());

    let policy = AdmissionPolicy::msteams(
        app_id,
        tenant_id,
        allowed_host,
        BTreeSet::from([allowed_conversation]),
    );
    let state = AppState {
        edge: Arc::new(TeamsEdge::new(client_secret, policy)?),
        reply_text: reply_text.into(),
    };
    let app = messages_router(messages).with_state(state);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(listen = %listener.local_addr()?, "Teams edge probe listener bound");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn messages(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let (authorization, now) = match read_request(&headers) {
        Ok(request) => request,
        Err(status) => return status,
    };
    match state
        .edge
        .authenticate_and_reply(authorization, &body, now, &state.reply_text)
        .await
    {
        Ok(receipt) => {
            tracing::info!(
                incoming_activity_id = %receipt.incoming_activity_id,
                outgoing_activity_id = %receipt.outgoing_activity_id,
                conversation_id = %receipt.conversation_id,
                "Teams edge canary replied"
            );
            StatusCode::ACCEPTED
        }
        Err(TeamsEdgeError {
            kind: dione::teams::TeamsEdgeErrorKind::Probe(error),
        }) => reject(&headers, &error),
        Err(error) => {
            tracing::error!(%error, "Teams edge canary failed");
            StatusCode::BAD_GATEWAY
        }
    }
}

fn required(name: &'static str) -> Result<String, Box<dyn std::error::Error>> {
    env::var(name).map_err(|_| format!("required environment variable {name} is unset").into())
}
