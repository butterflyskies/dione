//! Discord typing notifications with live channel authorization.

use crate::{discord::management::ManagementCtx, gate::OutboundGate};
use serenity::model::id::ChannelId;
use thiserror::Error;

/// Failure to authorize or send a typing notification.
#[derive(Debug, Error)]
pub enum TypingError {
    /// Current channel policy rejects this destination.
    #[error("channel not in allowlist")]
    Denied,
    /// Discord rejected the typing request or could not be reached.
    #[error("{0}")]
    Transport(#[source] Box<serenity::Error>),
}

/// Sends typing after checking current DM and thread authorization.
pub(crate) async fn send_typing(
    ctx: &ManagementCtx,
    channel: ChannelId,
) -> Result<(), TypingError> {
    if !OutboundGate::allows(&ctx.config, &*ctx.state.read().await, channel.get()) {
        return Err(TypingError::Denied);
    }
    ctx.http
        .broadcast_typing(channel)
        .await
        .map_err(|source| TypingError::Transport(Box::new(source)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config, LoadedConfig},
        discord::introspection_wire::tests::fixture,
        ingress_ledger::IngressLedger,
        state::new_state,
    };
    use serde_json::json;
    use std::{error::Error as _, sync::Arc};

    async fn typing_fixture(
        config: Config,
        responses: Vec<(&'static str, serde_json::Value)>,
    ) -> (ManagementCtx, tokio::task::JoinHandle<Vec<String>>) {
        let (introspection, server) = fixture(responses).await;
        let ctx = ManagementCtx {
            http: introspection.http,
            state: new_state(),
            config: Arc::new(LoadedConfig::from_raw(config)),
            ingress_ledger: Arc::new(IngressLedger::new()),
        };
        (ctx, server)
    }

    #[tokio::test]
    async fn typing_checks_live_dm_and_thread_authorization() {
        let config = Config {
            channels: vec![ChannelConfig {
                id: "500".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (ctx, server) = typing_fixture(config, vec![("200 OK", json!({})); 3]).await;
        assert!(matches!(
            send_typing(&ctx, ChannelId::new(999)).await,
            Err(TypingError::Denied)
        ));
        send_typing(&ctx, ChannelId::new(500)).await.unwrap();
        {
            let mut state = ctx.state.write().await;
            state.dm_channel_ids.insert(600);
            state.thread_parents.insert(700, Some(500));
        }
        for channel in [600, 700] {
            send_typing(&ctx, ChannelId::new(channel)).await.unwrap();
        }
        {
            let mut state = ctx.state.write().await;
            state.dm_channel_ids.remove(&600);
            state.thread_parents.insert(700, Some(999));
        }
        for channel in [600, 700] {
            assert!(matches!(
                send_typing(&ctx, ChannelId::new(channel)).await,
                Err(TypingError::Denied)
            ));
        }
        assert_eq!(
            server.await.unwrap(),
            [
                "POST /api/v10/channels/500/typing HTTP/1.1",
                "POST /api/v10/channels/600/typing HTTP/1.1",
                "POST /api/v10/channels/700/typing HTTP/1.1",
            ]
        );
    }

    #[tokio::test]
    async fn typing_failure_retains_sdk_source_and_wire_text() {
        let (ctx, server) = typing_fixture(
            Config::default(),
            vec![(
                "500 Internal Server Error",
                json!({"code":0,"message":"typing unavailable"}),
            )],
        )
        .await;
        ctx.state.write().await.dm_channel_ids.insert(600);
        let error = send_typing(&ctx, ChannelId::new(600)).await.unwrap_err();
        assert_eq!(error.to_string(), "typing unavailable");
        let source = error
            .source()
            .unwrap()
            .downcast_ref::<Box<serenity::Error>>()
            .expect("the original boxed SDK cause");
        let serenity::Error::Http(serenity::http::HttpError::UnsuccessfulRequest(response)) =
            source.as_ref()
        else {
            panic!("expected retained Discord response, got {source:?}");
        };
        assert_eq!(response.status_code.as_u16(), 500);
        assert_eq!(
            server.await.unwrap(),
            ["POST /api/v10/channels/600/typing HTTP/1.1"]
        );
    }
}
