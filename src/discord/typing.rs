//! Discord typing notifications with live channel authorization.

use crate::discord::{
    management::ManagementCtx,
    outbound::{self, OutboundRefusal},
};
use serenity::model::id::ChannelId;
use thiserror::Error;

/// Failure to authorize or send a typing notification.
#[derive(Debug, Error)]
pub enum TypingError {
    /// Current channel policy rejects this destination.
    #[error("channel not in allowlist")]
    Denied,
    /// Discord could not say whether this destination is a permitted thread.
    #[error("could not look up channel at Discord, so it stays refused: {0}")]
    Lookup(#[source] Box<serenity::Error>),
    /// Discord rejected the typing request or could not be reached.
    #[error("{0}")]
    Transport(#[source] Box<serenity::Error>),
}

/// Sends typing after checking current DM and thread authorization.
pub(crate) async fn send_typing(
    ctx: &ManagementCtx,
    channel: ChannelId,
) -> Result<(), TypingError> {
    outbound::authorize(&ctx.http, &ctx.state, &ctx.config, channel)
        .await
        .map_err(|refusal| match refusal {
            OutboundRefusal::NotAllowed => TypingError::Denied,
            OutboundRefusal::Lookup(source) => TypingError::Lookup(source),
        })?;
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
        {
            // Known not to be threads, so refusing them needs no lookup.
            let mut state = ctx.state.write().await;
            state.record_thread_parent(600, None);
            state.record_thread_parent(999, None);
        }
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
    async fn typing_in_an_unseen_thread_looks_up_its_parent_and_names_a_failed_lookup() {
        let config = Config {
            channels: vec![ChannelConfig {
                id: "500".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let (ctx, server) = typing_fixture(
            config,
            vec![
                (
                    "403 Forbidden",
                    json!({"code":50001,"message":"Missing Access"}),
                ),
                (
                    "200 OK",
                    json!({"id":"700","guild_id":"7","name":"old","type":11,"parent_id":"500","position":0,"permission_overwrites":[]}),
                ),
                ("200 OK", json!({})),
            ],
        )
        .await;
        let channel = ChannelId::new(700);
        assert_eq!(
            send_typing(&ctx, channel).await.unwrap_err().to_string(),
            "could not look up channel at Discord, so it stays refused: Missing Access"
        );
        send_typing(&ctx, channel).await.unwrap();
        assert_eq!(
            server.await.unwrap(),
            [
                "GET /api/v10/channels/700 HTTP/1.1",
                "GET /api/v10/channels/700 HTTP/1.1",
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
