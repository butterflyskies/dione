//! The outbound channel check shared by messages, management and typing.

use crate::{
    config::LoadedConfig, discord::events::lookup_thread_parent, gate::OutboundGate, state::State,
};
use serenity::{http::Http, model::id::ChannelId};

/// Why a channel may not be used.
#[derive(Debug)]
pub(crate) enum OutboundRefusal {
    /// Current policy allows neither the channel nor its thread parent.
    NotAllowed,
    /// Discord did not say whether the channel is a thread of an allowed parent.
    Lookup(Box<serenity::Error>),
}

/// Checks `channel` against current policy.
///
/// A channel that policy and state don't settle is looked up at Discord, so a
/// thread of an allowed parent works before Dione has seen a message in it.
/// The answer is cached. A failed lookup refuses and is not cached.
pub(crate) async fn authorize(
    http: &Http,
    state: &State,
    config: &LoadedConfig,
    channel: ChannelId,
) -> Result<(), OutboundRefusal> {
    if OutboundGate::allows(config, &*state.read().await, channel.get()) {
        return Ok(());
    }
    // Decide from the returned parent: another lookup may already have evicted
    // the cached one.
    let parent = lookup_thread_parent(http, state, channel.get())
        .await
        .map_err(OutboundRefusal::Lookup)?;
    if parent.is_some_and(|parent| config.channel_policy(parent).is_some()) {
        Ok(())
    } else {
        Err(OutboundRefusal::NotAllowed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config},
        discord::introspection_wire::tests::fixture,
        state::new_state,
    };
    use serde_json::{Value, json};

    const LOOKUP: &str = "GET /api/v10/channels/700 HTTP/1.1";

    fn config() -> LoadedConfig {
        LoadedConfig::from_raw(Config {
            channels: vec![ChannelConfig {
                id: "500".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn channel(kind: u8, parent: &str) -> Value {
        json!({"id":"700","guild_id":"7","name":"fixture","type":kind,"parent_id":parent,
            "position":0,"permission_overwrites":[]})
    }

    /// Checks channel 700 twice from an empty cache.
    async fn check_twice(
        responses: Vec<(&'static str, Value)>,
    ) -> ([Result<(), OutboundRefusal>; 2], Vec<String>) {
        let (discord, server) = fixture(responses).await;
        let (state, config) = (new_state(), config());
        let channel = ChannelId::new(700);
        let results = [
            authorize(&discord.http, &state, &config, channel).await,
            authorize(&discord.http, &state, &config, channel).await,
        ];
        (results, server.await.unwrap())
    }

    #[test_case::test_case(10; "announcement thread")]
    #[test_case::test_case(11; "public thread")]
    #[test_case::test_case(12; "private thread")]
    #[tokio::test]
    async fn an_unseen_thread_of_an_allowed_channel_is_looked_up_once_and_allowed(kind: u8) {
        let (results, requests) = check_twice(vec![("200 OK", channel(kind, "500"))]).await;
        assert!(matches!(results, [Ok(()), Ok(())]), "{results:?}");
        assert_eq!(requests, [LOOKUP]);
    }

    /// A text channel's `parent_id` is its category, which grants nothing.
    #[test_case::test_case(11, "999"; "thread of a channel that is not allowed")]
    #[test_case::test_case(0, "500"; "text channel that is not a thread")]
    #[tokio::test]
    async fn an_unseen_channel_without_an_allowed_parent_is_looked_up_once_and_refused(
        kind: u8,
        parent: &str,
    ) {
        let (results, requests) = check_twice(vec![("200 OK", channel(kind, parent))]).await;
        assert!(
            matches!(
                results,
                [
                    Err(OutboundRefusal::NotAllowed),
                    Err(OutboundRefusal::NotAllowed)
                ]
            ),
            "{results:?}"
        );
        assert_eq!(requests, [LOOKUP]);
    }

    #[tokio::test]
    async fn a_failed_lookup_refuses_as_a_failure_and_the_next_check_asks_again() {
        let (results, requests) = check_twice(vec![
            (
                "403 Forbidden",
                json!({"code":50001,"message":"Missing Access"}),
            ),
            ("200 OK", channel(11, "500")),
        ])
        .await;
        assert!(
            matches!(results, [Err(OutboundRefusal::Lookup(_)), Ok(())]),
            "{results:?}"
        );
        assert_eq!(requests, [LOOKUP; 2]);
    }
}
