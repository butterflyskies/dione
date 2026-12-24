//! The channels a search covers.
//!
//! Discord is only ever asked about channels the seat may read. A filter on
//! the hits alone isn't enough: `has_more` would still show that a word was
//! used in a channel the seat can't read (#477).

use super::MessagingCtx;
use crate::{
    config::LoadedConfig,
    discord::{events::lookup_thread_parent, ids::Snowflake},
    gate::gate_channel,
};
use futures_util::future::join_all;
use serenity::model::id::{ChannelId, GuildId};
use std::{
    collections::{BTreeSet, HashSet},
    time::Instant,
};
use thiserror::Error;

/// The most channels Discord accepts in one search.
const MAX_CHANNELS: usize = 500;

/// Why a search was refused before Discord was asked for messages.
#[derive(Debug, Error)]
pub(crate) enum ScopeError {
    /// Searching with no channel named would cover the whole server.
    #[error(
        "nothing to search: this search covers no channel Dione may read in this server (a configured channel, or a thread in one)"
    )]
    NoReadableChannel,
    #[error(
        "this search covers {0} channels and threads, and Discord takes at most {max}; name fewer in channel_id",
        max = MAX_CHANNELS
    )]
    TooManyChannels(usize),
    #[error("could not list the server's channels at Discord: {0}")]
    Channels(#[source] Box<serenity::Error>),
    #[error("could not look up channel {channel} at Discord, so it can't be searched: {source}")]
    Lookup {
        channel: ChannelId,
        #[source]
        source: Box<serenity::Error>,
    },
}

/// The channels to name in one search. Never empty, and the seat may read each.
#[derive(Debug)]
pub(crate) struct SearchScope {
    channels: BTreeSet<ChannelId>,
    /// Configured channels that may be missing, because Discord didn't say
    /// where they belong.
    not_searched: Vec<ChannelId>,
}

impl SearchScope {
    /// Settles which channels of `guild` a search covers: those in `named` that
    /// the seat may read, or with none named, every one it may read.
    ///
    /// Channels of another server are left out, because Discord doesn't say
    /// what it does with them. A thread belongs to its parent's server.
    ///
    /// Each unknown channel costs a request, so naming too many is refused
    /// before the first one. A channel named twice counts once.
    pub(crate) async fn resolve(
        ctx: &MessagingCtx,
        guild: GuildId,
        named: &[ChannelId],
    ) -> Result<Self, ScopeError> {
        let named: BTreeSet<ChannelId> = named.iter().copied().collect();
        if named.len() > MAX_CHANNELS {
            return Err(ScopeError::TooManyChannels(named.len()));
        }
        // Discord leaves threads out of this list.
        let in_guild: HashSet<ChannelId> = ctx
            .http
            .get_channels(guild)
            .await
            .map_err(|source| ScopeError::Channels(Box::new(source)))?
            .into_iter()
            .map(|channel| channel.id)
            .collect();
        let candidates: BTreeSet<ChannelId> = if named.is_empty() {
            let now = Instant::now();
            let mut state = ctx.state.write().await;
            ctx.config
                .channel_policies
                .keys()
                .filter_map(|&id| Snowflake::new(id).map(Snowflake::channel))
                .filter(|&channel| {
                    in_guild.contains(&channel)
                        || !(state.in_another_server(channel, guild)
                            || state.channel_hidden(channel, now))
                })
                .collect()
        } else {
            named.clone()
        };
        let parents = join_all(candidates.into_iter().map(|channel| {
            let listed = in_guild.contains(&channel);
            async move {
                let parent = if listed {
                    Ok(None)
                } else {
                    lookup_thread_parent(&ctx.http, &ctx.state, channel.get()).await
                };
                (channel, parent)
            }
        }))
        .await;

        let mut channels = BTreeSet::new();
        let mut hidden = Vec::new();
        let mut failed = Vec::new();
        for (channel, parent) in parents {
            match parent {
                Ok(parent) => {
                    if readable(&ctx.config, &in_guild, channel, parent) {
                        channels.insert(channel);
                    }
                }
                Err(source) if !named.is_empty() => {
                    return Err(ScopeError::Lookup { channel, source });
                }
                // A configured channel that Discord doesn't show the bot has
                // nothing to find, and mustn't stop every other search.
                Err(source) if hidden_from_bot(&source) => hidden.push(channel),
                Err(source) => failed.push((channel, source)),
            }
        }
        if !hidden.is_empty() {
            let now = Instant::now();
            let mut state = ctx.state.write().await;
            for channel in hidden {
                state.record_hidden_channel(channel, now);
            }
        }
        if named.is_empty() {
            // Discord doesn't say whether naming a channel covers its threads,
            // so the ones Dione knows are named too.
            let state = ctx.state.read().await;
            for (&thread, &parent) in &state.thread_parents {
                let Some(thread) = Snowflake::new(thread).map(Snowflake::channel) else {
                    continue;
                };
                if readable(&ctx.config, &in_guild, thread, parent) {
                    channels.insert(thread);
                }
            }
        }
        if channels.is_empty()
            && let Some((channel, source)) = failed.pop()
        {
            return Err(ScopeError::Lookup { channel, source });
        }
        let mut scope = Self::new(channels)?;
        scope.not_searched = failed.into_iter().map(|(channel, _)| channel).collect();
        Ok(scope)
    }

    fn new(channels: BTreeSet<ChannelId>) -> Result<Self, ScopeError> {
        match channels.len() {
            0 => Err(ScopeError::NoReadableChannel),
            1..=MAX_CHANNELS => Ok(Self {
                channels,
                not_searched: Vec::new(),
            }),
            count => Err(ScopeError::TooManyChannels(count)),
        }
    }

    #[cfg(test)]
    pub(crate) fn of(channels: &[u64]) -> Self {
        Self::new(channels.iter().copied().map(ChannelId::new).collect()).unwrap()
    }

    /// Whether a message in `channel` belongs in the answer: `channel` was
    /// named to Discord, or is a thread in a channel that was.
    pub(crate) fn covers(&self, channel: ChannelId, parent: Option<ChannelId>) -> bool {
        self.channels.contains(&channel)
            || parent.is_some_and(|parent| self.channels.contains(&parent))
    }

    /// Configured channels the answer may lack.
    pub(crate) fn not_searched(&self) -> &[ChannelId] {
        &self.not_searched
    }

    /// The query parameters that limit Discord's search to these channels.
    pub(crate) fn query(&self) -> Vec<(&'static str, String)> {
        self.channels
            .iter()
            .map(|channel| ("channel_id", channel.to_string()))
            .collect()
    }
}

/// Whether Discord said that the channel is gone or that the bot can't see it.
/// Any other failure says nothing about the channel.
fn hidden_from_bot(error: &serenity::Error) -> bool {
    matches!(error, serenity::Error::Http(error)
        if error.status_code().is_some_and(|status| matches!(status.as_u16(), 403 | 404)))
}

/// Whether `channel` is in the server and current policy lets the seat read it.
fn readable(
    config: &LoadedConfig,
    in_guild: &HashSet<ChannelId>,
    channel: ChannelId,
    parent: Option<u64>,
) -> bool {
    let here = in_guild.contains(&channel)
        || parent
            .and_then(Snowflake::new)
            .is_some_and(|parent| in_guild.contains(&parent.channel()));
    here && config
        .channel_policy(gate_channel(config, channel.get(), parent))
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config},
        discord::{
            introspection_wire::tests::fixture,
            messaging::{search::SearchTransport, tests::messaging_ctx_with_http},
            search_wire,
        },
    };
    use serde_json::{Value, json};

    const LIST: &str = "GET /api/v10/guilds/7/channels HTTP/1.1";

    fn channel(id: u64, kind: u8, parent: Option<u64>) -> Value {
        json!({"id": id.to_string(), "guild_id": "7", "name": "fixture", "type": kind,
            "parent_id": parent.map(|id| id.to_string()), "position": 0,
            "permission_overwrites": []})
    }

    /// Server 7 has channels 42 and 43, and 99, which isn't configured.
    fn server_channels() -> (&'static str, Value) {
        let channels = [42, 43, 99].map(|id| channel(id, 0, None));
        ("200 OK", json!(channels))
    }

    /// Runs a search against a Discord that gives `responses` in turn. 42, 43
    /// and 600, a channel elsewhere, are configured. Thread 77 of 42 and thread
    /// 78 of 99 are known. Returns the answer and Discord's request lines.
    async fn search(
        arguments: Value,
        responses: Vec<(&'static str, Value)>,
    ) -> (Value, Vec<String>) {
        search_with(&["42", "43", "600"], arguments, responses).await
    }

    /// [`search`] with these channels configured.
    async fn search_with(
        configured: &[&str],
        arguments: Value,
        responses: Vec<(&'static str, Value)>,
    ) -> (Value, Vec<String>) {
        let (discord, server) = fixture(responses).await;
        let api_base = format!("{}/api/v10", discord.http.proxy.as_deref().unwrap());
        let config = LoadedConfig::from_raw(Config {
            channels: configured
                .iter()
                .map(|&id| ChannelConfig {
                    id: id.into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(config, discord.http);
        {
            let mut state = ctx.state.write().await;
            state.record_thread_parent(77, Some(42));
            state.record_thread_parent(78, Some(99));
            state.record_thread_parent(600, None);
        }
        let request = search_wire::parse_request(GuildId::new(7), &arguments).unwrap();
        let answer = SearchTransport::local(api_base)
            .search_messages(&ctx, request)
            .await;
        (search_wire::result(answer), server.await.unwrap())
    }

    fn nothing_found() -> (&'static str, Value) {
        ("200 OK", json!({"messages": []}))
    }

    #[tokio::test]
    async fn discord_is_asked_only_about_readable_channels_of_the_server() {
        for (named, channels) in [
            (json!(null), "channel_id=42&channel_id=43&channel_id=77"),
            (json!(["99", "43", "600", "78"]), "channel_id=43"),
            (json!("77"), "channel_id=77"),
        ] {
            let (answer, requests) = search(
                json!({"content": "word", "limit": 1, "channel_id": named}),
                vec![server_channels(), nothing_found()],
            )
            .await;
            assert_eq!(answer["count"], 0, "{answer}");
            assert_eq!(
                requests,
                [
                    LIST.to_owned(),
                    format!(
                        "GET /api/v10/guilds/7/messages/search?content=word&limit=1&{channels} HTTP/1.1"
                    ),
                ]
            );
        }
    }

    /// An empty channel filter would search the whole server.
    #[tokio::test]
    async fn no_search_is_sent_when_no_named_channel_can_be_read() {
        for named in [json!("99"), json!("78"), json!(["99", "600"])] {
            let (answer, requests) = search(
                json!({"content": "word", "channel_id": named}),
                vec![server_channels()],
            )
            .await;
            assert_eq!(
                answer,
                json!({"error": ScopeError::NoReadableChannel.to_string()})
            );
            assert_eq!(requests, [LIST]);
        }
    }

    #[tokio::test]
    async fn a_named_thread_dione_has_not_seen_is_looked_up() {
        let named = json!({"content": "word", "channel_id": "700"});
        let lookup = "GET /api/v10/channels/700 HTTP/1.1";
        let (answer, requests) = search(
            named.clone(),
            vec![
                server_channels(),
                ("200 OK", channel(700, 11, Some(42))),
                nothing_found(),
            ],
        )
        .await;
        assert_eq!(answer["count"], 0, "{answer}");
        assert_eq!(requests[1], lookup);
        assert!(requests[2].contains("&channel_id=700 "), "{requests:?}");

        let (answer, requests) = search(
            named,
            vec![
                server_channels(),
                (
                    "403 Forbidden",
                    json!({"code": 50001, "message": "Missing Access"}),
                ),
            ],
        )
        .await;
        let error = answer["error"].as_str().unwrap();
        assert!(
            error.starts_with("could not look up channel 700"),
            "{error}"
        );
        assert_eq!(requests, [LIST, lookup]);
    }

    /// 700 is a configured thread that Dione hasn't seen since it started.
    #[tokio::test]
    async fn a_configured_channel_discord_cannot_look_up_is_named_in_the_answer() {
        let refused = |status| (status, json!({"code": 0, "message": "fixture"}));
        let arguments = json!({"content": "word"});
        for (status, not_searched) in [
            ("500 Internal Server Error", json!(["700"])),
            ("429 Too Many Requests", json!(["700"])),
            ("403 Forbidden", json!(null)),
            ("404 Not Found", json!(null)),
        ] {
            let (answer, requests) = search_with(
                &["42", "700"],
                arguments.clone(),
                vec![server_channels(), refused(status), nothing_found()],
            )
            .await;
            assert_eq!(answer["count"], 0, "{status}: {answer}");
            assert_eq!(answer["not_searched"], not_searched, "{status}");
            assert!(
                requests[2].ends_with("&channel_id=42&channel_id=77 HTTP/1.1"),
                "{requests:?}"
            );
        }

        // With nothing left to search, the failure is the answer.
        let (answer, requests) = search_with(
            &["700"],
            arguments,
            vec![server_channels(), refused("500 Internal Server Error")],
        )
        .await;
        let error = answer["error"].as_str().unwrap();
        assert!(
            error.starts_with("could not look up channel 700"),
            "{error}"
        );
        assert_eq!(requests.len(), 2);
    }

    /// 700 is configured and in server 8. Searching server 7 has nothing to do
    /// with it, so it isn't looked up, and an outage can't put it in the answer.
    #[tokio::test]
    async fn a_channel_known_to_be_in_another_server_is_not_looked_up() {
        for (configured, channels) in [(vec!["42", "700"], 1), (vec!["700"], 0)] {
            let (discord, server) = fixture(vec![server_channels()]).await;
            let config = LoadedConfig::from_raw(Config {
                channels: configured
                    .into_iter()
                    .map(|id| ChannelConfig {
                        id: id.into(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            });
            let ctx = messaging_ctx_with_http(config, discord.http);
            ctx.state
                .write()
                .await
                .record_server(GuildId::new(8), [ChannelId::new(700)]);

            match SearchScope::resolve(&ctx, GuildId::new(7), &[]).await {
                Ok(scope) => {
                    assert_eq!(scope.query().len(), channels);
                    assert!(scope.not_searched().is_empty());
                }
                Err(error) => {
                    assert!(matches!(error, ScopeError::NoReadableChannel), "{error}");
                    assert_eq!(channels, 0);
                }
            }
            assert_eq!(server.await.unwrap(), [LIST]);
        }
    }

    /// Only "gone" and "hidden" are remembered. After an outage at Discord, the
    /// next search must find the channel again.
    #[tokio::test]
    async fn a_channel_that_failed_to_load_is_looked_up_again_by_the_next_search() {
        let outage = (
            "503 Service Unavailable",
            json!({"code": 0, "message": "fixture"}),
        );
        let (discord, server) = fixture(vec![
            server_channels(),
            outage,
            server_channels(),
            ("200 OK", channel(700, 11, Some(42))),
        ])
        .await;
        let config = LoadedConfig::from_raw(Config {
            channels: ["42", "700"]
                .map(|id| ChannelConfig {
                    id: id.into(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(config, discord.http);
        let thread = ChannelId::new(700);

        let first = SearchScope::resolve(&ctx, GuildId::new(7), &[])
            .await
            .unwrap();
        assert_eq!(first.not_searched(), [thread]);
        assert!(!first.covers(thread, None));

        let second = SearchScope::resolve(&ctx, GuildId::new(7), &[])
            .await
            .unwrap();
        assert!(second.not_searched().is_empty());
        assert!(second.covers(thread, None));
        let lookup = "GET /api/v10/channels/700 HTTP/1.1";
        assert_eq!(server.await.unwrap(), [LIST, lookup, LIST, lookup]);
    }

    /// A deleted channel that is still configured mustn't cost a request with
    /// every search. Naming it still asks Discord.
    #[tokio::test]
    async fn a_hidden_configured_channel_is_not_looked_up_again_at_once() {
        let (discord, server) = fixture(vec![
            server_channels(),
            (
                "404 Not Found",
                json!({"code": 10003, "message": "Unknown Channel"}),
            ),
            server_channels(),
            server_channels(),
            ("200 OK", channel(700, 11, Some(42))),
        ])
        .await;
        let config = LoadedConfig::from_raw(Config {
            channels: ["42", "700"]
                .map(|id| ChannelConfig {
                    id: id.into(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        });
        let ctx = messaging_ctx_with_http(config, discord.http);
        let thread = ChannelId::new(700);
        for _ in 0..2 {
            let scope = SearchScope::resolve(&ctx, GuildId::new(7), &[])
                .await
                .unwrap();
            assert!(!scope.covers(thread, None));
            assert!(scope.not_searched().is_empty());
        }
        let scope = SearchScope::resolve(&ctx, GuildId::new(7), &[thread])
            .await
            .unwrap();
        assert!(scope.covers(thread, None));
        let lookup = "GET /api/v10/channels/700 HTTP/1.1";
        assert_eq!(server.await.unwrap(), [LIST, lookup, LIST, LIST, lookup]);
    }

    /// Every unknown channel costs a look-up, so the requests are counted.
    #[tokio::test]
    async fn too_many_named_channels_are_refused_before_any_request() {
        let too_many: Vec<String> = (1001..=1501).map(|id| id.to_string()).collect();
        let (answer, requests) =
            search(json!({"content": "word", "channel_id": too_many}), vec![]).await;
        assert_eq!(
            answer,
            json!({"error": ScopeError::TooManyChannels(501).to_string()})
        );
        assert!(requests.is_empty(), "{requests:?}");

        // 500 different ones, each named twice, are not too many.
        let most: Vec<u64> = [43].into_iter().chain(1001..=1499).collect();
        let listed: Vec<Value> = most.iter().map(|&id| channel(id, 0, None)).collect();
        let named: Vec<String> = most.iter().chain(&most).map(u64::to_string).collect();
        let (answer, requests) = search(
            json!({"content": "word", "channel_id": named}),
            vec![("200 OK", json!(listed)), nothing_found()],
        )
        .await;
        assert_eq!(answer["count"], 0, "{answer}");
        assert_eq!(requests.len(), 2, "{requests:?}");

        // The same ID as a number and as a string costs one look-up.
        let (answer, requests) = search(
            json!({"content": "word", "channel_id": [700, "700"]}),
            vec![
                server_channels(),
                ("200 OK", channel(700, 11, Some(42))),
                nothing_found(),
            ],
        )
        .await;
        assert_eq!(answer["count"], 0, "{answer}");
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[1], "GET /api/v10/channels/700 HTTP/1.1");
        assert!(
            requests[2].ends_with("&channel_id=700 HTTP/1.1"),
            "{requests:?}"
        );
    }

    #[tokio::test]
    async fn no_search_is_sent_when_the_channels_cannot_be_listed() {
        let (answer, requests) = search(
            json!({"content": "word"}),
            vec![(
                "500 Internal Server Error",
                json!({"code": 0, "message": "fixture"}),
            )],
        )
        .await;
        let error = answer["error"].as_str().unwrap();
        assert!(
            error.starts_with("could not list the server's channels"),
            "{error}"
        );
        assert_eq!(requests, [LIST]);
    }

    #[tokio::test]
    async fn no_search_is_sent_when_too_many_channels_are_configured() {
        let ids: Vec<String> = (1001..=1501).map(|id| id.to_string()).collect();
        let configured: Vec<&str> = ids.iter().map(String::as_str).collect();
        let listed: Vec<Value> = (1001..=1501).map(|id| channel(id, 0, None)).collect();
        let (answer, requests) = search_with(
            &configured,
            json!({"content": "word"}),
            vec![("200 OK", json!(listed))],
        )
        .await;
        assert_eq!(
            answer,
            json!({"error": ScopeError::TooManyChannels(501).to_string()})
        );
        assert_eq!(requests, [LIST]);
    }

    #[test]
    fn more_channels_than_discord_takes_are_refused_not_cut() {
        let first = |count: u64| SearchScope::new((1..=count).map(ChannelId::new).collect());
        assert_eq!(first(500).unwrap().query().len(), 500);
        assert!(matches!(first(501), Err(ScopeError::TooManyChannels(501))));
    }
}
