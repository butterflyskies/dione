//! Guild messages driven through the gateway's own entry point,
//! `EventHandler::message`, and judged by what reaches the host.

use super::{
    delivery,
    events::{Handler, MessageEvent, MessageTargeting, NotificationEvent},
    observation::ObservationIngress,
    presence::SharedPresence,
};
use crate::{
    codex::{LegacyDiscordScope, legacy_delivery},
    gate::OutboundGate,
    harness::test_support,
    state::restored_state,
};
use serde_json::{Value, json};
use serenity::{
    cache::Cache,
    gateway::{
        Shard, ShardManager, ShardManagerOptions, ShardMessenger, ShardRunner, ShardRunnerOptions,
    },
    http::Http,
    model::{
        gateway::ShardInfo,
        id::{ChannelId, GuildId, MessageId, ShardId},
    },
    prelude::{Context, EventHandler, GatewayIntents, TypeMap},
};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, RwLock, mpsc},
};

const GUILD: u64 = 60;
const CONSTRUCT: u64 = 999;

/// Rooms take a channel each, because the drop ledger is process-wide.
static NEXT_CHANNEL: AtomicU64 = AtomicU64::new(702_000);

fn scenario<F: Future<Output = ()>>(run: impl FnOnce() -> F) {
    let _configuration = crate::config::config_cache_guard();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run());
}

/// A context for a shard that is connected to a silent local gateway.
async fn idle_context() -> Context {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = Arc::new(Mutex::new(format!(
        "ws://{}",
        listener.local_addr().unwrap()
    )));
    let shard_info = ShardInfo {
        id: ShardId(0),
        total: 1,
    };
    let intents = GatewayIntents::empty();
    let (shard, _) = tokio::join!(
        Shard::new(ws_url.clone(), "fixture", shard_info, intents, None),
        async {
            let (stream, _) = listener.accept().await.unwrap();
            tokio_tungstenite::accept_async(stream).await.unwrap()
        },
    );
    let data = Arc::new(RwLock::new(TypeMap::new()));
    let cache = Arc::new(Cache::new());
    let http = Arc::new(Http::new("fixture"));
    let (manager, _) = ShardManager::new(ShardManagerOptions {
        data: data.clone(),
        event_handlers: Vec::new(),
        raw_event_handlers: Vec::new(),
        shard_index: 0,
        shard_init: 0,
        shard_total: 1,
        ws_url,
        cache: cache.clone(),
        http: http.clone(),
        intents,
        presence: None,
    });
    let runner = ShardRunner::new(ShardRunnerOptions {
        data: data.clone(),
        event_handlers: Vec::new(),
        raw_event_handlers: Vec::new(),
        manager,
        shard: shard.unwrap(),
        cache: cache.clone(),
        http: http.clone(),
    });
    Context {
        data,
        shard: ShardMessenger::new(&runner),
        shard_id: shard_info.id,
        http,
        cache,
    }
}

/// One configured guild channel, as the construct's seat sees it.
struct Room {
    channel: u64,
    handler: Handler,
    context: Context,
    notifications: mpsc::Receiver<NotificationEvent>,
    _directory: tempfile::TempDir,
}

impl Room {
    /// Publishes a config with this channel. `settings` continues its
    /// `[[channels]]` entry and may open more tables after it.
    async fn open(settings: &str) -> Self {
        let channel = NEXT_CHANNEL.fetch_add(1, Ordering::Relaxed);
        let directory = tempfile::tempdir().unwrap();
        let state_dir = camino::Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
        std::fs::write(
            state_dir.join("config.toml"),
            format!("[[channels]]\nid = \"{channel}\"\n{settings}\n"),
        )
        .unwrap();
        let (_, error) = crate::config::reload_config(&state_dir).await;
        assert!(error.is_none(), "{error:?}");

        let (tx, notifications) = mpsc::channel(8);
        let source = crate::core::ModuleInstanceId::new(
            crate::core::ProviderId::new("discord").unwrap(),
            crate::core::ModuleSlotId::new("message-test").unwrap(),
        );
        let handler = Handler {
            state: crate::state::new_state(),
            queue: Arc::new(Mutex::new(crate::queue::AccessQueue::load(&state_dir))),
            tx,
            state_dir,
            bot_user_id: AtomicU64::new(CONSTRUCT),
            presence: SharedPresence::new(),
            pronoun_service: None,
            nameplate_service: None,
            ingress_ledger: Arc::new(crate::ingress_ledger::IngressLedger::new()),
            pk_resolver: Arc::new(crate::pluralkit::PkResolver::with_defaults()),
            observation: ObservationIngress::disabled(source),
        };
        // A cached "not a thread" answer keeps the handler off the network.
        handler
            .state
            .write()
            .await
            .record_thread_parent(channel, None);
        Self {
            channel,
            handler,
            context: idle_context().await,
            notifications,
            _directory: directory,
        }
    }

    /// A message as the gateway sends it. Discord lists the construct under
    /// `mentions` when the text names it.
    fn post(&self, id: u64, author: &Value, text: &str) -> Value {
        let mentions = if text.contains(&format!("<@{CONSTRUCT}>")) {
            vec![bot(CONSTRUCT, "construct")]
        } else {
            Vec::new()
        };
        json!({
            "id": id.to_string(),
            "type": 0,
            "channel_id": self.channel.to_string(),
            "guild_id": GUILD.to_string(),
            "author": author,
            "content": text,
            "timestamp": "2026-01-01T00:00:00.000000+00:00",
            "edited_timestamp": null,
            "tts": false,
            "mention_everyone": false,
            "mentions": mentions,
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false,
            "flags": 0,
            "components": [],
        })
    }

    /// A direct reply to `parent`, which Discord quotes one level deep.
    fn reply(&self, id: u64, author: &Value, text: &str, parent: &Value) -> Value {
        let mut quoted = parent.clone();
        let fields = quoted.as_object_mut().unwrap();
        fields.remove("guild_id");
        fields.remove("referenced_message");

        let mut message = self.post(id, author, text);
        message["type"] = json!(19);
        message["message_reference"] = json!({
            "type": 0,
            "message_id": parent["id"],
            "channel_id": parent["channel_id"],
            "guild_id": parent["guild_id"],
        });
        message["referenced_message"] = quoted;
        message
    }

    /// Sends the messages through `message()` in order and returns the ids
    /// that reached the host.
    async fn deliver(&mut self, messages: &[&Value]) -> Vec<MessageId> {
        let events = self.events(messages).await;
        events.iter().map(|event| event.message_id).collect()
    }

    /// Like [`Room::deliver`], with everything each notification carries.
    async fn events(&mut self, messages: &[&Value]) -> Vec<MessageEvent> {
        for message in messages {
            let message = serde_json::from_value((*message).clone()).unwrap();
            self.handler.message(self.context.clone(), message).await;
        }
        let mut delivered = Vec::new();
        while let Ok(event) = self.notifications.try_recv() {
            let NotificationEvent::Message(event) = event else {
                panic!("a create can only become a message notification");
            };
            delivered.push(event);
        }
        delivered
    }
}

/// The frame the host reads: `first` on its own, or batched with `rest`.
fn frame(first: &MessageEvent, rest: Vec<NotificationEvent>) -> Value {
    let module = test_support::module();
    let delivery = delivery::batch(
        &module,
        NotificationEvent::Message(first.clone()),
        rest,
        test_support::context(),
    )
    .unwrap();
    legacy_delivery::encode(&delivery, &LegacyDiscordScope::new(module)).unwrap()
}

fn person(id: u64, name: &str) -> Value {
    json!({ "id": id.to_string(), "username": name, "discriminator": "0" })
}

fn bot(id: u64, name: &str) -> Value {
    json!({ "id": id.to_string(), "username": name, "discriminator": "0", "bot": true })
}

/// Wren's direct message arrives, then Dione restarts. The construct can still
/// write to that channel, and to no other unknown one (#47).
#[test]
fn a_direct_message_can_still_be_answered_after_a_restart() {
    scenario(|| async move {
        let mut room = Room::open("[access]\nallow_from = [\"11\"]").await;
        let state_dir = room.handler.state_dir.clone();
        room.handler.state = restored_state(&state_dir).await;
        let mut direct = room.post(1, &person(11, "wren"), "are you there?");
        direct.as_object_mut().unwrap().remove("guild_id");
        direct["channel_id"] = json!("900");
        assert_eq!(room.deliver(&[&direct]).await, [MessageId::new(1)]);

        let config = crate::config::load_config(&state_dir);
        let restarted = restored_state(&state_dir).await;
        let restarted = restarted.read().await;
        assert!(OutboundGate::allows(&config, &restarted, 900));
        assert!(!OutboundGate::allows(&config, &restarted, 901));
    });
}

/// Wren posts and Juno replies to her. Whichever of the two messages mentions
/// the construct arrives, and the other one does not (#702).
#[test_case::test_case("I moved the bookshelf", "<@999> what do you think?", 2; "mention in the reply")]
#[test_case::test_case("<@999> I moved the bookshelf", "what do you think?", 1; "mention in the parent")]
fn only_the_message_that_mentions_the_construct_arrives(
    parent_text: &str,
    reply_text: &str,
    arrives: u64,
) {
    scenario(|| async move {
        let mut room = Room::open("require_mention = true").await;
        let parent = room.post(1, &person(11, "wren"), parent_text);
        let reply = room.reply(2, &person(12, "juno"), reply_text, &parent);

        assert_eq!(
            room.deliver(&[&parent, &reply]).await,
            [MessageId::new(arrives)]
        );
    });
}

/// Wren is not on the channel's `allow_from`, so a mention in Juno's reply
/// does not bring Wren's dropped message back into the conversation. The same
/// mention outside the reply arrives.
#[test_case::test_case("I moved the bookshelf"; "refused person without a mention")]
#[test_case::test_case("<@999> I moved the bookshelf"; "refused person with a mention")]
fn a_mentioning_reply_to_a_refused_person_stays_dropped(parent_text: &str) {
    scenario(|| async move {
        let mut room = Room::open("require_mention = true\nallow_from = [\"12\"]").await;
        let juno = person(12, "juno");
        let parent = room.post(1, &person(11, "wren"), parent_text);
        let reply = room.reply(2, &juno, "<@999> what do you think?", &parent);
        let top_level = room.post(3, &juno, "<@999> what do you think?");

        assert_eq!(
            room.deliver(&[&parent, &reply, &top_level]).await,
            [MessageId::new(3)]
        );
    });
}

/// Juno forwards a message that Dione refused from Wren. The forward is Juno's
/// own message and answers nothing, so it arrives (#337).
#[test]
fn a_forward_of_a_refused_message_arrives() {
    scenario(|| async move {
        let mut room = Room::open("require_mention = false\nallow_from = [\"12\"]").await;
        let parent = room.post(1, &person(11, "wren"), "I moved the bookshelf");
        let mut forward = room.post(2, &person(12, "juno"), "");
        crate::discord::messaging::tests::make_forward(&mut forward, 1);
        forward["message_reference"]["channel_id"] = parent["channel_id"].clone();
        forward["message_reference"]["guild_id"] = parent["guild_id"].clone();

        assert_eq!(
            room.deliver(&[&parent, &forward]).await,
            [MessageId::new(2)]
        );
    });
}

/// The channel requires a mention and lists some people as exempt. Juno writes
/// without a mention, and so do Wren and a bot (#190).
#[test_case::test_case("", &[]; "nobody exempt")]
#[test_case::test_case("mention_exempt = []", &[]; "an empty list")]
#[test_case::test_case("mention_exempt = [\"12\"]", &[1]; "juno exempt")]
#[test_case::test_case("mention_exempt = [\"12\"]\nallow_from = [\"11\"]", &[]; "not an allowed sender")]
#[test_case::test_case("mention_exempt = [\"12\"]\n[access]\nignore_from = [\"12\"]", &[]; "ignored")]
#[test_case::test_case("mention_exempt = [\"800\"]", &[]; "a blocked bot")]
#[test_case::test_case("mention_exempt = [\"800\"]\n[access]\nallow_from = [\"800\"]", &[3]; "an allowed bot")]
fn an_exempt_person_needs_no_mention(settings: &str, arrives: &[u64]) {
    scenario(|| async move {
        let mut room = Room::open(&format!("require_mention = true\n{settings}")).await;
        let juno = room.post(1, &person(12, "juno"), "the kettle is on");
        let wren = room.post(2, &person(11, "wren"), "the kettle is on");
        let ticker = room.post(3, &bot(800, "ticker"), "build 41 is green");

        let events = room.events(&[&juno, &wren, &ticker]).await;
        let ids: Vec<_> = events.iter().map(|event| event.message_id.get()).collect();
        assert_eq!(ids, arrives);
        // It arrives, but it isn't aimed at the construct.
        assert!(
            events
                .iter()
                .all(|event| event.targeting == MessageTargeting::Ambient)
        );
    });
}

/// An exempt person's edit arrives too, and stops once they're off the list.
#[test]
fn an_exempt_persons_edit_needs_no_mention() {
    scenario(|| async move {
        let mut room = Room::open("mention_exempt = [\"12\"]").await;
        let first = room.post(1, &person(12, "juno"), "the kettle is on");
        assert_eq!(room.deliver(&[&first]).await, [MessageId::new(1)]);

        for (minute, exempt) in [(1, "12"), (2, "11")] {
            std::fs::write(
                room.handler.state_dir.join("config.toml"),
                format!(
                    "[[channels]]\nid = \"{}\"\nmention_exempt = [\"{exempt}\"]\n",
                    room.channel
                ),
            )
            .unwrap();
            let (_, error) = crate::config::reload_config(&room.handler.state_dir).await;
            assert!(error.is_none(), "{error:?}");
            let mut edit = first.clone();
            edit["content"] = json!(format!("the kettle is on, take {minute}"));
            edit["edited_timestamp"] = json!(format!("2026-01-01T00:0{minute}:00.000000+00:00"));
            let edit = serde_json::from_value(edit).unwrap();
            room.handler
                .message_update(room.context.clone(), None, None, edit)
                .await;
            let arrived = matches!(
                room.notifications.try_recv(),
                Ok(NotificationEvent::MessageEdit { .. })
            );
            assert_eq!(arrived, exempt == "12", "{exempt}");
        }
    });
}

/// Everything Dione logs, down to debug, while `run` is polled.
async fn logged(run: impl Future<Output = ()>) -> String {
    use tracing::instrument::WithSubscriber;

    #[derive(Clone, Default)]
    struct Log(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let log = Log::default();
    let writer = log.clone();
    test_support::ask_every_subscriber();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || writer.clone())
        .finish();
    run.with_subscriber(subscriber).await;
    let bytes = log.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

fn dropped_bot_lines(log: &str) -> Vec<&str> {
    log.lines()
        .filter(|line| line.contains("dropped a bot's message"))
        .collect()
}

/// Ticker is a bot outside `access.allow_from`. It posts twice in the channel
/// and once in a thread, and edits a message. The operator gets one warning
/// that names the settings to change, and never the text (#638).
#[test_case::test_case("require_mention = true", false; "only the global list")]
#[test_case::test_case("allow_from = [\"800\"]", false; "already on the channel list")]
#[test_case::test_case("allow_from = [\"12\"]", true; "missing from both lists")]
fn a_blocked_bot_is_warned_about_once(settings: &str, channel_blocks_too: bool) {
    scenario(|| async move {
        let mut room = Room::open(settings).await;
        let thread = NEXT_CHANNEL.fetch_add(1, Ordering::Relaxed);
        room.handler
            .state
            .write()
            .await
            .record_thread_parent(thread, Some(room.channel));
        let ticker = bot(800, "ticker");
        let first = room.post(1, &ticker, "build 41 is green");
        let second = room.post(2, &ticker, "build 42 is green");
        let mut in_thread = room.post(3, &ticker, "build 43 is green");
        in_thread["channel_id"] = json!(thread.to_string());
        let mut edit = first.clone();
        edit["edited_timestamp"] = json!("2026-01-01T00:01:00.000000+00:00");

        let log = logged(async {
            assert!(
                room.deliver(&[&first, &second, &in_thread])
                    .await
                    .is_empty()
            );
            let edit = serde_json::from_value(edit).unwrap();
            room.handler
                .message_update(room.context.clone(), None, None, edit)
                .await;
        })
        .await;

        let lines = dropped_bot_lines(&log);
        let levels: Vec<_> = lines
            .iter()
            .filter_map(|line| line.split_whitespace().next())
            .collect();
        assert_eq!(levels, ["WARN", "DEBUG", "DEBUG", "DEBUG"], "{log}");
        assert!(lines[0].contains("access.allow_from"), "{log}");
        assert_eq!(lines[0].contains("[[channels]]"), channel_blocks_too);
        for line in lines {
            assert!(line.contains("bot_user_id=800"), "{line}");
            assert!(
                line.contains(&format!("config_channel_id={}", room.channel)),
                "{line}"
            );
        }
        assert!(!log.contains("is green"), "{log}");
    });
}

/// Adding the bot to a list wouldn't help in these cases, so nothing advises it.
#[test_case::test_case("", CONSTRUCT, true; "the construct's own message")]
#[test_case::test_case("[access]\nignore_from = [\"800\"]", 800, true; "an ignored bot")]
#[test_case::test_case("", 800, false; "a channel that isn't configured")]
fn a_drop_that_allow_from_would_not_change_is_not_reported(
    settings: &str,
    author: u64,
    configured: bool,
) {
    scenario(|| async move {
        let mut room = Room::open(settings).await;
        let mut message = room.post(1, &bot(author, "ticker"), "build 41 is green");
        if !configured {
            let other = NEXT_CHANNEL.fetch_add(1, Ordering::Relaxed);
            room.handler
                .state
                .write()
                .await
                .record_thread_parent(other, None);
            message["channel_id"] = json!(other.to_string());
        }
        let log = logged(async {
            assert!(room.deliver(&[&message]).await.is_empty());
        })
        .await;
        assert!(dropped_bot_lines(&log).is_empty(), "{log}");
    });
}

/// A bot outside `access.allow_from` posts and Juno replies to it. The host
/// hears Juno and who she is answering, but not what the bot said, whether her
/// reply arrives alone or in a batch (#1007).
#[test_case::test_case("require_mention = false", "thanks, ticker", false; "open channel")]
#[test_case::test_case("require_mention = true", "<@999> is that good?", false; "mention required")]
#[test_case::test_case("require_mention = false\nallow_from = [\"12\"]", "thanks, ticker", false; "bot outside the channel list")]
#[test_case::test_case("require_mention = false\n[access]\nignore_from = [\"13\"]", "thanks, ticker", false; "someone else ignored")]
#[test_case::test_case("require_mention = false", "thanks, ticker", true; "a slash command answer")]
fn a_reply_to_a_blocked_bot_arrives_without_the_bots_words(
    settings: &str,
    words: &str,
    answers_a_command: bool,
) {
    scenario(|| async move {
        let mut room = Room::open(settings).await;
        let juno = person(12, "juno");
        let mut root = room.post(1, &bot(800, "ticker"), "build 41 is green");
        if answers_a_command {
            root["webhook_id"] = json!("800");
            root["interaction_metadata"] = json!({
                "type": 2,
                "id": "700",
                "user": person(12, "juno"),
                "authorizing_integration_owners": {},
            });
        }
        let reply = room.reply(2, &juno, words, &root);
        let next = room.post(3, &juno, "<@999> and the next one?");

        // The answer itself takes the webhook path, which isn't under test, so
        // only the replies are sent. The reply still embeds it.
        let mut sent = vec![&root, &reply, &next];
        if answers_a_command {
            sent.remove(0);
        }
        let events = room.events(&sent).await;
        let [reply, next] = events.as_slice() else {
            panic!("only Juno's two messages arrive: {events:?}");
        };

        let alone = frame(reply, Vec::new());
        let meta = &alone["params"]["meta"];
        assert_eq!(alone["params"]["content"], words);
        assert_eq!(meta["reply_to_message_id"], "1");
        assert_eq!(meta["reply_to_user_id"], "800");
        assert_eq!(meta["reply_to_user"], "ticker");
        assert!(!alone.to_string().contains("build 41"), "{alone}");

        let deletion = NotificationEvent::MessageDelete {
            chat_id: reply.chat_id,
            message_id: MessageId::new(4),
            thread_parent_id: None,
        };
        for (other, format) in [
            (NotificationEvent::Message(next.clone()), "batch_v1"),
            (deletion, "events_v1"),
        ] {
            let batch = frame(reply, vec![other]);
            let content = batch["params"]["content"].as_str().unwrap();
            assert_eq!(batch["params"]["meta"]["format"], format);
            assert!(
                content.contains(&format!("|juno|L=1|>1|to=ticker\n{words}\n")),
                "{content}"
            );
            assert!(!batch.to_string().contains("build 41"), "{batch}");
        }
    });
}

/// A webhook or PluralKit message Dione has no record of admitting may have been
/// refused. Juno's reply to one arrives without its words (#1133).
#[test_case::test_case(""; "nobody ignored")]
#[test_case::test_case("[access]\nignore_from = [\"13\"]"; "someone else ignored")]
fn a_reply_to_an_unadmitted_webhook_arrives_without_its_words(access: &str) {
    scenario(|| async move {
        let settings = format!("require_mention = false\nallow_from = [\"12\"]\n{access}");
        let mut room = Room::open(&settings).await;
        let mut parent = room.post(1, &bot(800, "wren"), "I moved the bookshelf");
        parent["webhook_id"] = json!("800");
        let reply = room.reply(2, &person(12, "juno"), "where to?", &parent);

        let events = room.events(&[&reply]).await;
        let [reply] = events.as_slice() else {
            panic!("the reply arrives: {events:?}");
        };
        let alone = frame(reply, Vec::new());
        assert_eq!(alone["params"]["content"], "where to?");
        assert_eq!(alone["params"]["meta"]["reply_to_message_id"], "1");
        assert!(!alone.to_string().contains("bookshelf"), "{alone}");
    });
}

/// Replies to the construct's own messages and to an allowed bot's keep the
/// quoted text. The construct's bot is not on `access.allow_from`.
#[test_case::test_case(bot(CONSTRUCT, "construct"), true; "the construct")]
#[test_case::test_case(bot(CONSTRUCT, "construct"), false; "the construct in a direct message")]
#[test_case::test_case(bot(801, "librarian"), true; "an allowed bot")]
fn a_reply_to_the_construct_or_an_allowed_bot_keeps_the_quote(author: Value, in_guild: bool) {
    scenario(|| async move {
        let mut room =
            Room::open("require_mention = false\n[access]\nallow_from = [\"12\", \"801\"]").await;
        let mut parent = room.post(1, &author, "the east wall is free");
        let mut reply = room.reply(2, &person(12, "juno"), "the east wall it is", &parent);
        if !in_guild {
            for message in [&mut parent, &mut reply] {
                message.as_object_mut().unwrap().remove("guild_id");
            }
        }

        let events = room.events(&[&parent, &reply]).await;
        let reply = events.last().expect("the reply arrives");
        assert_eq!(reply.message_id, MessageId::new(2));
        assert_eq!(
            reply.reply_to_content_preview.as_deref(),
            Some("the east wall is free")
        );
    });
}

/// Discord sends each server with its channels and open threads on connecting.
#[test]
fn a_server_that_arrives_tells_which_channels_are_its_own() {
    scenario(|| async move {
        let room = Room::open("").await;
        let server = json!({
            "id": "8", "name": "elsewhere", "owner_id": "1",
            "verification_level": 0, "default_message_notifications": 0,
            "explicit_content_filter": 0, "roles": [], "emojis": [], "features": [],
            "mfa_level": 0, "system_channel_flags": 0, "premium_tier": 0,
            "preferred_locale": "en-US", "nsfw_level": 0, "stickers": [],
            "premium_progress_bar_enabled": false,
            "joined_at": "2026-01-01T00:00:00Z", "large": false, "member_count": 1,
            "voice_states": [], "members": [], "presences": [], "stage_instances": [],
            "guild_scheduled_events": [],
            "channels": [{"id": "700", "type": 0, "name": "hall"}],
            "threads": [{"id": "701", "type": 11, "name": "plans", "parent_id": "700"}],
        });
        let server = serde_json::from_value(server).unwrap();
        room.handler
            .guild_create(room.context.clone(), server, None)
            .await;

        let state = room.handler.state.read().await;
        for channel in [700, 701].map(ChannelId::new) {
            assert!(state.in_another_server(channel, GuildId::new(7)));
            assert!(!state.in_another_server(channel, GuildId::new(8)));
        }
        assert!(!state.in_another_server(ChannelId::new(702), GuildId::new(7)));
    });
}
