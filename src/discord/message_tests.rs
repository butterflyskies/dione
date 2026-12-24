//! Guild messages driven through the gateway's own entry point,
//! `EventHandler::message`, and judged by what reaches the host.

use super::{
    events::{Handler, NotificationEvent},
    observation::ObservationIngress,
    presence::SharedPresence,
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
        id::{MessageId, ShardId},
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
    /// Publishes a config with this channel and these `[[channels]]` settings.
    async fn open(channel_settings: &str) -> Self {
        let channel = NEXT_CHANNEL.fetch_add(1, Ordering::Relaxed);
        let directory = tempfile::tempdir().unwrap();
        let state_dir = camino::Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
        std::fs::write(
            state_dir.join("config.toml"),
            format!("[[channels]]\nid = \"{channel}\"\n{channel_settings}\n"),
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
        for message in messages {
            let message = serde_json::from_value((*message).clone()).unwrap();
            self.handler.message(self.context.clone(), message).await;
        }
        let mut delivered = Vec::new();
        while let Ok(event) = self.notifications.try_recv() {
            let NotificationEvent::Message(event) = event else {
                panic!("a create can only become a message notification");
            };
            delivered.push(event.message_id);
        }
        delivered
    }
}

fn person(id: u64, name: &str) -> Value {
    json!({ "id": id.to_string(), "username": name, "discriminator": "0" })
}

fn bot(id: u64, name: &str) -> Value {
    json!({ "id": id.to_string(), "username": name, "discriminator": "0", "bot": true })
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
