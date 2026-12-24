//! Forwarding and scheduling tests through the production delivery path.

use super::*;
use crate::{
    core::{
        MessageRef, ModuleInstanceId, ModuleSlotId, ProviderId,
        delivery::{Delivery, DeliveryKind},
    },
    harness::HarnessError,
    mcp::harness_wire::HarnessProtocol,
};
use futures_util::future::BoxFuture;
use serenity::model::id::MessageId;
use std::{io, sync::Mutex as StdMutex};

#[derive(Default)]
struct SinkState {
    attempts: usize,
    accepted: Vec<MessageId>,
}

struct FailSecondSend(Arc<StdMutex<SinkState>>);

impl HarnessProtocol for FailSecondSend {
    fn attention_policy(&self) -> AttentionPolicy {
        AttentionPolicy::Direct
    }

    fn deliver<'a>(&'a self, value: &'a Delivery) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            state.attempts += 1;
            if state.attempts == 2 {
                return Err(HarnessError::source(io::Error::other(
                    "injected second-send failure",
                )));
            }
            let DeliveryKind::Ordinary { first, rest } = value.kind() else {
                panic!("ordinary fixture");
            };
            assert!(rest.is_empty());
            state.accepted.push(MessageId::new(
                first.source().local().as_numeric().unwrap().get(),
            ));
            Ok(())
        })
    }

    fn invalidate_attention(&self, _source: MessageRef) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn capabilities(&self) -> Value {
        json!({})
    }
    fn tools(&self) -> Vec<crate::mcp::tool_registry::ToolDefinition> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        false
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async { None })
    }
}

fn sink() -> (HarnessConnection, Arc<StdMutex<SinkState>>) {
    let state = Arc::new(StdMutex::new(SinkState::default()));
    let connection = HarnessConnection::from_adapter(
        FailSecondSend(state.clone()),
        ProtocolOutput::new(tokio::io::sink()),
    );
    (connection, state)
}

/// The Discord module slot the fixtures schedule in.
pub(super) fn fixture_module() -> ModuleInstanceId {
    ModuleInstanceId::new(
        ProviderId::new("discord").unwrap(),
        ModuleSlotId::new("primary").unwrap(),
    )
}

/// Converts a fixture event as `forward_ordinary` does. Controls never reach
/// the buffer, so a control here is a fixture bug.
pub(super) fn ordinary(event: NotificationEvent) -> OrdinaryEvent {
    match convert(&fixture_module(), event).unwrap() {
        ConvertedEvent::Ordinary(event) => event,
        ConvertedEvent::Control(_) => panic!("controls never reach the buffer"),
    }
}

/// Offers a fixture event as `forward_ordinary` does with the given
/// evidence-marker setting.
fn offer_with_evidence(
    buffer: &mut DeliveryBuffer,
    event: NotificationEvent,
    delay: Duration,
    evidence: bool,
) -> BufferResult {
    let event = ordinary(event);
    let immediate = evidence && event.offers_evidence();
    buffer.buffer_event(event, delay, immediate)
}

/// Offers a fixture event with evidence markers enabled.
fn offer(buffer: &mut DeliveryBuffer, event: NotificationEvent, delay: Duration) -> BufferResult {
    offer_with_evidence(buffer, event, delay, true)
}

/// The text of a message or edit, as the host receives it.
fn text(event: &OrdinaryEvent) -> &str {
    match event {
        OrdinaryEvent::Message(message) => message.content().text(),
        OrdinaryEvent::MessageEdited(edit) => edit.content().text(),
        OrdinaryEvent::MessageDeleted { .. } | OrdinaryEvent::ReactionAdded { .. } => {
            panic!("text fixture")
        }
    }
}

/// The numeric Discord channel an event belongs to.
fn channel(event: &OrdinaryEvent) -> u64 {
    event
        .source()
        .conversation()
        .local()
        .as_numeric()
        .unwrap()
        .get()
}

fn evidence(id: MessageId) -> OrdinaryEvent {
    let NotificationEvent::Message(mut message) = super::tests::evidence_message_event(0) else {
        panic!("message fixture");
    };
    message.message_id = id;
    ordinary(NotificationEvent::Message(message))
}

fn ids(events: &[OrdinaryEvent]) -> Vec<MessageId> {
    events
        .iter()
        .map(|event| MessageId::new(event.source().local().as_numeric().unwrap().get()))
        .collect()
}

#[tokio::test]
async fn failed_fifo_send_retains_failed_event_and_unattempted_tail_for_retry() {
    let (sink, state) = sink();
    let mut buffer = DeliveryBuffer::new();
    let outcome = deliver_flushed(
        &sink,
        vec![
            evidence(MessageId::new(1)),
            evidence(MessageId::new(2)),
            evidence(MessageId::new(3)),
        ],
        None,
        true,
    )
    .await;
    assert!(outcome.error.is_some());
    assert_eq!(
        ids(&outcome.undelivered),
        [MessageId::new(2), MessageId::new(3)]
    );
    assert_eq!(state.lock().unwrap().accepted, [MessageId::new(1)]);
    buffer.requeue(outcome.undelivered);
    let events = buffer.flush_all();
    deliver_flushed(&sink, events, None, true)
        .await
        .into_result()
        .unwrap();
    assert_eq!(
        state.lock().unwrap().accepted,
        [MessageId::new(1), MessageId::new(2), MessageId::new(3)]
    );
    assert!(buffer.flush_all().is_empty());
}

// ── Golden host output of the live forwarding path ──────────────────────────

/// Records every delivery the forwarding path hands to its sink.
#[derive(Clone, Default)]
struct Recorder(Arc<StdMutex<Vec<Delivery>>>);

impl HarnessProtocol for Recorder {
    fn attention_policy(&self) -> AttentionPolicy {
        AttentionPolicy::Direct
    }

    fn deliver<'a>(&'a self, value: &'a Delivery) -> BoxFuture<'a, Result<(), HarnessError>> {
        self.0.lock().unwrap().push(value.clone());
        Box::pin(async { Ok(()) })
    }

    fn invalidate_attention(&self, _source: MessageRef) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
    fn capabilities(&self) -> Value {
        json!({})
    }
    fn tools(&self) -> Vec<crate::mcp::tool_registry::ToolDefinition> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        false
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async { None })
    }
}

fn golden_module() -> ModuleInstanceId {
    ModuleInstanceId::new(
        ProviderId::new("discord").unwrap(),
        ModuleSlotId::new("primary").unwrap(),
    )
}

fn golden_config(evidence: bool, timezone: Option<&str>) -> crate::config::LoadedConfig {
    let mut raw = crate::config::Config {
        timezone: timezone.map(str::to_owned),
        ..Default::default()
    };
    raw.delivery.delivery_delay_ms = 500;
    raw.delivery.evidence_markers_enabled = evidence;
    raw.channels.push(crate::config::ChannelConfig {
        id: "30".to_owned(),
        delivery_delay_ms: Some(0),
        ..Default::default()
    });
    crate::config::LoadedConfig::from_raw(raw)
}

fn golden_message(channel: u64, id: u64, content: &str) -> NotificationEvent {
    NotificationEvent::Message(crate::discord::events::MessageEvent {
        chat_id: serenity::model::id::ChannelId::new(channel),
        message_id: MessageId::new(id),
        user: format!("user-{id}"),
        user_id: serenity::model::id::UserId::new(300 + id),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: content.to_owned(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: crate::timestamp::Timestamp::parse("2026-01-01T12:00:00Z").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: None,
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    })
}

fn golden_reply_in_thread(channel: u64, id: u64) -> NotificationEvent {
    let NotificationEvent::Message(mut message) = golden_message(channel, id, "a threaded reply")
    else {
        unreachable!("golden_message builds a message")
    };
    message.thread_parent_id = Some(serenity::model::id::ChannelId::new(channel + 1000));
    message.reply_to_message_id = Some(MessageId::new(id - 1));
    message.reply_to_user_id = Some(serenity::model::id::UserId::new(300 + id - 1));
    message.reply_to_user = Some("replied-to".to_owned());
    message.reply_to_content_preview = Some("the earlier words".to_owned());
    NotificationEvent::Message(message)
}

fn golden_evidence(channel: u64, id: u64) -> NotificationEvent {
    golden_message(
        channel,
        id,
        &format!("claim-{id} [🔍=v1:AAAAAAAAAAw] [🔍=v1:AAAAAAAAACI]"),
    )
}

fn golden_edit(channel: u64, id: u64, content: &str) -> NotificationEvent {
    NotificationEvent::MessageEdit {
        chat_id: serenity::model::id::ChannelId::new(channel),
        message_id: MessageId::new(id),
        user: format!("user-{id}"),
        user_id: serenity::model::id::UserId::new(300 + id),
        sender_verified: true,
        new_content: content.to_owned(),
        timestamp: crate::timestamp::Timestamp::parse("2026-01-01T12:00:05Z").unwrap(),
        thread_parent_id: None,
        reply_to_message_id: None,
    }
}

fn golden_reaction(channel: u64, id: u64) -> NotificationEvent {
    NotificationEvent::Reaction {
        chat_id: serenity::model::id::ChannelId::new(channel),
        message_id: MessageId::new(id),
        user: "reactor".to_owned(),
        user_id: serenity::model::id::UserId::new(77),
        emoji: "👍".to_owned(),
        self_react: false,
    }
}

fn golden_delete(channel: u64, id: u64) -> NotificationEvent {
    NotificationEvent::MessageDelete {
        chat_id: serenity::model::id::ChannelId::new(channel),
        message_id: MessageId::new(id),
        thread_parent_id: None,
    }
}

fn golden_controls() -> Vec<NotificationEvent> {
    vec![
        NotificationEvent::Trace {
            level: tracing::Level::WARN,
            target: "golden".to_owned(),
            message: "a trace".to_owned(),
            fields: vec![("key".to_owned(), "value".to_owned())],
        },
        NotificationEvent::PermissionResponse {
            request_id: "request-1".to_owned(),
            granted: true,
        },
        NotificationEvent::Coordination(crate::coordination::CoordinationEvent::Done {
            message_id: MessageId::new(1),
            channel_id: serenity::model::id::ChannelId::new(10),
            bot_id: serenity::model::id::UserId::new(88),
            reply_message_id: MessageId::new(2),
        }),
        NotificationEvent::Coordination(crate::coordination::CoordinationEvent::Promoted {
            message_id: MessageId::new(3),
            channel_id: serenity::model::id::ChannelId::new(20),
        }),
        NotificationEvent::ConfigError {
            error: "bad toml".to_owned(),
        },
    ]
}

/// The forwarding seam the live loop uses for one received event.
async fn golden_forward(
    event: NotificationEvent,
    cfg: &crate::config::LoadedConfig,
    buffer: &mut DeliveryBuffer,
    sink: &HarnessConnection,
) {
    forward_ordinary(
        event,
        &golden_module(),
        cfg,
        buffer,
        &Arc::new(BellEvaluator::new()),
        sink,
    )
    .await
    .unwrap();
}

/// The flush seam the live loop uses when a deadline fires or at shutdown.
async fn golden_flush(
    events: Vec<OrdinaryEvent>,
    cfg: &crate::config::LoadedConfig,
    sink: &HarnessConnection,
) {
    let outcome =
        deliver_flushed(sink, events, cfg.tz, cfg.delivery.evidence_markers_enabled).await;
    assert!(outcome.undelivered.is_empty());
    outcome.into_result().unwrap();
}

async fn golden_host_line(
    connection: HarnessConnection,
    delivery: &Delivery,
    reader: tokio::io::DuplexStream,
) -> String {
    use tokio::io::AsyncBufReadExt;
    match connection.deliver(delivery).await {
        Ok(()) => {
            let mut lines = tokio::io::BufReader::new(reader).lines();
            lines.next_line().await.unwrap().unwrap()
        }
        Err(error) => format!("error: {error}"),
    }
}

/// Renders each recorded delivery as Claude, Oh My Pi, and Codex receive it.
async fn golden_render(deliveries: &[Delivery]) -> String {
    let mut out = String::new();
    for (index, delivery) in deliveries.iter().enumerate() {
        let (writer, reader) = tokio::io::duplex(1 << 20);
        let claude = golden_host_line(
            HarnessConnection::claude_with_output(ProtocolOutput::new(writer)),
            delivery,
            reader,
        )
        .await;
        let (writer, reader) = tokio::io::duplex(1 << 20);
        let omp = golden_host_line(
            HarnessConnection::oh_my_pi_with_output(ProtocolOutput::new(writer)),
            delivery,
            reader,
        )
        .await;
        let codex = match crate::codex::legacy_delivery::encode(
            delivery,
            &crate::codex::LegacyDiscordScope::new(golden_module()),
        ) {
            Ok(value) => value.to_string(),
            Err(error) => format!("error: {error}"),
        };
        out.push_str(&format!(
            "## delivery {index}\nclaude: {claude}\nomp: {omp}\ncodex: {codex}\n"
        ));
    }
    out
}

/// Pins the bytes each host sees from the live Discord forwarding path:
/// controls, immediate events with and without predecessors, evidence bursts,
/// deadline flushes, and the shutdown drain, with evidence on and off.
#[tokio::test(start_paused = true)]
async fn live_forwarding_path_host_output_is_pinned() {
    let recorder = Recorder::default();
    let sink =
        HarnessConnection::from_adapter(recorder.clone(), ProtocolOutput::new(tokio::io::sink()));
    let mut buffer = DeliveryBuffer::new();

    let cfg = golden_config(true, Some("America/Los_Angeles"));
    golden_forward(
        golden_message(10, 1, "first in ten"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    golden_forward(golden_edit(10, 1, "first edited"), &cfg, &mut buffer, &sink).await;
    golden_forward(golden_reaction(20, 2), &cfg, &mut buffer, &sink).await;
    for control in golden_controls() {
        golden_forward(control, &cfg, &mut buffer, &sink).await;
    }
    golden_forward(golden_evidence(10, 4), &cfg, &mut buffer, &sink).await;
    golden_forward(golden_delete(20, 2), &cfg, &mut buffer, &sink).await;
    golden_forward(
        golden_message(30, 5, "zero delay"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    golden_forward(golden_reply_in_thread(40, 7), &cfg, &mut buffer, &sink).await;
    for id in 10..15 {
        golden_forward(golden_evidence(50, id), &cfg, &mut buffer, &sink).await;
    }
    golden_forward(
        golden_message(50, 15, "after the burst"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    tokio::time::advance(Duration::from_millis(500)).await;
    let due = buffer.flush_ready(tokio::time::Instant::now());
    golden_flush(due, &cfg, &sink).await;
    golden_forward(
        golden_message(80, 30, "coalesced one"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    golden_forward(
        golden_edit(80, 30, "coalesced edit"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    golden_forward(
        golden_message(90, 31, "other room"),
        &cfg,
        &mut buffer,
        &sink,
    )
    .await;
    tokio::time::advance(Duration::from_millis(500)).await;
    let due = buffer.flush_ready(tokio::time::Instant::now());
    golden_flush(due, &cfg, &sink).await;

    let cfg = golden_config(false, None);
    golden_forward(golden_message(60, 20, "plain"), &cfg, &mut buffer, &sink).await;
    golden_forward(golden_evidence(60, 21), &cfg, &mut buffer, &sink).await;
    golden_forward(golden_reaction(70, 22), &cfg, &mut buffer, &sink).await;
    let remaining = buffer.flush_all();
    golden_flush(remaining, &cfg, &sink).await;

    let deliveries = recorder.0.lock().unwrap().clone();
    insta::assert_snapshot!(golden_render(&deliveries).await);
}

/// Buffer tests moved from the removed Discord scheduling facade.
mod buffer {
    use super::*;
    use crate::{
        core::{ConversationId, ConversationRef},
        delivery_buffer::{BufferResult, IMMEDIATE_BURST_LIMIT},
        discord::events::MessageEvent,
        timestamp::Timestamp,
    };
    use serenity::model::id::{ChannelId, MessageId, UserId};
    use tokio::time::Instant;

    fn msg_event(chat_id: ChannelId) -> NotificationEvent {
        NotificationEvent::Message(MessageEvent {
            chat_id,
            message_id: MessageId::new(1),
            user: "alice".to_string(),
            user_id: UserId::new(100),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        })
    }

    fn reaction_event(chat_id: ChannelId) -> NotificationEvent {
        NotificationEvent::Reaction {
            chat_id,
            message_id: MessageId::new(1),
            user: "bob".to_string(),
            user_id: UserId::new(200),
            emoji: "👍".to_string(),
            self_react: false,
        }
    }

    fn evidence_event(chat_id: ChannelId, label: &str) -> NotificationEvent {
        let mut event = msg_event(chat_id);
        let NotificationEvent::Message(message) = &mut event else {
            panic!("message fixture");
        };
        message.content = format!("{label} [🔍=v1:AAAAAAAAAAw]");
        event
    }

    fn trace_event() -> NotificationEvent {
        NotificationEvent::Trace {
            level: tracing::Level::INFO,
            target: "test".to_string(),
            message: "trace msg".to_string(),
            fields: vec![],
        }
    }

    #[test]
    fn discord_items_keep_the_module_scope_attached_to_their_channel() {
        let first = ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("first").unwrap(),
        );
        let second = ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("second").unwrap(),
        );
        let scoped =
            |module: &ModuleInstanceId| match convert(module, msg_event(ChannelId::new(42)))
                .unwrap()
            {
                ConvertedEvent::Ordinary(event) => event,
                ConvertedEvent::Control(_) => panic!("message fixture"),
            };
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            buffer.buffer_event(scoped(&first), Duration::from_secs(5), false),
            BufferResult::Buffered
        ));
        assert!(matches!(
            buffer.buffer_event(scoped(&second), Duration::ZERO, false),
            BufferResult::Immediate { ref preceding, .. } if preceding.is_empty()
        ));
        let drained = buffer.flush_all();
        assert_eq!(drained.len(), 1);
        assert_eq!(
            drained[0].source().conversation(),
            &ConversationRef::new(first, ConversationId::numeric(ChannelId::new(42).into()))
        );
    }

    #[test]
    fn rejected_deadline_returns_the_original_discord_event() {
        let mut buffer = DeliveryBuffer::new();
        let BufferResult::Rejected { event, error } =
            offer(&mut buffer, msg_event(ChannelId::new(42)), Duration::MAX)
        else {
            panic!("an unrepresentable deadline must be rejected");
        };
        assert_eq!(error.delay, Duration::MAX);
        let OrdinaryEvent::Message(message) = &*event else {
            panic!("the original message must be retained");
        };
        assert_eq!(channel(&event), 42);
        assert_eq!(message.source().local().as_numeric().unwrap().get(), 1);
        assert_eq!(message.content().text(), "hello");
        assert!(buffer.next_flush_deadline().is_none());
        assert!(buffer.flush_all().is_empty());
        assert!(matches!(
            buffer.buffer_event(*event, Duration::from_secs(1), false),
            BufferResult::Buffered
        ));
    }

    #[test]
    fn evidence_bearing_message_bypasses_delayed_coalescing() {
        let mut event = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut event else {
            panic!("message fixture");
        };
        message.content = "claim [🔍=v1:AAAAAAAAAAw]".to_string();
        let mut buffer = DeliveryBuffer::new();

        assert!(matches!(
            offer(&mut buffer, event, Duration::from_millis(500)),
            BufferResult::Immediate { ref preceding, .. } if preceding.is_empty()
        ));
        assert!(buffer.flush_all().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn evidence_immediate_budget_buffers_overflow_in_fifo_order() {
        let mut buffer = DeliveryBuffer::new();
        for index in 0..IMMEDIATE_BURST_LIMIT {
            assert!(matches!(
                offer(&mut buffer, evidence_event(ChannelId::new(42), &format!("burst-{index}")), Duration::from_millis(500)),
                BufferResult::Immediate { ref preceding, .. } if preceding.is_empty()
            ));
        }

        assert!(matches!(
            offer(
                &mut buffer,
                evidence_event(ChannelId::new(42), "overflow-1"),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));
        assert!(matches!(
            offer(
                &mut buffer,
                evidence_event(ChannelId::new(42), "overflow-2"),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));

        let flushed = buffer.flush_all();
        let contents: Vec<&str> = flushed.iter().map(text).collect();
        assert_eq!(
            contents,
            [
                "overflow-1 [🔍=v1:AAAAAAAAAAw]",
                "overflow-2 [🔍=v1:AAAAAAAAAAw]",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn evidence_immediate_budget_recovers_and_flushes_buffered_predecessor() {
        let mut buffer = DeliveryBuffer::new();
        for index in 0..IMMEDIATE_BURST_LIMIT {
            assert!(matches!(
                offer(&mut buffer, evidence_event(ChannelId::new(42), &format!("burst-{index}")), Duration::from_millis(500)),
                BufferResult::Immediate { ref preceding, .. } if preceding.is_empty()
            ));
        }
        assert!(matches!(
            offer(
                &mut buffer,
                evidence_event(ChannelId::new(42), "overflow"),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));

        tokio::time::advance(Duration::from_secs(1)).await;
        let BufferResult::Immediate { preceding, event } = offer(
            &mut buffer,
            evidence_event(ChannelId::new(42), "recovered"),
            Duration::from_millis(500),
        ) else {
            panic!("recovered budget must preserve FIFO before immediate delivery");
        };
        assert_eq!(preceding.len(), 1);
        assert!(text(&preceding[0]).starts_with("overflow "));
        assert!(text(&event).starts_with("recovered "));
    }

    #[test]
    fn evidence_message_flushes_older_same_channel_events_first() {
        let mut buffer = DeliveryBuffer::new();
        let mut older = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut older else {
            panic!("message fixture");
        };
        message.content = "older".to_string();
        assert!(matches!(
            offer(&mut buffer, older, Duration::from_millis(500)),
            BufferResult::Buffered
        ));

        let mut evidence = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut evidence else {
            panic!("message fixture");
        };
        message.content = "claim [🔍=v1:AAAAAAAAAAw]".to_string();
        let BufferResult::Immediate { preceding, event } =
            offer(&mut buffer, evidence, Duration::from_millis(500))
        else {
            panic!("evidence event must flush its predecessors");
        };

        assert_eq!(preceding.len(), 1);
        assert_eq!(text(&preceding[0]), "older");
        assert!(event.offers_evidence());
        assert!(buffer.flush_all().is_empty());
    }

    #[test]
    fn disabled_evidence_marker_uses_ordinary_buffering() {
        let mut buffer = DeliveryBuffer::new();
        let mut event = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut event else {
            panic!("message fixture");
        };
        message.content = "claim [🔍=v1:AAAAAAAAAAw]".to_string();

        assert!(matches!(
            offer_with_evidence(&mut buffer, event, Duration::from_millis(500), false),
            BufferResult::Buffered
        ));
    }

    #[test]
    fn evidence_message_flushes_predecessors_after_delay_changes_to_zero() {
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            offer(
                &mut buffer,
                msg_event(ChannelId::new(42)),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));
        let mut evidence = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut evidence else {
            panic!("message fixture");
        };
        message.content = "claim [🔍=v1:AAAAAAAAAAw]".to_string();

        let BufferResult::Immediate { preceding, .. } =
            offer(&mut buffer, evidence, Duration::from_millis(0))
        else {
            panic!("configuration change must not reorder the channel");
        };
        assert_eq!(preceding.len(), 1);
    }

    #[test]
    fn ordinary_message_flushes_predecessors_after_delay_changes_to_zero() {
        let mut buffer = DeliveryBuffer::new();
        let mut older = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut older else {
            panic!("message fixture");
        };
        message.content = "older".to_string();
        assert!(matches!(
            offer(&mut buffer, older, Duration::from_millis(500)),
            BufferResult::Buffered
        ));

        let mut current = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut current else {
            panic!("message fixture");
        };
        message.content = "current".to_string();
        let BufferResult::Immediate { preceding, event } =
            offer(&mut buffer, current, Duration::from_millis(0))
        else {
            panic!("configuration change must preserve ordinary message FIFO");
        };

        assert_eq!(preceding.len(), 1);
        assert!(matches!(preceding[0], OrdinaryEvent::Message(_)));
        assert!(matches!(*event, OrdinaryEvent::Message(_)));
        assert_eq!(text(&preceding[0]), "older");
        assert_eq!(text(&event), "current");
        assert!(buffer.flush_all().is_empty());
    }

    #[test]
    fn ordinary_edit_flushes_predecessors_after_delay_changes_to_zero() {
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            offer(
                &mut buffer,
                msg_event(ChannelId::new(42)),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));
        let edit = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(42),
            message_id: MessageId::new(1),
            user: "alice".to_string(),
            user_id: UserId::new(100),
            sender_verified: true,
            new_content: "edited".to_string(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };

        let BufferResult::Immediate { preceding, event } =
            offer(&mut buffer, edit, Duration::from_millis(0))
        else {
            panic!("configuration change must preserve ordinary edit FIFO");
        };

        assert_eq!(preceding.len(), 1);
        assert!(matches!(preceding[0], OrdinaryEvent::Message(_)));
        assert!(matches!(*event, OrdinaryEvent::MessageEdited(_)));
        assert!(buffer.flush_all().is_empty());
    }

    #[test]
    fn malformed_marker_remains_eligible_for_coalescing() {
        let mut event = msg_event(ChannelId::new(42));
        let NotificationEvent::Message(message) = &mut event else {
            panic!("message fixture");
        };
        message.content = "claim [🔍=v1:short]".to_string();
        let mut buffer = DeliveryBuffer::new();

        assert!(matches!(
            offer(&mut buffer, event, Duration::from_millis(500)),
            BufferResult::Buffered
        ));
    }

    #[test]
    fn edit_coalescing_tracks_only_the_marker_in_current_content() {
        let edit = |new_content: &str| NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(42),
            message_id: MessageId::new(1),
            user: "alice".to_string(),
            user_id: UserId::new(100),
            sender_verified: true,
            new_content: new_content.to_string(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };
        let mut buffer = DeliveryBuffer::new();

        assert!(matches!(
            offer(&mut buffer, edit("edited [🔍=v1:AAAAAAAAAAw]"), Duration::from_millis(500)),
            BufferResult::Immediate { ref preceding, .. } if preceding.is_empty()
        ));
        assert!(matches!(
            offer(&mut buffer, edit("edited"), Duration::from_millis(500)),
            BufferResult::Buffered
        ));
    }

    #[test]
    fn evidence_edit_flushes_older_same_channel_events_first() {
        let mut buffer = DeliveryBuffer::new();
        assert!(matches!(
            offer(
                &mut buffer,
                msg_event(ChannelId::new(42)),
                Duration::from_millis(500)
            ),
            BufferResult::Buffered
        ));
        let evidence_edit = NotificationEvent::MessageEdit {
            chat_id: ChannelId::new(42),
            message_id: MessageId::new(1),
            user: "alice".to_string(),
            user_id: UserId::new(100),
            sender_verified: true,
            new_content: "edited [🔍=v1:AAAAAAAAAAw]".to_string(),
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        };

        let BufferResult::Immediate { preceding, event } =
            offer(&mut buffer, evidence_edit, Duration::from_millis(500))
        else {
            panic!("evidence edit must flush its predecessors");
        };
        assert_eq!(preceding.len(), 1);
        assert!(matches!(preceding[0], OrdinaryEvent::Message(_)));
        assert!(matches!(*event, OrdinaryEvent::MessageEdited(_)));
    }

    #[test]
    fn immediate_passthrough_when_delay_zero() {
        let mut buf = DeliveryBuffer::new();
        let event = msg_event(ChannelId::new(1));
        let result = offer(&mut buf, event, Duration::from_millis(0));
        assert!(
            matches!(result, BufferResult::Immediate { ref preceding, .. } if preceding.is_empty())
        );
        assert!(buf.next_flush_deadline().is_none());
    }

    #[tokio::test]
    async fn non_channel_events_always_immediate() {
        let recorder = Recorder::default();
        let sink = HarnessConnection::from_adapter(
            recorder.clone(),
            ProtocolOutput::new(tokio::io::sink()),
        );
        let mut raw = crate::config::Config::default();
        raw.delivery.delivery_delay_ms = 1000;
        let config = crate::config::LoadedConfig::from_raw(raw);
        let mut buf = DeliveryBuffer::new();

        // Trace event with a delay — should still pass through (not a channel event).
        forward_ordinary(
            trace_event(),
            &fixture_module(),
            &config,
            &mut buf,
            &Arc::new(BellEvaluator::new()),
            &sink,
        )
        .await
        .unwrap();
        let delivered = recorder.0.lock().unwrap();
        assert!(matches!(
            delivered[..],
            [ref delivery] if matches!(delivery.kind(), DeliveryKind::Control(_))
        ));
        assert!(buf.next_flush_deadline().is_none());
    }

    #[test]
    fn reaction_buffered_when_delay_positive() {
        let mut buf = DeliveryBuffer::new();

        // Reaction with a delay — should be buffered (it's a channel event).
        let result = offer(
            &mut buf,
            reaction_event(ChannelId::new(1)),
            Duration::from_millis(1000),
        );
        assert!(matches!(result, BufferResult::Buffered));
        assert!(buf.next_flush_deadline().is_some());
    }

    #[test]
    fn reaction_immediate_when_no_delay() {
        let mut buf = DeliveryBuffer::new();

        // Reaction with no delay — passes through immediately.
        let result = offer(
            &mut buf,
            reaction_event(ChannelId::new(1)),
            Duration::from_millis(0),
        );
        assert!(
            matches!(result, BufferResult::Immediate { ref preceding, .. } if preceding.is_empty())
        );
    }

    #[test]
    fn message_events_buffered_when_delay_positive() {
        let mut buf = DeliveryBuffer::new();
        let result = offer(
            &mut buf,
            msg_event(ChannelId::new(1)),
            Duration::from_millis(500),
        );
        assert!(matches!(result, BufferResult::Buffered));
        assert!(buf.next_flush_deadline().is_some());
    }

    #[test]
    fn flush_ready_drains_expired_channels() {
        let mut buf = DeliveryBuffer::new();

        // Buffer two messages for the same channel.
        assert!(matches!(
            offer(
                &mut buf,
                msg_event(ChannelId::new(1)),
                Duration::from_millis(100)
            ),
            BufferResult::Buffered
        ));
        assert!(matches!(
            offer(
                &mut buf,
                msg_event(ChannelId::new(1)),
                Duration::from_millis(100)
            ),
            BufferResult::Buffered
        ));

        // Before deadline: nothing flushed.
        let now = Instant::now();
        let flushed = buf.flush_ready(now);
        assert!(flushed.is_empty(), "should not flush before deadline");

        // After deadline: both messages flushed.
        let later = now + tokio::time::Duration::from_millis(200);
        let flushed = buf.flush_ready(later);
        assert_eq!(flushed.len(), 2, "should flush both buffered messages");
        assert!(buf.next_flush_deadline().is_none());
    }

    #[test]
    fn multiple_channels_flush_independently() {
        let mut buf = DeliveryBuffer::new();

        // Channel 1 has a short delay.
        assert!(matches!(
            offer(
                &mut buf,
                msg_event(ChannelId::new(1)),
                Duration::from_millis(50)
            ),
            BufferResult::Buffered
        ));
        // Channel 2 has a longer delay.
        let ch2_event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(2),
            message_id: MessageId::new(2),
            user: "carol".to_string(),
            user_id: UserId::new(300),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "world".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });
        assert!(matches!(
            offer(&mut buf, ch2_event, Duration::from_millis(500)),
            BufferResult::Buffered
        ));

        // After 100ms: ch1 should flush, ch2 should not.
        let now = Instant::now() + tokio::time::Duration::from_millis(100);
        let flushed = buf.flush_ready(now);
        assert_eq!(flushed.len(), 1);
        // ch2 still pending.
        assert!(buf.next_flush_deadline().is_some());
    }

    #[test]
    fn empty_buffer_has_no_deadline() {
        let buf = DeliveryBuffer::new();
        assert!(buf.next_flush_deadline().is_none());
    }

    #[test]
    fn flush_resets_for_new_events() {
        let mut buf = DeliveryBuffer::new();

        // Buffer and flush.
        assert!(matches!(
            offer(
                &mut buf,
                msg_event(ChannelId::new(1)),
                Duration::from_millis(50)
            ),
            BufferResult::Buffered
        ));
        let later = Instant::now() + tokio::time::Duration::from_millis(100);
        let flushed = buf.flush_ready(later);
        assert_eq!(flushed.len(), 1);

        // Buffer again — new deadline should be set.
        assert!(matches!(
            offer(
                &mut buf,
                msg_event(ChannelId::new(1)),
                Duration::from_millis(50)
            ),
            BufferResult::Buffered
        ));
        assert!(buf.next_flush_deadline().is_some());
    }
}

/// Buffer property tests moved from the removed Discord scheduling facade.
mod buffer_proptests {
    use super::*;
    use crate::{
        delivery_buffer::BufferResult, discord::events::MessageEvent, timestamp::Timestamp,
    };
    use proptest::prelude::*;
    use serenity::model::id::{ChannelId, MessageId, UserId};
    use tokio::time::Instant;

    /// Strategy: pick a channel ID from a small set.
    fn channel_id_strategy() -> impl Strategy<Value = ChannelId> {
        prop_oneof![Just(1u64), Just(2u64), Just(3u64)].prop_map(ChannelId::new)
    }

    /// Strategy: pick a delay value.
    fn delay_strategy() -> impl Strategy<Value = Duration> {
        prop_oneof![Just(0u64), Just(50), Just(100), Just(500)].prop_map(Duration::from_millis)
    }

    /// Strategy: optional reply-to message ID.
    fn reply_to_strategy() -> impl Strategy<Value = Option<MessageId>> {
        prop_oneof![Just(None), Just(Some(MessageId::new(42)))]
    }

    /// Operation in a random buffer/flush sequence.
    #[derive(Debug, Clone)]
    enum Op {
        /// Buffer a channel event with the given delay.
        Buffer { event_idx: usize, delay: Duration },
        /// Flush ready events (advance time past all current deadlines).
        FlushReady,
    }

    /// Strategy: generate a sequence of operations.
    fn ops_strategy() -> impl Strategy<Value = Vec<Op>> {
        let op = prop_oneof![
            (0..20usize, delay_strategy())
                .prop_map(|(event_idx, delay)| Op::Buffer { event_idx, delay }),
            Just(Op::FlushReady),
        ];
        proptest::collection::vec(op, 1..50)
    }

    proptest! {
        /// No silent drops: every buffered event eventually comes out of
        /// flush_ready or flush_all.
        #[test]
        fn no_silent_drops(ops in ops_strategy()) {
            let mut buf = DeliveryBuffer::new();
            let far_future = Instant::now() + tokio::time::Duration::from_secs(3600);

            // Pre-generate events (indexed by event_idx % pool_size).
            let pool_size = 20;
            let events: Vec<NotificationEvent> = (0..pool_size)
                .map(|i| NotificationEvent::Message(MessageEvent {
                    chat_id: ChannelId::new(u64::try_from(i % 3 + 1).unwrap()),
                    message_id: MessageId::new(1),
                    user: "user".to_string(),
                    user_id: UserId::new(100),
                    author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
                    content: format!("evt-{i}"),
                    targeting: crate::discord::events::MessageTargeting::Ambient,
                    timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
                    attachments: vec![],
                    embeds: Default::default(),
                    is_voice_message: false,
                    thread_parent_id: None,
                    thread_starter_message_id: None,
                    reply_to_message_id: if i % 2 == 0 {
                        None
                    } else {
                        Some(MessageId::new(42))
                    },
                    reply_to_user_id: None,
                    reply_to_user: None,
                    reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
                }))
                .collect();

            let mut total_buffered = 0usize;
            let mut total_immediate = 0usize;
            let mut total_flushed = 0usize;

            for op in &ops {
                match op {
                    Op::Buffer { event_idx, delay } => {
                        let event = events[event_idx % pool_size].clone();
                        match offer(&mut buf, event, *delay) {
                            BufferResult::Immediate { preceding, .. } => {
                                total_flushed += preceding.len();
                                total_immediate += 1;
                            }
                            BufferResult::Buffered => total_buffered += 1,
                            BufferResult::Rejected { error, .. } => panic!("valid fixture delay rejected: {error}"),
                        }
                    }
                    Op::FlushReady => {
                        let flushed = buf.flush_ready(far_future);
                        total_flushed += flushed.len();
                    }
                }
            }

            // Drain remaining.
            let remaining = buf.flush_all();
            total_flushed += remaining.len();

            // Every event that went in must come out.
            let total_in = total_buffered + total_immediate;
            let total_out = total_flushed + total_immediate;
            prop_assert_eq!(
                total_in, total_out,
                "total_in ({}) != total_out ({}): \
                 buffered={}, flushed={}, immediate={}",
                total_in, total_out, total_buffered, total_flushed, total_immediate
            );
        }

        /// Intra-channel FIFO: events buffered for the same channel come out
        /// in the order they went in.
        #[test]
        fn intra_channel_fifo(
            channel in channel_id_strategy(),
            count in 2..20usize,
            delay in delay_strategy().prop_filter("need positive delay", |d| !d.is_zero()),
            reply_to in reply_to_strategy(),
        ) {
            let mut buf = DeliveryBuffer::new();

            // Buffer `count` events for the same channel.
            for i in 0..count {
                let event = NotificationEvent::Message(MessageEvent {
                    chat_id: channel,
                    message_id: MessageId::new(1),
                    user: "user".to_string(),
                    user_id: UserId::new(100),
                    author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
                    content: format!("order-{i}"),
                    targeting: crate::discord::events::MessageTargeting::Ambient,
                    timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
                    attachments: vec![],
                    embeds: Default::default(),
                    is_voice_message: false,
                    thread_parent_id: None,
                    thread_starter_message_id: None,
                    reply_to_message_id: reply_to,
                    reply_to_user_id: None,
                    reply_to_user: None,
                    reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
                });
                let result = offer(&mut buf, event, delay);
                prop_assert!(matches!(result, BufferResult::Buffered));
            }

            // Flush everything.
            let far_future = Instant::now() + tokio::time::Duration::from_secs(3600);
            let flushed = buf.flush_ready(far_future);

            prop_assert_eq!(flushed.len(), count);

            // Verify order.
            for (i, event) in flushed.iter().enumerate() {
                let content = text(event);
                prop_assert_eq!(content, format!("order-{i}"));
            }
        }

        /// flush_all drains everything: after any sequence of operations,
        /// flush_all returns all remaining events and leaves the buffer empty.
        #[test]
        fn flush_all_drains_everything(ops in ops_strategy()) {
            let mut buf = DeliveryBuffer::new();
            let far_future = Instant::now() + tokio::time::Duration::from_secs(3600);

            let pool_size = 20;
            let events: Vec<NotificationEvent> = (0..pool_size)
                .map(|i| NotificationEvent::Message(MessageEvent {
                    chat_id: ChannelId::new(u64::try_from(i % 3 + 1).unwrap()),
                    message_id: MessageId::new(1),
                    user: "user".to_string(),
                    user_id: UserId::new(100),
                    author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
                    content: format!("evt-{i}"),
                    targeting: crate::discord::events::MessageTargeting::Ambient,
                    timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
                    attachments: vec![],
                    embeds: Default::default(),
                    is_voice_message: false,
                    thread_parent_id: None,
                    thread_starter_message_id: None,
                    reply_to_message_id: if i % 2 == 0 {
                        None
                    } else {
                        Some(MessageId::new(42))
                    },
                    reply_to_user_id: None,
                    reply_to_user: None,
                    reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
                }))
                .collect();

            let mut total_buffered = 0usize;
            let mut total_flushed_ready = 0usize;

            for op in &ops {
                match op {
                    Op::Buffer { event_idx, delay } => {
                        let event = events[event_idx % pool_size].clone();
                        match offer(&mut buf, event, *delay) {
                            BufferResult::Immediate { preceding, .. } => {
                                total_flushed_ready += preceding.len();
                            }
                            BufferResult::Buffered => total_buffered += 1,
                            BufferResult::Rejected { error, .. } => panic!("valid fixture delay rejected: {error}"),
                        }
                    }
                    Op::FlushReady => {
                        let flushed = buf.flush_ready(far_future);
                        total_flushed_ready += flushed.len();
                    }
                }
            }

            // flush_all must return exactly the remaining buffered events.
            let remaining = buf.flush_all();
            let total_out = total_flushed_ready + remaining.len();
            prop_assert_eq!(total_buffered, total_out);

            // Buffer must be completely empty after flush_all.
            prop_assert!(buf.next_flush_deadline().is_none(), "buffer must be empty after flush_all");
            prop_assert!(buf.flush_all().is_empty(), "second flush_all must return nothing");
        }
    }
}

/// Pipeline tests moved from tests/delivery_pipeline.rs: event, rate limiter,
/// delivery buffer, and notification output, through crate-private types.
mod pipeline {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config, DeliveryConfig, LoadedConfig},
        core::{delivery::Delivery, events::OrdinaryEvent},
        delivery_buffer::BufferResult,
        discord::{
            delivery::{ConvertedEvent, convert},
            events::{MessageEvent, NotificationEvent},
        },
        rate_limiter::{
            ChannelRef, OverflowPolicy, ParticipantId, RateLimitConfig, RateLimitDecision,
            RateLimiter, ScopeConfig,
        },
        timestamp::Timestamp,
    };
    use serenity::model::id::{ChannelId, MessageId, UserId};
    use std::{collections::HashMap, time::Instant};

    fn msg_event(chat_id: ChannelId, user_id: UserId, content: &str) -> NotificationEvent {
        msg_event_with_id(chat_id, user_id, MessageId::new(1), content)
    }

    fn msg_event_with_id(
        chat_id: ChannelId,
        user_id: UserId,
        msg_id: MessageId,
        content: &str,
    ) -> NotificationEvent {
        NotificationEvent::Message(MessageEvent {
            chat_id,
            message_id: msg_id,
            user: format!("user-{user_id}"),
            user_id,
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: content.to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-01-01T00:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: None,
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        })
    }

    fn reaction_event(chat_id: ChannelId, user_id: UserId) -> NotificationEvent {
        NotificationEvent::Reaction {
            chat_id,
            message_id: MessageId::new(1),
            user: format!("user-{user_id}"),
            user_id,
            emoji: "👍".to_string(),
            self_react: false,
        }
    }

    fn trace_event() -> NotificationEvent {
        NotificationEvent::Trace {
            level: tracing::Level::INFO,
            target: "test".to_string(),
            message: "test trace".to_string(),
            fields: vec![],
        }
    }

    fn permission_event() -> NotificationEvent {
        NotificationEvent::PermissionResponse {
            request_id: "req-1".to_string(),
            granted: true,
        }
    }

    fn config_error_event() -> NotificationEvent {
        NotificationEvent::ConfigError {
            error: "bad toml".to_string(),
        }
    }

    fn edit_event(chat_id: ChannelId, user_id: UserId) -> NotificationEvent {
        NotificationEvent::MessageEdit {
            chat_id,
            message_id: MessageId::new(1),
            user: format!("user-{user_id}"),
            user_id,
            sender_verified: true,
            new_content: "edited content".to_string(),
            timestamp: Timestamp::parse("2026-01-01T00:00:01Z").unwrap(),
            thread_parent_id: None,
            reply_to_message_id: None,
        }
    }

    fn delete_event(chat_id: ChannelId) -> NotificationEvent {
        NotificationEvent::MessageDelete {
            chat_id,
            message_id: MessageId::new(1),
            thread_parent_id: None,
        }
    }

    /// Create a rate limiter with a small token budget for testing.
    fn make_limiter(enabled: bool, max_tokens: u32) -> RateLimiter {
        RateLimiter::new(RateLimitConfig {
            enabled,
            default: ScopeConfig {
                max_tokens,
                window: Duration::from_secs(3600),
                cooldown: Duration::from_secs(3600),
                overflow: OverflowPolicy::Drop { notify: true },
            },
            classes: Vec::new(),
            individuals: HashMap::new(),
            channels: HashMap::new(),
        })
    }

    /// Simulates the forwarding steps for one event: the rate-limit check for a
    /// new message, conversion, then the buffer offer.
    ///
    /// Returns the offered event when it would be forwarded at once, and `None`
    /// when it was rate-limited (dropped) or buffered.
    fn pipeline_step(
        event: NotificationEvent,
        rate_limiter: &mut RateLimiter,
        delivery_buffer: &mut DeliveryBuffer,
        delay: Duration,
        now: Instant,
    ) -> Option<NotificationEvent> {
        // Rate-limit check for message events only.
        if let NotificationEvent::Message(MessageEvent {
            ref user_id,
            ref chat_id,
            ..
        }) = event
        {
            let user_id_str = user_id.get().to_string();
            let chat_id_str = chat_id.get().to_string();
            let sender = ParticipantId::new(&user_id_str);
            let channel = ChannelRef::new(&chat_id_str);
            match rate_limiter.check_message(&sender, &channel, &[], now) {
                RateLimitDecision::Allowed { .. } => {}
                RateLimitDecision::Denied { .. } => return None,
            }
        }

        // Controls never wait; channel events coalesce per conversation.
        let offered = event.clone();
        let ConvertedEvent::Ordinary(event) = convert(&fixture_module(), event).unwrap() else {
            return Some(offered);
        };
        let immediate = event.offers_evidence();
        match delivery_buffer.buffer_event(event, delay, immediate) {
            BufferResult::Immediate { preceding, .. } => {
                assert!(
                    preceding.is_empty(),
                    "pipeline fixture did not expect buffered predecessors"
                );
                Some(offered)
            }
            BufferResult::Buffered => None,
            BufferResult::Rejected { error, .. } => panic!("valid fixture delay rejected: {error}"),
        }
    }

    /// The ordinary event a loop output carries; a control here is a test failure.
    fn ordinary_output(event: &ConvertedEvent) -> &OrdinaryEvent {
        match event {
            ConvertedEvent::Ordinary(event) => event,
            ConvertedEvent::Control(_) => panic!("expected an ordinary event"),
        }
    }

    /// The legacy notification one ordinary event becomes when delivered alone.
    fn notification(event: OrdinaryEvent) -> Value {
        crate::codex::legacy_delivery::encode(
            &Delivery::single(event, presentation(None, true)),
            &crate::codex::LegacyDiscordScope::new(fixture_module()),
        )
        .unwrap()
    }

    /// The legacy notification a flushed batch becomes.
    fn batch_notification(events: Vec<OrdinaryEvent>) -> Value {
        let mut events = events.into_iter();
        let first = events.next().expect("a flush is never empty");
        crate::codex::legacy_delivery::encode(
            &Delivery::batch(first, events.collect(), presentation(None, true)),
            &crate::codex::LegacyDiscordScope::new(fixture_module()),
        )
        .unwrap()
    }

    // ── Async integration tests (tokio::select loop) ──────────────────────────

    /// Run the notification forwarding loop (mirrors the logic in server.rs
    /// notif_task) using real channels and deterministic time.
    ///
    /// Returns the collected output events.
    async fn run_notif_loop(
        mut rx: tokio::sync::mpsc::Receiver<NotificationEvent>,
        cancel: tokio_util::sync::CancellationToken,
        delay_fn: impl Fn(&NotificationEvent) -> Duration + Send + 'static,
    ) -> Vec<ConvertedEvent> {
        let mut delivery_buffer = DeliveryBuffer::new();
        let (output_tx, mut output_rx) = tokio::sync::mpsc::channel::<ConvertedEvent>(256);

        let loop_task = tokio::spawn(async move {
            loop {
                let flush_deadline = delivery_buffer.next_flush_deadline();

                tokio::select! {
                    biased;

                    _ = cancel.cancelled() => {
                        break;
                    }

                    _ = async {
                        match flush_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        let now = tokio::time::Instant::now();
                        let flushed = delivery_buffer.flush_ready(now);
                        for event in flushed {
                            let _ = output_tx.send(ConvertedEvent::Ordinary(event)).await;
                        }
                    }

                    event = rx.recv() => {
                        let Some(event) = event else { break };
                        let delay = delay_fn(&event);
                        let event = match convert(&fixture_module(), event).unwrap() {
                            ConvertedEvent::Ordinary(event) => event,
                            control @ ConvertedEvent::Control(_) => {
                                let _ = output_tx.send(control).await;
                                continue;
                            }
                        };
                        let immediate = event.offers_evidence();
                        match delivery_buffer.buffer_event(event, delay, immediate) {
                            BufferResult::Immediate { preceding, event } => {
                                for preceding in preceding {
                                    let _ = output_tx.send(ConvertedEvent::Ordinary(preceding)).await;
                                }
                                let _ = output_tx.send(ConvertedEvent::Ordinary(*event)).await;
                            }
                            BufferResult::Buffered => {}
                            BufferResult::Rejected { error, .. } => panic!("valid fixture delay rejected: {error}"),
                        }
                    }
                }
            }

            // Drain remaining buffered events on exit.
            let remaining = delivery_buffer.flush_all();
            for event in remaining {
                let _ = output_tx.send(ConvertedEvent::Ordinary(event)).await;
            }
        });

        // Wait for the loop task to complete.
        let _ = loop_task.await;

        // Collect all output events.
        let mut events = Vec::new();
        output_rx.close();
        while let Some(event) = output_rx.recv().await {
            events.push(event);
        }
        events
    }

    /// Test the full pipeline: message event → rate limiter (allow) → delivery
    /// buffer (immediate) → notification output.
    #[test]
    fn full_pipeline_message_allowed_no_delay() {
        let mut limiter = make_limiter(true, 5);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        let event = msg_event(ChannelId::new(1), UserId::new(100), "hello");
        let result = pipeline_step(
            event,
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );

        assert!(result.is_some(), "message should pass through immediately");
        let event = result.unwrap();
        assert!(
            matches!(event, NotificationEvent::Message(MessageEvent { ref content, .. }) if content == "hello")
        );
    }

    /// Rate limiting drops messages after token exhaustion.
    #[test]
    fn rate_limiter_drops_messages_after_exhaustion() {
        let mut limiter = make_limiter(true, 2);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // First two messages pass.
        let r1 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg1"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        let r2 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg2"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(r1.is_some(), "first message must be allowed");
        assert!(r2.is_some(), "second message must be allowed (budget=2)");

        // Third message is denied.
        let r3 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg3"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            r3.is_none(),
            "third message must be dropped after exhaustion"
        );
    }

    /// Delivery buffer coalescing: two messages within the window come out
    /// together after the delay.
    #[test]
    fn delivery_buffer_coalesces_messages() {
        let mut limiter = make_limiter(false, 20);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Buffer two messages with 500ms delay.
        let r1 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "first"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        let r2 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(200), "second"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );

        assert!(r1.is_none(), "first message must be buffered");
        assert!(r2.is_none(), "second message must be buffered");

        // Before deadline: nothing flushed.
        let too_early = tokio::time::Instant::now();
        let flushed_early = buffer.flush_ready(too_early);
        assert!(
            flushed_early.is_empty(),
            "must not flush before deadline expires"
        );

        // After deadline: both messages flushed together.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(flushed.len(), 2, "both messages must flush together");

        // Verify the messages retained their content.
        let contents: Vec<String> = flushed
            .iter()
            .filter_map(|e| match e {
                OrdinaryEvent::Message(message) => Some(message.content().text().to_owned()),
                _ => None,
            })
            .collect();
        assert_eq!(contents, vec!["first", "second"]);
    }

    /// Non-channel events bypass both rate limiter and delivery buffer.
    /// Channel events (including reactions) are subject to the delivery buffer.
    #[test]
    fn non_channel_events_bypass_pipeline() {
        let mut limiter = make_limiter(true, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Exhaust the rate limiter for this sender/channel.
        let _ = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "exhaust"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        // Verify messages are now denied.
        let denied = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "denied"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            denied.is_none(),
            "messages should be denied after exhaustion"
        );

        // Non-channel events must still pass through, even with a delivery delay.
        let trace = pipeline_step(
            trace_event(),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(trace.is_some(), "trace must bypass rate limiter and buffer");

        let perm = pipeline_step(
            permission_event(),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(
            perm.is_some(),
            "permission response must bypass rate limiter and buffer"
        );

        let cfg_err = pipeline_step(
            config_error_event(),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(
            cfg_err.is_some(),
            "config error must bypass rate limiter and buffer"
        );
    }

    /// Reactions are channel events — they bypass the rate limiter but are
    /// subject to the delivery buffer when a delay is configured.
    #[test]
    fn reactions_buffered_with_delay() {
        let mut limiter = make_limiter(true, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Reaction with a delivery delay should be buffered.
        let result = pipeline_step(
            reaction_event(ChannelId::new(1), UserId::new(100)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(
            result.is_none(),
            "reaction with delay should be buffered, not immediate"
        );

        // Reaction with no delay should pass through immediately.
        let result = pipeline_step(
            reaction_event(ChannelId::new(2), UserId::new(100)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            result.is_some(),
            "reaction with no delay should pass through immediately"
        );

        // Flush the buffered reaction.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(flushed.len(), 1, "buffered reaction should flush");
        assert!(matches!(flushed[0], OrdinaryEvent::ReactionAdded { .. }));
    }

    /// Edit and delete events bypass rate limiter but are subject to the
    /// delivery buffer (they are message-type events).
    #[test]
    fn edit_and_delete_bypass_rate_limiter_but_buffer() {
        let mut limiter = make_limiter(true, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Exhaust the rate limiter.
        let _ = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "exhaust"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );

        // Edit events are not rate-limited (the rate limiter only checks
        // NotificationEvent::Message). With a delivery delay, they get buffered.
        let edit = pipeline_step(
            edit_event(ChannelId::new(1), UserId::new(100)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(
            edit.is_none(),
            "edit event with delay should be buffered, not immediately forwarded"
        );

        // Delete events similarly bypass rate limiter.
        let delete = pipeline_step(
            delete_event(ChannelId::new(1)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );
        assert!(
            delete.is_none(),
            "delete event with delay should be buffered"
        );

        // Both should flush when deadline expires.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(
            flushed.len(),
            2,
            "edit and delete events must flush together"
        );
    }

    /// Edit and delete events with no delay pass through immediately (no
    /// buffering).
    #[test]
    fn edit_and_delete_immediate_when_no_delay() {
        let mut limiter = make_limiter(true, 10);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        let edit = pipeline_step(
            edit_event(ChannelId::new(1), UserId::new(100)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(edit.is_some(), "edit with no delay should pass immediately");

        let delete = pipeline_step(
            delete_event(ChannelId::new(1)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            delete.is_some(),
            "delete with no delay should pass immediately"
        );
    }

    /// Disabled rate limiter lets all messages through.
    #[test]
    fn disabled_rate_limiter_passthrough() {
        let mut limiter = make_limiter(false, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // With max_tokens=1 but disabled, all messages should pass.
        for i in 0..10 {
            let result = pipeline_step(
                msg_event(ChannelId::new(1), UserId::new(100), &format!("msg{i}")),
                &mut limiter,
                &mut buffer,
                Duration::from_millis(0),
                now,
            );
            assert!(
                result.is_some(),
                "message {i} must pass when rate limiter is disabled"
            );
        }
    }

    /// Channels with no delivery delay pass messages immediately (no buffering).
    #[test]
    fn no_delay_means_immediate() {
        let mut limiter = make_limiter(true, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        let result = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "instant"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            result.is_some(),
            "message with delay_ms=0 must pass immediately"
        );
        assert!(
            buffer.next_flush_deadline().is_none(),
            "no pending flush deadline for immediate messages"
        );
    }

    /// Rate limiter isolates different sender/channel combinations.
    #[test]
    fn rate_limiter_per_sender_per_channel_isolation() {
        let mut limiter = make_limiter(true, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // User 100 in ch1: allowed.
        let r1 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "u100-ch1"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(r1.is_some());

        // User 100 in ch1: denied (exhausted).
        let r2 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "u100-ch1-again"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(r2.is_none(), "same sender+channel should be denied");

        // User 200 in ch1: allowed (different sender).
        let r3 = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(200), "u200-ch1"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            r3.is_some(),
            "different sender in same channel should be allowed"
        );

        // User 100 in ch2: allowed (different channel).
        let r4 = pipeline_step(
            msg_event(ChannelId::new(2), UserId::new(100), "u100-ch2"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        assert!(
            r4.is_some(),
            "same sender in different channel should be allowed"
        );
    }

    /// Multiple channels buffer independently.
    #[test]
    fn multiple_channels_buffer_independently() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Buffer a message in ch1 with short delay.
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "ch1-msg"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(50),
            now,
        );

        // Buffer a message in ch2 with longer delay.
        pipeline_step(
            msg_event(ChannelId::new(2), UserId::new(200), "ch2-msg"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );

        // After 100ms: ch1 should flush, ch2 should not.
        let after_100 = tokio::time::Instant::now() + tokio::time::Duration::from_millis(100);
        let flushed = buffer.flush_ready(after_100);
        assert_eq!(flushed.len(), 1, "only ch1 should have flushed");
        assert!(matches!(
            &flushed[0],
            OrdinaryEvent::Message(message) if message.content().text() == "ch1-msg"
        ));

        // ch2 still pending.
        assert!(buffer.next_flush_deadline().is_some());

        // After 600ms: ch2 flushes.
        let after_600 = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed2 = buffer.flush_ready(after_600);
        assert_eq!(flushed2.len(), 1, "ch2 should have flushed");
        assert!(matches!(
            &flushed2[0],
            OrdinaryEvent::Message(message) if message.content().text() == "ch2-msg"
        ));
    }

    /// Rate-limited messages never reach the delivery buffer.
    #[test]
    fn rate_limited_messages_dont_reach_buffer() {
        let mut limiter = make_limiter(true, 1);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // First message passes (buffered due to delay).
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "allowed"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );

        // Second message is rate-limited — should never enter the buffer.
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "denied"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(500),
            now,
        );

        // Flush — only the first message should be present.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(
            flushed.len(),
            1,
            "only the allowed message should be in the buffer"
        );
        assert!(matches!(
            &flushed[0],
            OrdinaryEvent::Message(message) if message.content().text() == "allowed"
        ));
    }

    /// Notification conversion preserves all fields through the pipeline.
    #[test]
    fn notification_format_preserved_through_pipeline() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        let event = NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(1),
            message_id: MessageId::new(42),
            user: "alice".to_string(),
            user_id: UserId::new(100),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hello world".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-08T12:00:00Z").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(9001)),
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(777)),
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        });

        let result = pipeline_step(
            event,
            &mut limiter,
            &mut buffer,
            Duration::from_millis(0),
            now,
        );
        let event = result.expect("message should pass through");

        // Convert to notification JSON and verify.
        let notification = test_helpers::make_notification(event).unwrap();
        assert_eq!(notification["method"], "notifications/claude/channel");
        assert_eq!(notification["params"]["content"], "hello world");
        assert_eq!(notification["params"]["meta"]["chat_id"], "1");
        assert_eq!(notification["params"]["meta"]["message_id"], "42");
        assert_eq!(notification["params"]["meta"]["user"], "100=alice");
        assert_eq!(notification["params"]["meta"]["user_id"], "100");
        assert_eq!(notification["params"]["meta"]["thread_parent_id"], "9001");
        assert_eq!(notification["params"]["meta"]["reply_to_message_id"], "777");
    }

    /// Mixed event types through the pipeline: messages are rate-limited and
    /// buffered, reactions are buffered (channel events), non-channel events
    /// pass through regardless.
    #[test]
    fn mixed_event_stream() {
        let mut limiter = make_limiter(true, 2);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();
        let delay = 500;

        let mut immediate_results: Vec<&str> = Vec::new();

        // Message 1: allowed, buffered.
        let r = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg1"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("msg1");
        }

        // Reaction: buffered (channel event with delay).
        let r = pipeline_step(
            reaction_event(ChannelId::new(1), UserId::new(100)),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("reaction");
        }

        // Message 2: allowed, buffered.
        let r = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg2"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("msg2");
        }

        // Trace: passes through immediately (non-channel event).
        let r = pipeline_step(
            trace_event(),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("trace");
        }

        // Message 3: denied (rate limit exhausted), never buffered.
        let r = pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "msg3"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("msg3");
        }

        // Permission response: passes through immediately (non-channel event).
        let r = pipeline_step(
            permission_event(),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        if r.is_some() {
            immediate_results.push("permission");
        }

        // Only non-channel events should have passed through immediately.
        assert_eq!(
            immediate_results,
            vec!["trace", "permission"],
            "only non-channel events should pass through immediately"
        );

        // Flush: msg1, reaction, and msg2 should be in the buffer (msg3 was denied).
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(
            flushed.len(),
            3,
            "allowed messages and reaction should be buffered"
        );

        // Verify order: msg1, reaction, msg2.
        assert!(
            matches!(&flushed[0], OrdinaryEvent::Message(message) if message.content().text() == "msg1")
        );
        assert!(matches!(&flushed[1], OrdinaryEvent::ReactionAdded { .. }));
        assert!(
            matches!(&flushed[2], OrdinaryEvent::Message(message) if message.content().text() == "msg2")
        );
    }

    /// Buffered messages are flushed in order.
    #[test]
    fn buffer_preserves_message_order() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        for i in 0..5 {
            pipeline_step(
                msg_event(
                    ChannelId::new(1),
                    UserId::new(u64::try_from(i).unwrap() + 1),
                    &format!("msg-{i}"),
                ),
                &mut limiter,
                &mut buffer,
                Duration::from_millis(500),
                now,
            );
        }

        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(flushed.len(), 5);

        let contents: Vec<String> = flushed
            .iter()
            .filter_map(|e| match e {
                OrdinaryEvent::Message(message) => Some(message.content().text().to_owned()),
                _ => None,
            })
            .collect();
        assert_eq!(contents, vec!["msg-0", "msg-1", "msg-2", "msg-3", "msg-4"]);
    }

    /// Empty flush produces no events.
    #[test]
    fn empty_buffer_flush_produces_nothing() {
        let mut buffer = DeliveryBuffer::new();
        let now = tokio::time::Instant::now() + tokio::time::Duration::from_secs(1);
        let flushed = buffer.flush_ready(now);
        assert!(flushed.is_empty());
    }

    /// Buffer re-arms after flushing — new messages get a fresh deadline.
    #[test]
    fn buffer_rearms_after_flush() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // First batch.
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "batch1"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(50),
            now,
        );
        let after = tokio::time::Instant::now() + tokio::time::Duration::from_millis(100);
        let flushed1 = buffer.flush_ready(after);
        assert_eq!(flushed1.len(), 1);

        // Second batch — new deadline should be set.
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(200), "batch2"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(50),
            now,
        );
        assert!(
            buffer.next_flush_deadline().is_some(),
            "new deadline should be set after re-buffering"
        );

        let after2 = tokio::time::Instant::now() + tokio::time::Duration::from_millis(200);
        let flushed2 = buffer.flush_ready(after2);
        assert_eq!(flushed2.len(), 1);
        assert!(matches!(
            &flushed2[0],
            OrdinaryEvent::Message(message) if message.content().text() == "batch2"
        ));
    }

    /// Delayed message events appear only after the delivery delay elapses.
    #[tokio::test(start_paused = true)]
    async fn async_delayed_message_appears_after_delay() {
        let (tx, rx) = tokio::sync::mpsc::channel::<NotificationEvent>(16);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            run_notif_loop(rx, cancel_clone, |_| Duration::from_millis(500)).await
        });

        // Send a message.
        tx.send(msg_event(
            ChannelId::new(1),
            UserId::new(100),
            "delayed-msg",
        ))
        .await
        .unwrap();

        // Advance time to just before the deadline — event should not have flushed yet.
        tokio::time::advance(Duration::from_millis(400)).await;
        tokio::task::yield_now().await;

        // Advance past the deadline.
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;

        // Cancel to collect results.
        cancel.cancel();
        let events = handle.await.unwrap();

        assert_eq!(
            events.len(),
            1,
            "exactly one event should have been emitted"
        );
        assert!(matches!(
            ordinary_output(&events[0]),
            OrdinaryEvent::Message(message) if message.content().text() == "delayed-msg"
        ));
    }

    /// Reaction events to a delayed channel are buffered along with messages.
    #[tokio::test(start_paused = true)]
    async fn async_reaction_buffered_with_delay() {
        let (tx, rx) = tokio::sync::mpsc::channel::<NotificationEvent>(16);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            run_notif_loop(rx, cancel_clone, |_| Duration::from_millis(500)).await
        });

        // Send a message, then a reaction to the same channel.
        tx.send(msg_event(ChannelId::new(1), UserId::new(100), "hello"))
            .await
            .unwrap();
        tx.send(reaction_event(ChannelId::new(1), UserId::new(200)))
            .await
            .unwrap();

        // Allow the events to be processed.
        tokio::task::yield_now().await;

        // Advance past the deadline.
        tokio::time::advance(Duration::from_millis(600)).await;
        tokio::task::yield_now().await;

        cancel.cancel();
        let events = handle.await.unwrap();

        // Both message and reaction should have been buffered and flushed together.
        assert_eq!(events.len(), 2, "message and reaction should both flush");
        assert!(matches!(
            ordinary_output(&events[0]),
            OrdinaryEvent::Message(_)
        ));
        assert!(matches!(
            ordinary_output(&events[1]),
            OrdinaryEvent::ReactionAdded { .. }
        ));
    }

    /// Non-channel events pass through immediately even when delay is configured.
    #[tokio::test(start_paused = true)]
    async fn async_trace_bypasses_buffer() {
        let (tx, rx) = tokio::sync::mpsc::channel::<NotificationEvent>(16);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            run_notif_loop(rx, cancel_clone, |_| Duration::from_millis(500)).await
        });

        // Send a trace event — should pass through immediately.
        tx.send(trace_event()).await.unwrap();
        tokio::task::yield_now().await;

        // Don't advance time — trace should already be emitted.
        cancel.cancel();
        let events = handle.await.unwrap();

        assert_eq!(
            events.len(),
            1,
            "trace event should pass through immediately"
        );
        assert!(matches!(
            &events[0],
            ConvertedEvent::Control(crate::core::events::ControlEvent::Trace { .. })
        ));
    }

    /// Shutdown drain: when the CancellationToken is cancelled, all buffered
    /// events are flushed via flush_all().
    #[tokio::test(start_paused = true)]
    async fn async_shutdown_drains_buffered_events() {
        let (tx, rx) = tokio::sync::mpsc::channel::<NotificationEvent>(16);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            run_notif_loop(rx, cancel_clone, |_| Duration::from_millis(5000)).await
        });

        // Buffer several events with a long delay (won't flush naturally).
        tx.send(msg_event(ChannelId::new(1), UserId::new(100), "drain-1"))
            .await
            .unwrap();
        tx.send(msg_event(ChannelId::new(1), UserId::new(200), "drain-2"))
            .await
            .unwrap();
        tx.send(reaction_event(ChannelId::new(2), UserId::new(100)))
            .await
            .unwrap();
        tx.send(msg_event(ChannelId::new(2), UserId::new(300), "drain-3"))
            .await
            .unwrap();

        // Let events be processed by the loop.
        tokio::task::yield_now().await;
        // Small advance so events are consumed but deadline hasn't passed.
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;

        // Cancel — should trigger flush_all drain.
        cancel.cancel();
        let events = handle.await.unwrap();

        // All 4 events should have been drained on shutdown.
        assert_eq!(
            events.len(),
            4,
            "all buffered events must be flushed on shutdown, got {}",
            events.len()
        );

        // Verify we got the right events (order: ch1 events first, then ch2,
        // because BTreeMap iterates in sorted key order).
        assert!(matches!(
            ordinary_output(&events[0]),
            OrdinaryEvent::Message(message)
            if message.content().text() == "drain-1" && channel(ordinary_output(&events[0])) == 1
        ));
        assert!(matches!(
            ordinary_output(&events[1]),
            OrdinaryEvent::Message(message)
            if message.content().text() == "drain-2" && channel(ordinary_output(&events[1])) == 1
        ));
        assert!(matches!(
            ordinary_output(&events[2]),
            OrdinaryEvent::ReactionAdded { .. }
            if channel(ordinary_output(&events[2])) == 2
        ));
        assert!(matches!(
            ordinary_output(&events[3]),
            OrdinaryEvent::Message(message)
            if message.content().text() == "drain-3" && channel(ordinary_output(&events[3])) == 2
        ));
    }

    /// Shutdown drain with empty buffer produces no events.
    #[tokio::test(start_paused = true)]
    async fn async_shutdown_empty_buffer() {
        let (_tx, rx) = tokio::sync::mpsc::channel::<NotificationEvent>(16);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_clone = cancel.clone();

        let handle = tokio::spawn(async move {
            run_notif_loop(rx, cancel_clone, |_| Duration::from_millis(500)).await
        });

        // Cancel immediately with nothing buffered.
        cancel.cancel();
        let events = handle.await.unwrap();

        assert!(
            events.is_empty(),
            "empty buffer shutdown should produce no events"
        );
    }

    /// Global default flows through the full pipeline: unconfigured channels
    /// inherit the global delay.
    #[test]
    fn global_default_flows_through_pipeline() {
        let raw = Config {
            delivery: DeliveryConfig {
                delivery_delay_ms: 500,
                ..Default::default()
            },
            channels: vec![ChannelConfig {
                id: "100".to_string(),
                // No per-channel override — inherits global 500ms.
                ..Default::default()
            }],
            ..Default::default()
        };
        let loaded = LoadedConfig::try_from_raw(raw).expect("test configuration generation");

        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Use the loaded config delay for channel 100.
        let delay = loaded.delivery_delay_ms(100);
        assert_eq!(delay, 500, "channel 100 should inherit global 500ms");

        // Event should be buffered (not immediate) with inherited delay.
        let result = pipeline_step(
            msg_event(ChannelId::new(100), UserId::new(1), "via-global"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay),
            now,
        );
        assert!(
            result.is_none(),
            "message should be buffered with inherited global delay"
        );

        // Unconfigured channel also inherits global.
        let delay_unconfigured = loaded.delivery_delay_ms(999);
        assert_eq!(
            delay_unconfigured, 500,
            "unconfigured channel inherits global"
        );
        let result2 = pipeline_step(
            msg_event(ChannelId::new(999), UserId::new(2), "unconfigured"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay_unconfigured),
            now,
        );
        assert!(
            result2.is_none(),
            "unconfigured channel message should be buffered with global delay"
        );

        // Flush both.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(flushed.len(), 2, "both channels should flush");
    }

    /// Per-channel override with global default set: override wins.
    #[test]
    fn per_channel_override_with_global_default() {
        let raw = Config {
            delivery: DeliveryConfig {
                delivery_delay_ms: 1000,
                ..Default::default()
            },
            channels: vec![
                ChannelConfig {
                    id: "100".to_string(),
                    delivery_delay_ms: Some(50),
                    ..Default::default()
                },
                ChannelConfig {
                    id: "200".to_string(),
                    // No override — inherits 1000ms.
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let loaded = LoadedConfig::try_from_raw(raw).expect("test configuration generation");

        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Channel 100 has 50ms override.
        let delay_100 = loaded.delivery_delay_ms(100);
        assert_eq!(delay_100, 50);
        pipeline_step(
            msg_event(ChannelId::new(100), UserId::new(1), "fast-channel"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay_100),
            now,
        );

        // Channel 200 inherits 1000ms global.
        let delay_200 = loaded.delivery_delay_ms(200);
        assert_eq!(delay_200, 1000);
        pipeline_step(
            msg_event(ChannelId::new(200), UserId::new(2), "slow-channel"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(delay_200),
            now,
        );

        // After 100ms: channel 100 should flush, channel 200 should not.
        let after_100 = tokio::time::Instant::now() + tokio::time::Duration::from_millis(100);
        let flushed = buffer.flush_ready(after_100);
        assert_eq!(
            flushed.len(),
            1,
            "only channel 100 (50ms) should have flushed"
        );
        assert!(matches!(
            &flushed[0],
            OrdinaryEvent::Message(message) if message.content().text() == "fast-channel"
        ));

        // Channel 200 still pending.
        assert!(buffer.next_flush_deadline().is_some());
    }

    /// Multi-channel flush preserves per-event chat_id in individual notifications.
    #[test]
    fn multi_channel_flush_preserves_chat_ids() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(100), "ch1-first"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(200),
            now,
        );
        pipeline_step(
            msg_event(ChannelId::new(2), UserId::new(200), "ch2-first"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(200),
            now,
        );
        pipeline_step(
            msg_event(ChannelId::new(1), UserId::new(300), "ch1-second"),
            &mut limiter,
            &mut buffer,
            Duration::from_millis(200),
            now,
        );

        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(300);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(
            flushed.len(),
            3,
            "all events from both channels should flush"
        );

        let notifications: Vec<serde_json::Value> = flushed.into_iter().map(notification).collect();

        // BTreeMap orders by channel key: "1" < "2", so ch1 events come first.
        assert_eq!(notifications[0]["params"]["meta"]["chat_id"], "1");
        assert_eq!(notifications[0]["params"]["content"], "ch1-first");
        assert_eq!(notifications[1]["params"]["meta"]["chat_id"], "1");
        assert_eq!(notifications[1]["params"]["content"], "ch1-second");
        assert_eq!(notifications[2]["params"]["meta"]["chat_id"], "2");
        assert_eq!(notifications[2]["params"]["content"], "ch2-first");
    }

    /// Regression test: 4 messages sent within the coalesce window must all
    /// arrive in a single coalesced notification using the standard
    /// `notifications/claude/channel` method — NOT `notifications/claude/channel/batch`
    /// which Claude Code silently drops.
    ///
    /// Verifies the fix for the regression introduced in #122 (previously hit
    /// in #91/#94).
    #[test]
    fn coalesced_batch_uses_standard_method_and_contains_all_messages() {
        let mut limiter = make_limiter(false, 100);
        let mut buffer = DeliveryBuffer::new();
        let now = Instant::now();

        // Buffer 4 messages in the same channel within a 500ms window.
        for i in 1..=4 {
            let result = pipeline_step(
                msg_event_with_id(
                    ChannelId::new(42),
                    UserId::new(100 + i),
                    MessageId::new(i),
                    &format!("message {i}"),
                ),
                &mut limiter,
                &mut buffer,
                Duration::from_millis(500),
                now,
            );
            assert!(result.is_none(), "message {i} must be buffered with delay");
        }

        // Flush after the delay window expires.
        let after_deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(600);
        let flushed = buffer.flush_ready(after_deadline);
        assert_eq!(flushed.len(), 4, "all 4 messages must flush together");

        // Coalesce the flushed events into a single notification.
        let notification = batch_notification(flushed);

        // Critical assertion: the method MUST be the standard one that Claude Code
        // recognizes. Using `notifications/claude/channel/batch` causes silent drops.
        assert_eq!(
            notification["method"], "notifications/claude/channel",
            "coalesced batch must use standard notification method, not a custom one"
        );

        // Verify the standard params structure (content + meta).
        assert!(
            notification["params"]["content"].is_string(),
            "coalesced notification must have a content string"
        );
        assert!(
            notification["params"]["meta"].is_object(),
            "coalesced notification must have a meta object"
        );
        assert_eq!(notification["params"]["meta"]["chat_id"], "42");
        assert_eq!(notification["params"]["meta"]["type"], "batch");

        // All 4 messages must be present in the content.
        let content = notification["params"]["content"].as_str().unwrap();
        for i in 1..=4 {
            assert!(
                content.contains(&format!("message {i}")),
                "content must contain 'message {i}' but was:\n{content}"
            );
        }
    }
}
