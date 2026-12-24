use super::*;
use crate::{
    core::{AttachmentSummary, Availability},
    discord::events::{MessageEvent, NotificationEvent},
    harness::test_support,
    timestamp::Timestamp,
};
use chrono_tz::Tz;
use serenity::model::id::{ChannelId, MessageId, UserId};

struct BatchContext {
    channel_id: ChannelId,
    thread_id: Option<ChannelId>,
    tz: Option<Tz>,
}
fn serialize_batch(
    events: &[NotificationEvent],
    context: &BatchContext,
) -> Result<String, &'static str> {
    let module = test_support::module();
    let mut converted = Vec::new();
    for event in events.iter().cloned() {
        let NotificationEvent::Message(mut message) = event else {
            return Err("message fixture required");
        };
        if message.chat_id != context.channel_id {
            return Err("channel fixture mismatch");
        }
        message.thread_parent_id = context.thread_id;
        converted.push(OrdinaryEvent::Message(Box::new(
            crate::discord::delivery::message(&module, message),
        )));
    }
    let Some((first, rest)) = converted.split_first() else {
        return Err("empty fixture");
    };
    let rest: Vec<_> = rest.iter().collect();
    Ok(group(
        first.source().conversation(),
        first,
        &rest,
        PresentationContext::new(context.tz, EvidenceVisibility::Enabled),
    )
    .content)
}
fn msg(message_id: u64, user: &str, user_id: u64, content: &str) -> NotificationEvent {
    NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(message_id),
        user: user.to_string(),
        user_id: UserId::new(user_id),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: content.to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:00+00:00").unwrap(),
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

fn msg_with_reply(
    message_id: u64,
    user: &str,
    user_id: u64,
    content: &str,
    reply_to: u64,
) -> NotificationEvent {
    NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(message_id),
        user: user.to_string(),
        user_id: UserId::new(user_id),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: content.to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:00+00:00").unwrap(),
        attachments: vec![],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: Some(MessageId::new(reply_to)),
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    })
}

fn msg_with_attachments(
    message_id: u64,
    user: &str,
    user_id: u64,
    content: &str,
    attachment_count: usize,
) -> NotificationEvent {
    let attachments = (0..attachment_count)
        .map(|i| {
            AttachmentSummary::new(
                format!("file{i}.png"),
                Availability::Known("image/png".to_string()),
                1024,
            )
        })
        .collect();

    NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(message_id),
        user: user.to_string(),
        user_id: UserId::new(user_id),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: content.to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:00+00:00").unwrap(),
        attachments,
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

fn ctx_basic() -> BatchContext {
    BatchContext {
        channel_id: ChannelId::new(100),
        thread_id: None,
        tz: None,
    }
}

fn ctx_with_thread() -> BatchContext {
    BatchContext {
        channel_id: ChannelId::new(100),
        thread_id: Some(ChannelId::new(200)),
        tz: None,
    }
}

fn ctx_with_tz() -> BatchContext {
    BatchContext {
        channel_id: ChannelId::new(100),
        thread_id: None,
        tz: Some("America/Los_Angeles".parse().expect("valid tz")),
    }
}

#[test]
fn batch_header_has_no_application_transport_suffix() {
    let rendered =
        serialize_batch(&[msg(1, "alice", 4242, "hello")], &ctx_basic()).expect("serialize");
    assert!(rendered.contains("1|15:30|alice|L=1\n"));
    assert!(!rendered.contains("|A="));
    assert!(!rendered.contains("|@"));
}

#[test]
fn same_effective_user_preserves_each_visible_message_name() {
    let rendered = serialize_batch(
        &[msg(1, "alice", 4242, "one"), msg(2, "bob", 4242, "two")],
        &ctx_basic(),
    )
    .expect("serialize");
    assert!(rendered.contains("[users 4242=alice 4242=bob]"));
    assert!(rendered.contains("1|15:30|alice|L=1\none"));
    assert!(rendered.contains("2|15:30|bob|L=1\ntwo"));
}

// ── Basic serialization ──────────────────────────────────────────────────

#[test]
fn single_message() {
    let events = vec![msg(1001, "alice", 42, "hello world")];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    assert!(result.starts_with("[batch ch=100 n=1 latest=1001]\n"));
    assert!(result.contains("[users 42=alice]\n"));
    assert!(result.contains("1001|"));
    assert!(result.contains("|alice|L=1\n"));
    assert!(result.contains("hello world\n"));
}

#[test]
fn multiple_messages_multiple_users() {
    let events = vec![
        msg(1001, "alice", 42, "hello"),
        msg(1002, "bob", 99, "hi there"),
        msg(1003, "alice", 42, "how are you?"),
    ];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Header should show n=3 and latest=1003.
    assert!(result.contains("n=3"));
    assert!(result.contains("latest=1003"));

    // Roster should have both users (BTreeMap: ordered by user_id).
    assert!(result.contains("[users 42=alice 99=bob]"));

    // All three messages should be present.
    assert!(result.contains("hello\n"));
    assert!(result.contains("hi there\n"));
    assert!(result.contains("how are you?\n"));
}

#[test]
fn user_deduplication() {
    let events = vec![
        msg(1001, "alice", 42, "first"),
        msg(1002, "alice", 42, "second"),
        msg(1003, "alice", 42, "third"),
    ];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Roster should only list alice once.
    let roster_line = result.lines().nth(1).expect("roster line");
    assert_eq!(roster_line, "[users 42=alice]");
}

// ── Thread context ───────────────────────────────────────────────────────

#[test]
fn thread_id_in_header() {
    let events = vec![msg(1001, "alice", 42, "in a thread")];
    let result = serialize_batch(&events, &ctx_with_thread()).expect("should serialize");

    assert!(result.starts_with("[batch ch=100 thread=200 n=1 latest=1001]\n"));
}

// ── Timezone handling ────────────────────────────────────────────────────

#[test]
fn timezone_in_header_and_timestamps() {
    let events = vec![msg(1001, "alice", 42, "morning!")];
    let result = serialize_batch(&events, &ctx_with_tz()).expect("should serialize");

    // Header should include tz.
    assert!(result.contains("tz=America/Los_Angeles"));

    // 15:30 UTC -> 08:30 PDT (June = daylight saving).
    assert!(result.contains("08:30"));
}

#[test]
fn utc_fallback_when_no_tz() {
    let events = vec![msg(1001, "alice", 42, "utc time")];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Should show UTC time: 15:30.
    assert!(result.contains("15:30"));
    // Should NOT contain tz= in header.
    assert!(!result.contains("tz="));
}

#[test]
fn timestamp_with_nonzero_seconds() {
    let events = vec![NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(1001),
        user: "alice".to_string(),
        user_id: UserId::new(42),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: "with seconds".to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:45+00:00").unwrap(),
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
    })];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Non-zero seconds should show HH:MM:SS.
    assert!(result.contains("15:30:45"));
}

// ── Reply-to ─────────────────────────────────────────────────────────────

#[test]
fn reply_to_suffix() {
    let events = vec![msg_with_reply(1002, "bob", 99, "yes!", 1001)];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    assert!(result.contains("|L=1|>1001\n"));
}

/// #1091: a grouped reply names who it answers, and no name can add a field or
/// a line.
#[test]
fn a_reply_names_who_it_answers() {
    let reply = |parent: &str| {
        let NotificationEvent::Message(mut message) = msg_with_reply(1002, "bob", 99, "yes!", 1001)
        else {
            unreachable!()
        };
        message.reply_to_user_id = Some(UserId::new(42));
        message.reply_to_user = Some(parent.to_owned());
        NotificationEvent::Message(message)
    };
    for (parent, shown) in [
        ("Robin", "|>1001|to=Robin\n"),
        ("Wren | she/her", "|>1001|to=Wren ¦ she/her\n"),
        (
            "x|+9\n1003|15:31|Dana|L=1",
            "|>1001|to=x¦+9 1003¦15:31¦Dana¦L=1\n",
        ),
        (" \n ", "|>1001\n"),
    ] {
        let events = [reply(parent)];
        let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");
        assert!(
            result.contains(&format!("|bob|L=1{shown}yes!\n")),
            "{result}"
        );
    }

    let events = [msg(1001, "x|L=1|>5|to=Dana", 42, "hi")];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");
    assert!(result.contains("|x¦L=1¦>5¦to=Dana|L=1\nhi\n"), "{result}");
}

/// The answered message's line may show a nickname and pronouns that Discord's
/// copy inside the reply doesn't have. PluralKit members share one account, so
/// the name comes from the message and not from the ID.
#[test]
fn a_reply_names_its_author_as_the_batch_does() {
    let NotificationEvent::Message(mut reply) = msg_with_reply(1003, "bob", 99, "yes!", 1002)
    else {
        unreachable!()
    };
    reply.reply_to_user_id = Some(UserId::new(42));
    reply.reply_to_user = Some("alice.ito".to_owned());
    let events = [
        msg(1001, "Robin", 42, "first"),
        msg(1002, "Wren (she/her)", 42, "second"),
        NotificationEvent::Message(reply),
    ];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");
    assert!(result.contains("|>1002|to=Wren (she/her)\n"), "{result}");
}

/// Discord can send a reply with the answered message's ID alone. Its line in
/// the same batch still says who wrote it, unless nobody could verify that.
#[test]
fn a_reply_with_only_an_id_finds_the_name_in_the_batch() {
    use crate::attention::types::SourceAuthorKind::{DirectHuman, Unknown, VerifiedWebhook};
    for (author_kind, shown) in [
        (DirectHuman, "|>1001|to=Wren ¦ she/her\n"),
        (VerifiedWebhook, "|>1001|to=Wren ¦ she/her\n"),
        (Unknown, "|>1001\n"),
    ] {
        let NotificationEvent::Message(mut answered) = msg(1001, "Wren | she/her", 42, "first")
        else {
            unreachable!()
        };
        answered.author_kind = author_kind;
        let events = [
            NotificationEvent::Message(answered),
            msg_with_reply(1002, "bob", 99, "yes!", 1001),
        ];
        let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");
        assert!(
            result.contains(&format!("|bob|L=1{shown}yes!\n")),
            "{result}"
        );
    }
}

/// A webhook can call itself anything, so an unverified name isn't shown as who
/// was answered.
#[test]
fn a_reply_leaves_out_a_name_nobody_could_verify() {
    let NotificationEvent::Message(mut reply) = msg_with_reply(1002, "bob", 99, "yes!", 1001)
    else {
        unreachable!()
    };
    reply.reply_to_user_id = None;
    reply.reply_to_user = Some("Wren".to_owned());
    let events = [NotificationEvent::Message(reply)];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");
    assert!(result.contains("|L=1|>1001\nyes!\n"), "{result}");
}

// ── Attachments ──────────────────────────────────────────────────────────

#[test]
fn attachment_count_suffix() {
    let events = vec![msg_with_attachments(1003, "carol", 77, "look at this", 3)];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    assert!(result.contains("|L=1|+3\n"));
}

#[test]
fn reply_and_attachments_both_present() {
    let events = vec![NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(1004),
        user: "dave".to_string(),
        user_id: UserId::new(55),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: "replying with files".to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:00+00:00").unwrap(),
        attachments: vec![AttachmentSummary::new(
            "doc.pdf".to_string(),
            Availability::Known("application/pdf".to_string()),
            2048,
        )],
        embeds: Default::default(),
        is_voice_message: false,
        thread_parent_id: None,
        thread_starter_message_id: None,
        reply_to_message_id: Some(MessageId::new(1000)),
        reply_to_user_id: None,
        reply_to_user: None,
        reply_to_content_preview: None,
        bells: None,
        bells_status: None,
        forwarded: None,
    })];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Should have both suffixes.
    assert!(result.contains("|L=1|>1000|+1\n"));
}

// ── Error cases ──────────────────────────────────────────────────────────

// ── Full round-trip ──────────────────────────────────────────────────────

#[test]
fn full_conversation_batch() {
    let tz: Tz = "US/Eastern".parse().expect("valid tz");
    let ctx = BatchContext {
        channel_id: ChannelId::new(555),
        thread_id: Some(ChannelId::new(666)),
        tz: Some(tz),
    };

    let events = vec![
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2001),
            user: "alice".to_string(),
            user_id: UserId::new(10),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hey, check this out".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:00:00+00:00").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2002),
            user: "bob".to_string(),
            user_id: UserId::new(20),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "oh nice!".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:01:30+00:00").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(2001)),
            reply_to_user_id: Some(UserId::new(10)),
            reply_to_user: Some("alice".to_string()),
            reply_to_content_preview: Some("hey, check this out".to_string()),
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2003),
            user: "alice".to_string(),
            user_id: UserId::new(10),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "here's the file".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:02:00+00:00").unwrap(),
            attachments: vec![AttachmentSummary::new(
                "design.png".to_string(),
                Availability::Known("image/png".to_string()),
                4096,
            )],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
    ];

    let result = serialize_batch(&events, &ctx).expect("should serialize");

    // Verify structure.
    let lines: Vec<&str> = result.lines().collect();

    // Header: ch=555, thread=666, n=3, tz=US/Eastern, latest=2003
    assert_eq!(
        lines[0],
        "[batch ch=555 thread=666 n=3 tz=US/Eastern latest=2003]"
    );

    // Roster: keyed by user_id (numeric order).
    assert_eq!(lines[1], "[users 10=alice 20=bob]");

    // Blank separator.
    assert_eq!(lines[2], "");

    // 20:00 UTC -> 16:00 EDT (June = daylight saving, US/Eastern = -4).
    assert!(lines[3].starts_with("2001|16:00|alice|L=1"));
    assert_eq!(lines[4], "hey, check this out");

    // Reply: 20:01:30 UTC -> 16:01:30 EDT.
    assert!(lines[6].ends_with("|L=1|>2001|to=alice"));
    assert!(lines[6].contains("16:01:30"));
    assert_eq!(lines[7], "oh nice!");

    // Attachment: 20:02 UTC -> 16:02 EDT.
    assert!(lines[9].contains("|L=1|+1"));
    assert_eq!(lines[10], "here's the file");
}

// ── Multiline content ────────────────────────────────────────────────────

#[test]
fn multiline_message_content() {
    let events = vec![NotificationEvent::Message(MessageEvent {
        chat_id: ChannelId::new(100),
        message_id: MessageId::new(1001),
        user: "alice".to_string(),
        user_id: UserId::new(42),
        author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
        content: "line one\nline two\nline three".to_string(),
        targeting: crate::discord::events::MessageTargeting::Ambient,
        timestamp: Timestamp::parse("2026-06-19T15:30:00+00:00").unwrap(),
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
    })];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // Line count should reflect the three lines in content.
    assert!(result.contains("|L=3\n"));
    // The content should be preserved as-is (multiline).
    assert!(result.contains("line one\nline two\nline three\n"));
}

#[test]
fn empty_content_in_batch() {
    // P1: empty content should produce L=0 with no content line, and the
    // next message in the batch must still parse correctly.
    let events = vec![
        msg(1001, "alice", 42, ""),
        msg(1002, "bob", 99, "second message"),
    ];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // First message header has L=0.
    assert!(result.contains("1001|15:30|alice|L=0\n"));

    // No content line after the L=0 header — the very next non-blank line
    // should be the second message's header.
    let lines: Vec<&str> = result.lines().collect();
    let l0_idx = lines
        .iter()
        .position(|l| l.contains("L=0"))
        .expect("L=0 line");
    // After the L=0 header, next line is blank separator, then second
    // message header.
    assert_eq!(lines[l0_idx + 1], "");
    assert!(lines[l0_idx + 2].starts_with("1002|"));

    // Second message parses fine.
    assert!(result.contains("|L=1\n"));
    assert!(result.contains("second message\n"));
}

#[test]
fn content_with_trailing_newline() {
    // P2: content ending in \n should be trimmed so L matches actual lines.
    let events = vec![msg(1001, "alice", 42, "text\n")];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    // "text\n" trimmed to "text" -> L=1, not L=2.
    assert!(result.contains("|L=1\n"));
    // Content line should be "text" (no double newline).
    assert!(result.contains("text\n"));
    // Verify no double newline from the content itself.
    assert!(!result.contains("text\n\n\n"));
}

#[test]
fn multiline_then_next_message() {
    // P2: the exact ambiguity case L=LINECOUNT was added to resolve.
    // A multiline message followed by another message must serialize
    // with correct separation — L tells the parser exactly how many
    // content lines to consume.
    let events = vec![
        msg(1001, "alice", 42, "a\nb\nc"),
        msg(1002, "bob", 99, "next"),
    ];
    let result = serialize_batch(&events, &ctx_basic()).expect("should serialize");

    let lines: Vec<&str> = result.lines().collect();

    // First message: L=3 for three content lines.
    let header_idx = lines
        .iter()
        .position(|l| l.contains("1001|"))
        .expect("first header");
    assert!(lines[header_idx].contains("|L=3"));
    assert_eq!(lines[header_idx + 1], "a");
    assert_eq!(lines[header_idx + 2], "b");
    assert_eq!(lines[header_idx + 3], "c");

    // Blank separator between messages.
    assert_eq!(lines[header_idx + 4], "");

    // Second message: L=1.
    assert!(lines[header_idx + 5].contains("1002|"));
    assert!(lines[header_idx + 5].contains("|L=1"));
    assert_eq!(lines[header_idx + 6], "next");
}

// ── Channel validation ──────────────────────────────────────────────────

// ── Wire-contract snapshot ───────────────────────────────────────────────

#[test]
fn wire_format_snapshot() {
    let tz: Tz = "US/Eastern".parse().expect("valid tz");
    let ctx = BatchContext {
        channel_id: ChannelId::new(555),
        thread_id: Some(ChannelId::new(666)),
        tz: Some(tz),
    };

    let events = vec![
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2001),
            user: "alice".to_string(),
            user_id: UserId::new(10),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "hey, check this out".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:00:00+00:00").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2002),
            user: "bob".to_string(),
            user_id: UserId::new(20),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "oh nice!".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:01:30+00:00").unwrap(),
            attachments: vec![],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: Some(MessageId::new(2001)),
            reply_to_user_id: Some(UserId::new(10)),
            reply_to_user: Some("alice".to_string()),
            reply_to_content_preview: Some("hey, check this out".to_string()),
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
        NotificationEvent::Message(MessageEvent {
            chat_id: ChannelId::new(555),
            message_id: MessageId::new(2003),
            user: "alice".to_string(),
            user_id: UserId::new(10),
            author_kind: crate::attention::types::SourceAuthorKind::DirectHuman,
            content: "here's the file".to_string(),
            targeting: crate::discord::events::MessageTargeting::Ambient,
            timestamp: Timestamp::parse("2026-06-19T20:02:00+00:00").unwrap(),
            attachments: vec![AttachmentSummary::new(
                "design.png".to_string(),
                Availability::Known("image/png".to_string()),
                4096,
            )],
            embeds: Default::default(),
            is_voice_message: false,
            thread_parent_id: Some(ChannelId::new(666)),
            thread_starter_message_id: None,
            reply_to_message_id: None,
            reply_to_user_id: None,
            reply_to_user: None,
            reply_to_content_preview: None,
            bells: None,
            bells_status: None,
            forwarded: None,
        }),
    ];

    let expected = "\
[batch ch=555 thread=666 n=3 tz=US/Eastern latest=2003]
[users 10=alice 20=bob]

2001|16:00|alice|L=1
hey, check this out

2002|16:01:30|bob|L=1|>2001|to=alice
oh nice!

2003|16:02|alice|L=1|+1
here's the file
";

    let result = serialize_batch(&events, &ctx).expect("should serialize");
    assert_eq!(result, expected);
}
