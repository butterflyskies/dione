//! Integration tests for delivery and rate-limit configuration and the
//! notification format.
//!
//! The scheduling pipeline tests (event, rate limiter, delivery buffer,
//! notification output) run inside the crate, in `src/mcp/scheduling_tests.rs`,
//! because the buffer holds crate-private typed events.

use dione::{
    config::{ChannelConfig, Config, LoadedConfig, RateLimitTomlConfig},
    discord::events::{MessageEvent, NotificationEvent},
    mcp::server::test_helpers,
    rate_limiter::{ChannelRef, OverflowPolicy, ParticipantId, RateLimitDecision, RateLimiter},
    timestamp::Timestamp,
};
use serenity::model::id::{ChannelId, MessageId, UserId};
use std::time::{Duration, Instant};

// ── Helpers ─────────────────────────────────────────────────────────────────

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
        author_kind: dione::attention::types::SourceAuthorKind::DirectHuman,
        content: content.to_string(),
        targeting: dione::discord::events::MessageTargeting::Ambient,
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

/// Config correctly parses `[rate_limit]` and converts to runtime config.
#[test]
fn config_rate_limit_round_trip() {
    let toml_cfg = RateLimitTomlConfig {
        enabled: true,
        max_tokens: Some(10),
        window_secs: Some(60),
        cooldown_secs: Some(30),
        overflow: Some("drop".to_string()),
    };
    let runtime = toml_cfg.into_runtime();

    assert!(runtime.enabled);
    assert_eq!(runtime.default.max_tokens, 10);
    assert_eq!(runtime.default.window, Duration::from_secs(60));
    assert_eq!(runtime.default.cooldown, Duration::from_secs(30));
    assert!(matches!(
        runtime.default.overflow,
        OverflowPolicy::Drop { notify: true }
    ));

    // Verify a limiter created from this config works.
    let mut limiter = RateLimiter::new(runtime);
    let sender = ParticipantId::new("test-user");
    let channel = ChannelRef::new("test-channel");
    let now = Instant::now();

    for _ in 0..10 {
        let decision = limiter.check_message(&sender, &channel, &[], now);
        assert!(
            matches!(decision, RateLimitDecision::Allowed { .. }),
            "should allow up to max_tokens"
        );
    }
    // 11th should be denied.
    let denied = limiter.check_message(&sender, &channel, &[], now);
    assert!(
        matches!(denied, RateLimitDecision::Denied { .. }),
        "must deny after max_tokens exhausted"
    );
}

/// Config correctly parses `delivery_delay_ms` per channel and provides
/// it through `LoadedConfig::delivery_delay_ms`.
#[test]
fn config_delivery_delay_per_channel() {
    let raw = Config {
        channels: vec![
            ChannelConfig {
                id: "111".to_string(),
                delivery_delay_ms: Some(500),
                ..Default::default()
            },
            ChannelConfig {
                id: "222".to_string(),
                delivery_delay_ms: Some(0),
                ..Default::default()
            },
            ChannelConfig {
                id: "333".to_string(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let loaded = LoadedConfig::try_from_raw(raw).expect("test configuration generation");

    assert_eq!(loaded.delivery_delay_ms(111), 500);
    assert_eq!(loaded.delivery_delay_ms(222), 0);
    assert_eq!(
        loaded.delivery_delay_ms(333),
        0,
        "default delivery_delay_ms is 0"
    );
    assert_eq!(
        loaded.delivery_delay_ms(999),
        0,
        "unknown channel returns 0"
    );
}

/// Config defaults produce a disabled rate limiter.
#[test]
fn config_default_rate_limiter_is_disabled() {
    let cfg = Config::default();
    assert!(!cfg.rate_limit.enabled);

    let runtime = cfg.rate_limit.into_runtime();
    assert!(!runtime.enabled);

    let mut limiter = RateLimiter::new(runtime);
    let sender = ParticipantId::new("any-user");
    let channel = ChannelRef::new("any-channel");
    let now = Instant::now();

    // Disabled limiter should allow unlimited messages.
    for _ in 0..100 {
        let decision = limiter.check_message(&sender, &channel, &[], now);
        assert!(matches!(decision, RateLimitDecision::Allowed { .. }));
    }
}

/// `RateLimitTomlConfig` buffer overflow converts correctly.
#[test]
fn config_buffer_overflow_policy() {
    let toml_cfg = RateLimitTomlConfig {
        enabled: true,
        max_tokens: Some(1),
        overflow: Some("buffer".to_string()),
        ..Default::default()
    };
    let runtime = toml_cfg.into_runtime();
    assert_eq!(runtime.default.overflow, OverflowPolicy::Buffer);
}

/// Config reload updates rate limiter behavior (simulated by creating a
/// new limiter from new config).
#[test]
fn config_reload_updates_rate_limiter() {
    // Start with a tight budget.
    let cfg1 = RateLimitTomlConfig {
        enabled: true,
        max_tokens: Some(1),
        ..Default::default()
    };
    let mut limiter = RateLimiter::new(cfg1.into_runtime());
    let sender = ParticipantId::new("user1");
    let channel = ChannelRef::new("ch1");
    let now = Instant::now();

    // First message allowed, second denied.
    assert!(matches!(
        limiter.check_message(&sender, &channel, &[], now),
        RateLimitDecision::Allowed { .. }
    ));
    assert!(matches!(
        limiter.check_message(&sender, &channel, &[], now),
        RateLimitDecision::Denied { .. }
    ));

    // "Reload" config with higher budget via update_config (not a new limiter).
    let cfg2 = RateLimitTomlConfig {
        enabled: true,
        max_tokens: Some(10),
        ..Default::default()
    };
    limiter.update_config(cfg2.into_runtime());

    // Existing bucket gets replaced on next check (config changed).
    // New budget allows 10 messages.
    for _ in 0..10 {
        assert!(matches!(
            limiter.check_message(&sender, &channel, &[], now),
            RateLimitDecision::Allowed { .. }
        ));
    }
    assert!(matches!(
        limiter.check_message(&sender, &channel, &[], now),
        RateLimitDecision::Denied { .. }
    ));
}

/// TOML deserialization round trip through a temp file.
#[tokio::test]
async fn config_toml_file_round_trip() {
    use std::fs;
    use tempfile::TempDir;

    let dir = TempDir::new().unwrap();
    let state_dir = camino::Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).unwrap();
    let config_path = state_dir.join("config.toml");

    let toml = r#"
[rate_limit]
enabled = true
max_tokens = 5
window_secs = 120
cooldown_secs = 60
overflow = "drop"

[[channels]]
id = "12345"
require_mention = false
delivery_delay_ms = 3000

[[channels]]
id = "67890"
require_mention = true
"#;
    fs::write(config_path.as_std_path(), toml.as_bytes()).unwrap();

    let (loaded, error) = dione::config::reload_config(&state_dir).await;
    assert!(error.is_none(), "config should parse without errors");

    // Rate limit config.
    assert!(loaded.rate_limit.enabled);
    assert_eq!(loaded.rate_limit.max_tokens, Some(5));
    assert_eq!(loaded.rate_limit.window_secs, Some(120));
    assert_eq!(loaded.rate_limit.cooldown_secs, Some(60));

    // Delivery delays.
    assert_eq!(loaded.delivery_delay_ms(12345), 3000);
    assert_eq!(
        loaded.delivery_delay_ms(67890),
        0,
        "channel without delay config defaults to 0"
    );

    // Runtime rate limiter works.
    let runtime = loaded.rate_limit.clone().into_runtime();
    let mut limiter = RateLimiter::new(runtime);
    let sender = ParticipantId::new("u1");
    let channel = ChannelRef::new("12345");
    let now = Instant::now();

    for i in 0..5 {
        assert!(
            matches!(
                limiter.check_message(&sender, &channel, &[], now),
                RateLimitDecision::Allowed { .. }
            ),
            "message {i} should be allowed"
        );
    }
    assert!(
        matches!(
            limiter.check_message(&sender, &channel, &[], now),
            RateLimitDecision::Denied { .. }
        ),
        "6th message should be denied"
    );
}

/// Individual notifications have correct JSON-RPC structure.
#[test]
fn individual_notification_jsonrpc_structure() {
    let events = vec![
        msg_event(ChannelId::new(1), UserId::new(100), "first"),
        reaction_event(ChannelId::new(1), UserId::new(200)),
        msg_event(ChannelId::new(1), UserId::new(300), "second"),
    ];

    let notifications: Vec<serde_json::Value> = events
        .into_iter()
        .map(|event| test_helpers::make_notification(event).unwrap())
        .collect();

    assert_eq!(notifications.len(), 3);
    for n in &notifications {
        assert_eq!(n["jsonrpc"], "2.0");
        assert_eq!(n["method"], "notifications/claude/channel");
        assert!(n.get("id").is_none(), "notifications must not have an id");
        assert!(n["params"]["content"].is_string());
        assert!(n["params"]["meta"].is_object());
    }

    assert_eq!(notifications[0]["params"]["content"], "first");
    assert_eq!(notifications[1]["params"]["content"], "reacted with 👍");
    assert_eq!(notifications[2]["params"]["content"], "second");
}
