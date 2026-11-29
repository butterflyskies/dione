//! The Codex resident inbox renders each shared event as one pinned channel frame.
use super::{CodexEventQueue, CodexThreadId, LegacyDiscordScope};
use crate::{
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    delivery::{Admission, Inbox, InboxErrorKind, InboxEvent},
};
use camino::Utf8PathBuf;
use serde_json::Value;
use std::time::Duration;
use tempfile::TempDir;

fn fixture(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/resident-inbox/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn queue(directory: &TempDir) -> CodexEventQueue {
    let path = Utf8PathBuf::from_path_buf(directory.path().to_owned()).unwrap();
    CodexEventQueue::load(
        &path,
        LegacyDiscordScope::new(ModuleInstanceId::new(
            ProviderId::new("discord").unwrap(),
            ModuleSlotId::new("primary").unwrap(),
        )),
    )
    .unwrap()
}

#[tokio::test]
async fn codex_renders_each_platform_event_as_its_pinned_channel_frame() {
    for platform in ["slack", "teams"] {
        let directory = TempDir::new().unwrap();
        let queue = queue(&directory);
        let inbox = Inbox::new(queue.clone());
        let event: InboxEvent =
            serde_json::from_value(fixture(&format!("{platform}-event"))).unwrap();
        let refused = inbox.admit(event.clone()).await.unwrap_err();
        assert_eq!(refused.kind, InboxErrorKind::Unavailable, "{platform}");
        let resident = queue.register_live_consumer().await.unwrap();
        let thread = CodexThreadId::parse("resident").unwrap();
        resident
            .bind_live_thread(Some(thread.clone()))
            .await
            .unwrap();
        assert!(matches!(
            inbox.admit(event.clone()).await.unwrap(),
            Admission::Committed
        ));
        assert!(matches!(
            inbox.admit(event).await.unwrap(),
            Admission::Duplicate
        ));
        let leased = resident
            .next_event(&thread, Duration::ZERO, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            leased.event,
            fixture(&format!("{platform}-codex-frame")),
            "{platform}"
        );
    }
}
