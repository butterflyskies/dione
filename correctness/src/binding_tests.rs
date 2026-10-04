use super::*;
use crate::{FixtureServer, bind};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publication_holds_inbox_lock_until_watch_write_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let queue = CodexEventQueue::load(&path).unwrap();
    let a = CodexThreadId::parse("thread-a").unwrap();
    queue.bind_live_thread(Some(a.clone())).await.unwrap();
    let (binding, watch) = tokio::sync::watch::channel(Some(a));
    let server = Arc::new(FixtureServer { codex_thread_binding: Some(binding), codex_queue: Some(queue.clone()) });
    let read_guard = watch.borrow();
    let task = tokio::spawn(async move { bind(&server, json!({"thread_id":"thread-b"})).await });
    let observed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let disk: Value = serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
            if disk["live_thread_id"] == "thread-b" { break; }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        queue.inbox.try_lock().is_err()
    }).await;
    drop(read_guard);
    tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    assert!(observed.unwrap(), "inbox mutex released before blocked watch publication completed");
    assert_eq!(*watch.borrow(), queue.inbox.lock().await.state.live_thread_id);
    println!("PASS: committed B retains inbox mutex while watch write is blocked by a reader");
}

#[tokio::test]
async fn unchanged_binding_does_not_send_watch_notification() {
    let dir = tempfile::tempdir().unwrap();
    let path = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let queue = CodexEventQueue::load(&path).unwrap();
    let (binding, mut watch) = tokio::sync::watch::channel(None);
    let server = FixtureServer { codex_thread_binding: Some(binding), codex_queue: Some(queue) };
    bind(&server, json!({"thread_id":"thread-a"})).await.unwrap();
    assert!(watch.has_changed().unwrap());
    watch.borrow_and_update();
    bind(&server, json!({"thread_id":"thread-a"})).await.unwrap();
    assert!(!watch.has_changed().unwrap());
}

#[tokio::test]
async fn prior_uncertainty_rejects_bind_before_mutation_and_keeps_a() {
    let dir = tempfile::tempdir().unwrap();
    let path = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let queue = CodexEventQueue::load(&path).unwrap();
    let a = CodexThreadId::parse("thread-a").unwrap();
    queue.bind_live_thread(Some(a.clone())).await.unwrap();
    queue.register_live_consumer().await.unwrap();
    let (binding, watch) = tokio::sync::watch::channel(Some(a.clone()));
    let server = FixtureServer { codex_thread_binding: Some(binding), codex_queue: Some(queue.clone()) };
    queue.inbox.lock().await.persist_failure = Some(PersistFailure::AfterRename);
    assert!(matches!(queue.enqueue(json!({"params":{"meta":{"message_id":"123"}}})).await,
        Err(CodexQueueError::InboxDurabilityUncertain { .. })));
    let error = bind(&server, json!({"thread_id":"thread-b"})).await.unwrap_err();
    assert!(error.contains("unconfirmed crash durability"));
    assert_eq!(*watch.borrow(), Some(a.clone()));
    assert_eq!(queue.inbox.lock().await.state.live_thread_id, Some(a));
    let disk: Value = serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
    assert_eq!(disk["live_thread_id"], "thread-a");
    println!("PASS: prior uncertainty barrier rejects requested B before mutation; disk/inbox/watch correctly stay A");
}

#[tokio::test]
async fn committed_uncertain_bind_publishes_b_and_delivers_without_rebind() {
    let dir = tempfile::tempdir().unwrap();
    let path = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
    let queue = CodexEventQueue::load(&path).unwrap();
    let a = CodexThreadId::parse("thread-a").unwrap();
    let b = CodexThreadId::parse("thread-b").unwrap();
    queue.bind_live_thread(Some(a.clone())).await.unwrap();
    let consumer = queue.register_live_consumer().await.unwrap();
    let (binding, watch) = tokio::sync::watch::channel(Some(a.clone()));
    let server = FixtureServer {
        codex_thread_binding: Some(binding),
        codex_queue: Some(queue.clone()),
    };
    queue.inbox.lock().await.persist_failure = Some(PersistFailure::AfterRename);
    let error = bind(&server, json!({"thread_id":"thread-b"})).await.unwrap_err();
    assert!(error.contains("unconfirmed crash durability"));
    assert_eq!(*watch.borrow(), Some(b.clone()));
    assert_eq!(queue.inbox.lock().await.state.live_thread_id, Some(b.clone()));
    let disk: Value = serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
    assert_eq!(disk["live_thread_id"], "thread-b");
    queue.inbox.lock().await.persist_failure = None;
    queue.enqueue(json!({"params":{"meta":{"message_id":"123"}}})).await.unwrap();
    let current = watch.borrow().clone().unwrap();
    assert_eq!(current, b);
    let event = queue.next_live_event(&consumer, &current, Duration::ZERO, DEFAULT_LEASE).await.unwrap().unwrap();
    assert_eq!(event.event["params"]["meta"]["message_id"], "123");
    queue.acknowledge(&consumer, &event.delivery_token).await.unwrap();
    assert_eq!(queue.status().await.queued, 0);
    println!("PASS: uncertainty retained and published B; recovered storage permits delivery without another bind or enqueue");
}

#[tokio::test]
async fn precommit_bind_failures_preserve_queue_watch_and_disk_a() {
    for stage in [PersistFailure::BeforeWrite, PersistFailure::BeforeRename] {
        let dir = tempfile::tempdir().unwrap();
        let path = Utf8PathBuf::from_path_buf(dir.path().to_owned()).unwrap();
        let queue = CodexEventQueue::load(&path).unwrap();
        let a = CodexThreadId::parse("thread-a").unwrap();
        queue.bind_live_thread(Some(a.clone())).await.unwrap();
        let (binding, watch) = tokio::sync::watch::channel(Some(a.clone()));
        let server = FixtureServer { codex_thread_binding: Some(binding), codex_queue: Some(queue.clone()) };
        queue.inbox.lock().await.persist_failure = Some(stage);
        assert!(bind(&server, json!({"thread_id":"thread-b"})).await.is_err());
        assert_eq!(*watch.borrow(), Some(a.clone()));
        assert_eq!(queue.inbox.lock().await.state.live_thread_id, Some(a));
        let disk: Value = serde_json::from_slice(&std::fs::read(path.join(INBOX_FILE_NAME)).unwrap()).unwrap();
        assert_eq!(disk["live_thread_id"], "thread-a");
    }
    println!("PASS: before-write and before-rename failures preserve disk/inbox/watch A");
}
