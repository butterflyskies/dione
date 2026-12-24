//! MCP projections of typed access requests and decisions.

use super::dispatch::mutation_receipt;
use crate::{
    access::{AccessApproval, AccessDenial, AccessError, AccessErrorKind},
    config::ConfigDurability,
    queue::AccessRequest,
    timestamp::Timestamp,
};
use serde_json::{Value, json};

pub(super) fn requests(requests: Vec<(AccessRequest, Timestamp)>) -> Value {
    let requests: Vec<Value> = requests
        .iter()
        .map(|(request, timestamp)| {
            json!({
                "platform": request.user_id.platform(),
                "user_id": request.user_id.to_string(),
                "username": request.username,
                "message_preview": request.message_preview,
                "timestamp": timestamp,
            })
        })
        .collect();
    json!({ "requests": requests })
}

pub(super) fn approval(result: Result<AccessApproval, AccessError>) -> Value {
    match result {
        Ok(receipt) => {
            let mut wire = mutation_receipt(receipt.generation(), receipt.durability());
            wire["username"] = receipt.username().into();
            wire["user_id"] = receipt.user_id().to_string().into();
            // The pending request stays exactly when durability is unknown.
            wire["request_retained"] =
                matches!(receipt.durability(), ConfigDurability::Unknown { .. }).into();
            wire
        }
        Err(error) => access_error(error),
    }
}

pub(super) fn denial(result: Result<AccessDenial, AccessError>) -> Value {
    match result {
        Ok(receipt) => json!({
            "ok": true,
            "username": receipt.username(),
            "user_id": receipt.user_id().to_string(),
        }),
        Err(error) => access_error(error),
    }
}

fn access_error(error: AccessError) -> Value {
    let message = match error.kind {
        AccessErrorKind::NoPendingRequest => {
            format!("no pending request for user {}", error.user_id)
        }
        AccessErrorKind::PersistConfig(source) => format!("failed to persist config: {source}"),
        kind @ (AccessErrorKind::SlackSeatTaken { .. }
        | AccessErrorKind::SlackDirectMessagesOff) => {
            format!("cannot approve Slack user {}: {kind}", error.user_id)
        }
    };
    json!({ "error": message })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        access::AccessCtx,
        config::{Config, LoadedConfig},
        queue::{AccessQueue, AccessRequest},
    };
    use camino::Utf8PathBuf;
    use serenity::model::id::UserId;
    use std::sync::Arc;
    use tempfile::TempDir;

    struct AccessFixture {
        access: AccessCtx,
        queue: Arc<tokio::sync::Mutex<AccessQueue>>,
        state_dir: Utf8PathBuf,
    }

    fn access_fixture(config: &str) -> (TempDir, AccessFixture) {
        let dir = TempDir::new().unwrap();
        let state_dir = Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).unwrap();
        std::fs::write(state_dir.join("config.toml"), config).unwrap();
        let queue = Arc::new(tokio::sync::Mutex::new(AccessQueue::load(&state_dir)));
        let access = AccessCtx::new(
            queue.clone(),
            Arc::new(LoadedConfig::try_from_raw(Config::default()).unwrap()),
            state_dir.clone(),
        );
        let ctx = AccessFixture {
            access,
            queue,
            state_dir,
        };
        (dir, ctx)
    }

    fn pending(user_id: u64) -> AccessRequest {
        AccessRequest {
            user_id: user_id.into(),
            username: "pending-user".to_owned(),
            message_preview: "please".to_owned(),
            timestamp: "2026-01-02T12:00:00Z".parse().unwrap(),
        }
    }

    fn normalize_generation(receipt: &mut Value) -> u64 {
        let generation = receipt["generation"].as_u64().unwrap();
        assert!(generation > 0);
        receipt["generation"] = json!("<generation>");
        generation
    }

    #[tokio::test]
    async fn access_contract_list_preserves_zero_ids_timezone_and_tie_order() {
        let (_dir, mut ctx) = access_fixture("");
        assert_eq!(requests(ctx.access.list().await), json!({"requests":[]}));
        ctx.access = AccessCtx::new(
            ctx.queue.clone(),
            Arc::new(
                LoadedConfig::try_from_raw(Config {
                    timezone: Some("America/Chicago".to_owned()),
                    ..Config::default()
                })
                .unwrap(),
            ),
            ctx.state_dir.clone(),
        );
        std::fs::write(
            ctx.state_dir.join("queue.json"),
            include_str!("../../tests/fixtures/access-requests.json"),
        )
        .unwrap();
        *ctx.queue.lock().await = AccessQueue::load(&ctx.state_dir);
        assert_eq!(
            requests(ctx.access.list().await),
            json!({"requests":[
                {"platform":"discord","user_id":"99","username":"pending-user","message_preview":"please","timestamp":"2026-01-01T06:00:00-06:00"},
                {"platform":"discord","user_id":"0","username":"pending-user","message_preview":"please","timestamp":"2026-01-02T06:00:00-06:00"},
                {"platform":"discord","user_id":"18446744073709551615","username":"pending-user","message_preview":"please","timestamp":"2026-01-02T06:00:00-06:00"},
                {"platform":"discord","user_id":"42","username":"pending-user","message_preview":"please","timestamp":"2026-01-02T06:00:00-06:00"}
            ]})
        );
    }

    #[tokio::test]
    async fn access_contract_durable_approval_reloads_and_is_idempotent() {
        for config in ["", "[access]\nallow_from = [\"42\"]\n"] {
            let (_dir, ctx) = access_fixture(config);
            assert!(ctx.queue.lock().await.enqueue(pending(42), 50));
            let mut receipt = approval(ctx.access.approve(UserId::new(42)).await);
            normalize_generation(&mut receipt);
            assert_eq!(
                receipt,
                json!({
                    "ok":true,"username":"pending-user","user_id":"42",
                    "generation":"<generation>","durability":"durable","request_retained":false
                })
            );
            assert!(ctx.queue.lock().await.list().is_empty());
            assert!(AccessQueue::load(&ctx.state_dir).list().is_empty());
            assert_eq!(
                crate::config::load_config(&ctx.state_dir).access.allow_from,
                vec!["42"]
            );
            assert_eq!(
                approval(ctx.access.approve(UserId::new(42)).await),
                json!({"error":"no pending request for user 42"})
            );
        }
    }

    #[tokio::test]
    async fn a_slack_approval_makes_the_first_dm_user_and_refuses_a_second() {
        let slack_request = |user: &str| AccessRequest {
            user_id: crate::queue::AccessRequester::Slack(user.parse().unwrap()),
            username: "Ada".to_owned(),
            message_preview: "hello?".to_owned(),
            timestamp: "2026-01-02T12:00:00Z".parse().unwrap(),
        };
        let slack = |user: &str| crate::queue::AccessRequester::Slack(user.parse().unwrap());
        let config = "[slack]\nallowed_channels = ['C1']\n";
        let (_dir, mut ctx) = access_fixture(config);
        ctx.access = AccessCtx::new(
            ctx.queue.clone(),
            Arc::new(LoadedConfig::try_from_raw(toml::from_str(config).unwrap()).unwrap()),
            ctx.state_dir.clone(),
        );
        assert!(ctx.queue.lock().await.enqueue(slack_request("UADA"), 50));
        assert_eq!(
            requests(ctx.access.list().await)["requests"][0]["platform"],
            "slack"
        );
        let mut receipt = approval(ctx.access.approve(slack("UADA")).await);
        normalize_generation(&mut receipt);
        assert_eq!(
            receipt,
            json!({
                "ok":true,"username":"Ada","user_id":"UADA",
                "generation":"<generation>","durability":"durable","request_retained":false
            })
        );
        assert!(AccessQueue::load(&ctx.state_dir).list().is_empty());
        let approved = crate::config::load_config(&ctx.state_dir);
        assert_eq!(
            approved
                .raw
                .slack
                .policy()
                .unwrap()
                .direct_message_user
                .map(|user| user.as_str().to_owned()),
            Some("UADA".to_owned())
        );

        ctx.access = AccessCtx::new(ctx.queue.clone(), approved, ctx.state_dir.clone());
        assert!(ctx.queue.lock().await.enqueue(slack_request("UBEA"), 50));
        let refused = approval(ctx.access.approve(slack("UBEA")).await);
        let message = refused["error"].as_str().unwrap();
        assert!(message.contains("UADA"), "{message}");
        assert!(message.contains("run a separate Dione"), "{message}");
        assert!(
            AccessQueue::load(&ctx.state_dir)
                .peek(slack("UBEA"))
                .is_some()
        );
        assert_eq!(
            crate::config::load_config(&ctx.state_dir)
                .raw
                .slack
                .direct_message_users(),
            [slack_user("UADA")].into()
        );
        assert_eq!(
            denial(ctx.access.deny(slack("UBEA")).await),
            json!({"ok":true,"username":"Ada","user_id":"UBEA"})
        );
    }

    #[tokio::test]
    async fn a_slack_approval_from_a_stale_snapshot_cannot_take_a_second_seat() {
        let request = |user: &str| AccessRequest {
            user_id: crate::queue::AccessRequester::Slack(user.parse().unwrap()),
            username: "Ada".to_owned(),
            message_preview: "hello?".to_owned(),
            timestamp: "2026-01-02T12:00:00Z".parse().unwrap(),
        };
        let slack = |user: &str| crate::queue::AccessRequester::Slack(user.parse().unwrap());
        // Both approvals read the same snapshot with no DM user, as two
        // concurrent calls do; the seat is checked against what is on disk.
        let (_dir, ctx) = access_fixture(
            "[slack]
allowed_channels = ['C1']
",
        );
        assert!(ctx.queue.lock().await.enqueue(request("UADA"), 50));
        assert!(ctx.queue.lock().await.enqueue(request("UBEA"), 50));
        assert_eq!(
            approval(ctx.access.approve(slack("UADA")).await)["ok"],
            true
        );
        let refused = approval(ctx.access.approve(slack("UBEA")).await);
        let message = refused["error"].as_str().unwrap();
        assert!(message.contains("UADA"), "{message}");
        assert!(message.contains("Slack DM users only"), "{message}");
        assert_eq!(
            crate::config::load_config(&ctx.state_dir)
                .raw
                .slack
                .direct_message_users(),
            [slack_user("UADA")].into()
        );
        assert!(
            AccessQueue::load(&ctx.state_dir)
                .peek(slack("UBEA"))
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_slack_approval_skips_the_broken_section_of_a_plugin_that_is_off() {
        let (_dir, ctx) = access_fixture(
            "[plugins]
off = ['periapsis']
[periapsis]
turn_timeout = 30
[slack]
allowed_channels = ['C1']
",
        );
        let user = || crate::queue::AccessRequester::Slack("UADA".parse().unwrap());
        let request = AccessRequest {
            user_id: user(),
            username: "Ada".to_owned(),
            message_preview: "hello?".to_owned(),
            timestamp: "2026-01-02T12:00:00Z".parse().unwrap(),
        };
        assert!(ctx.queue.lock().await.enqueue(request, 50));
        let receipt = approval(ctx.access.approve(user()).await);
        assert_eq!(receipt["ok"], true, "{receipt}");
    }

    fn slack_user(user: &str) -> crate::slack::SlackUserId {
        user.parse().unwrap()
    }

    #[tokio::test]
    async fn access_contract_missing_precedes_config_failure_and_failed_write_retains_request() {
        let (_dir, ctx) = access_fixture("[access]\nallow_from = 7\n");
        assert_eq!(
            approval(ctx.access.approve(UserId::new(42)).await),
            json!({"error":"no pending request for user 42"})
        );
        assert!(ctx.queue.lock().await.enqueue(pending(42), 50));
        assert_eq!(
            approval(ctx.access.approve(UserId::new(42)).await),
            json!({"error":"failed to persist config: allow_from is not an array"})
        );
        assert!(ctx.queue.lock().await.peek(42).is_some());
        assert!(AccessQueue::load(&ctx.state_dir).peek(42).is_some());
        assert_eq!(
            std::fs::read_to_string(ctx.state_dir.join("config.toml")).unwrap(),
            "[access]\nallow_from = 7\n"
        );
    }

    #[tokio::test]
    async fn access_contract_unknown_durability_retains_request_and_retry_completes() {
        let (_dir, ctx) = access_fixture("");
        assert!(ctx.queue.lock().await.enqueue(pending(42), 50));
        let failure =
            crate::config::fail_config_dir_fsync_for_test(ctx.state_dir.join("config.toml"));
        let mut receipt = approval(ctx.access.approve(UserId::new(42)).await);
        let first_generation = normalize_generation(&mut receipt);
        assert_eq!(
            receipt["warning"],
            format!(
                "config applied at generation {first_generation}, but parent-directory fsync failed: injected parent-directory fsync failure"
            )
        );
        receipt["warning"] = json!("<warning with verified generation>");
        assert_eq!(
            receipt,
            json!({
                "ok":true,"username":"pending-user","user_id":"42",
                "generation":"<generation>","durability":"unknown",
                "warning":"<warning with verified generation>","request_retained":true
            })
        );
        assert!(ctx.queue.lock().await.peek(42).is_some());
        assert!(AccessQueue::load(&ctx.state_dir).peek(42).is_some());
        assert_eq!(
            crate::config::load_config(&ctx.state_dir).access.allow_from,
            vec!["42"]
        );
        drop(failure);
        let mut retry = approval(ctx.access.approve(UserId::new(42)).await);
        assert!(normalize_generation(&mut retry) > first_generation);
        assert_eq!(
            retry,
            json!({
                "ok":true,"username":"pending-user","user_id":"42",
                "generation":"<generation>","durability":"durable","request_retained":false
            })
        );
        assert!(AccessQueue::load(&ctx.state_dir).list().is_empty());
        assert_eq!(
            crate::config::load_config(&ctx.state_dir).access.allow_from,
            vec!["42"]
        );
    }

    #[tokio::test]
    async fn access_contract_denial_persists_and_repeat_is_missing() {
        let (_dir, ctx) = access_fixture("");
        assert!(ctx.queue.lock().await.enqueue(pending(42), 50));
        assert_eq!(
            denial(ctx.access.deny(UserId::new(42)).await),
            json!({"ok":true,"username":"pending-user","user_id":"42"})
        );
        assert!(AccessQueue::load(&ctx.state_dir).list().is_empty());
        assert_eq!(
            denial(ctx.access.deny(UserId::new(42)).await),
            json!({"error":"no pending request for user 42"})
        );
        assert_eq!(
            std::fs::read_to_string(ctx.state_dir.join("config.toml")).unwrap(),
            ""
        );
    }

    #[tokio::test]
    async fn access_contract_queue_persistence_failure_is_best_effort() {
        for approve in [false, true] {
            let (_dir, ctx) = access_fixture("");
            assert!(ctx.queue.lock().await.enqueue(pending(42), 50));
            std::fs::create_dir(ctx.state_dir.join("queue.json.tmp")).unwrap();
            if approve {
                let mut receipt = approval(ctx.access.approve(UserId::new(42)).await);
                normalize_generation(&mut receipt);
                assert_eq!(
                    receipt,
                    json!({
                        "ok":true,"username":"pending-user","user_id":"42",
                        "generation":"<generation>","durability":"durable","request_retained":false
                    })
                );
                assert_eq!(
                    crate::config::load_config(&ctx.state_dir).access.allow_from,
                    vec!["42"]
                );
            } else {
                let receipt = denial(ctx.access.deny(UserId::new(42)).await);
                assert_eq!(
                    receipt,
                    json!({"ok":true,"username":"pending-user","user_id":"42"})
                );
            }
            assert!(ctx.queue.lock().await.list().is_empty());
            assert!(AccessQueue::load(&ctx.state_dir).peek(42).is_some());
        }
    }
}
