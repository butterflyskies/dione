//! Clicks on the Allow and Deny buttons of a relayed permission request.
//!
//! The session gets the answer before Discord says so, and the person who
//! clicked is told when an answer couldn't be used.

use crate::{
    config::LoadedConfig,
    discord::events::NotificationEvent,
    permissions::delete_prompt,
    state::{NotTaken, State},
};
use serde_json::{Value, json};
use serenity::{
    builder::{CreateInteractionResponse, CreateInteractionResponseMessage},
    http::Http,
    model::application::ComponentInteraction,
};
use std::time::Duration;
use tokio::{
    sync::mpsc::Sender,
    time::{sleep, timeout},
};

/// How long the session has to accept an answer. Discord wants a response
/// within 3 seconds of the click.
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(1);

/// How long to leave a click to the process that posted the button. Discord
/// accepts one response per click, so answering first would hide the real one.
/// Longer than [`HANDOFF_TIMEOUT`], and still within Discord's 3 seconds.
const OTHER_PROCESS_GRACE: Duration = Duration::from_secs(2);

const NOT_AUTHORIZED: &str = "Not authorized.";
const NOT_HELD: &str = "Your answer wasn't used. Dione has restarted since this was posted, or it belongs to another session. If that session is still waiting, answer in its terminal.";
const ALREADY_ANSWERED: &str = "This request was already answered.";
const EDITED: &str = "Your Allow wasn't used. This request was edited after Dione posted it, so it may not show what the session asked for. Read it in the session's terminal and answer there. Deny still works here.";
const NOT_HANDED_OVER: &str =
    "The session didn't take your answer. Click again, or answer in its terminal.";

/// The meaning of a permission button's `custom_id`,
/// `perm:{allow|deny}:{relay_id}:{request_id}`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PermissionButton<'a> {
    granted: bool,
    /// The process that posted the button. Empty for a button posted by a
    /// release that didn't name it.
    relay_id: &'a str,
    request_id: &'a str,
}

impl<'a> PermissionButton<'a> {
    pub(crate) fn new(granted: bool, relay_id: &'a str, request_id: &'a str) -> Self {
        Self {
            granted,
            relay_id,
            request_id,
        }
    }

    pub(crate) fn custom_id(&self) -> String {
        let action = if self.granted { "allow" } else { "deny" };
        format!("perm:{action}:{}:{}", self.relay_id, self.request_id)
    }

    fn parse(custom_id: &'a str) -> Option<Self> {
        let (action, rest) = custom_id.strip_prefix("perm:")?.split_once(':')?;
        let granted = match action {
            "allow" => true,
            "deny" => false,
            _ => return None,
        };
        let (relay_id, request_id) = rest.split_once(':').unwrap_or(("", rest));
        Some(Self::new(granted, relay_id, request_id))
    }
}

/// Answers the permission request behind a clicked button. Ignores a component
/// that isn't a permission button.
pub(crate) async fn answer(
    http: &Http,
    config: &LoadedConfig,
    state: &State,
    session: &Sender<NotificationEvent>,
    click: &ComponentInteraction,
) {
    let Some(button) = PermissionButton::parse(&click.data.custom_id) else {
        return;
    };
    let PermissionButton {
        granted,
        relay_id,
        request_id,
    } = button;
    let user_id = click.user.id.get();

    // Before the admin check: another process may have another admin list, and
    // its refusal would hide the real response.
    if state.read().await.permission_relay_id() != relay_id {
        tracing::warn!(
            request_id,
            user_id,
            granted,
            "permission click not used: this process didn't post the button; Dione restarted, or another process uses the same bot token"
        );
        sleep(OTHER_PROCESS_GRACE).await;
        tell(http, click, NOT_HELD).await;
        return;
    }

    if !config.is_admin(user_id) {
        tracing::warn!(
            request_id,
            user_id,
            "permission click refused: not an admin"
        );
        tell(http, click, NOT_AUTHORIZED).await;
        return;
    }

    // Dione doesn't edit a prompt before it is answered, but its edit tool can,
    // also from another session with the same bot. The text may then hide what
    // would be allowed. Discord keeps this mark when the text is put back.
    if granted && click.message.edited_timestamp.is_some() {
        tracing::warn!(
            request_id,
            user_id,
            message_id = click.message.id.get(),
            "permission click not used: the prompt was edited after it was posted"
        );
        tell(http, click, EDITED).await;
        return;
    }

    // Reserve before taking the request, so it stays answerable when the
    // session can't take the answer.
    let Ok(Ok(slot)) = timeout(HANDOFF_TIMEOUT, session.reserve()).await else {
        tracing::error!(
            request_id,
            user_id,
            granted,
            "permission click not used: the session isn't taking events"
        );
        tell(http, click, NOT_HANDED_OVER).await;
        return;
    };
    let taken = state.write().await.take_permission(request_id, granted);
    let prompts = match taken {
        Ok(prompts) => prompts,
        Err(NotTaken::NotPending) => {
            tracing::info!(
                request_id,
                user_id,
                granted,
                "permission click not used: already answered"
            );
            tell(http, click, ALREADY_ANSWERED).await;
            return;
        }
        Err(NotTaken::AllowRefused(reason)) => {
            tracing::warn!(
                request_id,
                user_id,
                "permission click not used: the prompt shows only part of the request"
            );
            tell(http, click, reason).await;
            return;
        }
    };
    slot.send(NotificationEvent::PermissionResponse {
        request_id: request_id.to_owned(),
        granted,
    });
    tracing::info!(
        request_id,
        user_id,
        granted,
        "permission answer handed to the session"
    );

    // Claude Code doesn't say when a request was already answered in the
    // terminal, so claim only what is known.
    let label = if granted { "Allow" } else { "Deny" };
    // The prompt stays as the record of what was answered. Prompts are sized to
    // leave room for this line.
    // Sent without the builder, which can't keep attachments: it sends an empty
    // list, and Discord then removes the attached request.
    let kept: Vec<Value> = click
        .message
        .attachments
        .iter()
        .map(|file| json!({ "id": file.id }))
        .collect();
    let update = json!({
        "type": 7,
        "data": {
            "content": format!(
                "{}\n**{label}** sent to the session by <@{user_id}>",
                click.message.content
            ),
            "components": [],
            "attachments": kept,
        },
    });
    let answered = http
        .create_interaction_response(click.id, &click.token, &update, vec![])
        .await;
    let recorded = match answered {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(request_id, %error, "permission answer was used, but Discord refused the update; another process may have responded first");
            false
        }
    };
    // The other admins' copies, and this one if it couldn't be updated.
    for (channel_id, message_id) in prompts {
        if recorded && message_id == click.message.id {
            continue;
        }
        delete_prompt(http, channel_id, message_id).await;
    }
}

/// Tells only the person who clicked, and leaves the prompt as it is.
async fn tell(http: &Http, click: &ComponentInteraction, content: &str) {
    let response = CreateInteractionResponse::Message(
        CreateInteractionResponseMessage::new()
            .content(content)
            .ephemeral(true),
    );
    if let Err(error) = click.create_response(http, response).await {
        tracing::warn!(%error, content, "couldn't tell the person who clicked a permission button; another process may have responded first");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        permissions::{Shown, send_permission_request},
        state::SharedState,
    };
    use axum::{
        Router,
        body::Body,
        http::{Method, Response, StatusCode, Uri},
    };
    use std::{
        net::SocketAddr,
        sync::{Arc, Mutex},
    };
    use tokio::sync::{RwLock, mpsc, mpsc::Receiver, watch};

    const ADMIN: u64 = 111;
    const PROMPT: u64 = 9001;
    const REQUEST: &str = "abcde";

    type Calls = Arc<Mutex<Vec<(String, Value)>>>;

    /// A Discord API that records every call. It refuses interaction responses
    /// when `responded` is set, as Discord does once another process has
    /// responded. It holds a posted message back until `post_returns` is true.
    async fn discord(responded: bool, post_returns: watch::Receiver<bool>) -> (Arc<Http>, Calls) {
        let calls = Calls::default();
        let recorded = calls.clone();
        let app = Router::new().fallback(move |method: Method, uri: Uri, body: String| {
            let calls = recorded.clone();
            let mut post_returns = post_returns.clone();
            async move {
                let path = uri.path().to_owned();
                calls.lock().unwrap().push((
                    format!("{method} {path}"),
                    serde_json::from_str(&body).unwrap_or(Value::Null),
                ));
                let (status, body) = if path.ends_with("/callback") && responded {
                    (
                        StatusCode::BAD_REQUEST,
                        json!({"code": 40060, "message": "Interaction has already been acknowledged."}),
                    )
                } else if path.ends_with("/users/@me/channels") {
                    (
                        StatusCode::OK,
                        json!({"id": "4242", "type": 1, "last_message_id": null, "last_pin_timestamp": null, "recipients": [user(ADMIN)]}),
                    )
                } else if method == Method::POST && path.ends_with("/messages") {
                    post_returns.wait_for(|returns| *returns).await.unwrap();
                    (StatusCode::OK, prompt())
                } else {
                    (StatusCode::NO_CONTENT, Value::Null)
                };
                let body = if status == StatusCode::NO_CONTENT {
                    Body::empty()
                } else {
                    Body::from(body.to_string())
                };
                Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(body)
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (client(address), calls)
    }

    fn client(address: SocketAddr) -> Arc<Http> {
        let http = serenity::http::HttpBuilder::new("fake")
            .proxy(format!("http://{address}"))
            .ratelimiter_disabled(true)
            .build();
        Arc::new(http)
    }

    fn user(id: u64) -> Value {
        json!({"id": id.to_string(), "username": "admin", "discriminator": "0", "avatar": null, "bot": false})
    }

    fn prompt() -> Value {
        json!({
            "id": PROMPT.to_string(), "channel_id": "4242", "author": user(1), "content": "prompt",
            "timestamp": "2026-08-15T09:00:00+00:00", "edited_timestamp": null, "tts": false,
            "mention_everyone": false, "mentions": [], "mention_roles": [], "attachments": [],
            "embeds": [], "pinned": false, "type": 0
        })
    }

    fn click(custom_id: &str) -> ComponentInteraction {
        serde_json::from_value(json!({
            "id": "7001", "application_id": "7002", "type": 3, "token": "token", "version": 1,
            "data": {"custom_id": custom_id, "component_type": 2},
            "channel_id": "4242", "user": user(ADMIN), "message": prompt(), "locale": "en-US",
            "entitlements": [], "attachment_size_limit": 0
        }))
        .unwrap()
    }

    struct Relay {
        http: Arc<Http>,
        calls: Calls,
        config: LoadedConfig,
        state: State,
        session: Sender<NotificationEvent>,
        events: Receiver<NotificationEvent>,
    }

    impl Relay {
        async fn new(responded: bool, post_returns: watch::Receiver<bool>) -> Self {
            let (http, calls) = discord(responded, post_returns).await;
            let mut raw = Config::default();
            raw.access.admins = vec![ADMIN.to_string()];
            let (session, events) = mpsc::channel(4);
            Self {
                http,
                calls,
                config: LoadedConfig::from_raw(raw),
                state: Arc::new(RwLock::new(SharedState::new())),
                session,
                events,
            }
        }

        /// A relay whose request has been posted.
        async fn posted(responded: bool) -> Self {
            let (_returns, post_returns) = watch::channel(true);
            let relay = Self::new(responded, post_returns).await;
            relay.post().await;
            relay
        }

        async fn post(&self) {
            self.post_input("ls").await;
        }

        async fn post_input(&self, input_preview: &str) {
            send_permission_request(
                &self.http,
                &self.config,
                &self.state,
                REQUEST,
                "Bash",
                "run ls",
                input_preview,
            )
            .await
            .unwrap();
        }

        fn calls_to(&self, call: &str) -> Vec<Value> {
            let calls = self.calls.lock().unwrap();
            calls
                .iter()
                .filter(|(made, _)| made.starts_with(call.split(' ').next().unwrap()))
                .filter(|(made, _)| made.ends_with(call.split(' ').nth(1).unwrap()))
                .map(|(_, body)| body.clone())
                .collect()
        }

        /// The Allow button's ID as Discord received it.
        fn allow_id(&self) -> String {
            self.calls_to("POST /messages")[0]["components"][0]["components"][0]["custom_id"]
                .as_str()
                .unwrap()
                .to_owned()
        }

        async fn answer(&self, custom_id: &str) {
            self.answer_click(&click(custom_id)).await;
        }

        async fn answer_click(&self, click: &ComponentInteraction) {
            answer(&self.http, &self.config, &self.state, &self.session, click).await;
        }

        /// The answers that reached the session, as request ID and decision.
        fn answers(&mut self) -> Vec<(String, bool)> {
            let mut answers = Vec::new();
            while let Ok(event) = self.events.try_recv() {
                match event {
                    NotificationEvent::PermissionResponse {
                        request_id,
                        granted,
                    } => answers.push((request_id, granted)),
                    other => panic!("unexpected event: {other:?}"),
                }
            }
            answers
        }

        /// What the person who clicked was told, in order.
        fn told(&self) -> Vec<String> {
            self.calls_to("POST /callback")
                .iter()
                .map(|body| body["data"]["content"].as_str().unwrap().to_owned())
                .collect()
        }
    }

    fn allowed() -> (String, bool) {
        (REQUEST.to_owned(), true)
    }

    #[tokio::test]
    async fn an_answer_reaches_the_session_when_another_process_responded_first() {
        let mut relay = Relay::posted(true).await;
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.answers(), [allowed()]);
        assert_eq!(
            relay.calls_to(&format!("DELETE /messages/{PROMPT}")).len(),
            1
        );
    }

    #[tokio::test]
    async fn a_click_that_beats_the_post_response_reaches_the_session() {
        let (returns, post_returns) = watch::channel(false);
        let mut relay = Relay::new(false, post_returns).await;
        tokio::join!(relay.post(), async {
            while relay.calls_to("POST /messages").is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
            relay.answer(&relay.allow_id()).await;
            returns.send(true).unwrap();
        });
        assert_eq!(relay.answers(), [allowed()]);
        assert_eq!(
            relay.calls_to(&format!("DELETE /messages/{PROMPT}")).len(),
            1,
            "a prompt posted after its request was answered must not stay up"
        );
    }

    #[tokio::test]
    async fn a_second_click_is_told_so_and_not_sent() {
        let mut relay = Relay::posted(false).await;
        let allow = relay.allow_id();
        relay.answer(&allow).await;
        relay.answer(&allow.replace("allow", "deny")).await;
        assert_eq!(relay.answers(), [allowed()]);
        assert_eq!(
            relay.told(),
            [
                format!("prompt\n**Allow** sent to the session by <@{ADMIN}>"),
                ALREADY_ANSWERED.to_owned()
            ]
        );
    }

    #[tokio::test]
    async fn an_answered_prompt_keeps_the_attached_request() {
        let relay = Relay::posted(false).await;
        let mut clicked = click(&relay.allow_id());
        clicked.message.attachments = vec![
            serde_json::from_value(json!({
                "id": "555", "filename": "permission-request.txt", "size": 1,
                "url": "https://example.invalid/r", "proxy_url": "https://example.invalid/r"
            }))
            .unwrap(),
        ];
        answer(
            &relay.http,
            &relay.config,
            &relay.state,
            &relay.session,
            &clicked,
        )
        .await;
        assert_eq!(
            relay.calls_to("POST /callback")[0]["data"]["attachments"],
            json!([{ "id": "555" }])
        );
    }

    #[tokio::test]
    async fn the_answered_prompt_keeps_its_text_and_is_not_deleted() {
        let mut relay = Relay::posted(false).await;
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.answers(), [allowed()]);
        assert!(
            relay.told()[0].starts_with("prompt\n"),
            "{:?}",
            relay.told()
        );
        assert!(
            relay
                .calls_to(&format!("DELETE /messages/{PROMPT}"))
                .is_empty()
        );
    }

    /// A click on a prompt that shows its first text again after an edit.
    fn click_after_edit(custom_id: &str) -> ComponentInteraction {
        let mut clicked = click(custom_id);
        clicked.message.edited_timestamp = Some(clicked.message.timestamp);
        clicked
    }

    #[tokio::test]
    async fn an_edited_prompt_cannot_allow_and_another_admins_copy_still_can() {
        let mut relay = Relay::posted(false).await;
        let edited = click_after_edit(&relay.allow_id());
        relay.answer_click(&edited).await;
        assert!(relay.answers().is_empty());
        assert_eq!(relay.told(), [EDITED]);

        let mut other_copy = click(&relay.allow_id());
        other_copy.message.id = serenity::model::id::MessageId::new(PROMPT + 1);
        relay.answer_click(&other_copy).await;
        assert_eq!(relay.answers(), [allowed()]);
        assert_eq!(
            relay.calls_to(&format!("DELETE /messages/{PROMPT}")).len(),
            1,
            "the edited copy goes once the request is answered"
        );
    }

    #[tokio::test]
    async fn an_edited_prompt_can_still_deny() {
        let mut relay = Relay::posted(false).await;
        let deny = relay.allow_id().replace("allow", "deny");
        relay.answer_click(&click_after_edit(&deny)).await;
        assert_eq!(relay.answers(), [(REQUEST.to_owned(), false)]);
    }

    #[tokio::test]
    async fn somebody_who_is_not_an_admin_cannot_answer() {
        let mut relay = Relay::posted(false).await;
        let allow = relay.allow_id();
        for button in [allow.clone(), allow.replace("allow", "deny")] {
            let mut clicked = click(&button);
            clicked.user.id = serenity::model::id::UserId::new(ADMIN + 1);
            relay.answer_click(&clicked).await;
        }
        assert!(relay.answers().is_empty());
        assert_eq!(relay.told(), [NOT_AUTHORIZED, NOT_AUTHORIZED]);

        relay.answer(&allow).await;
        assert_eq!(relay.answers(), [allowed()], "the request stays open");
    }

    #[tokio::test]
    async fn a_request_too_long_for_the_message_can_only_be_denied() {
        let (_returns, post_returns) = watch::channel(true);
        let mut relay = Relay::new(false, post_returns).await;
        relay.post_input(&"x".repeat(3000)).await;
        // The message has no such button, so this one is built by hand.
        let allow = PermissionButton::new(
            true,
            relay.state.read().await.permission_relay_id(),
            REQUEST,
        )
        .custom_id();

        relay.answer(&allow).await;
        assert!(relay.answers().is_empty());
        assert_eq!(
            relay.told(),
            [Shown::CutByDione.why_not_allow().expect("a reason")]
        );

        relay.answer(&allow.replace("allow", "deny")).await;
        assert_eq!(relay.answers(), [(REQUEST.to_owned(), false)]);
    }

    #[tokio::test]
    async fn a_request_cut_by_claude_code_can_be_allowed() {
        let (_returns, post_returns) = watch::channel(true);
        let mut relay = Relay::new(false, post_returns).await;
        relay.post_input("ls ...").await;
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.answers(), [allowed()]);
    }

    #[tokio::test]
    async fn a_button_from_another_process_is_told_so_and_not_sent() {
        let mut relay = Relay::posted(false).await;
        relay.answer("perm:allow:elsewhere:abcde").await;
        let admins =
            std::mem::replace(&mut relay.config, LoadedConfig::from_raw(Config::default()));
        relay.answer("perm:allow:abcde").await;
        relay.config = admins;
        assert!(relay.answers().is_empty());
        assert_eq!(
            relay.told(),
            [NOT_HELD, NOT_HELD],
            "a process with other admins must not refuse a click that isn't its own"
        );
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.answers(), [allowed()]);
    }

    #[tokio::test]
    async fn a_button_from_before_a_restart_answers_no_later_request() {
        let before = Relay::posted(false).await;
        let mut after = Relay::posted(false).await;
        after.answer(&before.allow_id()).await;
        assert!(after.answers().is_empty(), "both requests have the same ID");
        assert_eq!(after.told(), [NOT_HELD]);
    }

    #[tokio::test]
    async fn the_session_gets_the_answer_before_discord_confirms_the_update() {
        let mut relay = Relay::posted(false).await;
        let allow = relay.allow_id();
        // Takes connections and never replies, so the update stays open.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        relay.http = client(silent.local_addr().unwrap());
        let mut events = std::mem::replace(&mut relay.events, mpsc::channel(1).1);

        let event = tokio::select! {
            () = relay.answer(&allow) => panic!("the update is still open"),
            event = timeout(Duration::from_secs(5), events.recv()) => {
                event.expect("the session must not wait for Discord")
            }
        };
        assert!(matches!(
            event,
            Some(NotificationEvent::PermissionResponse { granted: true, .. })
        ));
    }

    #[tokio::test]
    async fn an_answer_the_session_cannot_take_leaves_the_request_open() {
        let mut relay = Relay::posted(false).await;
        relay.events.close();
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.told(), [NOT_HANDED_OVER]);

        (relay.session, relay.events) = mpsc::channel(4);
        relay.answer(&relay.allow_id()).await;
        assert_eq!(relay.answers(), [allowed()]);
    }
}
