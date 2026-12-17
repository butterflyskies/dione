use crate::{
    discord::{ids::Snowflake, messaging::create_dm_channel},
    state::{PendingPermission, State},
};
use serenity::{
    builder::{CreateActionRow, CreateButton, CreateMessage},
    model::channel::{Message, ReactionType},
};
use thiserror::Error;

// ── Error type ────────────────────────────────────────────────────────────────

#[derive(Debug, Error)]
pub enum PermissionError {
    #[error("no admins configured")]
    NoAdmins,
}

// ── Public API ────────────────────────────────────────────────────────────────

/// Sends `message` to one admin's DM, logging any failure as `what`.
///
/// An admin ID of zero is skipped.
pub(crate) async fn dm_admin(
    http: &serenity::http::Http,
    admin_id: u64,
    message: CreateMessage,
    what: &str,
) -> Option<Message> {
    let Some(admin) = Snowflake::new(admin_id) else {
        tracing::warn!(admin_id, what, "skipping admin DM: admin_id is zero");
        return None;
    };
    let channel = match create_dm_channel(http, admin.user()).await {
        Ok(channel) => channel,
        Err(e) => {
            tracing::warn!(admin_id, what, error = %e, "failed to open DM with admin");
            return None;
        }
    };
    match channel.id.send_message(http, message).await {
        Ok(sent) => Some(sent),
        Err(e) => {
            tracing::warn!(admin_id, what, error = %e, "failed to send admin DM");
            None
        }
    }
}

/// Sends a permission request DM to all configured admins.
///
/// Creates Allow/Deny buttons on the message. The button `custom_id` values are
/// `perm:allow:{request_id}` and `perm:deny:{request_id}` so the interaction
/// handler in `events.rs` can parse them.
pub async fn send_permission_request(
    http: &serenity::http::Http,
    config: &crate::config::LoadedConfig,
    state: &State,
    request_id: &str,
    tool_name: &str,
    description: &str,
    input_preview: &str,
) -> Result<(), PermissionError> {
    if config.admin_ids.is_empty() {
        return Err(PermissionError::NoAdmins);
    }

    let content = format!(
        "**Permission request** — tool `{tool_name}`\n\
         Description: {description}\n\
         Input preview:\n```\n{input_preview}\n```\n\
         Request ID: `{request_id}`"
    );

    let allow_button = CreateButton::new(format!("perm:allow:{request_id}"))
        .label("Allow")
        .style(serenity::model::application::ButtonStyle::Success)
        .emoji(ReactionType::Unicode("✅".to_string()));

    let deny_button = CreateButton::new(format!("perm:deny:{request_id}"))
        .label("Deny")
        .style(serenity::model::application::ButtonStyle::Danger)
        .emoji(ReactionType::Unicode("❌".to_string()));

    let row = CreateActionRow::Buttons(vec![allow_button, deny_button]);

    for &admin_id in &config.admin_ids {
        let msg = CreateMessage::new()
            .content(&content)
            .components(vec![row.clone()]);
        let Some(sent_msg) = dm_admin(http, admin_id, msg, "permission request").await else {
            continue;
        };
        let mut locked = state.write().await;
        locked.pending_permissions.insert(
            sent_msg.id.get(),
            PendingPermission {
                request_id: request_id.to_string(),
                channel_id: sent_msg.channel_id,
                created_at: chrono::Utc::now(),
            },
        );
        // Record the prompt as a bot-sent message so its eventual
        // cleanup deletion is suppressed by the message_delete handler
        // instead of being delivered as a useless notification.
        locked.note_sent(sent_msg.id.get());
    }

    Ok(())
}
