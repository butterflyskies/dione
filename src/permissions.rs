use crate::{
    discord::{ids::Snowflake, messaging::create_dm_channel, permission_click::PermissionButton},
    state::State,
};
use serenity::{
    builder::{CreateActionRow, CreateButton, CreateMessage},
    model::{
        channel::{Message, ReactionType},
        id::{ChannelId, MessageId},
    },
};
use thiserror::Error;

// ── Error type ────────────────────────────────────────────────────────────────

#[derive(Debug, Error)]
pub enum PermissionError {
    #[error("no admins configured")]
    NoAdmins,
    #[error("no admin could be sent the permission request")]
    NotDelivered,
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
/// Creates Allow/Deny buttons on the message. `PermissionButton` defines their
/// `custom_id`, which names this process as well as the request.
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

    let relay_id = {
        let mut locked = state.write().await;
        locked.begin_permission(request_id);
        locked.permission_relay_id().to_owned()
    };
    let button_id = |granted| PermissionButton::new(granted, &relay_id, request_id).custom_id();

    let allow_button = CreateButton::new(button_id(true))
        .label("Allow")
        .style(serenity::model::application::ButtonStyle::Success)
        .emoji(ReactionType::Unicode("✅".to_string()));

    let deny_button = CreateButton::new(button_id(false))
        .label("Deny")
        .style(serenity::model::application::ButtonStyle::Danger)
        .emoji(ReactionType::Unicode("❌".to_string()));

    let row = CreateActionRow::Buttons(vec![allow_button, deny_button]);

    for &admin_id in &config.admin_ids {
        if !state
            .read()
            .await
            .pending_permissions
            .contains_key(request_id)
        {
            return Ok(());
        }
        let msg = CreateMessage::new()
            .content(&content)
            .components(vec![row.clone()]);
        let Some(sent_msg) = dm_admin(http, admin_id, msg, "permission request").await else {
            continue;
        };
        let still_pending =
            state
                .write()
                .await
                .add_permission_prompt(request_id, sent_msg.channel_id, sent_msg.id);
        if !still_pending {
            delete_prompt(http, sent_msg.channel_id, sent_msg.id).await;
            return Ok(());
        }
    }

    // The request stays answerable even then: a send that failed here may still
    // have reached Discord.
    let undelivered = state
        .read()
        .await
        .pending_permissions
        .get(request_id)
        .is_some_and(|pending| pending.prompts.is_empty());
    if undelivered {
        return Err(PermissionError::NotDelivered);
    }
    Ok(())
}

/// Deletes an answered prompt, logging a failure.
pub(crate) async fn delete_prompt(
    http: &serenity::http::Http,
    channel_id: ChannelId,
    message_id: MessageId,
) {
    if let Err(error) = http.delete_message(channel_id, message_id, None).await {
        tracing::warn!(%message_id, %error, "failed to delete permission DM");
    }
}
