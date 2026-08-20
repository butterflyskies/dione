use serenity::{client::Client, model::gateway::GatewayIntents};

use crate::state::PresenceCapability;

fn gateway_intents(presence: PresenceCapability) -> GatewayIntents {
    let mut intents = GatewayIntents::DIRECT_MESSAGES
        | GatewayIntents::DIRECT_MESSAGE_REACTIONS
        | GatewayIntents::GUILDS
        | GatewayIntents::GUILD_MESSAGES
        | GatewayIntents::MESSAGE_CONTENT
        | GatewayIntents::GUILD_MESSAGE_REACTIONS
        | GatewayIntents::GUILD_VOICE_STATES;
    if presence.enabled() {
        intents |= GatewayIntents::GUILD_PRESENCES;
    }
    intents
}

/// Builds a serenity Discord [`Client`] with the standard intents and the given event handler.
pub async fn build_client(
    token: &str,
    handler: crate::discord::events::Handler,
    presence: PresenceCapability,
) -> serenity::Result<Client> {
    Client::builder(token, gateway_intents(presence))
        .event_handler(handler)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn privileged_presence_intent_is_opt_in() {
        assert!(
            !gateway_intents(PresenceCapability::configured(false))
                .contains(GatewayIntents::GUILD_PRESENCES)
        );
        assert!(
            gateway_intents(PresenceCapability::configured(true))
                .contains(GatewayIntents::GUILD_PRESENCES)
        );
    }
}
