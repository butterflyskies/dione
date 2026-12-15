//! Runtime adapters for the linear verified-action proof core.
//!
//! Network clients and shared state live here so compile-fail tests can exercise
//! the proof API itself without replacing production dependencies with stubs.

use super::verified_action::{
    EventBinding, EventContext, RepresentedPrincipal, TransportProvider, VerifiedAppAction,
};
use crate::{
    config::TrustedWebhookCreators,
    pluralkit::{PkResolveError, PkResolver, VerifiedPkFacts},
    state::{State, observe_webhook_creator},
};
use serenity::{
    http::Http,
    model::{channel::Message, event::MessageUpdateEvent},
};
use std::time::Duration;

const DISCORD_VERIFICATION_DEADLINE: Duration = Duration::from_secs(5);

/// Binds a gateway update only when every supplied representation agrees.
/// `Ok(None)` is an update with no webhook; `Err` names the disagreement.
pub(crate) fn update_binding(
    event: &MessageUpdateEvent,
    old: Option<&Message>,
    new: Option<&Message>,
) -> Result<Option<EventBinding>, &'static str> {
    for message in [old, new].into_iter().flatten() {
        if message.id != event.id || message.channel_id != event.channel_id {
            return Err("message coordinates disagree");
        }
        if message.guild_id != event.guild_id {
            return Err("message context disagrees");
        }
        if let Some(event_author) = event.author.as_ref()
            && event_author.id != message.author.id
        {
            return Err("message author disagrees");
        }
    }

    if let (Some(event_content), Some(new_message)) = (event.content.as_ref(), new)
        && event_content != &new_message.content
    {
        return Err("message content disagrees");
    }
    if let (Some(old_message), Some(new_message)) = (old, new)
        && old_message.author.id != new_message.author.id
    {
        return Err("message author disagrees");
    }
    if let (Some(old_message), Some(new_message)) = (old, new)
        && old_message.webhook_id != new_message.webhook_id
    {
        return Err("webhook presence disagrees");
    }
    if let Some(event_webhook) = event.webhook_id {
        for message in [old, new].into_iter().flatten() {
            if message.webhook_id != event_webhook {
                return Err("webhook presence disagrees");
            }
        }
    }

    let event_webhook = event.webhook_id.flatten();
    let mut webhook_id = event_webhook;
    for supplied in [
        old.and_then(|m| m.webhook_id),
        new.and_then(|m| m.webhook_id),
    ] {
        if let (Some(left), Some(right)) = (webhook_id, supplied)
            && left != right
        {
            return Err("webhook binding disagrees");
        }
        webhook_id = webhook_id.or(supplied);
    }
    if event.webhook_id == Some(None) && webhook_id.is_some() {
        return Err("webhook presence disagrees");
    }
    let Some(webhook_id) = webhook_id else {
        return Ok(None);
    };

    let context = event
        .guild_id
        .map_or(EventContext::DirectMessage, EventContext::Guild);
    Ok(Some(EventBinding::from_update(
        event.id,
        event.channel_id,
        context,
        webhook_id,
    )))
}

/// Selects the provider for an observed creator under the current trust list.
///
/// Trust admits a creator to provider selection; it does not invent a
/// provider. A creator on `access.trusted_webhook_creators` maps through
/// [`TransportProvider::from_creator_user_id`], so a trusted PluralKit
/// creator gets represented-principal resolution. Every other observed
/// creator — untrusted, or trusted but unknown to any resolver — is a
/// [`TransportProvider::GenericWebhook`] and resolves app-only (#363).
fn trusted_provider(trusted: &TrustedWebhookCreators, creator_user_id: u64) -> TransportProvider {
    if trusted.contains(creator_user_id) {
        TransportProvider::from_creator_user_id(creator_user_id)
    } else {
        TransportProvider::GenericWebhook
    }
}

/// Verifies one Discord webhook event and resolves its represented principal.
///
/// The creator cache stores only positive Discord facts. Trust and provider
/// classification are repeated for each event under the supplied config
/// snapshot, so cached observations never become durable authorization
/// verdicts and a reload of `trusted_webhook_creators` applies at once.
pub(crate) async fn resolve(
    http: &Http,
    state: &State,
    trusted: &TrustedWebhookCreators,
    pluralkit: &PkResolver,
    binding: EventBinding,
) -> Option<VerifiedAppAction> {
    let webhook_id = binding.webhook_id();
    resolve_with(
        trusted,
        binding,
        observe_webhook_creator(http, state, webhook_id),
        async |binding| pluralkit.resolve_verified_facts(binding).await,
    )
    .await
}

/// The verify-and-resolve path over injected sources. An unobserved creator,
/// or one not observed within the deadline, is never verified (`None`).
/// Generic webhooks resolve app-only without consulting `facts`; every
/// PluralKit failure is unavailable, never app-only.
async fn resolve_with(
    trusted: &TrustedWebhookCreators,
    binding: EventBinding,
    creator: impl Future<Output = Option<u64>>,
    facts: impl AsyncFnOnce(&EventBinding) -> Result<VerifiedPkFacts, PkResolveError>,
) -> Option<VerifiedAppAction> {
    let creator_user_id = tokio::time::timeout(DISCORD_VERIFICATION_DEADLINE, creator)
        .await
        .ok()
        .flatten()?;
    let provider = trusted_provider(trusted, creator_user_id);
    Some(match provider {
        TransportProvider::GenericWebhook => VerifiedAppAction::app_only(binding, provider),
        TransportProvider::PluralKit => match facts(&binding).await {
            Ok(VerifiedPkFacts {
                discord_user_id,
                system_id,
                member_id,
            }) => VerifiedAppAction::represented(
                binding,
                provider,
                RepresentedPrincipal::from_verified_facts(discord_user_id, system_id, member_id),
            ),
            Err(_) => VerifiedAppAction::unavailable(binding, provider),
        },
    })
}

#[cfg(test)]
pub(super) async fn resolve_test_create_with_sources(
    event: Message,
    creator: impl Future<Output = Option<u64>>,
    facts: impl Future<Output = Result<VerifiedPkFacts, PkResolveError>>,
) -> Option<VerifiedAppAction> {
    let binding = EventBinding::from_message(&event)?;
    resolve_test_update_with_sources(binding, creator, facts).await
}

#[cfg(test)]
pub(super) async fn resolve_test_update_with_sources(
    binding: EventBinding,
    creator: impl Future<Output = Option<u64>>,
    facts: impl Future<Output = Result<VerifiedPkFacts, PkResolveError>>,
) -> Option<VerifiedAppAction> {
    resolve_with(
        &TrustedWebhookCreators::default(),
        binding,
        creator,
        async move |_| facts.await,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ChannelConfig, Config, LoadedConfig},
        discord::verified_action::{
            LifecycleProvenance, PLURALKIT_APPLICATION_ID, VerifiedActionGate, VerifiedGateVerdict,
        },
    };
    use proptest::prelude::*;
    use serenity::model::id::UserId;
    use std::future::ready;

    fn message(
        id: u64,
        channel_id: u64,
        guild_id: Option<u64>,
        webhook_id: Option<u64>,
    ) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": id.to_string(),
            "channel_id": channel_id.to_string(),
            "guild_id": guild_id.map(|id| id.to_string()),
            "author": {"id":"7","username":"proxy","discriminator":"0","bot":false},
            "content": "edited",
            "timestamp": "2026-08-16T00:00:00Z",
            "edited_timestamp": "2026-08-16T00:00:01Z",
            "tts": false,
            "mention_everyone": false,
            "mentions": [],
            "mention_roles": [],
            "attachments": [],
            "embeds": [],
            "pinned": false,
            "type": 0,
            "webhook_id": webhook_id.map(|id| id.to_string())
        }))
        .expect("valid message")
    }

    fn update(guild_id: Option<u64>, webhook: Option<serde_json::Value>) -> MessageUpdateEvent {
        let mut value = serde_json::json!({
            "id":"10",
            "channel_id":"20",
            "guild_id":guild_id.map(|id| id.to_string()),
            "author":{"id":"7","username":"proxy","discriminator":"0","bot":false},
            "content":"edited",
            "edited_timestamp":"2026-08-16T00:00:01Z"
        });
        if let Some(webhook) = webhook {
            value["webhook_id"] = webhook;
        }
        serde_json::from_value(value).expect("valid update")
    }

    fn binding(id: u64) -> EventBinding {
        EventBinding::from_message(&message(id, 20, Some(30), Some(40))).expect("webhook binding")
    }

    fn represented(user: u64) -> Result<VerifiedPkFacts, PkResolveError> {
        Ok(VerifiedPkFacts {
            discord_user_id: UserId::new(user),
            system_id: None,
            member_id: None,
        })
    }

    async fn resolve_as(
        trusted: &TrustedWebhookCreators,
        id: u64,
        creator: u64,
        facts: Result<VerifiedPkFacts, PkResolveError>,
    ) -> VerifiedAppAction {
        resolve_with(
            trusted,
            binding(id),
            ready(Some(creator)),
            async move |_| facts,
        )
        .await
        .expect("observed creator verifies")
    }

    fn config_with_channel(channel: ChannelConfig) -> LoadedConfig {
        let mut raw = Config::default();
        raw.channels.push(channel);
        LoadedConfig::from_raw(raw)
    }

    /// The live channel-20 identity rule, as delivery and observation apply it.
    fn gate(action: VerifiedAppAction, config: &LoadedConfig) -> VerifiedGateVerdict {
        let policy = config.channel_policy(20).expect("configured channel");
        VerifiedActionGate::evaluate(action, |provenance| {
            crate::gate::channel_admits(policy, 7, Some(provenance))
        })
    }

    fn restricted(restricted: bool) -> LoadedConfig {
        config_with_channel(ChannelConfig {
            id: "20".into(),
            allow_from: if restricted {
                vec!["1".into()]
            } else {
                Vec::new()
            },
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn generic_webhook_resolves_app_only_without_consulting_pk() {
        let pluralkit = PkResolver::with_defaults();
        let resolve_generic = async |id: u64| {
            resolve_with(
                &TrustedWebhookCreators::default(),
                binding(id),
                ready(Some(999)),
                async |binding| pluralkit.resolve_verified_facts(binding).await,
            )
            .await
        };

        let unrestricted = resolve_generic(10).await.expect("generic webhook verifies");
        assert_eq!(unrestricted.provider(), TransportProvider::GenericWebhook);
        assert!(matches!(
            gate(unrestricted, &restricted(false)),
            VerifiedGateVerdict::Allow(facts) if facts.provenance() == &LifecycleProvenance::AppOnly
        ));

        let denied = resolve_generic(11)
            .await
            .expect("resolution ignores channel policy");
        assert!(matches!(
            gate(denied, &restricted(true)),
            VerifiedGateVerdict::Deny
        ));
        assert_eq!(
            pluralkit.verified_fact_resolution_attempts(),
            0,
            "generic provider dispatch must not consult PluralKit"
        );
    }

    #[tokio::test]
    async fn provider_failures_never_become_app_only() {
        for error in [
            PkResolveError::NotFound,
            PkResolveError::Timeout,
            PkResolveError::InvalidResponse("bad".to_string()),
        ] {
            let action = resolve_as(
                &TrustedWebhookCreators::default(),
                10,
                PLURALKIT_APPLICATION_ID,
                Err(error),
            )
            .await;
            assert!(matches!(
                gate(action, &restricted(false)),
                VerifiedGateVerdict::Allow(facts)
                    if facts.provenance() == &LifecycleProvenance::Unavailable
            ));
        }
    }

    #[tokio::test]
    async fn unobserved_creator_is_never_verified() {
        let action = resolve_with(
            &TrustedWebhookCreators::default(),
            binding(10),
            ready(None),
            async |_| represented(42),
        )
        .await;
        assert!(action.is_none());
    }

    #[test]
    fn raw_update_can_form_complete_candidate_without_new_message() {
        let event = update(None, Some(serde_json::json!("40")));
        assert!(
            update_binding(&event, None, None)
                .expect("consistent")
                .is_some()
        );
    }

    // #323: trust comes from `access.trusted_webhook_creators`, not from a
    // hardcoded list. Trust selects the provider; it never drops a creator
    // outright, because #363 gives every observed creator the app-only
    // generic provider.
    #[tokio::test]
    async fn trusted_creator_gate_consults_config_list() {
        let shipped = TrustedWebhookCreators::default();
        assert_eq!(
            trusted_provider(&shipped, PLURALKIT_APPLICATION_ID),
            TransportProvider::PluralKit,
            "the shipped list trusts PluralKit"
        );
        assert_eq!(
            trusted_provider(&shipped, 1),
            TransportProvider::GenericWebhook,
            "an untrusted creator is generic (app-only), not dropped"
        );

        let distrusts_pk = TrustedWebhookCreators::from_ids([1]);
        assert_eq!(
            trusted_provider(&distrusts_pk, PLURALKIT_APPLICATION_ID),
            TransportProvider::GenericWebhook,
            "a list without PluralKit demotes PluralKit webhooks to app-only"
        );
        assert_eq!(
            trusted_provider(&distrusts_pk, 1),
            TransportProvider::GenericWebhook,
            "a trusted creator with no resolver stays generic (app-only)"
        );

        let both = TrustedWebhookCreators::from_ids([PLURALKIT_APPLICATION_ID, 1]);
        assert_eq!(
            resolve_as(&both, 10, PLURALKIT_APPLICATION_ID, represented(42))
                .await
                .provider(),
            TransportProvider::PluralKit
        );
        assert_eq!(
            resolve_as(
                &TrustedWebhookCreators::from_ids([]),
                10,
                PLURALKIT_APPLICATION_ID,
                represented(42),
            )
            .await
            .provider(),
            TransportProvider::GenericWebhook,
            "an empty trust list leaves PluralKit with no resolver: app-only"
        );
    }

    // #323 boundary: trust admits a creator to provider resolution only. The
    // represented principal still passes the ordinary verified-action gate, so
    // a trusted creator's webhook whose human is not in `allow_from` is denied.
    #[tokio::test]
    async fn trusted_creator_does_not_bypass_represented_principal_gate() {
        let mut raw = Config::default();
        raw.access.trusted_webhook_creators =
            vec![PLURALKIT_APPLICATION_ID.to_string(), "1".to_string()];
        raw.channels.push(ChannelConfig {
            id: "20".into(),
            require_mention: false,
            allow_from: vec!["42".into()],
            ..Default::default()
        });
        let config = LoadedConfig::from_raw(raw);
        assert!(config.is_trusted_webhook_creator(1));

        let denied = resolve_as(
            &config.trusted_webhook_creators,
            10,
            PLURALKIT_APPLICATION_ID,
            represented(43),
        )
        .await;
        assert!(
            matches!(gate(denied, &config), VerifiedGateVerdict::Deny),
            "a trusted creator's webhook whose human is not in allow_from is denied"
        );

        let allowed = resolve_as(
            &config.trusted_webhook_creators,
            11,
            PLURALKIT_APPLICATION_ID,
            represented(42),
        )
        .await;
        assert!(
            matches!(gate(allowed, &config), VerifiedGateVerdict::Allow(_)),
            "the same webhook is admitted when its human is in allow_from"
        );
    }

    #[test]
    fn webhook_transport_candidate_does_not_trust_author_bot_flag() {
        let event = message(10, 20, Some(30), Some(40));
        assert!(!event.author.bot);
        let binding = EventBinding::from_message(&event)
            .expect("webhook binding forms independently of author.bot");
        assert_eq!(binding.webhook_id().get(), 40);
    }

    #[test]
    fn missing_webhook_stays_passive_and_context_conflicts_fail_closed() {
        let event = update(None, None);
        assert!(
            update_binding(&event, None, None)
                .expect("consistent")
                .is_none()
        );
        let guild_message = message(10, 20, Some(30), Some(40));
        assert!(update_binding(&event, None, Some(&guild_message)).is_err());
    }

    #[test]
    fn full_old_new_webhook_presence_disagreement_fails_closed() {
        let event = update(Some(30), None);
        let old = message(10, 20, Some(30), Some(40));
        let new = message(10, 20, Some(30), None);
        assert!(update_binding(&event, Some(&old), Some(&new)).is_err());

        let event = update(Some(30), Some(serde_json::json!("40")));
        assert!(update_binding(&event, None, Some(&new)).is_err());
    }

    #[test]
    fn omitted_event_author_does_not_hide_old_new_author_conflict() {
        let mut event = update(Some(30), None);
        event.author = None;
        let old = message(10, 20, Some(30), Some(40));
        let mut new = message(10, 20, Some(30), Some(40));
        new.author.id = serenity::model::id::UserId::new(8);
        assert!(update_binding(&event, Some(&old), Some(&new)).is_err());
    }

    #[tokio::test]
    async fn malformed_and_zero_user_selectors_preserve_fail_closed_intent() {
        for selector in ["not-a-snowflake", "0"] {
            let config = config_with_channel(ChannelConfig {
                id: "20".into(),
                require_mention: false,
                allow_from: vec![selector.into()],
                ..Default::default()
            });
            assert!(
                config
                    .channel_policy(20)
                    .expect("configured channel")
                    .has_identity_filter()
            );
            let app_only =
                resolve_as(&TrustedWebhookCreators::default(), 10, 999, represented(42)).await;
            assert!(matches!(gate(app_only, &config), VerifiedGateVerdict::Deny));
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn arbitrary_malformed_identity_selectors_deny_unresolved_classes(
            invalid_users in proptest::collection::vec(".{0,24}", 1..6),
            invalid_systems in proptest::collection::vec(".{0,24}", 1..6),
            invalid_members in proptest::collection::vec(".{0,24}", 1..6),
        ) {
            let channels = [
                ChannelConfig {
                    id: "20".into(),
                    allow_from: invalid_users
                        .into_iter()
                        .map(|value| format!("x{value}"))
                        .collect(),
                    ..Default::default()
                },
                ChannelConfig {
                    id: "20".into(),
                    allow_pk_systems: invalid_systems
                        .into_iter()
                        .map(|value| format!("not-uuid-{value}"))
                        .collect(),
                    ..Default::default()
                },
                ChannelConfig {
                    id: "20".into(),
                    allow_pk_members: invalid_members
                        .into_iter()
                        .map(|value| format!("not-uuid-{value}"))
                        .collect(),
                    ..Default::default()
                },
            ];
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("test runtime");
            for channel in channels {
                let config = config_with_channel(channel);
                prop_assert!(config.channel_policy(20).expect("configured channel").has_identity_filter());
                for creator_and_facts in [
                    (999, represented(42)),
                    (PLURALKIT_APPLICATION_ID, Err(PkResolveError::NotFound)),
                ] {
                    let (creator, facts) = creator_and_facts;
                    let action = runtime.block_on(resolve_as(
                        &TrustedWebhookCreators::default(),
                        10,
                        creator,
                        facts,
                    ));
                    prop_assert!(matches!(gate(action, &config), VerifiedGateVerdict::Deny));
                }
            }
        }
    }
}
