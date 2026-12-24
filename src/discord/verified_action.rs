//! Linear proof types for verified Discord app actions.
//!
//! This module owns the construction boundary. Runtime verification and
//! resolution live in the sibling adapter module; handlers consume these
//! linear actions without reconstructing their proof fields.

use serenity::model::{
    channel::Message,
    id::{ChannelId, GuildId, MessageId, UserId, WebhookId},
};
use uuid::Uuid;

/// Discord application (bot user) ID of the official PluralKit deployment.
///
/// This is the creator ID Discord reports on PluralKit-owned proxy webhooks.
/// It is the shipped default of `access.trusted_webhook_creators` and the only
/// creator [`TransportProvider`] can currently resolve to a represented principal. Defined here (not in
/// the `pluralkit` module) because the compile-fail UI tests include this file
/// standalone.
pub(crate) const PLURALKIT_APPLICATION_ID: u64 = 466_378_653_216_014_359;

/// Whether an event occurred in a guild or a direct message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum EventContext {
    /// The event occurred in the identified guild.
    Guild(GuildId),
    /// The event occurred in a direct-message channel.
    DirectMessage,
}

impl EventContext {
    /// The guild context when Discord names a guild, else a direct message.
    pub(crate) fn of(guild_id: Option<GuildId>) -> Self {
        guild_id.map_or(Self::DirectMessage, Self::Guild)
    }
}

/// The complete immutable coordinates of one Discord webhook event.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct EventBinding {
    message_id: MessageId,
    channel_id: ChannelId,
    context: EventContext,
    webhook_id: WebhookId,
}

impl EventBinding {
    /// Binds a webhook message to its own coordinates. `None` when the message
    /// did not arrive through a webhook. That includes the answer to a bot's
    /// slash command: its webhook ID is the application's own, and no webhook
    /// with that ID can be looked up.
    pub(crate) fn from_message(message: &Message) -> Option<Self> {
        Some(Self {
            message_id: message.id,
            channel_id: message.channel_id,
            context: EventContext::of(message.guild_id),
            webhook_id: message.webhook_id.filter(|webhook| {
                message
                    .application_id
                    .is_none_or(|application| application.get() != webhook.get())
            })?,
        })
    }

    pub(super) fn from_update(
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        webhook_id: WebhookId,
    ) -> Self {
        Self {
            message_id,
            channel_id,
            context,
            webhook_id,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        webhook_id: WebhookId,
    ) -> Self {
        Self::from_update(message_id, channel_id, context, webhook_id)
    }

    /// Returns the bound Discord message ID.
    pub(crate) fn message_id(&self) -> MessageId {
        self.message_id
    }

    /// Returns the bound Discord channel ID.
    pub(crate) fn channel_id(&self) -> ChannelId {
        self.channel_id
    }

    /// Returns the bound guild or direct-message context.
    pub(crate) fn context(&self) -> EventContext {
        self.context
    }

    /// Returns the bound Discord webhook ID.
    pub(crate) fn webhook_id(&self) -> WebhookId {
        self.webhook_id
    }

    /// Whether this binding names exactly the given event coordinates.
    pub(crate) fn matches(
        &self,
        message_id: MessageId,
        channel_id: ChannelId,
        context: EventContext,
        webhook_id: WebhookId,
    ) -> bool {
        self.message_id == message_id
            && self.channel_id == channel_id
            && self.context == context
            && self.webhook_id == webhook_id
    }
}

/// A supported provider selected from verified Discord creator facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransportProvider {
    /// The official PluralKit Discord application.
    PluralKit,
    /// A webhook whose observed creator is not a recognized proxy provider.
    /// Carries no represented principal: resolution is always app-only, so
    /// restricted channels fail closed on these messages.
    GenericWebhook,
}

impl TransportProvider {
    /// Maps an observed webhook creator to the provider that can resolve it.
    ///
    /// Only PluralKit has a represented-principal resolver today; any other
    /// observed creator is a [`Self::GenericWebhook`] (#363). Callers must
    /// already have checked the creator against
    /// `access.trusted_webhook_creators`: an untrusted creator never reaches
    /// this mapping and is classified generic instead.
    pub(super) fn from_creator_user_id(creator_user_id: u64) -> Self {
        match creator_user_id {
            PLURALKIT_APPLICATION_ID => Self::PluralKit,
            _ => Self::GenericWebhook,
        }
    }
}

/// A represented principal attested by the verified provider.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RepresentedPrincipal {
    discord_user_id: UserId,
    system_id: Option<Uuid>,
    member_id: Option<Uuid>,
}

impl RepresentedPrincipal {
    pub(super) fn from_verified_facts(
        discord_user_id: UserId,
        system_id: Option<Uuid>,
        member_id: Option<Uuid>,
    ) -> Self {
        Self {
            discord_user_id,
            system_id,
            member_id,
        }
    }
}

/// The one outcome of principal resolution.
#[derive(Debug)]
enum ResolvedState {
    AppOnly { creator: UserId },
    Represented(RepresentedPrincipal),
    Unavailable,
    Unverified,
}

/// One verified, resolved app action. Linear: no `Clone`, private fields,
/// consumed by the gate.
#[derive(Debug)]
pub(crate) struct VerifiedAppAction {
    provider: TransportProvider,
    binding: EventBinding,
    state: ResolvedState,
}

impl VerifiedAppAction {
    /// The app acted only as itself. `creator` made the webhook it posted through.
    pub(super) fn app_only(
        binding: EventBinding,
        provider: TransportProvider,
        creator: UserId,
    ) -> Self {
        Self {
            provider,
            binding,
            state: ResolvedState::AppOnly { creator },
        }
    }

    /// The provider attested a represented principal.
    pub(super) fn represented(
        binding: EventBinding,
        provider: TransportProvider,
        principal: RepresentedPrincipal,
    ) -> Self {
        Self {
            provider,
            binding,
            state: ResolvedState::Represented(principal),
        }
    }

    /// The provider could not resolve the represented principal.
    pub(super) fn unavailable(binding: EventBinding, provider: TransportProvider) -> Self {
        Self {
            provider,
            binding,
            state: ResolvedState::Unavailable,
        }
    }

    /// Discord didn't say who made the webhook, so its provider is unknown too.
    /// It counts as generic, which never carries a represented principal.
    pub(super) fn unverified(binding: EventBinding) -> Self {
        Self {
            provider: TransportProvider::GenericWebhook,
            binding,
            state: ResolvedState::Unverified,
        }
    }

    /// Returns the immutable event binding carried by this action.
    pub(crate) fn binding(&self) -> &EventBinding {
        &self.binding
    }

    /// Returns the verified transport provider.
    #[cfg(test)]
    pub(crate) fn provider(&self) -> TransportProvider {
        self.provider
    }
}

/// The consuming verdict returned by the verified-action gate.
#[derive(Debug)]
pub(crate) enum VerifiedGateVerdict {
    /// The action was allowed and yielded durable admission facts.
    Allow(LifecycleAdmissionFacts),
    /// The action was denied and its linear proof was destroyed.
    Deny,
}

/// The only gate surface for a resolved verified app action.
pub(crate) struct VerifiedActionGate;

impl VerifiedActionGate {
    /// Consumes one resolved action exactly once. `admits` is the channel
    /// identity rule over the live policy, applied to the resolved sender.
    pub(crate) fn evaluate(
        action: VerifiedAppAction,
        admits: impl FnOnce(&LifecycleProvenance) -> bool,
    ) -> VerifiedGateVerdict {
        let VerifiedAppAction {
            provider,
            binding,
            state,
        } = action;
        let provenance = match state {
            ResolvedState::AppOnly { creator } => LifecycleProvenance::AppOnly { creator },
            ResolvedState::Represented(principal) => LifecycleProvenance::Represented {
                discord_user_id: principal.discord_user_id,
                system_id: principal.system_id,
                member_id: principal.member_id,
            },
            ResolvedState::Unavailable => LifecycleProvenance::Unavailable,
            ResolvedState::Unverified => LifecycleProvenance::Unverified,
        };
        if !admits(&provenance) {
            return VerifiedGateVerdict::Deny;
        }
        VerifiedGateVerdict::Allow(LifecycleAdmissionFacts {
            binding,
            provider,
            provenance,
        })
    }
}

/// Durable semantic facts retained independently of identity-cache TTL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LifecycleProvenance {
    /// A generic webhook. `creator` controls what it posts, so
    /// `access.ignore_from` applies to them. They are never shown as the sender.
    AppOnly { creator: UserId },
    Represented {
        discord_user_id: UserId,
        system_id: Option<Uuid>,
        member_id: Option<Uuid>,
    },
    /// PluralKit posted it, but couldn't say for whom.
    Unavailable,
    /// Who made the webhook is unknown, so it may be anyone's (#639).
    Unverified,
}

impl LifecycleProvenance {
    /// Whether it is known who controls the message. If not, it could be
    /// someone that access policy refuses.
    pub(crate) fn sender_known(&self) -> bool {
        match self {
            Self::AppOnly { .. } | Self::Represented { .. } => true,
            Self::Unavailable | Self::Unverified => false,
        }
    }
}

/// The participant a message speaks for: the represented user when one was
/// verified, otherwise the observed author.
pub(crate) fn effective_user_id(provenance: Option<&LifecycleProvenance>, actor: UserId) -> UserId {
    match provenance {
        Some(LifecycleProvenance::Represented {
            discord_user_id, ..
        }) => *discord_user_id,
        Some(
            LifecycleProvenance::AppOnly { .. }
            | LifecycleProvenance::Unavailable
            | LifecycleProvenance::Unverified,
        )
        | None => actor,
    }
}

/// Admission facts minted only by an allow verdict, retained for lifecycle
/// transitions. Not a reusable proof: no `Clone`, private fields.
#[derive(Debug)]
pub(crate) struct LifecycleAdmissionFacts {
    binding: EventBinding,
    provider: TransportProvider,
    provenance: LifecycleProvenance,
}

impl LifecycleAdmissionFacts {
    /// Returns the exact event binding admitted by the gate.
    pub(crate) fn binding(&self) -> &EventBinding {
        &self.binding
    }

    pub(crate) fn provenance(&self) -> &LifecycleProvenance {
        &self.provenance
    }

    pub(crate) fn same_actor_lineage(&self, other: &Self) -> bool {
        self.provider == other.provider
            && self.binding.webhook_id == other.binding.webhook_id
            && match (&self.provenance, &other.provenance) {
                (LifecycleProvenance::AppOnly { .. }, LifecycleProvenance::AppOnly { .. })
                | (LifecycleProvenance::Unavailable, LifecycleProvenance::Unavailable)
                | (LifecycleProvenance::Unverified, LifecycleProvenance::Unverified) => true,
                (
                    LifecycleProvenance::Represented {
                        discord_user_id: a_user,
                        system_id: a_system,
                        member_id: a_member,
                    },
                    LifecycleProvenance::Represented {
                        discord_user_id: b_user,
                        system_id: b_system,
                        member_id: b_member,
                    },
                ) => a_user == b_user && a_system == b_system && a_member == b_member,
                _ => false,
            }
    }
}

#[cfg(test)]
pub(crate) fn test_lifecycle_facts(
    message_id: MessageId,
    channel_id: ChannelId,
    guild_id: GuildId,
    webhook_id: WebhookId,
    provenance: LifecycleProvenance,
) -> LifecycleAdmissionFacts {
    LifecycleAdmissionFacts {
        binding: EventBinding {
            message_id,
            channel_id,
            context: EventContext::Guild(guild_id),
            webhook_id,
        },
        provider: TransportProvider::PluralKit,
        provenance,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ChannelConfig, Config, LoadedConfig};
    use proptest::prelude::*;

    fn binding() -> EventBinding {
        EventBinding {
            message_id: MessageId::new(10),
            channel_id: ChannelId::new(20),
            context: EventContext::Guild(GuildId::new(30)),
            webhook_id: WebhookId::new(40),
        }
    }

    fn principal(
        user: u64,
        system_id: Option<Uuid>,
        member_id: Option<Uuid>,
    ) -> RepresentedPrincipal {
        RepresentedPrincipal::from_verified_facts(UserId::new(user), system_id, member_id)
    }

    fn action(kind: u8) -> VerifiedAppAction {
        match kind {
            0 => VerifiedAppAction::app_only(
                binding(),
                TransportProvider::GenericWebhook,
                UserId::new(60),
            ),
            1 => VerifiedAppAction::represented(
                binding(),
                TransportProvider::PluralKit,
                principal(50, None, None),
            ),
            2 => VerifiedAppAction::unavailable(binding(), TransportProvider::PluralKit),
            _ => VerifiedAppAction::unverified(binding()),
        }
    }

    /// A live config with channel 20 governed by `channel`.
    fn config(channel: ChannelConfig) -> LoadedConfig {
        let mut raw = Config::default();
        raw.channels.push(ChannelConfig {
            id: "20".into(),
            ..channel
        });
        LoadedConfig::from_raw(raw)
    }

    fn policy(restricted: bool, allowed_user: Option<u64>) -> LoadedConfig {
        config(ChannelConfig {
            allow_from: allowed_user
                .map(|id| id.to_string())
                .into_iter()
                .chain(restricted.then(|| "1".to_string()))
                .collect(),
            ..Default::default()
        })
    }

    fn evaluate(action: VerifiedAppAction, config: &LoadedConfig) -> VerifiedGateVerdict {
        let policy = config.channel_policy(20).expect("configured channel");
        VerifiedActionGate::evaluate(action, |provenance| {
            crate::gate::channel_admits(policy, 7, Some(provenance))
        })
    }

    fn allow_facts(verdict: VerifiedGateVerdict) -> LifecycleAdmissionFacts {
        match verdict {
            VerifiedGateVerdict::Allow(facts) => facts,
            VerifiedGateVerdict::Deny => panic!("expected the verified action to be allowed"),
        }
    }

    fn verdict_signature(verdict: VerifiedGateVerdict) -> (bool, u8, Option<u64>) {
        match verdict {
            VerifiedGateVerdict::Deny => (false, 0, None),
            VerifiedGateVerdict::Allow(facts) => match facts.provenance() {
                LifecycleProvenance::AppOnly { .. } => (true, 1, None),
                LifecycleProvenance::Represented {
                    discord_user_id, ..
                } => (true, 2, Some(discord_user_id.get())),
                LifecycleProvenance::Unavailable => (true, 3, None),
                LifecycleProvenance::Unverified => (true, 4, None),
            },
        }
    }

    #[test]
    fn provider_selection_reinterprets_creator_facts() {
        assert_eq!(
            TransportProvider::from_creator_user_id(PLURALKIT_APPLICATION_ID),
            TransportProvider::PluralKit
        );
        assert_eq!(
            TransportProvider::from_creator_user_id(1),
            TransportProvider::GenericWebhook
        );
    }

    #[test]
    fn represented_admission_preserves_binding_provider_and_principal() {
        let facts = allow_facts(evaluate(action(1), &policy(true, Some(50))));

        assert!(facts.binding().matches(
            MessageId::new(10),
            ChannelId::new(20),
            EventContext::Guild(GuildId::new(30)),
            WebhookId::new(40),
        ));
        assert_eq!(facts.provider, TransportProvider::PluralKit);
        assert_eq!(
            effective_user_id(Some(facts.provenance()), UserId::new(7)),
            UserId::new(50)
        );
    }

    #[test]
    fn binding_match_rejects_each_single_coordinate_change() {
        let bound = binding();
        let (message, channel, context, webhook) = (
            MessageId::new(10),
            ChannelId::new(20),
            EventContext::Guild(GuildId::new(30)),
            WebhookId::new(40),
        );
        assert!(bound.matches(message, channel, context, webhook));
        assert!(!bound.matches(MessageId::new(11), channel, context, webhook));
        assert!(!bound.matches(message, ChannelId::new(21), context, webhook));
        assert!(!bound.matches(message, channel, EventContext::DirectMessage, webhook));
        assert!(!bound.matches(message, channel, context, WebhookId::new(41)));
    }

    #[test]
    fn app_only_and_unavailable_allow_only_without_identity_restriction() {
        assert!(matches!(
            evaluate(action(0), &policy(true, None)),
            VerifiedGateVerdict::Deny
        ));
        let facts = allow_facts(evaluate(action(0), &policy(false, None)));
        assert_eq!(
            facts.provenance(),
            &LifecycleProvenance::AppOnly {
                creator: UserId::new(60)
            }
        );

        assert!(matches!(
            evaluate(action(2), &policy(true, None)),
            VerifiedGateVerdict::Deny
        ));
        let facts = allow_facts(evaluate(action(2), &policy(false, None)));
        assert_eq!(facts.provenance(), &LifecycleProvenance::Unavailable);
    }

    #[test]
    fn represented_system_and_member_each_match_and_nonmatch() {
        let system_id = Uuid::new_v4();
        let member_id = Uuid::new_v4();
        let represented = || {
            VerifiedAppAction::represented(
                binding(),
                TransportProvider::PluralKit,
                principal(50, Some(system_id), Some(member_id)),
            )
        };
        for channel in [
            ChannelConfig {
                allow_pk_systems: vec![system_id.to_string()],
                ..Default::default()
            },
            ChannelConfig {
                allow_pk_members: vec![member_id.to_string()],
                ..Default::default()
            },
        ] {
            assert!(matches!(
                evaluate(represented(), &config(channel)),
                VerifiedGateVerdict::Allow(_)
            ));
        }

        let other = config(ChannelConfig {
            allow_pk_systems: vec![Uuid::new_v4().to_string()],
            allow_pk_members: vec![Uuid::new_v4().to_string()],
            ..Default::default()
        });
        assert!(matches!(
            evaluate(represented(), &other),
            VerifiedGateVerdict::Deny
        ));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn gate_is_deterministic_for_identical_linear_inputs(
            kind in 0u8..4,
            restricted in any::<bool>(),
            represented_matches in any::<bool>(),
        ) {
            let allowed = (kind == 1 && represented_matches).then_some(50);
            let config = policy(restricted, allowed);
            let first = verdict_signature(evaluate(action(kind), &config));
            let second = verdict_signature(evaluate(action(kind), &config));
            let expected_allow = !restricted || (kind == 1 && represented_matches);

            prop_assert_eq!(first, second);
            prop_assert_eq!(first.0, expected_allow);
            if expected_allow {
                prop_assert_eq!(first.1, kind + 1);
            }
        }
    }
}
