//! Why the sender of a webhook message couldn't be established (#639).
//!
//! These are faults an operator can look into. A message that access policy
//! refuses is not one of them.

use crate::pluralkit::PkResolveError;
use serenity::http::HttpError;

/// One cause, for either of the two lookups.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum WebhookFault {
    /// Discord refused to say who made the webhook.
    NoPermission,
    /// Discord doesn't know the webhook.
    WebhookGone,
    /// Discord answered without naming a creator.
    CreatorNotReported,
    /// The creator lookup failed in another way.
    CreatorLookupFailed,
    /// The creator lookup didn't finish in time.
    CreatorLookupTimedOut,
    /// PluralKit doesn't know the message.
    PluralKitUnknownMessage,
    /// The PluralKit lookup failed in another way.
    PluralKitFailed,
    /// The PluralKit lookup didn't finish in time.
    PluralKitTimedOut,
}

impl WebhookFault {
    /// The cause of a failed creator lookup.
    pub(crate) fn from_lookup(error: &serenity::Error) -> Self {
        let serenity::Error::Http(HttpError::UnsuccessfulRequest(response)) = error else {
            return Self::CreatorLookupFailed;
        };
        match response.status_code.as_u16() {
            403 => Self::NoPermission,
            404 => Self::WebhookGone,
            _ => Self::CreatorLookupFailed,
        }
    }

    /// Whether asking Discord again soon would get the same refusal. Discord
    /// blocks an IP address that makes too many refused requests.
    pub(crate) fn repeats(self) -> bool {
        matches!(self, Self::NoPermission | Self::WebhookGone)
    }

    /// The cause as the log names it.
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::NoPermission => "creator-no-permission",
            Self::WebhookGone => "webhook-gone",
            Self::CreatorNotReported => "creator-not-reported",
            Self::CreatorLookupFailed => "creator-lookup-failed",
            Self::CreatorLookupTimedOut => "creator-lookup-timed-out",
            Self::PluralKitUnknownMessage => "pluralkit-unknown-message",
            Self::PluralKitFailed => "pluralkit-failed",
            Self::PluralKitTimedOut => "pluralkit-timed-out",
        }
    }

    /// What it means for the messages, and what to do where that is known.
    pub(crate) fn effect(self) -> &'static str {
        match self {
            Self::NoPermission => {
                "until the bot has Manage Webhooks in this channel, messages are dropped if the channel has an identity filter or ignore_from has entries, and otherwise marked as unverified"
            }
            Self::WebhookGone
            | Self::CreatorNotReported
            | Self::CreatorLookupFailed
            | Self::CreatorLookupTimedOut => {
                "messages are dropped if the channel has an identity filter or ignore_from has entries, and otherwise marked as unverified"
            }
            Self::PluralKitUnknownMessage | Self::PluralKitFailed | Self::PluralKitTimedOut => {
                "messages are dropped where the channel has an identity filter or ignore_from has entries"
            }
        }
    }
}

impl From<&PkResolveError> for WebhookFault {
    fn from(error: &PkResolveError) -> Self {
        match error {
            PkResolveError::NotFound => Self::PluralKitUnknownMessage,
            PkResolveError::Timeout => Self::PluralKitTimedOut,
            PkResolveError::RateLimited
            | PkResolveError::HttpError(_)
            | PkResolveError::BindingMismatch { .. }
            | PkResolveError::SemaphoreClosed
            | PkResolveError::InvalidResponse(_) => Self::PluralKitFailed,
        }
    }
}
