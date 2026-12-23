//! Periapsis: a WebSocket endpoint that speaks for one voice body.
//!
//! The bridge connects, sends what a person said, and speaks the replies the
//! resident seat writes through `periapsis_say`. The wire contract is
//! `docs/voice-endpoint.md` in `lacuna/periapsis` (draft 2).
//!
//! Two bounds apply at the edges. A `heard.text`, or the `spoken` of a
//! `played` or `interrupt`, longer than the inbox's `MAX_CONTENT_BYTES`
//! (262,144 bytes) is refused whole as `bad_frame`, never truncated; an open
//! turn stays open. `[periapsis] timeout_notice` is at most 1,024 bytes,
//! checked when the config loads.

mod event;
mod identities;
mod plugin;
pub mod runtime;
mod session;
mod settings;
mod tools;
mod wire;

pub use identities::{
    BodyName, ConversationId, HandleMintError, IdentityError, IdentityErrorKind, IdentityKind,
    ReplyHandle, TurnNumber,
};
pub(crate) use plugin::plugin;
pub use runtime::{PeriapsisVoice, SaidTurn};
pub use session::{SayRefusal, TurnTimeout, TurnTimeoutError};
pub use settings::{
    BlankConstructName, ConstructName, MAX_TIMEOUT_NOTICE_BYTES, PeriapsisConfig,
    PeriapsisConfigError, PeriapsisSettings, TimeoutNotice, TimeoutNoticeError,
};
pub use tools::mcp_tools;
