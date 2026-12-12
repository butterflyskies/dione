//! Periapsis: a WebSocket endpoint that speaks for one voice body.
//!
//! The bridge connects, sends what a person said, and speaks the replies the
//! resident seat writes through `periapsis_say`. The wire contract is
//! `docs/voice-endpoint.md` in `lacuna/periapsis` (draft 2).

mod event;
mod identities;
pub mod runtime;
mod session;
mod tools;
mod wire;

pub use identities::{
    BodyName, ConversationId, HandleMintError, IdentityError, IdentityErrorKind, IdentityKind,
    ReplyHandle, TurnNumber,
};
pub use runtime::{PeriapsisSettings, PeriapsisVoice, SaidTurn};
pub use session::{SayRefusal, TurnTimeout, TurnTimeoutError};
pub use tools::mcp_tools;
