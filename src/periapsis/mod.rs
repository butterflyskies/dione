//! Periapsis: a WebSocket endpoint that speaks for one voice body.
//!
//! The bridge connects, sends what a person said, and speaks the replies the
//! resident seat writes through `periapsis_say`. The wire contract is
//! `docs/voice-endpoint.md` in `lacuna/periapsis` (draft 2).

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the connection task drives it from the next commit"
    )
)]
mod event;
mod identities;
#[expect(
    dead_code,
    reason = "the connection task drives it from the next commit"
)]
mod session;
#[expect(
    dead_code,
    reason = "the connection task sends the remaining frames from the next commit"
)]
mod wire;

pub use identities::{
    BodyName, ConversationId, HandleMintError, IdentityError, IdentityErrorKind, IdentityKind,
    ReplyHandle, TurnNumber,
};
pub use session::{SayRefusal, TurnTimeout, TurnTimeoutError};
