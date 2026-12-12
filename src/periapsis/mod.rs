//! Periapsis: a WebSocket endpoint that speaks for one voice body.
//!
//! The bridge connects, sends what a person said, and speaks the replies the
//! resident seat writes through `periapsis_say`. The wire contract is
//! `docs/voice-endpoint.md` in `lacuna/periapsis` (draft 2).

mod identities;

pub use identities::{
    BodyName, ConversationId, HandleMintError, IdentityError, IdentityErrorKind, IdentityKind,
    ReplyHandle, TurnNumber,
};
