//! Conversation branch tracking — identifies, annotates, and manages
//! the lifecycle of concurrent conversation branches within a channel.

pub mod cpd;
pub mod scorer;
pub mod windowed_median;
