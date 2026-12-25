pub(crate) mod access;
pub mod attention;
pub(crate) mod audit;
pub mod bell_rings;
pub(crate) mod ci;
pub(crate) mod clock;
pub mod codex;
pub mod config;
pub(crate) mod config_candidate;
pub mod config_store;
pub mod config_watcher;
pub mod contradictionary;
pub mod coordination;
pub mod core;
pub(crate) mod delivery;
pub(crate) mod delivery_buffer;
pub mod discord;
pub mod drop_ledger;
pub(crate) mod evidence;
pub mod gaie;
pub mod gate;
pub(crate) mod http_bounds;
pub mod ingress_ledger;
pub(crate) mod markdown;
pub mod mcp;
pub mod mute_store;
pub mod nameplates;
pub mod no_rly;
pub mod oneshot;
pub(crate) mod opened_file;
pub(crate) mod owned_lane;
#[cfg(feature = "periapsis")]
pub mod periapsis;
pub mod permissions;
pub(crate) mod plugins;
pub mod pluralkit;
pub mod pre_send;
pub(crate) mod private_dir;
pub mod pronouns;
pub mod queue;
pub mod rate_limiter;
pub(crate) mod recent_map;
pub(crate) mod remembered;
pub mod rook;
mod second_process;
pub mod slack;
pub mod state;
pub(crate) mod status_lint;
pub mod teams;
pub mod timestamp;
pub mod tracing_channel;
pub mod util;
pub mod vaelii;

/// Agent harness integration.
pub mod harness;

/// Process composition and offline operator commands.
pub mod startup;

/// Generic durable queue ownership and adapter-selected storage.
pub(crate) mod durable;
