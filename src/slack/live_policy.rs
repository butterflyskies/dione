//! The Slack policy the bridge applies now, reread when the config reloads.

use super::SlackPolicy;
use crate::config::LoadedConfig;
use arc_swap::ArcSwap;
use std::sync::Arc;

type ConfigReader = Box<dyn Fn() -> Arc<LoadedConfig> + Send + Sync>;

/// Where the bridge reads its admission policy.
pub(crate) struct SlackPolicySource(Source);

enum Source {
    #[cfg(test)]
    Fixed(Arc<SlackPolicy>, Arc<LoadedConfig>),
    Live {
        read: ConfigReader,
        current: ArcSwap<Snapshot>,
    },
}

/// The policy built from one config generation.
struct Snapshot {
    generation: u64,
    policy: Arc<SlackPolicy>,
}

impl SlackPolicySource {
    /// A policy that never changes, under the default config.
    #[cfg(test)]
    pub(crate) fn fixed(policy: SlackPolicy) -> Self {
        Self::fixed_with(policy, crate::config::Config::default())
    }

    /// A policy that never changes, under `config`'s other settings.
    #[cfg(test)]
    pub(crate) fn fixed_with(policy: SlackPolicy, config: crate::config::Config) -> Self {
        Self(Source::Fixed(
            Arc::new(policy),
            Arc::new(LoadedConfig::from_raw(config)),
        ))
    }

    /// The current config, for settings Slack shares with Discord, such as
    /// `timezone` and `[rate_limit]`.
    pub(crate) fn config(&self) -> Arc<LoadedConfig> {
        match &self.0 {
            #[cfg(test)]
            Source::Fixed(_, config) => config.clone(),
            Source::Live { read, .. } => read(),
        }
    }

    /// Follows the config `read` returns, starting from `initial`'s policy.
    pub(crate) fn live(
        initial: &LoadedConfig,
        policy: SlackPolicy,
        read: impl Fn() -> Arc<LoadedConfig> + Send + Sync + 'static,
    ) -> Self {
        Self(Source::Live {
            read: Box::new(read),
            current: ArcSwap::from_pointee(Snapshot {
                generation: initial.generation(),
                policy: Arc::new(policy),
            }),
        })
    }

    /// The policy to apply to the next event or send.
    ///
    /// A reloaded config that would admit DMs from two users keeps the
    /// previous policy, as an invalid config file keeps the last good one.
    pub(crate) fn current(&self) -> Arc<SlackPolicy> {
        let (read, current) = match &self.0 {
            #[cfg(test)]
            Source::Fixed(policy, _) => return policy.clone(),
            Source::Live { read, current } => (read, current),
        };
        let config = read();
        let snapshot = current.load();
        if snapshot.generation == config.generation() {
            return snapshot.policy.clone();
        }
        let policy = match config.slack_policy() {
            Ok(policy) => {
                tracing::info!(generation = config.generation(), "Slack policy reloaded");
                Arc::new(policy)
            }
            Err(error) => {
                tracing::error!(%error, "reloaded Slack policy refused; keeping the previous one");
                snapshot.policy.clone()
            }
        };
        current.store(Arc::new(Snapshot {
            generation: config.generation(),
            policy: policy.clone(),
        }));
        policy
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, LoadedConfig};

    fn loaded(toml: &str) -> Arc<LoadedConfig> {
        Arc::new(LoadedConfig::from_raw(
            toml::from_str::<Config>(toml).unwrap(),
        ))
    }

    fn users(policy: &SlackPolicy) -> Vec<&str> {
        policy
            .allowed_users
            .iter()
            .map(|user| user.as_str())
            .collect()
    }

    #[test]
    fn a_reloaded_config_changes_the_policy_and_a_shared_dm_config_keeps_the_last_one() {
        let initial = loaded("[slack]\nallowed_users = ['U1']");
        let published = Arc::new(ArcSwap::new(initial.clone()));
        let reader = published.clone();
        let source =
            SlackPolicySource::live(&initial, initial.slack_policy().unwrap(), move || {
                reader.load_full()
            });
        assert_eq!(users(&source.current()), ["U1"]);

        published.store(loaded(
            "[slack]\nallowed_users = ['U1', 'U2']\ndirect_message_users = ['U2']\n[mentions]\npatterns = ['dione']",
        ));
        let reloaded = source.current();
        assert_eq!(users(&reloaded), ["U1", "U2"]);
        assert_eq!(
            reloaded.direct_message_user.as_ref().unwrap().as_str(),
            "U2"
        );
        assert!(
            reloaded
                .mention_patterns
                .as_ref()
                .unwrap()
                .is_match("dione?")
        );

        published.store(loaded("[slack]\nallowed_users = ['U1', 'U2', 'U3']"));
        assert_eq!(users(&source.current()), ["U1", "U2"]);
        assert_eq!(users(&source.current()), ["U1", "U2"]);

        published.store(loaded("[slack]\nallowed_users = ['U3']"));
        assert_eq!(users(&source.current()), ["U3"]);
    }
}
