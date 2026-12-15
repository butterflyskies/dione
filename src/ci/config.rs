//! Startup-only nonsecret CI configuration; credentials remain outside TOML.
use super::model::SourceLabel;
use serde::Deserialize;
use std::net::SocketAddr;
use thiserror::Error;
use url::Url;

/// One validated optional `[ci]` integration, applied only at startup.
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "RawCiConfig")]
pub struct CiConfig {
    source_url: Url,
    repository: [String; 2],
    label: SourceLabel,
    listen: SocketAddr,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCiConfig {
    source_url: String,
    repository: String,
    #[serde(default = "default_listen")]
    listen_addr: SocketAddr,
}
fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 3981))
}
impl TryFrom<RawCiConfig> for CiConfig {
    type Error = CiConfigError;
    fn try_from(raw: RawCiConfig) -> Result<Self, Self::Error> {
        let source_url = Url::parse(&raw.source_url).map_err(|_| CiConfigError)?;
        if source_url.scheme() != "https"
            || source_url.host_str().is_none()
            || !source_url.username().is_empty()
            || source_url.password().is_some()
            || source_url.path() != "/"
            || source_url.query().is_some()
            || source_url.fragment().is_some()
        {
            return Err(CiConfigError);
        }
        let parts: Vec<_> = raw.repository.split('/').collect();
        if parts.len() != 2 {
            return Err(CiConfigError);
        }
        let label = SourceLabel::parse(format!("{}{}", source_url, raw.repository))
            .map_err(|_| CiConfigError)?;
        Ok(Self {
            source_url,
            repository: [parts[0].into(), parts[1].into()],
            label,
            listen: raw.listen_addr,
        })
    }
}
impl CiConfig {
    pub(super) fn source_url(&self) -> &Url {
        &self.source_url
    }
    pub(super) fn repository(&self) -> &[String; 2] {
        &self.repository
    }
    pub(super) fn label(&self) -> SourceLabel {
        self.label.clone()
    }
    pub(super) fn listen(&self) -> SocketAddr {
        self.listen
    }
}
/// Nonsecret source/bind settings do not satisfy the fixed-source contract.
#[derive(Debug, Error)]
#[error("invalid CI static source configuration")]
pub struct CiConfigError;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn ci_toml_omission_and_default_template_keep_the_adapter_disabled() {
        assert!(toml::from_str::<Config>("").unwrap().ci.is_none());
        assert!(
            toml::from_str::<Config>(include_str!("../config_template.toml"))
                .unwrap()
                .ci
                .is_none()
        );
    }
    #[test]
    fn ci_toml_validates_the_fixed_source_and_default_or_explicit_listener() {
        let config: Config =
            toml::from_str("[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'")
                .unwrap();
        let ci = config.ci.unwrap();
        assert_eq!(ci.source_url().as_str(), "https://forgejo.test/");
        assert_eq!(ci.repository(), &["owner".to_owned(), "repo".to_owned()]);
        assert_eq!(ci.label().as_str(), "https://forgejo.test/owner/repo");
        assert_eq!(ci.listen(), SocketAddr::from(([127, 0, 0, 1], 3981)));
        let config: Config=toml::from_str("[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\nlisten_addr='127.0.0.1:0'").unwrap();
        assert_eq!(
            config.ci.unwrap().listen(),
            SocketAddr::from(([127, 0, 0, 1], 0))
        );
    }
    #[test]
    fn malformed_static_settings_and_toml_credentials_refuse_at_config_parse() {
        for table in [
            "[ci]",
            "[ci]\nsource_url='https://forgejo.test/'",
            "[ci]\nsource_url='http://forgejo.test/'\nrepository='owner/repo'",
            "[ci]\nsource_url='https://user:secret@forgejo.test/'\nrepository='owner/repo'",
            "[ci]\nsource_url='https://forgejo.test/path'\nrepository='owner/repo'",
            "[ci]\nsource_url='https://forgejo.test/?token=secret'\nrepository='owner/repo'",
            "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/../repo'",
            "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\nlisten_addr='not-a-socket'",
            "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\nread_token='not-configurable-here'",
            "[ci]\nsource_url='https://forgejo.test/'\nrepository='owner/repo'\nwebhook_secret='not-configurable-here'",
        ] {
            assert!(toml::from_str::<Config>(table).is_err());
        }
    }
}
