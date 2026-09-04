//! Credential-source boundary for the Microsoft Teams transport.
//!
//! Interactive proofs may continue to supply `TEAMS_CLIENT_SECRET` directly.
//! A normal systemd service should instead pass a credential named
//! `teams-client-secret`; systemd exposes it below `CREDENTIALS_DIRECTORY`
//! without placing the secret in the unit or process environment.

use secrecy::SecretString;
use std::{
    ffi::OsString,
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};
use thiserror::Error;

pub const SYSTEMD_CREDENTIAL_ID: &str = "teams-client-secret";
const MAX_CLIENT_SECRET_BYTES: u64 = 16 * 1024;

/// Resolve the Teams client secret from exactly one supported source.
///
/// The direct environment value preserves the already-proven launcher contract.
/// Normal services should omit it and supply the fixed systemd credential ID.
pub fn resolve_client_secret(
    direct: Option<OsString>,
    credentials_directory: Option<OsString>,
) -> Result<SecretString, TeamsCredentialError> {
    let credential_path = credentials_directory
        .map(PathBuf::from)
        .map(|directory| {
            if directory.as_os_str().is_empty() || !directory.is_absolute() {
                return Err(TeamsCredentialError::InvalidCredentialsDirectory);
            }
            Ok(directory.join(SYSTEMD_CREDENTIAL_ID))
        })
        .transpose()?;
    let credential_exists = credential_path
        .as_deref()
        .map(credential_metadata)
        .transpose()?
        .flatten();

    match (direct, credential_path, credential_exists) {
        (Some(_), Some(_), Some(_)) => Err(TeamsCredentialError::AmbiguousSource),
        (Some(value), _, _) => validate_secret_bytes(
            value
                .into_string()
                .map_err(|_| TeamsCredentialError::DirectSecretNotUtf8)?
                .into_bytes(),
        ),
        (None, Some(path), Some(metadata)) => read_credential_file(path, metadata),
        (None, _, _) => Err(TeamsCredentialError::MissingSource),
    }
}

fn credential_metadata(path: &Path) -> Result<Option<fs::Metadata>, TeamsCredentialError> {
    // Do not follow a caller-controlled link out of the private credential
    // directory. systemd presents credentials as regular files.
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(TeamsCredentialError::CredentialIo {
            path: path.to_owned(),
            source,
        }),
    }
}

fn read_credential_file(
    path: PathBuf,
    initial_metadata: fs::Metadata,
) -> Result<SecretString, TeamsCredentialError> {
    if !initial_metadata.is_file() {
        return Err(TeamsCredentialError::CredentialNotRegularFile);
    }
    if initial_metadata.len() > MAX_CLIENT_SECRET_BYTES {
        return Err(TeamsCredentialError::CredentialTooLarge);
    }

    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options
        .open(&path)
        .map_err(|source| TeamsCredentialError::CredentialIo {
            path: path.clone(),
            source,
        })?;
    let opened_metadata = file
        .metadata()
        .map_err(|source| TeamsCredentialError::CredentialIo {
            path: path.clone(),
            source,
        })?;
    if !opened_metadata.is_file() {
        return Err(TeamsCredentialError::CredentialNotRegularFile);
    }
    if opened_metadata.len() > MAX_CLIENT_SECRET_BYTES {
        return Err(TeamsCredentialError::CredentialTooLarge);
    }

    let mut bytes = Vec::with_capacity(opened_metadata.len() as usize);
    file.take(MAX_CLIENT_SECRET_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|source| TeamsCredentialError::CredentialIo { path, source })?;
    validate_secret_bytes(bytes)
}

fn validate_secret_bytes(mut bytes: Vec<u8>) -> Result<SecretString, TeamsCredentialError> {
    if bytes.len() as u64 > MAX_CLIENT_SECRET_BYTES {
        return Err(TeamsCredentialError::CredentialTooLarge);
    }
    while matches!(bytes.last(), Some(b'\n' | b'\r')) {
        bytes.pop();
    }
    if bytes.is_empty() {
        return Err(TeamsCredentialError::CredentialEmpty);
    }
    if bytes.contains(&0) {
        return Err(TeamsCredentialError::CredentialContainsNul);
    }
    let value = String::from_utf8(bytes).map_err(|_| TeamsCredentialError::CredentialNotUtf8)?;
    Ok(SecretString::from(value))
}

#[derive(Debug, Error)]
pub enum TeamsCredentialError {
    #[error("Teams client secret is missing")]
    MissingSource,
    #[error("Teams client secret has more than one configured source")]
    AmbiguousSource,
    #[error("CREDENTIALS_DIRECTORY must be a nonempty absolute path")]
    InvalidCredentialsDirectory,
    #[error("TEAMS_CLIENT_SECRET is not valid UTF-8")]
    DirectSecretNotUtf8,
    #[error("Teams client credential is empty")]
    CredentialEmpty,
    #[error("Teams client credential contains a NUL byte")]
    CredentialContainsNul,
    #[error("Teams client credential is not valid UTF-8")]
    CredentialNotUtf8,
    #[error("Teams client credential exceeds the 16 KiB bound")]
    CredentialTooLarge,
    #[error("Teams client credential is not a regular file")]
    CredentialNotRegularFile,
    #[error("failed to read Teams client credential `{path}`")]
    CredentialIo {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::ExposeSecret;
    use tempfile::TempDir;

    fn credential_directory(contents: &[u8]) -> TempDir {
        let directory = TempDir::new().expect("create credential directory");
        fs::write(directory.path().join(SYSTEMD_CREDENTIAL_ID), contents)
            .expect("write credential fixture");
        directory
    }

    #[test]
    fn direct_secret_preserves_proven_launcher_contract() {
        let secret = resolve_client_secret(Some(OsString::from("proof-value")), None)
            .expect("direct secret resolves");
        assert_eq!(secret.expose_secret(), "proof-value");
        assert!(!format!("{secret:?}").contains("proof-value"));
    }

    #[test]
    fn systemd_credential_is_preferred_for_normal_service_attachment() {
        let directory = credential_directory(b"durable-value\n");
        let secret = resolve_client_secret(None, Some(directory.path().as_os_str().to_owned()))
            .expect("systemd credential resolves");
        assert_eq!(secret.expose_secret(), "durable-value");
    }

    #[test]
    fn two_present_sources_fail_closed() {
        let directory = credential_directory(b"durable-value");
        let error = resolve_client_secret(
            Some(OsString::from("direct-value")),
            Some(directory.path().as_os_str().to_owned()),
        )
        .expect_err("ambiguous sources reject");
        assert!(matches!(error, TeamsCredentialError::AmbiguousSource));
        let rendered = format!("{error:?}");
        assert!(!rendered.contains("direct-value") && !rendered.contains("durable-value"));
    }

    #[test]
    fn empty_or_relative_credentials_directory_fails_closed() {
        for directory in [OsString::new(), OsString::from("relative/credentials")] {
            assert!(matches!(
                resolve_client_secret(None, Some(directory.clone())),
                Err(TeamsCredentialError::InvalidCredentialsDirectory)
            ));
            assert!(matches!(
                resolve_client_secret(Some(OsString::from("direct-value")), Some(directory)),
                Err(TeamsCredentialError::InvalidCredentialsDirectory)
            ));
        }
    }

    #[test]
    fn missing_and_empty_sources_fail_closed() {
        assert!(matches!(
            resolve_client_secret(None, None),
            Err(TeamsCredentialError::MissingSource)
        ));
        assert!(matches!(
            resolve_client_secret(Some(OsString::new()), None),
            Err(TeamsCredentialError::CredentialEmpty)
        ));
        let directory = credential_directory(b"\r\n");
        assert!(matches!(
            resolve_client_secret(None, Some(directory.path().as_os_str().to_owned())),
            Err(TeamsCredentialError::CredentialEmpty)
        ));
    }

    #[test]
    fn malformed_or_oversized_credential_files_fail_closed() {
        let directory = credential_directory(&[0xff]);
        assert!(matches!(
            resolve_client_secret(None, Some(directory.path().as_os_str().to_owned())),
            Err(TeamsCredentialError::CredentialNotUtf8)
        ));

        let directory = credential_directory(&vec![b'x'; MAX_CLIENT_SECRET_BYTES as usize + 1]);
        assert!(matches!(
            resolve_client_secret(None, Some(directory.path().as_os_str().to_owned())),
            Err(TeamsCredentialError::CredentialTooLarge)
        ));
    }

    #[test]
    fn credential_id_must_resolve_to_a_regular_file() {
        let directory = TempDir::new().expect("create credential directory");
        fs::create_dir(directory.path().join(SYSTEMD_CREDENTIAL_ID))
            .expect("create non-file credential path");
        assert!(matches!(
            resolve_client_secret(None, Some(directory.path().as_os_str().to_owned())),
            Err(TeamsCredentialError::CredentialNotRegularFile)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn credential_id_must_not_be_a_symbolic_link() {
        use std::os::unix::fs::symlink;

        let directory = TempDir::new().expect("create credential directory");
        let target = directory.path().join("target");
        fs::write(&target, b"durable-value").expect("write symlink target");
        symlink(&target, directory.path().join(SYSTEMD_CREDENTIAL_ID))
            .expect("create credential symlink");

        assert!(matches!(
            resolve_client_secret(None, Some(directory.path().as_os_str().to_owned())),
            Err(TeamsCredentialError::CredentialNotRegularFile)
        ));
    }
}
