//! Shared Discord tool argument parsing at the MCP boundary.
use crate::{
    config::EvidenceMarkerVersion,
    discord::ids::{Snowflake, SnowflakeError},
    evidence::{SentexError, SentexHandles, parse_tool_sentex_handles},
    mcp::tool_registry::MissingArgument,
    pre_send::{HookName, PipelineError},
};
use serde_json::{Value, json};
use std::num::ParseIntError;
use thiserror::Error;

#[derive(Debug, Error)]
#[error("{kind}")]
pub(crate) struct ArgumentError {
    #[source]
    pub(crate) kind: ArgumentErrorKind,
}
#[derive(Debug, Error)]
pub(crate) enum ArgumentErrorKind {
    #[error("missing {0}")]
    Missing(&'static str),
    #[error("unknown argument `{}`; expected only `{}`", .unknown.join("`, `"), .expected.join("`, `"))]
    Unknown {
        unknown: Vec<String>,
        expected: &'static [&'static str],
    },
    #[error("invalid {field}: not a valid u64")]
    InvalidId {
        field: &'static str,
        #[source]
        source: ParseIntError,
    },
    #[error("invalid {0}: not a valid u64")]
    EmptyId(&'static str),
    #[error("invalid {0}: expected a numeric or string ID")]
    IdType(&'static str),
    #[error("invalid {0}: must be a nonzero Discord snowflake")]
    ZeroId(&'static str),
    #[error("{0} must be a boolean")]
    Boolean(&'static str),
    #[error("content must be a string")]
    ContentType,
    #[error("applied_tags must be an array of tag names or tag IDs, as strings")]
    ForumTags,
    #[error("applied_tags needs content: only a forum post has tags")]
    ForumTagsWithoutContent,
    #[error("content opens a forum post, so it can't be combined with message_id")]
    ForumPostFromMessage,
    #[error("no_rly_hooks must be an array of hook-name strings")]
    HookArray,
    #[error("no_rly_hooks must contain only strings")]
    HookItem,
    #[error("invalid user_ids: expected an array of IDs")]
    UserIdsArray,
    #[error("invalid user_ids: each ID must be a numeric or string u64")]
    UserIdItem,
    #[error("invalid user_ids: must be nonzero Discord snowflakes")]
    UserIdZero,
    #[error(transparent)]
    VisibilityRequest(#[from] crate::discord::visibility::VisibilityRequestError),
    #[error("{0}")]
    Hook(#[from] PipelineError),
    #[error("claim_handles and citation_handles require evidence_markers_enabled")]
    EvidenceDisabled,
    #[error("{0}")]
    Evidence(#[source] SentexError),
}
impl From<ArgumentErrorKind> for ArgumentError {
    fn from(kind: ArgumentErrorKind) -> Self {
        Self { kind }
    }
}
impl From<MissingArgument> for ArgumentError {
    fn from(missing: MissingArgument) -> Self {
        ArgumentErrorKind::Missing(missing.key).into()
    }
}
impl From<ArgumentError> for String {
    fn from(error: ArgumentError) -> Self {
        error.to_string()
    }
}

pub(crate) fn parse_enabled_sentex_handles(
    args: &Value,
    evidence_markers_enabled: bool,
) -> Result<SentexHandles, ArgumentError> {
    let handles = parse_tool_sentex_handles(args).map_err(ArgumentErrorKind::Evidence)?;
    if evidence_markers_enabled {
        return Ok(handles);
    }
    if args.get("claim_handles").is_some() || args.get("citation_handles").is_some() {
        return Err(ArgumentErrorKind::EvidenceDisabled.into());
    }
    Ok(SentexHandles::empty())
}

/// Refuses a call that carries an argument outside `expected`, naming each one.
pub(crate) fn refuse_unknown_arguments(
    args: &Value,
    expected: &'static [&'static str],
) -> Result<(), ArgumentError> {
    let unknown: Vec<String> = args
        .as_object()
        .into_iter()
        .flat_map(|args| args.keys())
        .filter(|key| !expected.contains(&key.as_str()))
        .cloned()
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(ArgumentErrorKind::Unknown { unknown, expected }.into())
    }
}

/// A required ID: absent is `Missing`, and a value of another type is `IdType`.
pub(crate) fn parse_id(args: &Value, key: &'static str) -> Result<Snowflake, ArgumentError> {
    let value = args.get(key).ok_or(ArgumentErrorKind::Missing(key))?;
    Snowflake::from_json(value).map_err(|error| {
        match error {
            SnowflakeError::Null | SnowflakeError::Type => ArgumentErrorKind::IdType(key),
            SnowflakeError::Empty => ArgumentErrorKind::EmptyId(key),
            SnowflakeError::Decimal(source) => ArgumentErrorKind::InvalidId { field: key, source },
            SnowflakeError::Zero => ArgumentErrorKind::ZeroId(key),
        }
        .into()
    })
}
/// A lenient optional ID: absent, `null`, another type and `""` all read as `None`.
pub(crate) fn parse_optional_id(
    args: &Value,
    key: &'static str,
) -> Result<Option<Snowflake>, ArgumentError> {
    let Some(value) = args.get(key) else {
        return Ok(None);
    };
    match Snowflake::from_json(value) {
        Ok(id) => Ok(Some(id)),
        Err(SnowflakeError::Null | SnowflakeError::Type | SnowflakeError::Empty) => Ok(None),
        Err(SnowflakeError::Decimal(source)) => {
            Err(ArgumentErrorKind::InvalidId { field: key, source }.into())
        }
        Err(SnowflakeError::Zero) => Err(ArgumentErrorKind::ZeroId(key).into()),
    }
}
pub(crate) fn parse_optional_bool(
    args: &Value,
    name: &'static str,
) -> Result<Option<bool>, ArgumentError> {
    args.get(name)
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| ArgumentErrorKind::Boolean(name).into())
        })
        .transpose()
}
pub(crate) fn parse_hook_overrides(args: &Value) -> Result<Vec<HookName>, ArgumentError> {
    let Some(value) = args.get("no_rly_hooks") else {
        return Ok(Vec::new());
    };
    let values = value.as_array().ok_or(ArgumentErrorKind::HookArray)?;
    values
        .iter()
        .map(|value| {
            let name = value.as_str().ok_or(ArgumentErrorKind::HookItem)?;
            HookName::parse(name).map_err(|error| ArgumentErrorKind::Hook(error).into())
        })
        .collect()
}

/// Adds `claim_handles` and `citation_handles` to a send schema while evidence markers are enabled.
pub(crate) fn with_evidence_handles(
    mut schema: Value,
    enabled: bool,
    version: EvidenceMarkerVersion,
) -> Value {
    if enabled {
        schema["properties"]["claim_handles"] =
            sentex_handles_schema("Claims asserted by this message", version);
        schema["properties"]["citation_handles"] =
            sentex_handles_schema("Claims cited as support or context", version);
    }
    schema
}

fn sentex_handles_schema(role_description: &str, version: EvidenceMarkerVersion) -> Value {
    json!({
        "type": "array",
        "maxItems": crate::evidence::MAX_SENTEX_REFS,
        "items": {
            "type": "string",
            "pattern": "^[1-9][0-9]*$",
            "maxLength": 20
        },
        "description": format!(
            "{role_description}. Canonical positive decimal u64 strings naming opaque Vaelii sentex handles; JSON numbers are rejected to avoid precision loss. Dione transports the role and handle in terminal {}. At most {} claim and citation handles combined. A locator is author-offered metadata, not verification or truth.",
            version.grammar_description(),
            crate::evidence::MAX_SENTEX_REFS,
        )
    })
}
