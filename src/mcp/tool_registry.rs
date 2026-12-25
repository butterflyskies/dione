//! Immutable MCP adapter registrations, validated before requests are served.

use crate::{
    config::EvidenceMarkerVersion,
    harness::{CodexTool, HarnessConnection},
    mcp::{harness_wire::PRIVATE_CONTROL_TOOLS, protocol::builtin_definitions},
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    borrow::{Borrow, Cow},
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt,
    sync::Arc,
};
use thiserror::Error;

/// A validated MCP tool name used to identify registration conflicts.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ToolName(Cow<'static, str>);

impl ToolName {
    pub(crate) fn new(name: &str) -> Result<Self, ToolNameError> {
        if !valid_name(name) {
            return Err(ToolNameError {
                name: name.to_owned(),
            });
        }
        Ok(Self(Cow::Owned(name.to_owned())))
    }
    /// A name written in source. Call it inside `const { }` so an invalid name fails the build.
    pub(crate) const fn fixed(name: &'static str) -> Self {
        assert!(valid_name(name), "invalid MCP tool name");
        Self(Cow::Borrowed(name))
    }
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}
const fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')) {
            return false;
        }
        index += 1;
    }
    true
}
impl Borrow<str> for ToolName {
    fn borrow(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for ToolName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A module supplied a name outside the supported MCP name syntax.
#[derive(Debug, Error)]
#[error("invalid MCP tool name `{name}`")]
pub struct ToolNameError {
    name: String,
}

/// An advertised tool: the three keys hosts see, plus whether the resident socket may call it.
#[derive(Clone, Serialize)]
pub(crate) struct ToolDefinition {
    name: ToolName,
    description: String,
    #[serde(rename = "inputSchema")]
    input_schema: Value,
    #[serde(skip)]
    resident: bool,
}
impl ToolDefinition {
    pub(crate) fn new(name: ToolName, description: impl Into<String>, input_schema: Value) -> Self {
        Self {
            name,
            description: description.into(),
            input_schema,
            resident: false,
        }
    }
    pub(crate) fn with_resident_access(mut self) -> Self {
        self.resident = true;
        self
    }
    pub(crate) fn name(&self) -> &ToolName {
        &self.name
    }
    /// The argument names the schema advertises, or `None` for a schema that
    /// lists none and so accepts any.
    pub(crate) fn argument_names(&self) -> Option<impl Iterator<Item = &str>> {
        let properties = self.input_schema.get("properties")?.as_object()?;
        Some(properties.keys().map(String::as_str))
    }
    pub(crate) fn resident(&self) -> bool {
        self.resident
    }
}

/// A closed set of tools one owner declares: each variant's name, description and schema.
pub(crate) trait ToolSet: Copy + 'static {
    const ALL: &'static [Self];
    fn name(self) -> ToolName;
    fn description(self) -> &'static str;
    fn schema(self) -> Value;
    fn definition(self) -> ToolDefinition {
        ToolDefinition::new(self.name(), self.description(), self.schema())
    }
}

/// Registers every tool in `T` for seat and resident callers, each with its own handler.
pub(crate) fn resident_registrations<T: ToolSet>(
    handler: impl Fn(T) -> Arc<dyn McpTool>,
) -> Vec<RegisteredTool> {
    T::ALL
        .iter()
        .map(|&tool| RegisteredTool::new(tool.definition().with_resident_access(), handler(tool)))
        .collect()
}

#[derive(Clone, Copy)]
pub(crate) struct ToolDiscoveryContext {
    pub(crate) evidence_markers_enabled: bool,
    pub(crate) evidence_marker_version: EvidenceMarkerVersion,
}

pub(crate) trait McpTool: Send + Sync {
    fn present_definition(
        &self,
        definition: &ToolDefinition,
        _context: ToolDiscoveryContext,
    ) -> Value {
        serde_json::json!(definition)
    }
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>>;
}

/// An owner-provided MCP definition, exposure policy, and execution handler.
///
/// Construct registrations through the platform module that owns their authority.
#[derive(Clone)]
pub struct RegisteredTool {
    definition: ToolDefinition,
    handler: Arc<dyn McpTool>,
}
impl RegisteredTool {
    pub(crate) fn new(definition: ToolDefinition, handler: Arc<dyn McpTool>) -> Self {
        Self {
            definition,
            handler,
        }
    }
    pub(crate) fn call<'a>(
        &'a self,
        arguments: &'a Value,
    ) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        self.handler.call(arguments)
    }
    pub(crate) fn definition(&self) -> &ToolDefinition {
        &self.definition
    }
    /// The same definition, answered by what `wrap` puts around this handler.
    pub(crate) fn wrapped(self, wrap: impl FnOnce(Arc<dyn McpTool>) -> Arc<dyn McpTool>) -> Self {
        Self {
            definition: self.definition,
            handler: wrap(self.handler),
        }
    }
}

#[derive(Debug, Error)]
#[error("{kind}")]
pub(crate) struct ToolCallError {
    #[source]
    pub(crate) kind: ToolCallErrorKind,
}
#[derive(Debug, Error)]
pub(crate) enum ToolCallErrorKind {
    #[error("{0}")]
    OwnerInput(#[source] Box<dyn Error + Send + Sync>),
    #[error("tool call failed: invalid arguments: {0}")]
    Arguments(#[source] Box<dyn Error + Send + Sync>),
    #[error("tool call failed: execution failed: {0}")]
    Execution(#[source] Box<dyn Error + Send + Sync>),
}

#[derive(Debug, Error)]
#[error("expected an object")]
struct ExpectedObject;

/// Decodes a module tool's arguments: an object first, then the typed fields by path.
pub(crate) fn typed_arguments<'a, T: Deserialize<'a>>(
    arguments: &'a Value,
) -> Result<T, ToolCallError> {
    if !arguments.is_object() {
        return Err(ToolCallError {
            kind: ToolCallErrorKind::Arguments(Box::new(ExpectedObject)),
        });
    }
    serde_path_to_error::deserialize(arguments).map_err(|error| ToolCallError {
        kind: ToolCallErrorKind::Arguments(Box::new(error)),
    })
}

/// A required string argument is absent or not a string.
#[derive(Debug, Error)]
#[error("missing {key}")]
pub(crate) struct MissingArgument {
    pub(crate) key: &'static str,
}

impl From<MissingArgument> for String {
    fn from(missing: MissingArgument) -> Self {
        missing.to_string()
    }
}

pub(crate) fn required_str<'a>(
    args: &'a Value,
    key: &'static str,
) -> Result<&'a str, MissingArgument> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or(MissingArgument { key })
}

/// A module tool conflicts with another callable MCP tool.
#[derive(Debug, Error)]
#[error("cannot register tool `{name}`: {kind}")]
pub struct RegistrationError {
    /// The conflicting validated tool name.
    pub name: ToolName,
    /// The category of registration conflict.
    #[source]
    pub kind: RegistrationErrorKind,
}
/// The reason a module registration was rejected.
#[derive(Debug, Error)]
pub enum RegistrationErrorKind {
    /// Another module has already registered the same name.
    #[error("duplicate registration")]
    Duplicate,
    /// A built-in or harness tool owns the name.
    #[error("name is reserved by a built-in or harness tool")]
    Reserved,
}

#[derive(Clone, Default)]
pub(crate) struct ToolRegistry {
    tools: Arc<BTreeMap<ToolName, RegisteredTool>>,
}
impl ToolRegistry {
    pub(crate) fn new(
        harness: &HarnessConnection,
        registrations: Vec<RegisteredTool>,
    ) -> Result<Self, RegistrationError> {
        let reserved: BTreeSet<ToolName> =
            builtin_definitions(true, EvidenceMarkerVersion::default())
                .into_iter()
                .chain(harness.protocol().tools())
                .map(|definition| definition.name)
                .chain(CodexTool::ALL.iter().map(|tool| tool.name()))
                .collect();
        let mut tools = BTreeMap::new();
        for registration in registrations {
            let name = registration.definition.name.clone();
            let kind = if reserved.contains(&name) || PRIVATE_CONTROL_TOOLS.contains(&name.as_str())
            {
                Some(RegistrationErrorKind::Reserved)
            } else if tools.contains_key(&name) {
                Some(RegistrationErrorKind::Duplicate)
            } else {
                None
            };
            if let Some(kind) = kind {
                return Err(RegistrationError { name, kind });
            }
            tools.insert(name, registration);
        }
        Ok(Self {
            tools: Arc::new(tools),
        })
    }
    pub(crate) fn find(&self, name: &str) -> Option<&RegisteredTool> {
        self.tools.get(name)
    }
    pub(crate) fn resident_allowed(&self, name: &str) -> bool {
        self.find(name)
            .is_some_and(|tool| tool.definition.resident())
    }
    pub(crate) fn append_definitions(&self, response: &mut Value, context: ToolDiscoveryContext) {
        if let Some(tools) = response["tools"].as_array_mut() {
            tools.extend(
                self.tools
                    .values()
                    .map(|tool| tool.handler.present_definition(&tool.definition, context)),
            );
        }
    }
}
