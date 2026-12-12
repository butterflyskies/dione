//! The `periapsis_say` tool: one spoken answer to one voice turn.

use super::{PeriapsisVoice, ReplyHandle};
use crate::mcp::tool_registry::{
    McpTool, RegisteredTool, ToolCallError, ToolCallErrorKind, ToolDefinition, ToolName,
    ToolNameError,
};
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use thiserror::Error;

const DESCRIPTION: &str = "Answer one voice turn aloud, using the reply_handle from a Periapsis `heard` event. One call answers one turn: the body speaks the content, then Dione tells it the turn is done. A handle is single use and expires at the event's expires_at; a late or second call is refused. Empty content answers with silence. The content is read aloud by text-to-speech, so write speakable plain text only: no Markdown, emoji, URLs, or code. The room may hold anyone, so say nothing private aloud. Voice events are private speech: never repost what was said, heard, or played to another channel.";

/// Builds `periapsis_say`. An absent endpoint contributes no tools.
pub fn mcp_tools(voice: Option<Arc<PeriapsisVoice>>) -> Result<Vec<RegisteredTool>, ToolNameError> {
    let Some(voice) = voice else {
        return Ok(Vec::new());
    };
    let definition = ToolDefinition::new(
        ToolName::new("periapsis_say")?,
        DESCRIPTION,
        json!({
            "type": "object",
            "required": ["reply_handle", "content"],
            "properties": {
                "reply_handle": { "type": "string", "description": "Single-use reply handle from a Periapsis heard event" },
                "content": { "type": "string", "description": "Speakable plain text: no Markdown, emoji, URLs, or code. Empty for silence" }
            }
        }),
    );
    Ok(vec![
        RegisteredTool::new(definition, Arc::new(SayTool { voice })).with_resident_access(),
    ])
}

struct SayTool {
    voice: Arc<PeriapsisVoice>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SayArguments<'a> {
    reply_handle: &'a str,
    content: String,
}

#[derive(Debug, Error)]
#[error("expected an object")]
struct ExpectedObject;

impl McpTool for SayTool {
    fn call<'a>(&'a self, arguments: &'a Value) -> BoxFuture<'a, Result<Value, ToolCallError>> {
        Box::pin(async move {
            if !arguments.is_object() {
                return Err(ToolCallError {
                    kind: ToolCallErrorKind::Arguments(Box::new(ExpectedObject)),
                });
            }
            let request: SayArguments<'_> =
                serde_path_to_error::deserialize(arguments).map_err(|error| ToolCallError {
                    kind: ToolCallErrorKind::Arguments(Box::new(error)),
                })?;
            let handle =
                ReplyHandle::parse(request.reply_handle).map_err(|error| ToolCallError {
                    kind: ToolCallErrorKind::Arguments(Box::new(error)),
                })?;
            let said = self
                .voice
                .say(&handle, &request.content)
                .await
                .map_err(|refusal| ToolCallError {
                    kind: ToolCallErrorKind::Execution(Box::new(refusal)),
                })?;
            Ok(json!({
                "conversation_id": said.conversation.as_str(),
                "turn": said.turn.to_string(),
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absent_endpoint_contributes_no_tools() {
        assert!(mcp_tools(None).unwrap().is_empty());
    }

    #[test]
    fn the_description_carries_the_speech_and_privacy_rules() {
        for rule in [
            "speakable plain text",
            "no Markdown, emoji, URLs, or code",
            "private speech",
            "never repost",
            "single use",
        ] {
            assert!(DESCRIPTION.contains(rule), "{rule}");
        }
    }
}
