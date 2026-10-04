#[cfg_attr(feature = "publication-outside-lock", path = "codex_mutant.rs")]
mod codex;
mod record_id;
mod ids;
mod attention { pub(crate) mod types { pub(crate) use crate::record_id::RecordId; } }
mod mcp { pub(crate) mod ids { pub(crate) use crate::ids::Snowflake; } }
use codex::{CodexEventQueue, CodexThreadId};
use serde_json::{Value, json};
struct FixtureServer {
    codex_thread_binding: Option<tokio::sync::watch::Sender<Option<CodexThreadId>>>,
    codex_queue: Option<CodexEventQueue>,
}
async fn bind(server: &FixtureServer, args: Value) -> Result<Value, String> {
    let result = match "bind_codex_thread" {
        "bind_codex_thread" => {
            let binding = server
                .codex_thread_binding
                .as_ref()
                .ok_or_else(|| "bind_codex_thread is only available in Codex mode".to_string())?;
            let thread_id = CodexThreadId::parse(parse_str(&args, "thread_id")?)
                .map_err(|error| error.to_string())?;
            server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "Codex queue is unavailable".to_string())?
                .bind_live_thread_and_publish(Some(thread_id.clone()), binding)
                .await
                .map_err(|error| error.to_string())?;
            if binding.receiver_count() == 0 {
                return Err("Codex live delivery worker is unavailable".to_string());
            }
            json!({ "bound": true, "thread_id": thread_id })
        }
        _ => unreachable!(),
    };
    Ok(result)
}
fn parse_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing {key}"))
}
