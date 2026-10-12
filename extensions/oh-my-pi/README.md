# Oh My Pi integration

Use the interactive Oh My Pi 18.10.0 main session. Configure its MCP server named exactly `dione` to launch your Dione executable with its existing arguments plus `--mode oh-my-pi`. For example, add this entry to the construct's `.omp/mcp.json`, using its own executable and isolated state paths:

```json
{
  "mcpServers": {
    "dione": {
      "type": "stdio",
      "command": "/absolute/path/to/dione",
      "args": ["--mode", "oh-my-pi"],
      "env": {"DIONE_STATE_DIR": "/absolute/path/to/construct-state"}
    }
  }
}
```

Keep the existing Discord credential setup. The extension needs no credentials.
Use the original extension file from this Dione checkout; `cargo install` installs
the executable but does not install OMP extensions. Load this file explicitly:

```text
omp -e /absolute/path/to/dione/extensions/oh-my-pi/dione.ts
```

Keep one active main session per Dione MCP connection. Ordinary MCP discovery exposes Dione's tools, and their existing access checks govern replies. Teams ingress requires Codex and is unavailable in this mode.

The extension accepts `notifications/dione/event` from `dione` with the strict envelope `{version: 1, content: string, meta: object}`. Metadata supports nested JSON values, including evidence arrays, batches, booleans, and nulls. The entire envelope permits at most 128 nested object or array containers. Cycles and non-JSON values are rejected. Diagnostic events need no `chat_id`.

Accepted events become a displayed `dione-event` custom message. Its model-visible text contains fixed external-data guidance followed by the complete JSON envelope. The submission requests `triggerTurn: true` and `deliverAs: "followUp"`. Only `ctx.agent.kind === "main"` receives it; a child at depth zero is still a child.

`sendMessage` returns void. Submission proves neither model receipt nor completion. There is no acknowledgement, retry, replay, durable queue, or ordering guarantee. Disconnects, upstream buffer overflow, and session changes can lose events. The external-data label is provenance guidance, not a prompt-injection guarantee. ACP and collaboration guest turn behavior are not supported by this verification.

## Verify with the published runner

`dione.test.ts` is original offline test code. It uses the actual OMP loader and `ExtensionRunner`, local empty authentication storage, and recording runtime actions. It makes no model or Discord call. Keep dependencies in a separate proof directory outside Dione.

In that directory, install the exact test target and copy only this test file:

```powershell
bun add --ignore-scripts --exact @oh-my-pi/pi-coding-agent@18.10.0
Copy-Item /absolute/path/to/dione/extensions/oh-my-pi/dione.test.ts ./dione.test.ts
$env:DIONE_EXTENSION_PATH = '/absolute/path/to/dione/extensions/oh-my-pi/dione.ts'
bun test ./dione.test.ts
```

Run from the external proof directory. The fixture creates a `dione-runner-*` directory there for its empty auth database. Seven tests cover startup buffering, main and child contexts, schema rejection, hostile content, complete metadata, and separate runners. Idle and streaming contexts verify the requested submission options; they do not run inference.

The tested package corresponds to upstream commit `b83200eb866821f02625332025b453f06ce4e12a`. Its `pi.zod` facade lacks recursive JSON combinators and accepts arrays in `record`. The extension therefore uses a bounded recursive JSON predicate and explicitly rejects array metadata. A precheck also avoids a pinned facade error formatter that throws on BigInt input. See the pinned [MCP configuration guide](https://github.com/can1357/oh-my-pi/blob/b83200eb866821f02625332025b453f06ce4e12a/docs/mcp-config.md) and [extension guide](https://github.com/can1357/oh-my-pi/blob/b83200eb866821f02625332025b453f06ce4e12a/docs/extensions.md).

## Construct validation before main

The local extension proof was run on Windows with Bun 1.4.2. Validate the target
construct's OMP runtime separately. Confirm that a real Dione notification reaches
OMP through its MCP connection and produces one dione-event, then exercise an
allowed reply and a denied action with the dedicated test bot and isolated state.

Dione's access checks govern Dione tools. They do not constrain OMP's shell or
file tools. Review the construct's OMP tool-approval policy before admitting
external events that can trigger a turn. Multiple top-level listeners can submit
the same event more than once. An edit or deletion does not retract an event that
OMP has already received.
