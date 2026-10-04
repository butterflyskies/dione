from pathlib import Path
import hashlib
import json
import subprocess

root = Path(__file__).resolve().parent
sha = "ac1220bb06d6544316b26fee75ad49ff764a98bd"

def read(path):
    return subprocess.check_output(["git", "show", sha + ":" + path], text=True)

core = read("src/codex.rs").split("\n#[cfg(test)]\nmod tests {")[0]
core = core.replace("mod app_server;\n", "")
start = core.index("pub use app_server::{")
end = core.index("};", start) + 3
core = core[:start] + core[end:]
core += '\n#[cfg(test)]\n#[path = "binding_tests.rs"]\nmod binding_tests;\n'
(root / "src/codex.rs").write_text(core)
mutant = core.replace(
    "        let result = inbox.bind_live_thread(thread_id);\n        binding.send_if_modified",
    "        let result = inbox.bind_live_thread(thread_id);\n        let retained = inbox.state.live_thread_id.clone();\n        drop(inbox);\n        binding.send_if_modified",
    1,
)
start = mutant.index("    pub(crate) async fn bind_live_thread_and_publish(")
end = mutant.index("    pub async fn acknowledge(", start)
part = mutant[start:end].replace("inbox.state.live_thread_id {", "retained {")
part = part.replace("inbox.state.live_thread_id.clone();\n                true", "retained.clone();\n                true")
part = part.replace("        });\n        drop(inbox);", "        });")
(root / "src/codex_mutant.rs").write_text(mutant[:start] + part + mutant[end:])
types = read("src/attention/types.rs")
identity = types[types.index("macro_rules! identity"):types.index("identity!(\n    RecipientId")]
(root / "src/record_id.rs").write_text("use serde::{Deserialize, Serialize};\n" + identity)
(root / "src/ids.rs").write_text(read("src/mcp/ids.rs").split("\n#[cfg(test)]\nmod tests {")[0])
dispatch = read("src/mcp/dispatch.rs")
start = dispatch.index('        "bind_codex_thread" => {')
end = dispatch.index('        "next_event" => {', start)
arm = dispatch[start:end]
start = dispatch.index("fn parse_str<'a>")
end = dispatch.index("\n}\n", start) + 3
parse = dispatch[start:end]
library = (root / "src/lib.rs").read_text()
prefix = library[:library.index('        "bind_codex_thread" => {')]
(root / "src/lib.rs").write_text(prefix + arm + '        _ => unreachable!(),\n    };\n    Ok(result)\n}\n' + parse)
(root / "Cargo.lock").write_text(read("Cargo.lock"))
proof = {
    "candidate": sha,
    "pr_base": "64e3618913099745d4dcddb94988ff4dbac9b6f7",
    "core_transform": "Excluded app_server declaration/reexports and original tests only; queue implementation unchanged; appended isolated tests.",
    "dispatch_transform": "Verbatim candidate bind arm and parse_str in two-field FixtureServer.",
    "mutation": "Explicit feature publication-outside-lock selects separate mutant releasing inbox mutex before watch publication. Not candidate code.",
    "hashes": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (root / "src").glob("*.rs")},
}
(root / "source-proof.json").write_text(json.dumps(proof, indent=2) + "\n")
print("Regenerated exact final candidate", sha)
