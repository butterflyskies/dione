import subprocess
from pathlib import Path

candidate = "171732dad2810b391437903c3f59ef914671e7a5"
base = "68e6da5efbbb59546abb5acd682ba6fa13a44350"
def run(args):
    print("COMMAND", repr(args), flush=True)
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    print(result.stdout.decode(), end="", flush=True)
    print("EXIT", result.returncode, flush=True)
    assert result.returncode == 0
    return result.stdout
assert run(["git", "rev-parse", candidate + "^"]).decode().strip() == base
assert run(["git", "diff", "--name-only", base, candidate]).decode().splitlines() == ["ARCHITECTURE.md", "README.md"]
run(["git", "diff", "--check", base, candidate])
run(["git", "diff", base, candidate, "--", "ARCHITECTURE.md", "README.md"])
sections = {
 "src/main.rs": [(24, 80), (110, 205), (260, 401)],
 "src/mcp/server.rs": [(230, 290), (445, 535), (542, 658), (748, 792), (833, 903)],
 "src/config.rs": [(1538, 1601), (1988, 2026), (2383, 2427)],
 "src/config_watcher.rs": [(1, 86)],
 "src/mcp/dispatch.rs": [(71, 111)],
 "src/discord/events.rs": [(510, 518)],
 "src/discord/client.rs": [(1, 26)],
 "src/codex/app_server.rs": [(201, 221), (279, 391), (574, 611), (682, 722)],
 "src/codex.rs": [(383, 425), (934, 992)],
 "src/tracing_channel.rs": [(85, 128)],
 "src/delivery_buffer.rs": [(1, 50)],
 "src/no_rly/consent.rs": [(480, 497)],
 "src/attention/config.rs": [(10, 18), (102, 124)],
 "Cargo.toml": [(1, 70)]
}
for name, spans in sections.items():
    args = ["git", "show", candidate + ":" + name]
    print("COMMAND", repr(args), "selected numbered excerpts", spans)
    data = subprocess.check_output(args)
    assert data == Path(name).read_bytes(), "working source differs: " + name
    lines = data.decode().splitlines()
    for lo, hi in spans:
        for n in range(lo, min(hi, len(lines)) + 1):
            print(f"{name}:{n}: {lines[n-1]}")
    print("EXIT 0; working source matches candidate")
print("PASS object identity, source equality, changed-file scope and diff whitespace checks. Semantic verdict is in verdict.txt. No builds or runtime tests.")
