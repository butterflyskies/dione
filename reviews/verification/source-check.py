import hashlib
import json
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent
worktree = root / "worktree"
head = "9ea2204ca18e90d2cb46c385f13e83efac5506f6"
prior = "8b29193bad535b419fe970226dc399be6696d450"
main = "6339319299711c7b87826fb943fee0dd3b8b511d"
commands = [
    ["git", "show", "-s", "--format=%H%n%P%n%s", "HEAD"],
    ["git", "merge-base", main, "HEAD"],
    ["git", "diff", "--name-status", f"{main}..HEAD"],
    ["git", "diff", "--check", f"{main}..HEAD"],
    ["git", "status", "--short"],
]
records = []
for args in commands:
    run = subprocess.run(args, cwd=worktree, capture_output=True, text=True)
    records.append({"args": args, "exit_code": run.returncode, "stdout": run.stdout, "stderr": run.stderr})
paths = ["CHANGELOG.md", "Cargo.toml", "Cargo.lock", "src/codex.rs", "src/codex/app_server.rs", "src/mcp/dispatch.rs", "src/mcp/tools/messaging.rs", "tests/codex_error_exhaustive.rs"]
blobs = {}
for path in paths:
    blobs[path] = {}
    for rev in ("HEAD", prior, main):
        ref = f"{rev}:{path}"
        exists = subprocess.run(["git", "cat-file", "-e", ref], cwd=worktree, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
        blobs[path][rev] = subprocess.check_output(["git", "rev-parse", ref], cwd=worktree, text=True).strip() if exists else None
sha256 = {path: hashlib.sha256((worktree / path).read_bytes()).hexdigest() for path in paths}
result = {"head": head, "prior": prior, "main": main, "commands": records, "blob_ids": blobs, "source_sha256": sha256}
(root / "source-check.json").write_text(json.dumps(result, indent=2) + "\n")
expected_diff = ["M\tCHANGELOG.md", "M\tCargo.lock", "M\tCargo.toml", "M\tsrc/codex.rs", "M\tsrc/codex/app_server.rs", "M\tsrc/mcp/dispatch.rs", "A\ttests/codex_error_exhaustive.rs"]
checks = {
    "parents": records[0]["stdout"].startswith(head + "\n" + prior + " " + main),
    "merge_base": records[1]["stdout"].strip() == main,
    "seven_file_diff": records[2]["stdout"].splitlines() == expected_diff,
    "diff_check": records[3]["exit_code"] == 0,
    "clean_worktree": records[4]["stdout"] == "",
    "corrected_logic_unchanged": all(blobs[path]["HEAD"] == blobs[path][prior] for path in ("src/codex.rs", "src/codex/app_server.rs", "src/mcp/dispatch.rs", "tests/codex_error_exhaustive.rs")),
    "main_messaging_preserved": blobs["src/mcp/tools/messaging.rs"]["HEAD"] == blobs["src/mcp/tools/messaging.rs"][main],
    "version_050": 'version = "0.50.0"' in (worktree / "Cargo.toml").read_text() and 'version = "0.50.0"' in (worktree / "Cargo.lock").read_text(),
    "changelog_order": (worktree / "CHANGELOG.md").read_text().index("## [0.50.0]") < (worktree / "CHANGELOG.md").read_text().index("## [0.49.0]"),
}
print(json.dumps({"head": head, "checks": checks}, indent=2))
raise SystemExit(0 if all(checks.values()) else 1)
