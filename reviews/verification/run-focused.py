import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

root = Path(__file__).resolve().parent
worktree = root / "worktree"
command = ["sh", str(root / "focused-command.sh")]
env = os.environ.copy()
env.pop("DIONE_LIVE_TEST_THREAD_ID", None)
env.pop("CARGO_TARGET_DIR", None)
env["CARGO_BUILD_JOBS"] = "2"
log_path = root / "focused-raw.log"
started = time.time()
with log_path.open("wb") as log:
    result = subprocess.run(command, cwd=worktree, env=env, stdout=log, stderr=subprocess.STDOUT)
finished = time.time()
metadata = {
    "head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=worktree, text=True).strip(),
    "base": "6339319299711c7b87826fb943fee0dd3b8b511d",
    "command": command,
    "cwd": str(worktree),
    "environment": {"CARGO_BUILD_JOBS": "2", "DIONE_LIVE_TEST_THREAD_ID": "unset", "CARGO_TARGET_DIR": "unset"},
    "source_sha256": {name: hashlib.sha256((worktree / name).read_bytes()).hexdigest() for name in ("src/codex.rs", "src/codex/app_server.rs", "src/mcp/dispatch.rs", "tests/codex_error_exhaustive.rs")},
    "started_unix": started,
    "finished_unix": finished,
    "exit_code": result.returncode,
    "log": str(log_path),
    "log_sha256": hashlib.sha256(log_path.read_bytes()).hexdigest(),
}
(root / "focused-run.json").write_text(json.dumps(metadata, indent=2) + "\n")
print(json.dumps(metadata, indent=2), flush=True)
raise SystemExit(result.returncode)
