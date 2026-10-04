#!/usr/bin/env python3
"""Run one checker-granted PR466 CAS gate with exact source guards."""

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path("<TOOLING_WORKSPACE>/evidence/pr466-cas-index")
GREEN = ROOT.parent / "pr466-p3/autocrlf-merged"
RED = ROOT / "red-mutant"
HEAD = "9f535646b83b5131d03adc705bc67ffbbf0e64ef"
PARENT = "0f0163dc0ca718630ce8cf830374f18e118834c0"
RULE = b"-/tests/fixtures/** -text\n"
NAME = "autocrlf_staging_preserves_newline_bearing_cas_bytes"


def git(cwd, *args):
    return subprocess.check_output(["git", "-C", str(cwd), *args])


gate = sys.argv[1] if len(sys.argv) == 2 else ""
assert gate in {"red", "green", "clippy"}
checkout = RED if gate == "red" else GREEN
assert git(checkout, "rev-parse", "HEAD").decode().strip() == HEAD
assert git(checkout, "rev-parse", "HEAD^").decode().strip() == PARENT
status = git(checkout, "status", "--porcelain=v1")
if gate == "red":
    assert status == b" M .gitattributes\n", status
    assert git(checkout, "diff", "--", ".gitattributes") == (
        b"diff --git a/.gitattributes b/.gitattributes\n"
        b"index 691b488..2ab22b0 100644\n"
        b"--- a/.gitattributes\n"
        b"+++ b/.gitattributes\n"
        b"@@ -5,6 +5,5 @@\n"
        b" *.yaml text eol=lf\n"
        b" /justfile text eol=lf\n"
        b" /.githooks/pre-commit text eol=lf\n"
        + RULE
        + b" /tests/ui/verified_action/*.stderr -text\n"
        b" *.snap -text\n"
    )
else:
    assert status == b"", status

target = ROOT / "target" / ("green" if gate == "clippy" else gate)
target.mkdir(parents=True, exist_ok=True)
if gate == "clippy":
    green = json.loads((ROOT / "green.json").read_text())
    assert green["exit_code"] == 0 and green["head"] == HEAD
    assert any(target.iterdir()), "Clippy must reuse only the exact green checkout target"
else:
    assert not any(target.iterdir()), "target must be fresh for this one run"
env = {
    key: os.environ[key]
    for key in ("PATH", "HOME", "RUSTUP_HOME", "CARGO_HOME", "RUSTUP_TOOLCHAIN", "TMPDIR")
    if key in os.environ
}
env.update(CARGO_BUILD_JOBS="2", CARGO_TARGET_DIR=str(target))
command = (
    ["cargo", "clippy", "--locked", "--offline", "--workspace", "--all-targets", "--", "-D", "warnings"]
    if gate == "clippy"
    else ["cargo", "test", "--locked", "--offline", "--test", "gaie_oracle_parity", NAME, "--", "--exact", "--nocapture"]
)
metadata = {
    "gate": gate,
    "checkout": str(checkout),
    "head": HEAD,
    "parent": PARENT,
    "status": status.decode(),
    "attributes_blob": git(checkout, "rev-parse", "HEAD:.gitattributes").decode().strip(),
    "test_blob": git(checkout, "rev-parse", "HEAD:tests/gaie_oracle_parity.rs").decode().strip(),
    "working_attributes_sha256": hashlib.sha256((checkout / ".gitattributes").read_bytes()).hexdigest(),
    "target": str(target),
    "command": command,
    "env_whitelist": {key: ("<local path>" if key in {"PATH", "HOME", "RUSTUP_HOME", "CARGO_HOME", "TMPDIR", "CARGO_TARGET_DIR"} else value) for key, value in env.items()},
    "started_utc": datetime.now(timezone.utc).isoformat(),
}
log = ROOT / f"{gate}.log"
with log.open("wb") as handle:
    result = subprocess.run(command, cwd=checkout, env=env, stdout=handle, stderr=subprocess.STDOUT, check=False)
metadata["finished_utc"] = datetime.now(timezone.utc).isoformat()
metadata["exit_code"] = result.returncode
raw = log.read_bytes()
metadata["raw_sha256"] = hashlib.sha256(raw).hexdigest()
metadata["raw_bytes"] = len(raw)
(ROOT / f"{gate}.json").write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
print(f"gate={gate} exit={result.returncode} raw_bytes={len(raw)} raw_sha256={metadata['raw_sha256']}")
