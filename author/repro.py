import argparse
import subprocess
from pathlib import Path


parser = argparse.ArgumentParser()
parser.add_argument("checkout", type=Path)
args = parser.parse_args()
root = args.checkout.resolve()
print("checkout:", root)
print("HEAD:", subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip())
print("core.autocrlf:", subprocess.check_output(["git", "config", "--get", "core.autocrlf"], cwd=root, text=True).strip())
paths = [
    ".githooks/pre-commit",
    "tests/ui/verified_action/clone_action.stderr",
    "tests/snapshots/mcp_protocol__trace_notification_snapshot.snap",
    "tests/fixtures/gaie-v11/golden-latest-state.json",
]
for path in paths:
    blob = subprocess.check_output(["git", "show", f"HEAD:{path}"], cwd=root)
    disk = (root / path).read_bytes()
    attr = subprocess.check_output(["git", "check-attr", "text", "eol", "--", path], cwd=root, text=True).strip().replace("\n", "; ")
    print(f"{path}: blob_crlf={blob.count(bytes([13,10]))} disk_crlf={disk.count(bytes([13,10]))} byte_equal={blob == disk}; {attr}")
tracked = subprocess.check_output(
    ["git", "ls-files", "-z", "--", "tests/fixtures", "tests/ui/verified_action", "tests/snapshots"], cwd=root
).decode().strip("\0").split("\0")
protected = [
    path for path in tracked
    if path.startswith("tests/fixtures/") or path.endswith(".stderr") or path.endswith(".snap")
]
changed = [
    path for path in protected
    if subprocess.check_output(["git", "show", f"HEAD:{path}"], cwd=root) != (root / path).read_bytes()
]
print(f"protected_fixture_bytes: {len(protected)} tracked, {len(changed)} differ from committed blobs")
for path in changed:
    print("changed_fixture:", path)
try:
    result = subprocess.run([str(root / ".githooks/pre-commit")], cwd=root, env={"PATH": "/nonexistent"}, text=True, capture_output=True, timeout=5)
    print(f"hook_direct_exec: exit={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}")
except OSError as error:
    print(f"hook_direct_exec: {type(error).__name__}: errno={error.errno} {error.strerror}")
