import json
import pathlib
import resource
import signal
import subprocess
import tempfile

root = pathlib.Path(__file__).resolve().parent
binary = root / "target/debug/audit-01-probe"

def limit_child():
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    _, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (8, hard))

observed = []
parent_limit = resource.getrlimit(resource.RLIMIT_FSIZE)
for mode in ("concurrent", "write-failure"):
    fixture = tempfile.mkdtemp(prefix=mode + "-", dir=root)
    result = subprocess.run(
        [str(binary), fixture, mode],
        text=True,
        capture_output=True,
        timeout=30,
        preexec_fn=limit_child if mode == "write-failure" else None,
        restore_signals=False,
    )
    observed.append({"mode": mode, "fixture": fixture, "exit_code": result.returncode,
                     "stdout": result.stdout, "stderr": result.stderr})
    print(result.stdout, end="")
    print(result.stderr, end="")
assert resource.getrlimit(resource.RLIMIT_FSIZE) == parent_limit
(root / "results.json").write_text(json.dumps(observed, indent=2) + "\n")
assert all(row["exit_code"] == 0 for row in observed), observed
