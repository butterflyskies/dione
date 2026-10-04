import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

root = Path(__file__).resolve().parent
worktree = root / 'worktree'
command = ['sh', '../focused-command.sh']
head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=worktree, text=True).strip()
parent = subprocess.check_output(['git', 'rev-parse', 'HEAD^'], cwd=worktree, text=True).strip()
source_sha = hashlib.sha256((worktree / 'src/mcp/tools/messaging.rs').read_bytes()).hexdigest()
assert head == 'badbcc1979948bf293cfa01b3dc09fc02f0f9137'
assert parent == '64e3618913099745d4dcddb94988ff4dbac9b6f7'
assert source_sha == '2dc8d188ca39d26bf0e031377b4fbcfd25b4dd495fc736fedf715b7147dbb441'
env = os.environ.copy()
env.pop('DIONE_LIVE_TEST_THREAD_ID', None)
env.pop('CARGO_TARGET_DIR', None)
env['CARGO_BUILD_JOBS'] = '2'
start = time.monotonic()
with (root / 'focused-raw.log').open('wb') as out:
    result = subprocess.run(command, cwd=worktree, env=env, stdout=out, stderr=subprocess.STDOUT, check=False)
record = {
    'candidate_head': head,
    'parent': parent,
    'source_sha256': source_sha,
    'command': command,
    'cwd': str(worktree),
    'CARGO_BUILD_JOBS': '2',
    'CARGO_TARGET_DIR': 'unset; own worktree default target',
    'DIONE_LIVE_TEST_THREAD_ID': 'unset',
    'exit_code': result.returncode,
    'elapsed_seconds': round(time.monotonic() - start, 2),
    'raw_log_sha256': hashlib.sha256((root / 'focused-raw.log').read_bytes()).hexdigest(),
}
(root / 'focused-run.json').write_text(json.dumps(record, indent=2) + '\n')
print(json.dumps(record, indent=2))
raise SystemExit(result.returncode)
