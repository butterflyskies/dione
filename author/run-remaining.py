from pathlib import Path
import datetime
import hashlib
import json
import os
import shutil
import subprocess
import sys

root = Path.cwd()
evidence = root / '.openrig/house-p3'
source = root / '.openrig/audit-01-remaining/source'
candidate = sys.argv[1]
assert subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip() == candidate
assert subprocess.check_output(['git', '-C', str(source), 'status', '--porcelain']) == b''
old_archive = source / 'target/package/dione-0.48.1.crate'
retained_archive = root / '.openrig/audit-01-remaining/dione-0.48.1-61c1567.crate'
if not retained_archive.exists():
    assert hashlib.sha256(old_archive.read_bytes()).hexdigest() == '2e7b9b3d523160064504885c1557dcfcd9191614661445acffa03af65dc998ea'
    shutil.copyfile(old_archive, retained_archive)
subprocess.run(['git', '-C', str(source), 'fetch', str(root), candidate], check=True)
subprocess.run(['git', '-C', str(source), 'switch', '--detach', candidate], check=True)
assert subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip() == candidate
assert subprocess.check_output(['git', '-C', str(source), 'status', '--porcelain']) == b''
env = os.environ.copy()
env['CARGO_BUILD_JOBS'] = '2'
env.pop('CARGO_TARGET_DIR', None)
env.pop('DIONE_LIVE_TEST_THREAD_ID', None)
env['PATH'] = str(root / '.openrig/audit-01-remaining/tools/bin') + os.pathsep + env['PATH']
records = []
commands = [
    ('package', ['cargo', 'package', '-p', 'dione', '--locked']),
    ('package-privacy', ['sh', 'scripts/verify-public-package-privacy.sh', 'target/package/dione-0.48.1.crate']),
    ('deny', ['cargo', 'deny', '--locked', '--all-features', 'check']),
]
for name, argv in commands:
    record = {'name': name, 'argv': argv, 'cwd': str(source), 'candidate_sha': candidate,
              'CARGO_BUILD_JOBS': '2', 'CARGO_TARGET_DIR': 'unset', 'DIONE_LIVE_TEST_THREAD_ID': 'unset',
              'started_at': datetime.datetime.now(datetime.timezone.utc).isoformat()}
    with (evidence / (name + '.log')).open('wb') as log:
        result = subprocess.run(argv, cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT)
    record['exit_code'] = result.returncode
    record['finished_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    records.append(record)
    (evidence / 'remaining-commands.json').write_text(json.dumps(records, indent=2) + '\n')
    with (evidence / 'status.tsv').open('a') as output:
        output.write(f'{name}\t{result.returncode}\n')
    print(f'{name} exited {result.returncode}', flush=True)
    if result.returncode:
        sys.exit(result.returncode)
assert subprocess.check_output(['git', '-C', str(source), 'status', '--porcelain']) == b''
