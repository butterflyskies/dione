import hashlib
import json
import subprocess
from pathlib import Path

root = Path('/home/USER/code/dione-audit-tooling/.openrig/item21a-ready')
manifest = json.loads((root / 'manifest.json').read_text())
candidate = manifest['candidate']
base = manifest['base']

def git_blob(revision, path):
    return subprocess.check_output(['git', 'show', f'{revision}:{path}'])

for path, expected in manifest['source_sha256'].items():
    actual = hashlib.sha256(git_blob(candidate, path)).hexdigest()
    assert actual == expected, (path, actual, expected)

for path, expected in manifest['artifact_sha256'].items():
    actual = hashlib.sha256((root / path).read_bytes()).hexdigest()
    assert actual == expected, (path, actual, expected)

unchanged = ['justfile', '.cargo/config.toml', '.forgejo/workflows/linux.yml',
             '.github/workflows/build.yml', 'src/coordination.rs', 'Cargo.toml',
             'Cargo.lock']
for path in unchanged:
    assert git_blob(base, path) == git_blob(candidate, path), path

commands = json.loads((root / 'checkout-proof/commands.json').read_text())
assert all(row['exit'] == 0 for row in commands if row['command'][:2] == ['sh', '-n'])
assert any(row['command'] == ['cargo', 'fmt', '--', '--check'] and row['exit'] == 0 for row in commands)
assert any(row['command'] == ['cargo', 'xfmt', '--check'] and row['exit'] == 1 for row in commands)
assert any(row['command'] == ['sh', 'scripts/semver-is-greater.sh', '0.48.1', '0.48.0']
           and row['exit'] == 0 for row in commands)
checkout = Path(commands[1]['cwd'])
assert subprocess.check_output(['git', '-C', str(checkout), 'rev-parse', 'HEAD'], text=True).strip() == candidate

print(json.dumps({
    'candidate': candidate, 'base': base,
    'changed_source_hashes_verified': len(manifest['source_sha256']),
    'author_artifact_hashes_verified': len(manifest['artifact_sha256']),
    'unchanged_gate_source_blobs_verified': unchanged,
    'fresh_autocrlf_checkout_head': candidate,
    'script_syntax_commands_passed': sum(row['command'][:2] == ['sh', '-n'] for row in commands),
    'plain_fmt_passed': True, 'xfmt_known_baseline_failed': True,
}, indent=2))
