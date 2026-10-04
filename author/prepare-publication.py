from pathlib import Path
import hashlib
import json
import re
import subprocess

root = Path.cwd()
source = root / '.openrig/janus-standards'
out = source / 'publication'
out.mkdir(exist_ok=True)
names = [
    'README.md', 'candidate.json', 'final.patch', 'archive-metadata.json',
    'baseline-command.txt', 'baseline-focused.log', 'changed-command.txt',
    'changed-focused.log', 'run-baseline.sh', 'run-changed.sh',
    'run-checks.sh', 'status.tsv', 'xfmt.log', 'xfmt-unrelated.patch',
    'xfmt-check.log', 'fmt-check.log', 'clippy.log', 'nextest.log',
    'release.log', 'clippy-ci.log', 'clippy-feature.log',
    'nextest-feature.log', 'oneshot-production.log', 'msrv.log',
    'public-package-test.log', 'run-package.py', 'prepare-publication.py', 'package-runner.log',
    'package-commands.json', 'package.log', 'package-privacy.log',
    'deny.log', 'release-hygiene-command.json', 'release-hygiene.log',
    'lane-release.json',
]
candidate = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
assert candidate == 'badbcc1979948bf293cfa01b3dc09fc02f0f9137'
manifest = {
    'candidate_sha': candidate,
    'parent_sha': '64e3618913099745d4dcddb94988ff4dbac9b6f7',
    'original_pr_base_sha': '68e6da5efbbb59546abb5acd682ba6fa13a44350',
    'current_main_at_04_41z': '97cb9ef1c3647d497808f394c87fbe5355b8247e',
    'transformations': ['Only host-account path prefixes normalized in text artifacts. All test/build output and exit statuses retained.'],
    'files': [],
}
patterns = [
    rb'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY',
    rb'(?i)Authorization:\s*(?:Bearer|Basic)\s+\S+',
    rb'https?://[^\s/:]+:[^\s/@]+@',
    rb'(?i)(?:discord|github|forgejo|anthropic|openai)[_ -]*(?:token|secret|password|api[_ -]?key)\s*[=:]\s*[^\s]+',
]
for name in names:
    data = (source / name).read_bytes()
    published = data.replace(b'/home/USER/', b'/home/USER/').replace(
        b'/mnt/c/Users/USER/', b'/mnt/c/Users/USER/'
    )
    assert all(not re.search(pattern, published) for pattern in patterns), name
    (out / name).write_bytes(published)
    manifest['files'].append({
        'path': name,
        'source_sha256': hashlib.sha256(data).hexdigest(),
        'published_sha256': hashlib.sha256(published).hexdigest(),
        'bytes': len(published),
    })
crate = root / '.openrig/audit-01-remaining/source/target/package/dione-0.48.1.crate'
crate_name = 'dione-0.48.1-badbcc1.crate'
crate_data = crate.read_bytes()
assert hashlib.sha256(crate_data).hexdigest() == json.loads(
    (source / 'archive-metadata.json').read_text()
)['archive_sha256']
(out / crate_name).write_bytes(crate_data)
manifest['files'].append({
    'path': crate_name,
    'source_sha256': hashlib.sha256(crate_data).hexdigest(),
    'published_sha256': hashlib.sha256(crate_data).hexdigest(),
    'bytes': len(crate_data),
})
(out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print(f'{len(manifest["files"])} allowlisted artifacts prepared at {out}')
