import hashlib
import json
from pathlib import Path

CANDIDATE = 'ac1220bb06d6544316b26fee75ad49ff764a98bd'
BASE = '64e3618913099745d4dcddb94988ff4dbac9b6f7'

def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def within(root, name):
    path = (root / name).resolve()
    assert path.is_relative_to(root.resolve()), name
    return path

worker = Path('/home/USER/code/dione-refactor-worker2')
author_root = worker / '.openrig/audit-02-evidence-export-ac1220b'
author_manifest_path = author_root / 'manifest.json'
author = json.loads(author_manifest_path.read_text())
assert author['candidate_sha'] == CANDIDATE and author['base_sha'] == BASE
author_originals_checked = 0
for row in author['entries']:
    copy = within(author_root, row['name'])
    assert copy.stat().st_size == row['bytes']
    assert digest(copy) == row['sha256'], copy
    original = within(worker / '.openrig', row['name'])
    if original.exists() and 'original_sha256' in row:
        assert digest(original) == row['original_sha256'], original
        author_originals_checked += 1

verification = Path('/home/USER/code/dione-review-verification')
verification_root = verification / '.openrig/publication-evidence/item2-ac1220b'
verification_manifest_path = verification_root / 'manifest.json'
v = json.loads(verification_manifest_path.read_text())
assert v['candidate'] == CANDIDATE and v['base'] == BASE
for row in v['artifacts']:
    copy = within(verification_root, row['artifact'])
    assert copy.stat().st_size == row['bytes']
    assert digest(copy) == row['artifact_sha256'], copy
    source = within(verification, row['source_relative_to_review_checkout'])
    assert digest(source) == row['source_sha256'], source

correctness = Path('/home/USER/code/dione-review-correctness')
correctness_manifest_path = correctness / '.openrig/audit-02-ac1220-review-artifact-manifest.json'
c = json.loads(correctness_manifest_path.read_text())
assert c['candidate'] == CANDIDATE and c['base'] == BASE
for row in c['files']:
    source = within(correctness, row['source'])
    copy = within(correctness, row['published_copy'])
    assert digest(source) == row['raw_sha256'], source
    assert digest(copy) == row['copy_sha256'], copy

print(json.dumps({
    'candidate': CANDIDATE,
    'base': BASE,
    'author_manifest_sha256': digest(author_manifest_path),
    'author_sanitized_files_verified': len(author['entries']),
    'author_original_files_verified': author_originals_checked,
    'verification_manifest_sha256': digest(verification_manifest_path),
    'verification_copy_and_source_files_verified': len(v['artifacts']),
    'correctness_manifest_sha256': digest(correctness_manifest_path),
    'correctness_copy_and_source_files_verified': len(c['files']),
}, indent=2))
