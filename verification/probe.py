from pathlib import Path
import hashlib
import json
import os
import subprocess

root = Path(__file__).resolve().parent
cases = [('before', 'ec139f2ac449340af63919764d18d2ccd64235a3'), ('after', '731f2a484539349cd2970b116a4484e8703ed98a')]
results = {}
for name, expected in cases:
    checkout = root / name
    head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=checkout, text=True).strip()
    autocrlf = subprocess.check_output(['git', 'config', '--get', 'core.autocrlf'], cwd=checkout, text=True).strip()
    assert head == expected and autocrlf == 'true'
    paths = subprocess.check_output(['git', 'ls-files', '-z', '--', 'tests/fixtures', 'tests/ui/verified_action', 'tests/snapshots'], cwd=checkout).decode().strip('\0').split('\0')
    protected = [p for p in paths if p.startswith('tests/fixtures/') or p.endswith('.stderr') or p.endswith('.snap')]
    differing = []
    for path in protected:
        blob = subprocess.check_output(['git', 'show', f'HEAD:{path}'], cwd=checkout)
        disk = (checkout / path).read_bytes()
        if blob != disk: differing.append(path)
    sample_paths = ['.githooks/pre-commit', 'tests/ui/verified_action/clone_action.stderr', 'tests/snapshots/mcp_protocol__trace_notification_snapshot.snap', 'tests/fixtures/gaie-v11/golden-latest-state.json']
    samples = {}
    for path in sample_paths:
        blob = subprocess.check_output(['git', 'show', f'HEAD:{path}'], cwd=checkout)
        disk = (checkout / path).read_bytes()
        samples[path] = {'git_sha256': hashlib.sha256(blob).hexdigest(), 'disk_sha256': hashlib.sha256(disk).hexdigest(), 'git_crlf': blob.count(b'\r\n'), 'disk_crlf': disk.count(b'\r\n'), 'bytes_equal': blob == disk}
    try:
        run = subprocess.run([str(checkout / '.githooks/pre-commit')], cwd=checkout, env={**os.environ, 'PATH': '/nonexistent'}, capture_output=True, text=True, timeout=10, check=False)
        empty_path = {'exit_code': run.returncode, 'stdout': run.stdout, 'stderr': run.stderr}
    except OSError as exc:
        empty_path = {'exception': type(exc).__name__, 'errno': exc.errno, 'message': exc.strerror}
    results[name] = {'head': head, 'core_autocrlf': autocrlf, 'protected_count': len(protected), 'protected_differ_count': len(differing), 'protected_differ_paths': differing, 'samples': samples, 'hook_empty_path': empty_path}
run = subprocess.run([str(root / 'after/.githooks/pre-commit')], cwd=root / 'after', capture_output=True, text=True, timeout=120, check=False)
results['after']['hook_normal_path'] = {'exit_code': run.returncode, 'stdout': run.stdout, 'stderr': run.stderr}
(root / 'probe-results.json').write_text(json.dumps(results, indent=2) + '\n')
print('before protected differing', results['before']['protected_differ_count'], 'of', results['before']['protected_count'])
print('after protected differing', results['after']['protected_differ_count'], 'of', results['after']['protected_count'])
print('before hook', results['before']['hook_empty_path'])
print('after empty-PATH hook', results['after']['hook_empty_path'])
print('after normal-PATH hook exit', results['after']['hook_normal_path']['exit_code'])
raise SystemExit(0 if results['before']['protected_differ_count'] > 0 and results['after']['protected_differ_count'] == 0 and results['after']['hook_normal_path']['exit_code'] == 0 else 1)
