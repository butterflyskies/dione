import hashlib
import re
import subprocess
import tomllib
from pathlib import Path

root = Path.cwd()
base = '6339319299711c7b87826fb943fee0dd3b8b511d'
pr414 = '5523d28e0e1da8174d6fd144d57070b3df11b953'
paths = {
    'ARCHITECTURE.md',
    'CLAUDE.md',
    'docs/design/README.md',
    'docs/design/architecture.md',
    'docs/design/refactor-plan.md',
}

def run(*args):
    print('COMMAND', ' '.join(args))
    result = subprocess.run(args, cwd=root, text=True, capture_output=True, check=True)
    print(result.stdout, end='')
    return result.stdout

print('BASE', base)
print('SOURCE_PR414', pr414)
head = run('git', 'rev-parse', 'HEAD').strip()
print('HEAD', head)
print('ENV task-specific variables: none')
if head == base:
    changed = set(run('git', 'diff', '--cached', '--name-only').splitlines())
    run('git', 'diff', '--cached', '--check')
    run('git', 'diff', '--cached', '--stat')
else:
    assert run('git', 'rev-parse', 'HEAD^').strip() == base
    changed = set(run('git', 'diff', '--name-only', base, head).splitlines())
    run('git', 'diff', '--check', base, head)
    run('git', 'diff', '--stat', base, head)
    assert not run('git', 'diff', '--name-only')
    assert not run('git', 'diff', '--cached', '--name-only')
assert changed == paths, ('product paths', changed)
print('PRODUCT_ALLOWLIST PASS', ', '.join(sorted(changed)))

for rel in sorted(paths):
    source = root / rel
    data = source.read_bytes()
    print('PRODUCT_SHA256', hashlib.sha256(data).hexdigest(), rel)
    text = data.decode()
    for target in re.findall(r'\[[^\]]+\]\(([^)]+)\)', text):
        if re.match(r'^[a-z]+://', target):
            print('EXTERNAL_LINK_UNCHECKED', rel, target)
            continue
        name, _, anchor = target.partition('#')
        destination = (source.parent / name).resolve()
        assert destination.exists(), (rel, target, 'missing local target')
        if anchor:
            assert destination.is_file(), (rel, target, 'anchor target is not a file')
            headings = re.findall(r'^#+ (.+)$', destination.read_text(), re.M)
            slugs = [re.sub(r'[^\w -]', '', h.lower()).replace(' ', '-') for h in headings]
            assert anchor in slugs, (rel, target, 'missing anchor', slugs)
        print('LOCAL_LINK_PASS', rel, target)

cargo = tomllib.loads((root / 'Cargo.toml').read_text())
assert cargo['package']['rust-version'] == '1.98'
assert 'MSRV 1.98' in (root / 'docs/design/README.md').read_text()
print('MSRV_PASS', cargo['package']['rust-version'])

checks = {
    'src/mcp/server.rs': ['Manual MCP JSON-RPC server over stdio', 'pub struct DioneServer'],
    'src/mcp/tools/messaging.rs': ['async fn verify_message_target(', 'async fn prepare_outbound(', 'async fn deliver_prepared_reply(', 'async fn deliver_reply(', 'pub async fn fetch_pins(', 'pub async fn download_attachment(', 'fn ingress_rejections_route_alerts_by_verdict(', 'fn own_send_exemption_covers_unknown_and_never_a_spoof('],
    'src/mcp/tools/management.rs': ['messaging::{TargetPolicy, verify_message_target}', 'pub async fn pin_message(', 'pub async fn unpin_message(', 'pub async fn create_thread(', 'pub async fn delete_message('],
    'src/mcp/tools/search.rs': ['pub async fn search_messages('],
    'src/mcp/tools/render.rs': ['send_attachment_with_hook_overrides('],
    'src/discord/events.rs': ['messaging::create_dm_channel'],
    'src/no_rly/consent.rs': ['pub async fn release<', 'pub async fn rephrase<'],
    'src/state.rs': ['fn is_own_send_reads_only_recorded_ids('],
}
for rel, tokens in checks.items():
    data = (root / rel).read_bytes()
    text = data.decode()
    for token in tokens:
        assert token in text, (rel, token)
        print('SOURCE_TOKEN_PASS', rel, token)
    print('SOURCE_SHA256', hashlib.sha256(data).hexdigest(), rel)

design = (root / 'docs/design/architecture.md').read_text()
command = ('git', 'show', f'{pr414}:docs/design/architecture.md')
print('COMMAND', ' '.join(command))
old_bytes = subprocess.check_output(command, cwd=root)
old = old_bytes.decode()
print('PR414_SOURCE_SHA256', hashlib.sha256(old_bytes).hexdigest(), 'docs/design/architecture.md')
for token in ['Inbound custody', 'Resident turn', 'Outbound effect', 'Subject IDs', 'Unknown', 'generation', 'Messaging and MCP boundary']:
    assert token in design, token
assert 'Adopted target state machine' in old
assert '## Processes and transports' in (root / 'ARCHITECTURE.md').read_text()
assert 'Anthropic commercial API' not in (root / 'CLAUDE.md').read_text()
assert '0.43.1' not in ''.join((root / path).read_text() for path in paths)
print('TARGET_AND_SCOPE_PASS PR414 target retained, root map preserved, stale description removed, old metadata excluded')
print('PASS candidate documentation source, links, anchors, MSRV, allowlist, whitespace')
print('LIMIT no Rust build; PR414 web page inaccessible via web tool, local exact commit object and owner disposition inspected; independent review pending')
