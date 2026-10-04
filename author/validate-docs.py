import hashlib
import re
import subprocess
from pathlib import Path

root = Path.cwd()
files = ['ARCHITECTURE.md', 'README.md']
print('BASE 68e6da5efbbb59546abb5acd682ba6fa13a44350')
print('HEAD', subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip())
print('COMMAND python3 .openrig/validate-docs.py')
print('ENV no task-specific environment variables')
links = re.findall(r'\[[^\]]+\]\(([^)]+)\)', Path('ARCHITECTURE.md').read_text())
inventory = set(files)
for link in links:
    assert '://' not in link, ('unexpected external link', link)
    name, _, anchor = link.partition('#')
    path = root / name
    assert path.exists(), ('missing local target', link)
    if anchor:
        headings = re.findall(r'^#+ (.+)$', path.read_text(), re.M)
        slugs = [re.sub(r'[^\w -]', '', h.lower()).replace(' ', '-') for h in headings]
        assert anchor in slugs, ('missing anchor', link)
    if path.is_file():
        inventory.add(name)
    print('LINK PASS', link)
checks = {
    'Cargo.toml': ['rust-version = "1.98"', 'edition = "2024"', 'serenity =', 'typst =', 'rmcp ='],
    'src/main.rs': ['mpsc::channel::<NotificationEvent>(256)', 'Duration::from_secs(2)', 'expiry_handle.abort()', 'discord_handle.abort()', 'config.access_requests.expiry_seconds'],
    'src/mcp/server.rs': ['Duration::from_millis(500)', 'handle_request(&server, req).await', 'enum NotificationSink'],
    'src/no_rly/queue.rs': ['pub struct HoldQueue'],
    'src/no_rly/journal.rs': ['pub struct JournalHandle', 'no_rly_journal.jsonl'],
    'src/codex.rs': ['codex-inbox.json', 'codex-inbox.lock'],
    'src/attention/runtime.rs': ['join("attention").join("records.json")', 'attention-status.json'],
    'src/pre_send.rs': ['observe_pipeline(production_hooks())', 'mode: PipelineMode::Observe'],
}
for name, needles in checks.items():
    lines = Path(name).read_text().splitlines()
    for needle in needles:
        found = [(n, line) for n, line in enumerate(lines, 1) if needle in line]
        assert found, (name, needle)
        print('SOURCE PASS', name, found[0][0], needle)
assert 'Requires Rust 1.98+.' in Path('README.md').read_text()
assert not any(x in Path('Cargo.toml').read_text() for x in ['qdrant-client', 'sqlx', 'ort =', 'poise'])
print('BASELINE obsolete architecture dependency claims absent from Cargo.toml')
for name in sorted(inventory):
    print('SHA256', hashlib.sha256(Path(name).read_bytes()).hexdigest(), name)
print('PASS local links, anchors, selected source facts, and source inventory')
print('LIMIT manual source review required for semantics; no runtime tests or external links exercised')
