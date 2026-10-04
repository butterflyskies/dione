#!/bin/sh
set -eu

main=6339319299711c7b87826fb943fee0dd3b8b511d
published=d85d8b52449dd0d6e12b7c0661c431bfc42db348
head=94fb12d30905602be123e5bb2beb8a3c0bb323fb
out=evidence/pr468-p3-94fb12d-review

test "$(git rev-parse "$head^1")" = "$published"
test "$(git merge-base "$main" "$head")" = "$main"
git diff --name-status "$published" "$head" > "$out/correction-paths.txt"
printf 'M\tdocs/design/requirements.md\nM\ttests/public_package.rs\n' \
  | diff - "$out/correction-paths.txt"
git diff --name-status "$main" "$head" > "$out/main-paths.txt"
printf 'M\t.github/workflows/build.yml\nM\tdocs/design/requirements.md\nM\ttests/public_package.rs\n' \
  | diff - "$out/main-paths.txt"
test "$(git rev-parse "$published:.github/workflows/build.yml")" = "$(git rev-parse "$head:.github/workflows/build.yml")"
git diff --check "$main" "$head" > "$out/diff-check.log"
git diff "$published" "$head" -- docs/design/requirements.md tests/public_package.rs \
  > "$out/correction.diff"
git show "$head:.github/workflows/build.yml" > "$out/build.yml"
git show "$head:tests/public_package.rs" > "$out/public_package.rs"
git show "$head:docs/design/requirements.md" > "$out/requirements.md"
git show "$head:.github/workflows/release.yml" > "$out/release.yml"
: > "$out/boundary-blobs.txt"
for path in .github/workflows/release.yml .forgejo/workflows/linux.yml \
  .forgejo/workflows/release-hygiene.yml scripts/tag-qualified-release.sh \
  CHANGELOG.md; do
  before=$(git rev-parse "$published:$path")
  after=$(git rev-parse "$head:$path")
  test "$before" = "$after"
  printf '%s\t%s\n' "$path" "$after" >> "$out/boundary-blobs.txt"
done
printf '%s\n' 'exact parent, path scope, unchanged workflow, and diff check passed'

python3 - "$out" <<'PY'
from pathlib import Path
import sys

root = Path(sys.argv[1])
workflow = (root / 'build.yml').read_text()
test = (root / 'public_package.rs').read_text()
docs = (root / 'requirements.md').read_text()
release = (root / 'release.yml').read_text()
build_step = '      - run: cargo build --release\n'
assert workflow.count(build_step) == 1

def old_contract(value):
    return all((
        'native-build:' in value,
        'name: Native release build (${{ matrix.os }})' in value,
        'os: [ubuntu-latest, macos-latest]' in value,
        'universal-apple-darwin' not in value,
        'cargo build --release' in value,
    ))

def new_contract(value):
    if '\n  native-build:' not in value:
        return False
    native = value.split('\n  native-build:', 1)[1]
    if '\n  msrv:' not in native:
        return False
    native = native.split('\n  msrv:', 1)[0]
    return all((
        'name: Native release build (${{ matrix.os }})' in native,
        'os: [ubuntu-latest, macos-latest]' in native,
        'runs-on: ${{ matrix.os }}' in native,
        'key: ${{ matrix.os }}' in native,
        build_step in native,
        '--target' not in native,
    ))

targeted = workflow.replace(build_step, '      - run: cargo build --release --target aarch64-apple-darwin\n', 1)
nextest = '      - run: cargo nextest run --workspace --no-fail-fast\n'
assert workflow.count(nextest) == 1
moved = workflow.replace(build_step, '', 1).replace(nextest, nextest + build_step, 1)
cases = [('baseline', workflow), ('target-flag', targeted), ('moved-step', moved)]
expected = [(True, True), (True, False), (True, False)]
actual = [(old_contract(value), new_contract(value)) for _, value in cases]
assert actual == expected, actual
assert 'fn github_native_build_contract(workflow: &str) -> bool {' in test
assert 'fn github_native_build_rejects_targeted_or_moved_build_steps() {' in test
assert 'assert!(github_native_build_contract(github_ci));' in test
assert '| P-03 | CI pipeline:' in docs and 'native release build (Linux, macOS)' in docs
assert '| P-13 | Release pipeline targets (P-06): x86_64-unknown-linux-gnu, universal-apple-darwin' in docs
assert 'macOS universal via lipo' in docs
assert 'universal-apple-darwin' in release and 'lipo -create -output dione' in release
(root / 'predicate-probe.log').write_text(''.join(
    f'{name}: old={old} new={new}\n'
    for (name, _), (old, new) in zip(cases, actual)
))
print('source-level predicate mutations and release-doc ownership checks passed')
PY

git show "$head:.forgejo/scripts/release-hygiene.sh" > "$out/release-hygiene.sh"
EVENT_NAME=pull_request PR_BASE="$main" PR_HEAD="$head" \
  sh "$out/release-hygiene.sh" > "$out/release-hygiene.log"
printf '%s\n' 'exact-main release hygiene passed'

sha256sum "$out/correction-paths.txt" "$out/main-paths.txt" \
  "$out/diff-check.log" "$out/correction.diff" "$out/build.yml" \
  "$out/public_package.rs" "$out/requirements.md" "$out/release.yml" \
  "$out/boundary-blobs.txt" \
  "$out/predicate-probe.log" "$out/release-hygiene.sh" \
  "$out/release-hygiene.log" > "$out/SHA256SUMS"
