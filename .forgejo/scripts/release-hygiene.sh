#!/bin/sh
set -eu

case "$EVENT_NAME" in
  pull_request)
    # Compare the PR's own changes, not unrelated commits that reached main
    # after the branch diverged.
    CHANGE_BASE="$(git merge-base "$PR_BASE" "$PR_HEAD")"
    VERSION_BASE="$PR_BASE"
    AFTER="$PR_HEAD"
    ;;
  push)
    CHANGE_BASE="$PUSH_BEFORE"
    AFTER="$PUSH_AFTER"
    # New-branch pushes and unreachable before-SHAs (force push, shallow
    # history): inspect the landed commit's first parent.
    case "$CHANGE_BASE" in
      ''|0000000000000000000000000000000000000000)
        CHANGE_BASE="$(git rev-parse "${AFTER}^" 2>/dev/null || echo "$AFTER")" ;;
    esac
    if ! git cat-file -e "${CHANGE_BASE}^{commit}" 2>/dev/null; then
      CHANGE_BASE="$(git rev-parse "${AFTER}^" 2>/dev/null || echo "$AFTER")"
    fi
    VERSION_BASE="$CHANGE_BASE"
    ;;
  *)
    echo "::error::Unsupported release-hygiene event: ${EVENT_NAME}"
    exit 1
    ;;
esac

git cat-file -e "${CHANGE_BASE}^{commit}"
git cat-file -e "${VERSION_BASE}^{commit}"
git cat-file -e "${AFTER}^{commit}"
changed="$(git diff --name-only "$CHANGE_BASE" "$AFTER")"
src_changed=false
if printf '%s\n' "$changed" | grep -q '^src/'; then
  src_changed=true
fi
# Pushes only reach main. A PR names its target; integration branches such as
# `teams` keep the older counter rules (CODING_STANDARDS "Integration branches").
case "$EVENT_NAME" in
  push) target=main ;;
  *) target="${PR_BASE_REF:?PR_BASE_REF is required for pull_request events}" ;;
esac

package_version() {
  git show "$1:Cargo.toml" | sed -n 's/^version = "\(.*\)"$/\1/p' | head -1
}
# Entry lines of the `## [Unreleased]` section: every non-blank line after that
# heading up to the next `## [` heading, other than `###` subheadings, with
# trailing whitespace dropped so that whitespace alone is never a new entry.
unreleased_entries() {
  git show "$1:CHANGELOG.md" 2>/dev/null | awk '
    /^## \[/ { inside = ($0 == "## [Unreleased]"); next }
    inside && NF && !/^#/ { sub(/[ \t]+$/, ""); print }
  '
}
unreleased_headings() {
  git show "$1:CHANGELOG.md" 2>/dev/null | grep -c '^## \[Unreleased\]$' || true
}

old_version="$(package_version "$VERSION_BASE")"
new_version="$(package_version "$AFTER")"

# A change that leaves the package version where its own base had it is a
# feature change (#1035): if it touches src/, it adds an entry under
# `## [Unreleased]`, and a separate release PR later turns that section into a
# version.
if [ "$new_version" = "$(package_version "$CHANGE_BASE")" ]; then
  if [ "$src_changed" = false ]; then
    echo "No src/ changes and no version change in ${CHANGE_BASE}..${AFTER}; release hygiene not required."
    exit 0
  fi
  before="$(mktemp)"
  trap 'rm -f "$before"' EXIT
  unreleased_entries "$CHANGE_BASE" > "$before"
  if ! unreleased_entries "$AFTER" | grep -vxF -f "$before" | grep -q .; then
    echo "::error::src/ changed in ${CHANGE_BASE}..${AFTER} without a version change, so CHANGELOG.md needs an entry added under '## [Unreleased]'. If you updated from main after a release, check that your entry is still under Unreleased."
    exit 1
  fi
  if [ "$(unreleased_headings "$AFTER")" != 1 ]; then
    echo "::error::CHANGELOG.md must have exactly one '## [Unreleased]' heading."
    exit 1
  fi
  echo "src/ changed; version left at ${new_version}, with a new '## [Unreleased]' entry. ✅"
  exit 0
fi

# The version moved. Into main that is a release, and a release changes only
# release metadata; a feature records itself under Unreleased instead.
if [ "$target" = main ] && [ "$src_changed" = true ]; then
  echo "::error::${CHANGE_BASE}..${AFTER} changes src/ and moves the version to ${new_version}. Into main, a change to src/ adds an entry under '## [Unreleased]' and leaves the version alone; a release is its own PR made with scripts/prepare-release.sh (#1035)."
  exit 1
fi
comparison_status=0
sh scripts/semver-is-greater.sh "$new_version" "$old_version" || comparison_status="$?"
if [ "$comparison_status" -ne 0 ]; then
  if [ "$comparison_status" -eq 2 ]; then
    echo "::error::Cargo.toml versions must be valid SemVer (candidate '${new_version}', baseline '${old_version}')."
    exit 2
  fi
  echo "::error::In ${CHANGE_BASE}..${AFTER}, Cargo.toml version ${new_version} is not greater than current base version ${old_version}."
  exit 1
fi
if ! git show "${AFTER}:CHANGELOG.md" | awk -v heading="## [${new_version}]" '
  $0 == heading { found = 1 }
  index($0, heading " - ") == 1 {
    date = substr($0, length(heading) + 4)
    if (date ~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$/) found = 1
  }
  END { exit found ? 0 : 1 }
'; then
  echo "::error::Version bumped to ${new_version} but CHANGELOG.md has no '## [${new_version}]' entry (bare or followed by ' - YYYY-MM-DD')."
  exit 1
fi
if [ "$target" = main ]; then
  if [ "$(unreleased_headings "$AFTER")" != 1 ]; then
    echo "::error::A release keeps exactly one '## [Unreleased]' heading, emptied, above '## [${new_version}]'."
    exit 1
  fi
  if [ -n "$(unreleased_entries "$AFTER")" ]; then
    echo "::error::A release moves every '## [Unreleased]' entry under '## [${new_version}]'; Unreleased still has entries."
    exit 1
  fi
  if [ -z "$(unreleased_entries "$CHANGE_BASE")" ]; then
    echo "::error::Release ${new_version} was cut from an empty '## [Unreleased]' section; there is nothing to release."
    exit 1
  fi
fi
echo "Version ${old_version} -> ${new_version} with a matching changelog entry. ✅"
