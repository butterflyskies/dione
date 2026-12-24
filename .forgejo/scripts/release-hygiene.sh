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
# A PR names its target; integration branches such as
# `teams` keep the older counter rules (CODING_STANDARDS.md,
# "Branches, versions, and releases").
case "$EVENT_NAME" in
  push) target=${PUSH_REF:-refs/heads/main}; target=${target#refs/heads/} ;;
  *) target="${PR_BASE_REF:?PR_BASE_REF is required for pull_request events}" ;;
esac

package_version() {
  git show "$1:Cargo.toml" | sed -n 's/^version = "\(.*\)"$/\1/p' | head -1
}
# Entry lines of the selected changelog section: every non-blank line after that
# heading up to the next `## [` heading, other than `###` subheadings, with
# trailing whitespace dropped so that whitespace alone is never a new entry.
changelog_entries() {
  git show "$1:CHANGELOG.md" 2>/dev/null | awk -v heading="## [${2:-Unreleased}]" '
    /^## \[/ { inside = ($0 == heading || (heading != "## [Unreleased]" && index($0, heading " - ") == 1)); next }
    inside && NF && !/^#/ { sub(/[ \t]+$/, ""); print }
  '
}
unreleased_headings() {
  git show "$1:CHANGELOG.md" 2>/dev/null | grep -c '^## \[Unreleased\]$' || true
}

develop=refs/remotes/origin/develop
has_develop=false
if git show-ref --verify --quiet "$develop"; then has_develop=true; fi
old_version="$(package_version "$VERSION_BASE")"
new_version="$(package_version "$AFTER")"
# Versions come from files a pull request controls and are printed in workflow
# commands, so refuse any character SemVer has no use for before that.
for version in "$old_version" "$new_version"; do
  case "$version" in
    *[!0-9A-Za-z.+-]*)
      echo "::error::Cargo.toml versions must be valid SemVer."
      exit 2 ;;
  esac
done

# A change that leaves the package version where its own base had it is a
# feature change (#1035): if it touches src/, it adds an entry under
# `## [Unreleased]`, and a separate release PR later turns that section into a
# version.
if [ "$new_version" = "$(package_version "$CHANGE_BASE")" ]; then
  if [ "$src_changed" = false ]; then
    echo "No src/ changes and no version change in ${CHANGE_BASE}..${AFTER}; release hygiene not required."
    exit 0
  fi
  if [ "$target" = main ] && [ "$has_develop" = true ]; then
    echo "::error::Target develop for features. A source change into main requires a release."
    exit 1
  fi
  before="$(mktemp)"
  trap 'rm -f "$before"' EXIT
  changelog_entries "$CHANGE_BASE" > "$before"
  if ! changelog_entries "$AFTER" | grep -vxF -f "$before" | grep -q .; then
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

# Work may import a release back from main, but may not invent a version.
# Develop may have advanced since the cut: preserve those newer entries.
if [ "$target" = develop ]; then
  main=refs/remotes/origin/main
  if ! git rev-parse --verify -q "$main" >/dev/null ||
     [ "$new_version" != "$(package_version "$main")" ] ||
     ! git merge-base --is-ancestor "$main" "$AFTER"; then
    echo "::error::Only a back-merge from main may change develop’s version."
    exit 1
  fi
  # Even a squashed release records what shipped. Anything else on
  # develop stays under Unreleased after resolving changelog conflicts.
  kept="$(mktemp)"
  trap 'rm -f "$kept"' EXIT
  changelog_entries "$main" "$new_version" > "$kept"
  changelog_entries "$AFTER" >> "$kept"
  if changelog_entries "$VERSION_BASE" | grep -vxF -f "$kept" | grep -q .; then
    echo "::error::Back-merge dropped Unreleased entries from develop."
    exit 1
  fi
fi

# Before develop exists, keep the original metadata-only main PR rule.
# After rollout a release includes the reviewed work since main. Check the
# last commit against its develop parent, not the entire PR against main.
# A squash push has no release parent; provenance is checked on the PR.
release_base=$CHANGE_BASE
if [ "$target" = main ]; then
  if [ "$has_develop" = true ]; then
    if [ "$EVENT_NAME" = pull_request ]; then
      release_base="$(git rev-parse "$AFTER^")"
      if ! git merge-base --is-ancestor "$release_base" "$develop" ||
         ! git merge-base --is-ancestor "$PR_BASE" "$release_base" ||
         [ "$(package_version "$release_base")" != "$old_version" ] ||
         ! git diff --quiet "$release_base" "$AFTER" -- . ':!Cargo.toml' ':!Cargo.lock' ':!CHANGELOG.md'; then
        echo "::error::Cut the release from updated develop and commit only prepare-release.sh output."
        exit 1
      fi
    fi
  elif [ "$src_changed" = true ]; then
    echo "::error::A feature into main leaves the version alone. Prepare a separate release PR (#1035)."
    exit 1
  fi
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
  if [ -n "$(changelog_entries "$AFTER")" ]; then
    echo "::error::A release moves every '## [Unreleased]' entry under '## [${new_version}]'; Unreleased still has entries."
    exit 1
  fi
  if { [ "$EVENT_NAME" = pull_request ] || [ "$has_develop" = false ]; } &&
     [ -z "$(changelog_entries "$release_base")" ]; then
    echo "::error::Release ${new_version} was cut from an empty '## [Unreleased]' section; there is nothing to release."
    exit 1
  fi
fi
# The root package's lockfile entry names the same version as its manifest.
if git cat-file -e "${AFTER}:Cargo.lock" 2>/dev/null; then
  package="$(git show "${AFTER}:Cargo.toml" | sed -n 's/^name = "\(.*\)"$/\1/p' | head -1)"
  locked="$(git show "${AFTER}:Cargo.lock" | PACKAGE="$package" awk '
    found { if ($0 ~ /^version = "/) { gsub(/^version = "|"$/, ""); print }; exit }
    $0 == "name = \"" ENVIRON["PACKAGE"] "\"" { found = 1 }
  ')"
  if [ "$locked" != "$new_version" ]; then
    echo "::error::Version bumped to ${new_version} but Cargo.lock does not give the root package that version."
    exit 1
  fi
elif git cat-file -e "${VERSION_BASE}:Cargo.lock" 2>/dev/null; then
  echo "::error::Version bumped to ${new_version} but Cargo.lock is gone; a release can't remove Cargo.lock."
  exit 1
fi
echo "Version ${old_version} -> ${new_version} with a matching changelog entry. ✅"
