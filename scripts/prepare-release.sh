#!/bin/sh
# Prepare a release commit (#1035): move the `## [Unreleased]` entries under a
# new `## [VERSION]` heading, leave an empty `## [Unreleased]` above it, and set
# the package version in Cargo.toml and Cargo.lock. Run from the repository
# root on a branch cut from develop (main before rollout); review and merge the result like any PR.
set -eu

if [ "$#" -ne 1 ]; then
    echo "usage: prepare-release.sh <version>" >&2
    exit 64
fi
version=$1

cd "$(git rev-parse --show-toplevel)"
package="$(sed -n 's/^name = "\(.*\)"$/\1/p' Cargo.toml | head -1)"
current="$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -1)"
if [ -z "${package}" ] || [ -z "${current}" ]; then
    echo "could not read the package name and version from Cargo.toml" >&2
    exit 1
fi
status=0
sh scripts/semver-is-greater.sh "${version}" "${current}" || status=$?
if [ "${status}" -ne 0 ]; then
    if [ "${status}" -eq 2 ]; then
        echo "versions must be valid SemVer (candidate '${version}', current '${current}')" >&2
        exit 2
    fi
    echo "${version} is not greater than the current version ${current}" >&2
    exit 1
fi

if [ "$(grep -c '^## \[Unreleased\]$' CHANGELOG.md)" -ne 1 ]; then
    echo "CHANGELOG.md must have exactly one '## [Unreleased]' heading" >&2
    exit 1
fi
entries="$(awk '/^## \[/ { inside = ($0 == "## [Unreleased]"); next } inside && NF && !/^#/' CHANGELOG.md)"
if [ -z "${entries}" ]; then
    echo "'## [Unreleased]' is empty; there is nothing to release" >&2
    exit 1
fi
if grep -q "^## \[${version}\]" CHANGELOG.md; then
    echo "CHANGELOG.md already has a '## [${version}]' heading" >&2
    exit 1
fi

tmp="$(mktemp)"
trap 'rm -f "${tmp}"' EXIT
awk -v version="${version}" '
    $0 == "## [Unreleased]" { print; print ""; print "## [" version "]"; next }
    { print }
' CHANGELOG.md > "${tmp}"
cat "${tmp}" > CHANGELOG.md

# The first `version =` line is [package]'s; the lockfile entry follows the
# package's own `name = "..."` line.
awk -v version="${version}" '
    !done && /^version = "/ { print "version = \"" version "\""; done = 1; next }
    { print }
' Cargo.toml > "${tmp}"
cat "${tmp}" > Cargo.toml
awk -v version="${version}" -v name="name = \"${package}\"" '
    previous == name && /^version = "/ { print "version = \"" version "\""; previous = ""; next }
    { print; previous = $0 }
' Cargo.lock > "${tmp}"
cat "${tmp}" > Cargo.lock
if ! grep -A1 -x "name = \"${package}\"" Cargo.lock | grep -qx "version = \"${version}\""; then
    echo "Cargo.lock has no ${package} ${version} entry after the update; restore the three files and check the lockfile" >&2
    exit 1
fi

echo "Prepared ${current} -> ${version}. Review CHANGELOG.md, then commit and open the release PR."
