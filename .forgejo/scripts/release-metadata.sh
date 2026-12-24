#!/bin/sh
# Runs the release check of the checked-out base over a pull request's head.
# The head is fetched as git objects. It is never checked out, and nothing in it
# is run.
set -eu

: "${PR_NUMBER:?}" "${PR_BASE:?}" "${PR_BASE_REF:?}" "${PR_HEAD:?}" "${FETCH_TOKEN:?}"

case "$PR_NUMBER" in
  *[!0-9]*) echo "::error::PR_NUMBER must be a number."; exit 2 ;;
esac
case "$PR_HEAD" in
  *[!0-9a-f]*) echo "::error::PR_HEAD must be a commit id."; exit 2 ;;
esac

# The header goes to git in the environment, not on its command line, and is
# not stored in the repository.
auth="$(printf 'x-access-token:%s' "$FETCH_TOKEN" | base64 | tr -d '\n')"
GIT_CONFIG_COUNT=1 \
  GIT_CONFIG_KEY_0=http.extraheader \
  GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $auth" \
  git fetch --quiet --no-tags --no-recurse-submodules origin "refs/pull/${PR_NUMBER}/head"
unset FETCH_TOKEN auth

if ! git cat-file -e "${PR_HEAD}^{commit}" 2>/dev/null; then
  echo "::error::The pull request head is no longer ${PR_HEAD}. The check runs again for the new head."
  exit 1
fi

EVENT_NAME=pull_request sh .forgejo/scripts/release-hygiene.sh
