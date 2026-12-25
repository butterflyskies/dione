#!/usr/bin/env python3
"""Fail unless a PR's newest commit has a current six-lens approval.

linux.yml's long jobs need this check, so they don't run on code that review may
still change (#1181). It applies review_receipt.py's rules to the reviews that
Forgejo returns, reads only, and posts no status. It saves runner time and proves
nothing: under `pull_request` the PR runs its own copy. The status that counts is
`Dione review / Six lenses`, which main's checker writes.
"""

from __future__ import annotations

import json
import os
import sys
from urllib.request import OpenerDirector, build_opener

from review_receipt import (
    REVIEWED_BASES, NoRedirect, annotation, api_request, commit_sha, evaluate, object_fields, official_reviewers,
    parse_evaluation_pr, positive_id, require_known_api_url, target_fields,
)


def missing_approval(opener: OpenerDirector, base_url: str, token: str, repo: str, event: object) -> str | None:
    """Say why the event's commit has no valid approval, or return None if it has one."""
    pull = object_fields(object_fields(event, "event").get("pull_request"), "event.pull_request")
    number = positive_id(pull.get("number"), "event PR number")
    tested = commit_sha(object_fields(pull.get("head"), "event PR head").get("sha"), "event PR head")
    target = target_fields(object_fields(api_request(opener, base_url, token, f"repos/{repo}/pulls/{number}"), "PR"))
    if target.base_ref not in REVIEWED_BASES:
        return None
    # A re-run keeps the commit of its first attempt.
    if target.head_sha != tested:
        return f"this run is for {tested[:8]}, but the PR is at {target.head_sha[:8]}"
    reviews = official_reviewers(opener, base_url, token, repo, number, target.head_sha)
    error, _ = evaluate(parse_evaluation_pr(target), reviews.approvals, reviews.blockers)
    return error


def main() -> int:
    base_url = os.environ["FORGEJO_API_URL"]
    require_known_api_url(base_url)
    with open(os.environ["FORGEJO_EVENT_PATH"], encoding="utf-8") as handle:
        event: object = json.load(handle)
    reason = missing_approval(
        build_opener(NoRedirect()), base_url, os.environ["FORGEJO_TOKEN"], os.environ["FORGEJO_REPOSITORY"], event,
    )
    if reason is None:
        print("The long jobs can run")
        return 0
    print(annotation("error", f"The long jobs wait for a six-lens approval of the newest commit: {reason}. "
                              "Once it is there, re-run this job. See docs/pr-ready.md."))
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(annotation("error", f"Could not check for a six-lens approval: {error}. Re-run this job."))
        sys.exit(1)
