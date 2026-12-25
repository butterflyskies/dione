#!/usr/bin/env python3
"""Check official approval review bodies and candidate-merge CI evidence, and
publish their statuses on the PR head."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
import json
import os
import re
import sys
from typing import Literal, NoReturn, TypedDict, overload
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, OpenerDirector, Request, build_opener


MARKER = "DIONE-SIX-LENS-RECEIPT v1"
CONTEXT = "Dione review / Six lenses"
LENSES = ("Safety", "Design", "Security", "Privacy", "Idiomacy", "Tests")
PUBLIC_API = "https://forgejo.svc.echoes/api/v1"
INTERNAL_HOST = "forgejo-http.forgejo.svc.cluster.local:3443"
INTERNAL_SERVICE = f"https://{INTERNAL_HOST}"
ALLOWED_API_URLS = (PUBLIC_API, f"{INTERNAL_SERVICE}/api/v1")
MAX_LIST_PAGES = 20
# PRs into these branches get the receipt status: work PRs into develop and
# release PRs into main.
REVIEWED_BASES = frozenset({"main", "develop"})
CANDIDATE_CONTEXT = "Dione integration / Candidate merge"
# Forgejo writes each job's task with the job's name, its workflow's file name
# and the event that started the run. A step cannot change any of them.
CANDIDATE_JOB = "Candidate merge"
CANDIDATE_WORKFLOW = "linux.yml"
# Under `pull_request` a PR runs its own copy of these files, so it could
# rewrite the job that produces its own candidate-merge evidence.
HUMAN_ROUTED_PATHS = (".forgejo/workflows/", ".forgejo/scripts/", "scripts/")
# Forgejo stores task and activity times as Unix seconds and serializes them
# as RFC 3339 with an offset and no fraction.
SERVER_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:Z|[+-][0-9]{2}:[0-9]{2})")


class CommitReference(TypedDict):
    """Commit fields read by receipt evaluation."""

    sha: str


class BaseReference(CommitReference):
    """Base commit fields included in the pull request fixture."""

    ref: str


class ReviewAuthor(TypedDict):
    """Login used to exclude approval by the pull request author."""

    login: str


class PullRequest(TypedDict):
    """Pull request fields consumed after boundary validation."""

    state: str
    head: CommitReference
    base: BaseReference
    merge_base: str
    user: ReviewAuthor
    html_url: str


class OptionalReceiptBody(TypedDict, total=False):
    """The receipt body may be absent or null in an approval."""

    body: str | None


class ApprovalReceipt(OptionalReceiptBody):
    """Approval fields used to order and evaluate six-lens receipts."""

    id: int
    html_url: str


@dataclass(frozen=True)
class PrStatusTarget:
    """Validated routing fields, before author parsing or review evaluation."""

    state: str
    base_ref: str
    head_sha: str
    base_sha: str
    html_url: str
    raw: Mapping[str, object]


@dataclass(frozen=True)
class ReviewSelection:
    """Approval receipts and full snapshots, with only login identity for blockers."""

    approvals: Mapping[str, ApprovalReceipt]
    blockers: frozenset[str]
    approval_snapshots: Mapping[str, Mapping[str, object]]


@dataclass(frozen=True)
class PushEvent:
    """A push to a reviewed base branch, which refreshes its open pull requests."""

    ref: str

    @property
    def branch(self) -> str:
        return self.ref.removeprefix("refs/heads/")


@dataclass(frozen=True)
class PullEvent:
    """An event routing a pull request or a possible ordinary issue."""

    number: int
    ordinary_issue: bool = False


class StatusPayload(TypedDict):
    """The exact status fields sent to Forgejo."""

    state: Literal["pending", "failure", "success", "error"]
    context: str
    description: str
    target_url: str


def object_fields(value: object, context: str) -> dict[str, object]:
    """Read an object without exposing unchecked JSON values to callers."""
    if not isinstance(value, dict):
        raise ValueError(f"{context} must be an object")
    fields: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ValueError(f"{context} must have string keys")
        fields[key] = item
    return fields


def list_items(value: object, context: str) -> list[object]:
    """Read a list while keeping its entries opaque until projection."""
    if not isinstance(value, list):
        raise ValueError(f"{context} must be a list")
    return [item for item in value]


def string_field(fields: Mapping[str, object], name: str, context: str) -> str:
    """Read a nonempty string used as routing or identity data."""
    value = fields.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{context}.{name} must be a nonempty string")
    return value


def positive_id(value: object, context: str) -> int:
    """Read a positive integer identity without coercion."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{context} must be a positive integer")
    return value


def targets_other_branch(value: object, event_name: str) -> bool:
    """Recognize explicit unreviewed PR targets before requesting credentials."""
    if event_name not in {"pull_request", "pull_request_target"}:
        return False
    fields = object_fields(value, "event")
    pull = object_fields(fields.get("pull_request", {}), "event.pull_request")
    base = object_fields(pull.get("base", {}), "event.pull_request.base")
    ref = base.get("ref")
    return isinstance(ref, str) and bool(ref) and ref not in REVIEWED_BASES


def dispatched_pr(fields: Mapping[str, object]) -> int:
    """Read the one PR number a dispatch may name; the API supplies the rest."""
    inputs = object_fields(fields.get("inputs"), "event.inputs")
    value = inputs.get("pr")
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,9}", value):
        raise ValueError("event.inputs.pr must be a PR number of one to ten digits")
    return int(value)


def parse_event(value: object, event_name: str) -> PushEvent | PullEvent:
    """Project only the routing evidence supplied by supported events."""
    fields = object_fields(value, "event")
    if event_name == "push":
        ref = string_field(fields, "ref", "event")
        if ref not in {f"refs/heads/{branch}" for branch in REVIEWED_BASES}:
            raise ValueError("unexpected push branch")
        return PushEvent(ref)
    if event_name == "workflow_dispatch":
        return PullEvent(dispatched_pr(fields))
    if event_name not in {"pull_request_target", "issue_comment"}:
        raise ValueError("unexpected Forgejo event name")
    number = fields.get("number")
    issue: dict[str, object] = {}
    if event_name == "issue_comment" or number is None:
        issue = object_fields(fields.get("issue"), "event.issue")
    if number is None:
        number = issue.get("number")
    ordinary_issue = False
    if event_name == "issue_comment":
        marker = issue.get("pull_request")
        if marker is not None:
            object_fields(marker, "event.issue.pull_request")
        ordinary_issue = marker is None
    return PullEvent(positive_id(number, "event PR number"), ordinary_issue)


def target_fields(fields: Mapping[str, object]) -> PrStatusTarget:
    """Read the status routing fields required on every PR refresh.

    The receipt's `Base` is the PR's merge base, not `base.sha`: Forgejo reports
    `base.sha` as the target branch's current tip, so pinning it would revoke
    every approval whenever main advanced, even for source nobody changed
    (#1038). The merge base moves only when the PR itself is rebased.
    """
    state = string_field(fields, "state", "PR")
    head = object_fields(fields.get("head"), "PR.head")
    base = object_fields(fields.get("base"), "PR.base")
    head_sha = string_field(head, "sha", "PR.head")
    base_sha = string_field(fields, "merge_base", "PR")
    if not re.fullmatch(r"[0-9a-f]{40}", head_sha) or not re.fullmatch(r"[0-9a-f]{40}", base_sha):
        raise ValueError("PR head or merge base is not a commit SHA")
    return PrStatusTarget(
        state, string_field(base, "ref", "PR.base"), head_sha, base_sha,
        string_field(fields, "html_url", "PR"), fields,
    )


def parse_status_target(value: object) -> PrStatusTarget | None:
    """Skip irrelevant PRs before demanding status routing fields."""
    fields = object_fields(value, "PR")
    if string_field(fields, "state", "PR") != "open":
        return None
    base = object_fields(fields.get("base"), "PR.base")
    if string_field(base, "ref", "PR.base") not in REVIEWED_BASES:
        return None
    return target_fields(fields)


def parse_evaluation_pr(target: PrStatusTarget) -> PullRequest:
    """Read author identity after the prior success has been revoked."""
    user = object_fields(target.raw.get("user"), "PR.user")
    return {
        "state": target.state, "head": {"sha": target.head_sha},
        "base": {"sha": target.base_sha, "ref": target.base_ref},
        "merge_base": target.base_sha, "html_url": target.html_url,
        "user": {"login": string_field(user, "login", "PR.user")},
    }


def parse_receipt(body: str, head: str, base: str) -> str | None:
    if not re.fullmatch(r"[0-9a-f]{40}", head) or not re.fullmatch(r"[0-9a-f]{40}", base):
        return "PR head or base is not a commit SHA"
    lines = [line.strip() for line in body.splitlines() if line.strip()]
    if not lines or lines[0] != MARKER:
        return "missing receipt marker"
    fields: dict[str, str] = {}
    for line in lines[1:]:
        if ":" not in line:
            return "malformed receipt line"
        key, value = line.split(":", 1)
        if key in fields:
            return f"duplicate {key} field"
        fields[key] = value.strip()
    if fields.get("Head") != head:
        return "receipt does not match PR head"
    if fields.get("Base") != base:
        return "receipt does not match PR base"
    if fields.get("Decision") != "approve":
        return "reviewer has not approved the reviewed commit"
    if fields.get("Unresolved P1-P3") != "none":
        return "review has unresolved P1-P3 findings"
    for lens in LENSES:
        value = fields.get(lens, "")
        if not re.fullmatch(r"(?:pass|n/a) - \S.{7,}", value):
            return f"{lens} needs a pass or n/a with evidence"
        # A `<` after an identifier is a generic such as Foo<Bar>, not a template placeholder.
        if re.search(r"(?<![A-Za-z0-9_])<[^<>]*>", value) or value == "n/a - not applicable":
            return f"{lens} needs specific evidence or a reason"
    if set(fields) != {"Head", "Base", "Decision", "Unresolved P1-P3", *LENSES}:
        return "unexpected receipt field"
    return None


def evaluate(
    pr: PullRequest,
    approvals: Mapping[str, ApprovalReceipt],
    blockers: Collection[str] = (),
) -> tuple[str | None, str]:
    head = pr["head"]["sha"]
    base = pr["base"]["sha"]
    author = pr["user"]["login"]
    if blockers:
        return "official reviewer requested changes", pr["html_url"]
    if not approvals:
        return "no current official approval with a six-lens receipt", pr["html_url"]
    approved: list[ApprovalReceipt] = []
    for login, review in sorted(approvals.items(), key=lambda item: item[1]["id"], reverse=True):
        if login == author:
            continue
        error = parse_receipt(review.get("body") or "", head, base)
        if error:
            return error, review["html_url"]
        approved.append(review)
    if not approved:
        return "PR author cannot attest their own review", pr["html_url"]
    return None, approved[0]["html_url"]


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self,
        request: Request,
        fp: object,
        code: int,
        msg: str,
        headers: object,
        newurl: str,
    ) -> NoReturn:
        raise ValueError(f"Forgejo API returned redirect {code}")


def review_token(opener: OpenerDirector, audience: str) -> str:
    if not audience:
        raise ValueError("review Authorized Integration audience is missing")
    request_url = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL", "")
    request_token = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "")
    parts = urlsplit(request_url)
    if parts.scheme != "https" or parts.netloc != "forgejo.svc.echoes" or not parts.path.startswith("/api/actions/"):
        raise ValueError("unexpected Forgejo OIDC request URL")
    if not request_token:
        raise ValueError("Forgejo OIDC request token is missing")
    # The public Gateway cannot be reached from cluster pods. Use its internal
    # service and retain the public Host header, as the release tagger does.
    query = (parts.query + "&" if parts.query else "") + "audience=" + quote(audience, safe="")
    url = urlunsplit(("https", INTERNAL_HOST, parts.path, query, ""))
    request = Request(url, headers={"Authorization": f"bearer {request_token}", "Host": parts.netloc})
    with opener.open(request, timeout=30) as response:
        payload: object = json.load(response)
    token = object_fields(payload, "Forgejo OIDC response").get("value")
    if not isinstance(token, str) or not token:
        raise ValueError("Forgejo OIDC request returned no JWT")
    print(f"::add-mask::{token}", flush=True)
    return token


def require_known_api_url(base_url: str) -> None:
    """Accept only the public and fixed internal Forgejo API identities."""
    if base_url.rstrip("/") not in ALLOWED_API_URLS:
        raise ValueError(f"unexpected Forgejo API URL: {base_url!r}")


@overload
def api_request(opener: OpenerDirector, base_url: str, token: str, path: str,
                payload: StatusPayload | None = None, *, with_total: Literal[False] = False) -> object: ...


@overload
def api_request(opener: OpenerDirector, base_url: str, token: str, path: str,
                payload: StatusPayload | None = None, *, with_total: Literal[True]) -> tuple[object, int]: ...


def api_request(opener: OpenerDirector, base_url: str, token: str, path: str,
                payload: StatusPayload | None = None, *, with_total: bool = False) -> object:
    require_known_api_url(base_url)
    url = INTERNAL_SERVICE + "/api/v1/" + path.lstrip("/")
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {token}",
            "Host": "forgejo.svc.echoes",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
        method="GET" if payload is None else "POST",
    )
    with opener.open(request, timeout=20) as response:
        result: object = json.load(response)
        if with_total:
            total = response.headers.get("X-Total-Count")
            if total is None or not total.isdecimal():
                raise ValueError("Forgejo did not report the list total")
            return result, int(total)
        return result


def list_item_id(item: Mapping[str, object]) -> object:
    """Identify an item of a Forgejo list by its positive `id`."""
    return positive_id(item.get("id"), "Forgejo list item.id")


def changed_file_path(item: Mapping[str, object]) -> object:
    """Identify a changed file, which carries no `id`, by its path."""
    return string_field(item, "filename", "changed file")


def complete_list(opener: OpenerDirector, base_url: str, token: str, path: str,
                  allow_hidden: bool = False,
                  identity: Callable[[Mapping[str, object]], object] = list_item_id) -> list[dict[str, object]]:
    # Review totals include drafts that the API hides from this integration.
    # Scan the reported number of server pages, not the visible item count.
    items: list[dict[str, object]] = []
    identities: set[object] = set()
    total: int | None = None
    page = 1
    while total is None or (page - 1) * 50 < total:
        batch, reported_total = api_request(
            opener, base_url, token, f"{path}&page={page}", with_total=True
        )
        entries = list_items(batch, "Forgejo list page")
        if len(entries) > 50:
            raise ValueError("Forgejo returned an invalid list page")
        if total is not None and reported_total != total:
            raise ValueError("Forgejo list changed during pagination")
        if reported_total > MAX_LIST_PAGES * 50:
            raise ValueError("Forgejo list exceeds the page limit")
        total = reported_total
        for entry in entries:
            item = object_fields(entry, "Forgejo list item")
            identities.add(identity(item))
            items.append(item)
        page += 1
    if len(identities) != len(items) or len(items) > total:
        raise ValueError("Forgejo did not return every unique item")
    if not allow_hidden and len(items) != total:
        raise ValueError("Forgejo returned an incomplete list")
    extra, reported_total = api_request(
        opener, base_url, token, f"{path}&page={page}", with_total=True
    )
    # Forgejo 17 answers null, not [], past the last page of a pull request's files.
    leftover = [] if extra is None else list_items(extra, "Forgejo final list page")
    if leftover or reported_total != total:
        raise ValueError("Forgejo list total is underreported or changed")
    return items


def official_reviewers(opener: OpenerDirector, base_url: str, token: str, repo: str,
                       number: int, head: str) -> ReviewSelection:
    reviews = complete_list(opener, base_url, token, f"repos/{repo}/pulls/{number}/reviews?limit=50", allow_hidden=True)
    latest: dict[str, tuple[int, Literal["APPROVED", "REQUEST_CHANGES"], Mapping[str, object]]] = {}
    for review in reviews:
        review_id = positive_id(review.get("id"), "review.id")
        if review.get("official") is not True or review.get("stale") is not False:
            continue
        if review.get("dismissed") is not False or review.get("commit_id") != head:
            continue
        raw_state = review.get("state")
        state: Literal["APPROVED", "REQUEST_CHANGES"]
        if raw_state == "APPROVED":
            state = "APPROVED"
        elif raw_state == "REQUEST_CHANGES":
            state = "REQUEST_CHANGES"
        else:
            continue
        user = object_fields(review.get("user"), "review.user")
        login = string_field(user, "login", "review.user")
        if login not in latest or review_id > latest[login][0]:
            latest[login] = review_id, state, review
    approvals: dict[str, ApprovalReceipt] = {}
    snapshots: dict[str, Mapping[str, object]] = {}
    blockers: set[str] = set()
    for login, (review_id, state, raw) in latest.items():
        if state == "REQUEST_CHANGES":
            blockers.add(login)
            continue
        approval: ApprovalReceipt = {"id": review_id, "html_url": string_field(raw, "html_url", "approval")}
        if "body" in raw:
            body = raw["body"]
            if body is not None and not isinstance(body, str):
                raise ValueError("approval.body must be a string or null")
            approval["body"] = body
        approvals[login] = approval
        snapshots[login] = raw
    return ReviewSelection(approvals, frozenset(blockers), snapshots)


def retract_success(opener: OpenerDirector, base_url: str, token: str, status_path: str,
                    payload: StatusPayload) -> None:
    """Replace a success that may have been written, retrying a failed write twice."""
    for attempt in range(3):
        try:
            api_request(opener, base_url, token, status_path, payload)
            return
        except Exception:
            if attempt == 2:
                raise


class CandidateCheckError(Exception):
    """A candidate-merge check failed; report it on that status, not the receipt's."""


@dataclass(frozen=True)
class CandidateVerdict:
    """The candidate-merge status, and the base tip a success was measured against."""

    state: Literal["pending", "success"]
    description: str
    base_tip: str | None = None


def server_time(fields: Mapping[str, object], name: str, context: str) -> datetime:
    """Read a time Forgejo wrote as an offset-aware datetime."""
    value = string_field(fields, name, context)
    if not SERVER_TIME.fullmatch(value):
        raise ValueError(f"{context}.{name} must be an RFC 3339 time in whole seconds")
    # Python 3.9's fromisoformat does not accept a `Z` suffix.
    return datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)


def commit_sha(value: object, context: str) -> str:
    """Read a full lowercase commit ID."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError(f"{context} must be a commit SHA")
    return value


def changed_paths(opener: OpenerDirector, base_url: str, token: str, repo: str, number: int) -> list[str]:
    """List every path the PR changes, including the old path of a rename."""
    files = complete_list(
        opener, base_url, token, f"repos/{repo}/pulls/{number}/files?limit=50", identity=changed_file_path,
    )
    paths: list[str] = []
    for item in files:
        paths.append(string_field(item, "filename", "changed file"))
        previous = item.get("previous_filename")
        if previous is not None and previous != "":
            if not isinstance(previous, str):
                raise ValueError("changed file.previous_filename must be a string")
            paths.append(previous)
    return paths


def newest_candidate_task(opener: OpenerDirector, base_url: str, token: str, repo: str,
                          head: str) -> dict[str, object] | None:
    """Find the newest candidate-merge task Forgejo created for this head.

    `actions/tasks` lists the repository's job tasks newest first (`id` DESC),
    as `{"workflow_runs": [...], "total_count": n}`. Rerunning a job creates a
    new task, so the first match is the run that counts. A match beyond
    MAX_LIST_PAGES pages reads as missing.
    """
    previous_id: int | None = None
    for page in range(1, MAX_LIST_PAGES + 1):
        response = object_fields(
            api_request(opener, base_url, token, f"repos/{repo}/actions/tasks?limit=50&page={page}"),
            "Forgejo task page",
        )
        entries = list_items(response.get("workflow_runs"), "Forgejo task page.workflow_runs")
        total = response.get("total_count")
        if isinstance(total, bool) or not isinstance(total, int) or total < 0:
            raise ValueError("Forgejo task page.total_count must be a count")
        if len(entries) > 50:
            raise ValueError("Forgejo returned an invalid task page")
        for entry in entries:
            task = object_fields(entry, "Forgejo task")
            task_id = positive_id(task.get("id"), "Forgejo task.id")
            # A new task shifts older ones down a page, so one may repeat. An
            # oldest-first order would make the first match the oldest run.
            if previous_id is not None and task_id > previous_id:
                raise ValueError("Forgejo did not list tasks newest first")
            previous_id = task_id
            identity = (task.get("head_sha"), task.get("name"), task.get("event"), task.get("workflow_id"))
            if identity == (head, CANDIDATE_JOB, "pull_request", CANDIDATE_WORKFLOW):
                return task
        if not entries or page * 50 >= total:
            return None
    return None


def pushed_tip(content: object) -> str | None:
    """Read the pushed tip from a push activity's content.

    A branch push stores the JSON of Forgejo's PushCommits, whose `HeadCommit`
    is the new tip. Creating a branch also writes an activity with empty
    content, which names no tip.
    """
    if content == "":
        return None
    if not isinstance(content, str):
        raise ValueError("Forgejo push activity.content must be a string")
    push = object_fields(json.loads(content), "Forgejo push activity content")
    head = object_fields(push.get("HeadCommit"), "Forgejo push activity HeadCommit")
    return commit_sha(head.get("Sha1"), "Forgejo push activity HeadCommit.Sha1")


def newest_base_push(opener: OpenerDirector, base_url: str, token: str, repo: str,
                     base: str) -> tuple[str | None, datetime] | None:
    """Find the newest push to `base` and when Forgejo recorded it.

    The repository's activity feed lists activities newest first (`created`
    DESC) with an X-Total-Count header. A branch push is a `commit_repo`
    activity whose `ref_name` is the full ref. Running out of pages reads as
    no push.
    """
    ref = f"refs/heads/{base}"
    previous: datetime | None = None
    for page in range(1, MAX_LIST_PAGES + 1):
        batch, total = api_request(
            opener, base_url, token, f"repos/{repo}/activities/feeds?limit=50&page={page}", with_total=True,
        )
        entries = list_items(batch, "Forgejo activity page")
        if len(entries) > 50:
            raise ValueError("Forgejo returned an invalid activity page")
        for entry in entries:
            activity = object_fields(entry, "Forgejo activity")
            created = server_time(activity, "created", "Forgejo activity")
            if previous is not None and created > previous:
                raise ValueError("Forgejo did not list activities newest first")
            previous = created
            if activity.get("op_type") == "commit_repo" and activity.get("ref_name") == ref:
                return pushed_tip(activity.get("content")), created
        if not entries or page * 50 >= total:
            return None
    return None


def branch_tip(opener: OpenerDirector, base_url: str, token: str, repo: str, branch: str) -> str:
    """Read a branch's current tip."""
    fields = object_fields(
        api_request(opener, base_url, token, f"repos/{repo}/branches/{quote(branch, safe='')}"), "branch",
    )
    if fields.get("name") != branch:
        raise ValueError("Forgejo returned another branch")
    commit = object_fields(fields.get("commit"), "branch.commit")
    return commit_sha(commit.get("id"), "branch.commit.id")


def candidate_verdict(opener: OpenerDirector, base_url: str, token: str, repo: str, number: int,
                      target: PrStatusTarget) -> CandidateVerdict:
    """Decide whether CI passed on this head merged with its base's current tip.

    Only records Forgejo writes count: the job's task and the activity feed. A
    step can post any commit status, so none is read. No commit date is
    compared, since a rebased or fast-forwarded tip can carry an older one.
    """
    base = target.base_ref
    if any(path.startswith(HUMAN_ROUTED_PATHS) for path in changed_paths(opener, base_url, token, repo, number)):
        return CandidateVerdict("pending", "workflow change needs a blinker's eyes")
    task = newest_candidate_task(opener, base_url, token, repo, target.head_sha)
    if task is None or task.get("status") != "success":
        return CandidateVerdict("pending", "candidate merge has not passed at this head")
    tested_at = server_time(task, "created_at", "candidate task")
    push = newest_base_push(opener, base_url, token, repo, base)
    # Reading the tip after the feed turns a push during the scan into a mismatch.
    tip = branch_tip(opener, base_url, token, repo, base)
    # The job fetches the base after Forgejo creates its task. A task created
    # after the push that made the current tip therefore merged that tip.
    if push is None or push[0] != tip or not tested_at > push[1]:
        return CandidateVerdict("pending", f"candidate merge is behind {base}; re-run the PR's CI")
    return CandidateVerdict("success", f"tested merged with {base} at {tip[:8]}", tip)


def revoke_candidate(opener: OpenerDirector, base_url: str, token: str, repo: str,
                     target: PrStatusTarget) -> None:
    """Mark the candidate merge pending before any evidence is read."""
    api_request(
        opener, base_url, token, f"repos/{repo}/statuses/{quote(target.head_sha)}",
        {"state": "pending", "context": CANDIDATE_CONTEXT, "description": "Checking candidate merge evidence",
         "target_url": target.html_url},
    )


def check_candidate(opener: OpenerDirector, base_url: str, token: str, repo: str, number: int,
                    target: PrStatusTarget) -> None:
    """Publish the candidate-merge status, which revoke_candidate made pending."""
    status_path = f"repos/{repo}/statuses/{quote(target.head_sha)}"
    try:
        verdict = candidate_verdict(opener, base_url, token, repo, number, target)
        try:
            api_request(
                opener, base_url, token, status_path,
                {"state": verdict.state, "context": CANDIDATE_CONTEXT, "description": verdict.description,
                 "target_url": target.html_url},
            )
            if verdict.state == "success" and branch_tip(opener, base_url, token, repo, target.base_ref) != verdict.base_tip:
                raise ValueError(f"{target.base_ref} moved after candidate status write")
        except Exception:
            if verdict.state == "success":
                retract_success(
                    opener, base_url, token, status_path,
                    {"state": "pending", "context": CANDIDATE_CONTEXT,
                     "description": "Candidate merge changed after status write; rerun", "target_url": target.html_url},
                )
            raise
    except Exception as error:
        raise CandidateCheckError(str(error) or type(error).__name__) from error
    print(f"{CANDIDATE_CONTEXT}: {verdict.state}: {verdict.description}")


def check_pr(opener: OpenerDirector, base_url: str, token: str, repo: str,
             number: int, event: PullEvent | None = None,
             on_target: Callable[[PrStatusTarget], None] | None = None) -> int:
    path = f"repos/{repo}/pulls/{number}"
    try:
        pr = api_request(opener, base_url, token, path)
    except HTTPError as request_error:
        if request_error.code == 404 and event is not None and event.ordinary_issue:
            print("Issue comment is not on a PR; no status needed")
            return 0
        raise
    target = parse_status_target(pr)
    if target is None:
        print("PR is closed or targets another branch; no status needed")
        return 0
    if on_target is not None:
        on_target(target)
    status_path = f"repos/{repo}/statuses/{quote(target.head_sha)}"
    # Revoke any earlier success before reading mutable PR or review state.
    # If a refresh fails, the required context remains pending on this head.
    api_request(
        opener, base_url, token, status_path,
        {"state": "pending", "context": CONTEXT, "description": "Checking current six-lens review", "target_url": target.html_url},
    )
    revoke_candidate(opener, base_url, token, repo, target)
    evaluated_pr = parse_evaluation_pr(target)
    selection = official_reviewers(opener, base_url, token, repo, number, target.head_sha)
    error, target_url = evaluate(evaluated_pr, selection.approvals, selection.blockers)
    current = target_fields(object_fields(api_request(opener, base_url, token, path), "PR"))
    if current.head_sha != target.head_sha or current.base_sha != target.base_sha:
        raise ValueError("PR moved during receipt check")
    fresh = official_reviewers(opener, base_url, token, repo, number, target.head_sha)
    fresh_error, fresh_target = evaluate(parse_evaluation_pr(current), fresh.approvals, fresh.blockers)
    if (fresh, fresh_error, fresh_target) != (selection, error, target_url):
        raise ValueError("review receipt changed during check")
    state: Literal["failure", "success"] = "failure" if error else "success"
    description = error or "Official approval includes six lenses at this head and base"
    try:
        api_request(
            opener,
            base_url,
            token,
            status_path,
            {"state": state, "context": CONTEXT, "description": description, "target_url": target_url},
        )
        if state == "success":
            after = target_fields(object_fields(api_request(opener, base_url, token, path), "PR"))
            if after.head_sha != target.head_sha or after.base_sha != target.base_sha:
                raise ValueError("PR changed after status write")
            after_selection = official_reviewers(opener, base_url, token, repo, number, target.head_sha)
            after_error, after_target = evaluate(parse_evaluation_pr(after), after_selection.approvals, after_selection.blockers)
            if (after_selection, after_error, after_target) != (selection, error, target_url):
                raise ValueError("review changed after status write")
    except Exception:
        if state == "success":
            retract_success(
                opener, base_url, token, status_path,
                {"state": "pending", "context": CONTEXT, "description": "Review changed after status write; rerun", "target_url": target.html_url},
            )
        raise
    print(f"{CONTEXT}: {state}: {description}")
    check_candidate(opener, base_url, token, repo, number, target)
    return 0


def annotation(level: str, message: str) -> str:
    """Format a workflow command whose message cannot start another command."""
    escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    return f"::{level}::{escaped}"


def check_dispatch(opener: OpenerDirector, base_url: str, repo: str, event: PullEvent) -> int:
    """Check a dispatched PR, reporting errors on its head rather than on main."""
    # Forgejo attaches a dispatched run's job status to main's commit, so a
    # failed job would mark main's tip red for a reason about one PR. Report a
    # checker error on the PR head instead, when the check got far enough to
    # know it, and leave the job green.
    targets: list[PrStatusTarget] = []
    token = ""
    try:
        token = review_token(opener, os.environ.get("REVIEW_AUDIENCE", ""))
        return check_pr(opener, base_url, token, repo, event.number, event, on_target=targets.append)
    except Exception as error:
        reason = str(error) or type(error).__name__
        context = CANDIDATE_CONTEXT if isinstance(error, CandidateCheckError) else CONTEXT
    print(annotation("error", f"Receipt check for PR #{event.number} failed: {reason}"), flush=True)
    if not targets:
        print(f"PR #{event.number} head is unknown, so no status was posted; post a PR comment to rerun")
        return 0
    target = targets[-1]
    try:
        api_request(
            opener, base_url, token, f"repos/{repo}/statuses/{quote(target.head_sha)}",
            {"state": "error", "context": context, "description": f"Rerun with a PR comment. Check errored: {reason}"[:140],
             "target_url": target.html_url},
        )
    except Exception as error:
        print(annotation("error", f"Could not mark {target.head_sha} as errored: {error}"), flush=True)
        return 0
    print(f"{context}: error on {target.head_sha}")
    return 0


def main() -> int:
    base_url = os.environ["FORGEJO_API_URL"]
    repo = os.environ["FORGEJO_REPOSITORY"]
    require_known_api_url(base_url)
    if repo != "lacuna/dione":
        raise ValueError(f"unexpected Forgejo repository: {repo!r}")
    with open(os.environ["FORGEJO_EVENT_PATH"], encoding="utf-8") as handle:
        raw_event: object = json.load(handle)
    event_name = os.environ.get("FORGEJO_EVENT_NAME", "")
    if targets_other_branch(raw_event, event_name):
        print("PR targets another branch; no status needed")
        return 0
    # A dispatch names its PR only through a caller-chosen input. Reject a
    # malformed one before requesting the integration token.
    dispatch = parse_event(raw_event, event_name) if event_name == "workflow_dispatch" else None
    opener = build_opener(NoRedirect())
    if isinstance(dispatch, PullEvent):
        return check_dispatch(opener, base_url, repo, dispatch)
    token = review_token(opener, os.environ.get("REVIEW_AUDIENCE", ""))
    event = parse_event(raw_event, event_name)
    if isinstance(event, PushEvent):
        pulls = complete_list(opener, base_url, token, f"repos/{repo}/pulls?state=open&limit=50")
        failures = 0
        for pull in pulls:
            number: int | None = None
            try:
                base = object_fields(pull.get("base"), "pull list item.base")
                if string_field(base, "ref", "pull list item.base") == event.branch:
                    number = positive_id(pull.get("number"), "pull list item.number")
                    check_pr(opener, base_url, token, repo, number)
            except Exception as error:
                failures += 1
                print(f"Could not refresh PR #{number if number is not None else 'unknown'}: {error}", file=sys.stderr)
        if failures:
            raise ValueError(f"could not refresh {failures} PR receipt statuses")
        return 0
    return check_pr(opener, base_url, token, repo, event.number, event)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"Review receipt check failed closed: {error}", file=sys.stderr)
        sys.exit(1)
