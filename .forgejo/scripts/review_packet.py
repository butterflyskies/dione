#!/usr/bin/env python3
"""Collect a manual Forgejo evidence packet, never a review or merge verdict."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import re
import selectors
import stat
import subprocess
import sys
import time
from typing import Callable


FORMAT = "dione-review-packet/v2"
FORGE = "https://forgejo.svc.echoes"
LIMIT = 2 * 1024 * 1024
TIMEOUT = 20
PAGES = 20
PAGE_SIZE = 50
RULES = (
    "AGENTS.md", "CODING_STANDARDS.md", "docs/pr-ready.md",
    ".forgejo/scripts/review_receipt.py",
    ".forgejo/workflows/review-receipt.yml", ".forgejo/workflows/linux.yml",
)
STATES = {"observed", "missing", "unavailable", "malformed", "partial"}
SECTIONS = {"rules", "files", "commits", "reviews", "statuses", "branch_policy"}
NOTICE = (
    "Evidence only: not a review, approval, signature-authority certification or "
    "merge-readiness verdict. Base repository rules are not the caller's complete "
    "governing policy. Forgejo verification is a remote observation, not local "
    "cryptographic verification. Reads are not an atomic snapshot; hidden reviews "
    "and changes between reads may be unobservable."
)


class PacketError(Exception):
    """A bounded input or evidence failure, without raw credential-bearing output."""


def canonical(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False,
                       separators=(",", ":")) + "\n").encode("utf-8")


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def sha(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise PacketError("malformed-commit-sha")
    return value


def text(value: object) -> str:
    if not isinstance(value, str):
        raise PacketError("malformed-string")
    try:
        value.encode("utf-8")
    except UnicodeError as error:
        raise PacketError("malformed-string-encoding") from error
    return value


def integer(value: object) -> int:
    if type(value) is not int or value < 0:
        raise PacketError("malformed-count")
    return value


def boolean(value: object) -> bool:
    if type(value) is not bool:
        raise PacketError("malformed-boolean")
    return value


def fields(value: object) -> dict:
    if not isinstance(value, dict):
        raise PacketError("malformed-object")
    return value


def strict_json(raw: bytes) -> object:
    def invalid_constant(_: str) -> None:
        raise PacketError("malformed-json-constant")
    def finite_number(value: str) -> float:
        number = float(value)
        if not math.isfinite(number):
            raise PacketError("malformed-json-number")
        return number
    try:
        return json.loads(raw, parse_constant=invalid_constant, parse_float=finite_number)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise PacketError("malformed-json") from error


def observed(value: object) -> dict:
    return {"state": "observed", "value": value}


def gap(state: str, reason: str) -> dict:
    return {"state": state, "reason": reason}


def command(argv: list[str], timeout: float = TIMEOUT) -> tuple[bytes, bytes]:
    """Bound both pipes before buffering and kill/reap the owned child on failure."""
    try:
        with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            try:
                buffers = [bytearray(), bytearray()]
                deadline = time.monotonic() + timeout
                with selectors.DefaultSelector() as selector:
                    for index, stream in enumerate((child.stdout, child.stderr)):
                        selector.register(stream, selectors.EVENT_READ, index)
                    while selector.get_map():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise PacketError("request-timeout")
                        for key, _ in selector.select(remaining):
                            chunk = os.read(key.fd, 65536)
                            if not chunk:
                                selector.unregister(key.fileobj)
                            else:
                                buffer = buffers[key.data]
                                if len(buffer) + len(chunk) > LIMIT:
                                    raise PacketError("response-size-limit")
                                buffer.extend(chunk)
                    child.wait(timeout=max(0.001, deadline - time.monotonic()))
                if child.returncode:
                    raise PacketError("tea-request-failed")
                return bytes(buffers[0]), bytes(buffers[1])
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()
    except subprocess.TimeoutExpired as error:
        raise PacketError("request-timeout") from error
    except OSError as error:
        raise PacketError("tea-unavailable") from error


class Forge:
    """Only fixed metadata endpoint families, using the seat's existing tea login."""

    def __init__(self, repo: str, number: int):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", repo):
            raise PacketError("invalid-repository-slug")
        if type(number) is not int or not 0 < number < 2**31:
            raise PacketError("invalid-pr-number")
        self.repo = repo
        self.number = number
        self.deadline = time.monotonic() + 120
        self.requests = 0

    def get(self, tail: str) -> tuple[object, dict[str, str]]:
        pull = rf"pulls/{self.number}"
        permitted = (
            rf"{pull}(?:/(?:files|commits|reviews)\?limit=50&page=[1-9][0-9]?)?",
            r"commits/[0-9a-f]{40}/status\?limit=50&page=[1-9][0-9]?",
            r"git/commits/[0-9a-f]{40}",
            "contents/(?:" + "|".join(re.escape(p) for p in RULES) + r")\?ref=[0-9a-f]{40}",
        )
        if tail != "" and not any(re.fullmatch(pattern, tail) for pattern in permitted):
            raise PacketError("refused-endpoint")
        endpoint = f"repos/{self.repo}" + (f"/{tail}" if tail else "")
        remaining = self.deadline - time.monotonic()
        self.requests += 1
        if remaining <= 0 or self.requests > 160:
            raise PacketError("collection-limit")
        raw, headers_raw = command(["tea", "api", "--method", "GET", "--include",
                                    "--repo", self.repo, endpoint], min(TIMEOUT, remaining))
        headers = {}
        status = None
        for line in headers_raw.decode("utf-8", errors="replace").splitlines():
            if line.startswith("HTTP/"):
                parts = line.split()
                if len(parts) < 2 or not re.fullmatch(r"[0-9]{3}", parts[1]):
                    raise PacketError("malformed-http-status")
                status = int(parts[1])
                headers = {}
            elif ":" in line:
                key, value = line.split(":", 1)
                headers[key.lower()] = value.strip()
        if status == 404:
            raise PacketError("missing-or-hidden")
        if status is None or not 200 <= status < 300:
            raise PacketError("http-unavailable")
        value = strict_json(raw)
        if isinstance(value, dict) and "message" in value and "url" in value:
            raise PacketError("api-error-object")
        return value, headers

    def pin(self) -> dict:
        value, _ = self.get(f"pulls/{self.number}")
        pr = fields(value)
        if pr.get("number") != self.number:
            raise PacketError("wrong-pr-number")
        return {"head": sha(fields(pr.get("head")).get("sha")),
                "base": sha(fields(pr.get("base")).get("sha")),
                "merge_base": merge_base(pr),
                "base_ref": text(fields(pr.get("base")).get("ref")),
                "state": text(pr.get("state")),
                "author": text(fields(pr.get("user")).get("login"))}

    def pages(self, kind: str, head: str, project: Callable) -> dict:
        items = []
        identities = set()
        total = None
        try:
            for page in range(1, PAGES + 1):
                tail = (f"commits/{head}/status" if kind == "statuses"
                        else f"pulls/{self.number}/{kind}")
                value, headers = self.get(f"{tail}?limit={PAGE_SIZE}&page={page}")
                if kind == "statuses":
                    obj = fields(value)
                    if sha(obj.get("sha")) != head:
                        raise PacketError("wrong-status-head")
                    batch = obj.get("statuses")
                    count = integer(obj.get("total_count"))
                else:
                    batch = value
                    count_text = headers.get("x-total-count", "")
                    if not count_text:
                        raise PacketError("list-total-unavailable")
                    if not re.fullmatch(r"[0-9]{1,12}", count_text):
                        raise PacketError("malformed-list-total")
                    count = int(count_text)
                if total is not None and count != total:
                    raise PacketError("list-total-changed")
                total = count
                if not isinstance(batch, list) or len(batch) > PAGE_SIZE:
                    raise PacketError("malformed-list-page")
                for raw in batch:
                    item = project(fields(raw))
                    identity = (item["filename"] if kind == "files" else
                                item["sha"] if kind == "commits" else item["id"])
                    if identity in identities:
                        raise PacketError("duplicate-list-entry")
                    identities.add(identity)
                    items.append(item)
                if page * PAGE_SIZE >= total:
                    result = {"items": sorted(items, key=canonical), "reported_total": total}
                    if len(items) != total:
                        return {"state": "partial", "reason": "hidden-or-missing-entries", "value": result}
                    return observed(result)
                if page == PAGES:
                    raise PacketError("page-limit")
        except PacketError as error:
            reason = str(error)
            state = ("partial" if items else "malformed" if reason.startswith("malformed")
                     else "missing" if reason == "missing-or-hidden" else "unavailable")
            result = gap(state, reason)
            result["value"] = {"items": sorted(items, key=canonical), "reported_total": total}
            return result
        raise PacketError("unreachable-pagination")


def file_entry(value: dict) -> dict:
    original = value.get("previous_filename")
    return {"filename": text(value.get("filename")),
            "previous_filename": text(original) if original is not None else None,
            "status": text(value.get("status")),
            "additions": integer(value.get("additions")), "deletions": integer(value.get("deletions"))}


def commit_entry(value: dict) -> dict:
    return {"sha": sha(value.get("sha"))}


def review_entry(value: dict) -> dict:
    body = value.get("body")
    if body is not None:
        text(body)
    user = value.get("user")
    team = value.get("team")
    return {"id": integer(value.get("id")),
            "login": text(fields(user).get("login")) if user is not None else None,
            "team": {"id": integer(fields(team).get("id")), "name": text(team.get("name"))}
            if team is not None else None,
            "state": text(value.get("state")), "commit_id": text(value.get("commit_id")),
            "official": boolean(value.get("official")), "stale": boolean(value.get("stale")),
            "dismissed": boolean(value.get("dismissed")), "url": text(value.get("html_url")),
            "body_sha256": hashlib.sha256(body.encode()).hexdigest() if body is not None else None}


def status_entry(value: dict) -> dict:
    creator = value.get("creator")
    return {"id": integer(value.get("id")), "context": text(value.get("context")),
            "status": text(value.get("status")), "target_url": text(value.get("target_url")),
            "creator": text(fields(creator).get("login")) if creator is not None else None,
            "updated_at": text(value.get("updated_at"))}


def attempt(read: Callable) -> dict:
    try:
        return observed(read())
    except PacketError as error:
        reason = str(error)
        state = ("missing" if reason == "missing-or-hidden" else "malformed"
                 if reason.startswith("malformed") else "unavailable")
        return gap(state, reason)


def merge_base(pr: dict) -> dict:
    """The merge base as Forgejo reports it. A gap is never filled with base.sha."""
    value = pr.get("merge_base")
    if value is None or value == "":
        return gap("missing", "merge-base-not-reported")
    return attempt(lambda: sha(value))


def rule(forge: Forge, path: str, base: str) -> dict:
    def read() -> dict:
        value, _ = forge.get(f"contents/{path}?ref={base}")
        obj = fields(value)
        if obj.get("encoding") != "base64" or obj.get("type") != "file":
            raise PacketError("malformed-rule-content")
        try:
            raw = base64.b64decode("".join(text(obj.get("content")).split()), validate=True)
        except ValueError as error:
            raise PacketError("malformed-rule-base64") from error
        return {"sha256": hashlib.sha256(raw).hexdigest(),
                "url": f"{FORGE}/{forge.repo}/src/commit/{base}/{path}"}
    return attempt(read)


def verification(forge: Forge, commit: str) -> dict:
    def read() -> dict:
        value, _ = forge.get(f"git/commits/{commit}")
        obj = fields(value)
        if sha(obj.get("sha")) != commit:
            raise PacketError("wrong-signature-commit")
        metadata = fields(obj.get("commit")).get("verification")
        if metadata is None:
            return gap("missing", "forge-verification-not-reported")
        evidence = fields(metadata)
        return observed({"verified": boolean(evidence.get("verified")),
                         "reason": text(evidence.get("reason"))})
    result = attempt(read)
    return result["value"] if result["state"] == "observed" else result


def collect(forge: Forge) -> dict:
    repo, _ = forge.get("")
    if (fields(repo).get("full_name") != forge.repo
            or repo.get("html_url") != f"{FORGE}/{forge.repo}"):
        raise PacketError("repository-identity-mismatch")
    pin = forge.pin()
    head, base = pin["head"], pin["base"]
    sections = {"rules": observed({path: rule(forge, path, base) for path in RULES}),
                "branch_policy": gap("unavailable", "admin-policy-and-live-team-authority-not-collected")}
    sections["files"] = forge.pages("files", head, file_entry)
    sections["commits"] = forge.pages("commits", head, commit_entry)
    for commit in sections["commits"]["value"]["items"]:
        commit["forge_verification"] = verification(forge, commit["sha"])
    sections["reviews"] = forge.pages("reviews", head, review_entry)
    sections["statuses"] = forge.pages("statuses", head, status_entry)
    again_reviews = forge.pages("reviews", head, review_entry)
    again_statuses = forge.pages("statuses", head, status_entry)
    again_pin = attempt(forge.pin)
    changed = [name for name, again in (("reviews", again_reviews), ("statuses", again_statuses))
               if sections[name] != again]
    if again_pin != observed(pin):
        changed.append("pins")
    complete = all(sections[name]["state"] == "observed" for name in ("reviews", "statuses"))
    consistency = {"state": "changed" if changed else "unchanged-observed" if complete
                   and again_pin["state"] == "observed" else "not-established",
                   "changed": sorted(changed), "atomic": False}
    changed_paths = {path for item in sections["files"]["value"]["items"]
                     for path in (item["filename"], item["previous_filename"]) if path in RULES}
    changed_rules = {"state": sections["files"]["state"], "value": sorted(changed_paths)}
    if "reason" in sections["files"]:
        changed_rules["reason"] = sections["files"]["reason"]
    elif any(item["status"] == "renamed" and item["previous_filename"] is None
             for item in sections["files"]["value"]["items"]):
        changed_rules.update(state="partial", reason="renamed-source-not-reported")
    return {"format": FORMAT, "repository": forge.repo, "pull": forge.number,
            "pins": pin, "notice": NOTICE, "sections": sections,
            "base_semantics": "pins.base is Forgejo's PR base.sha, the current target-branch tip, not a merge "
                              "base; pins.merge_base is the merge base, which the review receipt calls Base",
            "files_basis": "Forgejo PR changed-files metadata; not an established target-tip diff",
            "candidate_changed_rules": changed_rules,
            "comparison_url": f"{FORGE}/{forge.repo}/compare/{base}...{head}",
            "consistency": consistency, "previous": gap("missing", "not-supplied")}


def previous(path: Path, current: dict) -> dict:
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise PacketError("previous-not-regular-file")
            raw = stream.read(LIMIT + 1)
    except OSError as error:
        raise PacketError("previous-unavailable") from error
    if len(raw) > LIMIT:
        raise PacketError("previous-size-limit")
    value = fields(strict_json(raw))
    if value.get("format") != FORMAT:
        raise PacketError("previous-format-unsupported")
    if set(value) != set(current):
        raise PacketError("previous-schema-mismatch")
    if value.get("repository") != current["repository"] or value.get("pull") != current["pull"]:
        raise PacketError("previous-target-mismatch")
    pins = fields(value.get("pins"))
    if set(pins) != {"head", "base", "merge_base", "base_ref", "state", "author"}:
        raise PacketError("previous-pins-mismatch")
    sha(pins["head"])
    sha(pins["base"])
    old_base = fields(pins["merge_base"])
    if old_base.get("state") == "observed" and set(old_base) == {"state", "value"}:
        sha(old_base["value"])
    elif old_base.get("state") in ("missing", "malformed") and set(old_base) == {"state", "reason"}:
        text(old_base["reason"])
    else:
        raise PacketError("previous-pins-mismatch")
    text(pins["base_ref"])
    text(pins["state"])
    text(pins["author"])
    sections = fields(value.get("sections"))
    if set(sections) != SECTIONS:
        raise PacketError("previous-sections-mismatch")
    for section in sections.values():
        obj = fields(section)
        state = obj.get("state")
        if not isinstance(state, str) or state not in STATES or set(obj) - {"state", "value", "reason"}:
            raise PacketError("previous-observation-mismatch")
        if obj["state"] == "observed" and "value" not in obj:
            raise PacketError("previous-observation-mismatch")
        if obj["state"] != "observed" and not isinstance(obj.get("reason"), str):
            raise PacketError("previous-observation-mismatch")
    for name in ("files", "commits", "reviews", "statuses"):
        payload = fields(sections[name].get("value"))
        if set(payload) != {"items", "reported_total"} or not isinstance(payload["items"], list):
            raise PacketError("previous-list-mismatch")
        if payload["reported_total"] is not None:
            integer(payload["reported_total"])
        for item in payload["items"]:
            obj = fields(item)
            projector = {"files": file_entry, "commits": commit_entry,
                         "reviews": review_entry, "statuses": status_entry}[name]
            # Packet projections use login directly rather than the forge's user object.
            if name == "reviews":
                obj = dict(obj, user={"login": obj.get("login")} if obj.get("login") is not None else None,
                           html_url=obj.get("url"), body=None)
            elif name == "statuses":
                obj = dict(obj, creator={"login": obj.get("creator")}
                           if obj.get("creator") is not None else None)
            elif name == "commits":
                signature = fields(obj.get("forge_verification"))
                if signature.get("state") == "observed":
                    evidence = fields(signature.get("value"))
                    boolean(evidence.get("verified"))
                    text(evidence.get("reason"))
                elif signature.get("state") in ("missing", "malformed", "unavailable"):
                    text(signature.get("reason"))
                else:
                    raise PacketError("previous-verification-mismatch")
            projector(obj)
    changes = []
    for name in ("pins", "candidate_changed_rules", *sorted(SECTIONS)):
        old = sections[name] if name in SECTIONS else value[name]
        new = current["sections"][name] if name in SECTIONS else current[name]
        before, after = digest(old), digest(new)
        if before != after:
            changes.append({"field": name, "before_sha256": before, "after_sha256": after})
    return observed({"source_sha256": hashlib.sha256(raw).hexdigest(),
                     "authenticity": "unverified-local-input", "changes": changes})


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, help="Forgejo owner/repository, not a URL")
    parser.add_argument("--pull", required=True, type=int, help="positive PR number")
    parser.add_argument("--previous", type=Path, help="bounded local v2 packet to compare, not trust")
    args = parser.parse_args()
    try:
        forge = Forge(args.repo, args.pull)
        packet = collect(forge)
        if args.previous is not None:
            packet["previous"] = previous(args.previous, packet)
        output = canonical(packet)
        if len(output) > LIMIT:
            raise PacketError("packet-size-limit")
        sys.stdout.buffer.write(output)
        return 0
    except (PacketError, RecursionError) as error:
        reason = str(error) if isinstance(error, PacketError) else "malformed-json-depth"
        print(f"Review packet unavailable: {reason}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
