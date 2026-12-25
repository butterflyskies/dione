"""Behavior tests for the manual, observation-only review packet CLI."""
import base64
import copy
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import review_packet as packet


HEAD = "a" * 40
BASE = "b" * 40
MERGE_BASE = "d" * 40
REPO = "example/parcel"


def wire():
    responses = {
        "": {"full_name": REPO, "html_url": f"{packet.FORGE}/{REPO}"},
        "pulls/7": {"number": 7, "head": {"sha": HEAD},
                    "base": {"sha": BASE, "ref": "main"}, "merge_base": MERGE_BASE, "state": "open",
                    "user": {"login": "example-author"}},
        "pulls/7/files?limit=50&page=1": [
            {"filename": "AGENTS.md", "status": "modified", "additions": 1, "deletions": 0}],
        "pulls/7/commits?limit=50&page=1": [{"sha": HEAD}],
        "pulls/7/reviews?limit=50&page=1": [
            {"id": 3, "user": {"login": "example-reviewer"}, "state": "APPROVED",
             "body": "Example review evidence", "commit_id": HEAD, "official": True,
             "stale": False, "dismissed": False, "html_url": "https://example.invalid/reviews/3"},
            {"id": 2, "user": {"login": "example-former-reviewer"}, "state": "APPROVED",
             "body": None, "commit_id": BASE, "official": False,
             "stale": True, "dismissed": True, "html_url": "https://example.invalid/reviews/2"}],
        f"commits/{HEAD}/status?limit=50&page=1": {
            "sha": HEAD, "total_count": 2, "statuses": [
                {"id": 8, "context": "Example review / Six lenses", "status": "success",
                 "creator": {"login": "example-service"}, "updated_at": "2026-01-01T00:00:00Z",
                 "target_url": "https://example.invalid/run/8"},
                {"id": 9, "context": "Example review receipt / Six lenses (pull_request_target)",
                 "status": "failure", "creator": None, "updated_at": "2026-01-01T00:00:00Z",
                 "target_url": "https://example.invalid/run/9"}]},
        f"git/commits/{HEAD}": {"sha": HEAD, "commit": {
            "verification": {"verified": False, "reason": "example-untrusted-key"}}},
    }
    for path in packet.RULES:
        responses[f"contents/{path}?ref={BASE}"] = {
            "type": "file", "encoding": "base64",
            "content": base64.b64encode(b"example repository rules\n").decode()}
    return responses


class FakeForge(packet.Forge):
    def __init__(self, responses=None):
        super().__init__(REPO, 7)
        self.responses = responses if responses is not None else wire()
        self.calls = []

    def get(self, tail):
        self.calls.append(tail)
        value = self.responses[tail]
        if isinstance(value, Exception):
            raise value
        value = copy.deepcopy(value)
        count = len(value) if isinstance(value, list) else 0
        return value, {"x-total-count": str(count)}


class PacketTests(unittest.TestCase):
    def test_exact_evidence_and_deterministic_bytes_without_a_verdict(self):
        result = packet.collect(FakeForge())
        self.assertEqual(packet.canonical(result), packet.canonical(packet.collect(FakeForge())))
        self.assertEqual({"head": HEAD, "base": BASE, "base_ref": "main", "state": "open",
                          "merge_base": {"state": "observed", "value": MERGE_BASE},
                          "author": "example-author"}, result["pins"])
        self.assertEqual({"state": "observed", "value": ["AGENTS.md"]}, result["candidate_changed_rules"])
        self.assertEqual("unavailable", result["sections"]["branch_policy"]["state"])
        self.assertEqual({"state": "unchanged-observed", "changed": [], "atomic": False},
                         result["consistency"])
        self.assertIn("target-branch tip, not a merge base", result["base_semantics"])
        self.assertIn("not an established target-tip diff", result["files_basis"])
        statuses = result["sections"]["statuses"]["value"]["items"]
        self.assertEqual([("Example review / Six lenses", "success"),
                          ("Example review receipt / Six lenses (pull_request_target)", "failure")],
                         sorted((s["context"], s["status"]) for s in statuses))
        commits = result["sections"]["commits"]["value"]["items"]
        self.assertEqual({"state": "observed", "value": {
            "verified": False, "reason": "example-untrusted-key"}}, commits[0]["forge_verification"])
        reviews = result["sections"]["reviews"]["value"]["items"]
        self.assertEqual([(2, False, True, True), (3, True, False, False)],
                         sorted((r["id"], r["official"], r["stale"], r["dismissed"]) for r in reviews))
        self.assertEqual({2: None, 3: "d86a1de8200cd812426a241bb5ef41af0672c5b1ac98d8e5ff5f2c1936e9f148"},
                         {r["id"]: r["body_sha256"] for r in reviews})
        self.assertNotIn(b"Example review evidence", packet.canonical(result))
        self.assertEqual("7498bbf82d1401be21944e0a672d4cb23f9876d2bb7ff349b5ab2be0adb426a2",
                         result["sections"]["rules"]["value"]["AGENTS.md"]["value"]["sha256"])

    def test_empty_unavailable_malformed_and_missing_are_different(self):
        responses = wire()
        responses["pulls/7/files?limit=50&page=1"] = []
        responses["pulls/7/reviews?limit=50&page=1"] = packet.PacketError("http-unavailable")
        responses[f"contents/AGENTS.md?ref={BASE}"] = packet.PacketError("missing-or-hidden")
        responses[f"git/commits/{HEAD}"]["commit"]["verification"]["verified"] = "true"
        result = packet.collect(FakeForge(responses))
        self.assertEqual("observed", result["sections"]["files"]["state"])
        self.assertEqual([], result["sections"]["files"]["value"]["items"])
        self.assertEqual("unavailable", result["sections"]["reviews"]["state"])
        self.assertEqual("missing", result["sections"]["rules"]["value"]["AGENTS.md"]["state"])
        self.assertEqual("malformed", result["sections"]["commits"]["value"]["items"][0]["forge_verification"]["state"])
        self.assertEqual("not-established", result["consistency"]["state"])

    def test_merge_base_gaps_stay_explicit_and_never_become_the_target_tip(self):
        missing = {"state": "missing", "reason": "merge-base-not-reported"}
        malformed = {"state": "malformed", "reason": "malformed-commit-sha"}
        for value, expected in ((None, missing), ("", missing), ("d" * 39, malformed),
                                ("D" * 40, malformed), (7, malformed), ([], malformed)):
            with self.subTest(value=value):
                responses = wire()
                responses["pulls/7"]["merge_base"] = value
                forge = FakeForge(responses)
                result = packet.collect(forge)
                self.assertEqual(expected, result["pins"]["merge_base"])
                self.assertEqual(BASE, result["pins"]["base"])
                self.assertEqual("unchanged-observed", result["consistency"]["state"])
                self.assertEqual(set(wire()), set(forge.calls))
        responses = wire()
        del responses["pulls/7"]["merge_base"]
        self.assertEqual(missing, packet.collect(FakeForge(responses))["pins"]["merge_base"])

    def test_missing_signature_metadata_is_not_a_negative_verification(self):
        responses = wire()
        responses[f"git/commits/{HEAD}"]["commit"]["verification"] = None
        result = packet.collect(FakeForge(responses))
        self.assertEqual({"state": "missing", "reason": "forge-verification-not-reported"},
                         result["sections"]["commits"]["value"]["items"][0]["forge_verification"])
        responses[f"git/commits/{HEAD}"]["commit"]["verification"] = {
            "verified": True, "reason": "example-signer-key"}
        result = packet.collect(FakeForge(responses))
        self.assertEqual({"state": "observed", "value": {"verified": True, "reason": "example-signer-key"}},
                         result["sections"]["commits"]["value"]["items"][0]["forge_verification"])

    def test_team_review_request_preserves_attribution_without_inventing_a_user(self):
        responses = wire()
        review = responses["pulls/7/reviews?limit=50&page=1"][0]
        review.update(user=None, team={"id": 10, "name": "example-team"}, state="REQUEST_REVIEW")
        result = packet.collect(FakeForge(responses))
        item = next(r for r in result["sections"]["reviews"]["value"]["items"] if r["id"] == 3)
        self.assertEqual((None, {"id": 10, "name": "example-team"}, "REQUEST_REVIEW"),
                         (item["login"], item["team"], item["state"]))

    def test_renamed_policy_paths_include_both_sides_or_expose_unknown_source(self):
        for source, destination in (("AGENTS.md", "archive/AGENTS.md"),
                                    ("policy.md", "AGENTS.md")):
            responses = wire()
            responses["pulls/7/files?limit=50&page=1"] = [{
                "filename": destination, "previous_filename": source,
                "status": "renamed", "additions": 0, "deletions": 0}]
            result = packet.collect(FakeForge(responses))
            self.assertEqual({"state": "observed", "value": ["AGENTS.md"]},
                             result["candidate_changed_rules"])
            self.assertEqual(source, result["sections"]["files"]["value"]["items"][0]["previous_filename"])
        del responses["pulls/7/files?limit=50&page=1"][0]["previous_filename"]
        result = packet.collect(FakeForge(responses))
        self.assertEqual({"state": "partial", "reason": "renamed-source-not-reported", "value": ["AGENTS.md"]},
                         result["candidate_changed_rules"])

    def test_head_base_and_mutable_evidence_changes_are_visible(self):
        for field in ("head", "base", "merge_base", "reviews", "statuses"):
            with self.subTest(field=field):
                forge = FakeForge()
                original = forge.get
                counts = {}

                def changing(tail):
                    value, headers = original(tail)
                    counts[tail] = counts.get(tail, 0) + 1
                    if counts[tail] == 2:
                        if tail == "pulls/7" and field in ("head", "base"):
                            value[field]["sha"] = "c" * 40
                        elif tail == "pulls/7" and field == "merge_base":
                            value[field] = "c" * 40
                        elif "/reviews?" in tail and field == "reviews":
                            value[0]["dismissed"] = True
                        elif "/status?" in tail and field == "statuses":
                            value["statuses"][0]["status"] = "pending"
                    return value, headers

                forge.get = changing
                result = packet.collect(forge)
                self.assertEqual("changed", result["consistency"]["state"])
                self.assertIn("pins" if field in ("head", "base", "merge_base") else field,
                              result["consistency"]["changed"])

    def test_pagination_detects_duplicates_hidden_records_and_caps(self):
        forge = FakeForge()
        data = [{"sha": f"{n:040x}"} for n in range(50)]
        forge.get = lambda tail: (data, {"x-total-count": "100"})
        result = forge.pages("commits", HEAD, packet.commit_entry)
        self.assertEqual(("partial", "duplicate-list-entry"), (result["state"], result["reason"]))
        forge.get = lambda tail: ([], {"x-total-count": "1"})
        result = forge.pages("reviews", HEAD, packet.review_entry)
        self.assertEqual(("partial", "hidden-or-missing-entries"), (result["state"], result["reason"]))
        forge.get = lambda tail: ([], {})
        result = forge.pages("files", HEAD, packet.file_entry)
        self.assertEqual("list-total-unavailable", result["reason"])
        calls = []

        def many(tail):
            calls.append(tail)
            page = int(tail.rsplit("=", 1)[1])
            return ([{"sha": f"{page * 50 + n:040x}"} for n in range(50)], {"x-total-count": "2000"})

        forge.get = many
        result = forge.pages("commits", HEAD, packet.commit_entry)
        self.assertEqual((20, "partial", "page-limit"), (len(calls), result["state"], result["reason"]))

    def test_changed_pagination_total_preserves_only_the_first_page_as_partial(self):
        forge = FakeForge()
        pages = iter((
            ([{"sha": f"{n:040x}"} for n in range(50)], {"x-total-count": "100"}),
            ([{"sha": f"{n:040x}"} for n in range(50, 99)], {"x-total-count": "99"})))
        forge.get = lambda _: next(pages)
        result = forge.pages("commits", HEAD, packet.commit_entry)
        self.assertEqual("partial", result["state"])
        self.assertEqual(("partial", "list-total-changed", 100, 50),
                         (result["state"], result["reason"], result["value"]["reported_total"],
                          len(result["value"]["items"])))
        self.assertEqual([f"{n:040x}" for n in range(50)],
                         sorted(item["sha"] for item in result["value"]["items"]))

    def test_previous_only_compares_evidence_and_rejects_wrong_targets(self):
        current = packet.collect(FakeForge())
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "previous.json"
            path.write_bytes(packet.canonical(current))
            self.assertEqual([], packet.previous(path, current)["value"]["changes"])
            newer = copy.deepcopy(current)
            newer["pins"]["base"] = "c" * 40
            changes = packet.previous(path, newer)["value"]["changes"]
            self.assertEqual(["pins"], [c["field"] for c in changes])
            self.assertEqual({"field", "before_sha256", "after_sha256"}, set(changes[0]))
            older = copy.deepcopy(current)
            older["format"] = "dione-review-packet/v1"
            path.write_bytes(packet.canonical(older))
            with self.assertRaisesRegex(packet.PacketError, "previous-format-unsupported"):
                packet.previous(path, current)
            for mutate in (lambda p: p.update(format="wrong"), lambda p: p.update(pull=8),
                           lambda p: p["pins"].pop("merge_base"),
                           lambda p: p["pins"].update(merge_base=MERGE_BASE),
                           lambda p: p["pins"].update(merge_base=packet.observed("short")),
                           lambda p: p["pins"].update(merge_base={"state": ["observed"]}),
                           lambda p: p.update(approval="approved"),
                           lambda p: p["sections"].update(untrusted_verdict={})):
                old = copy.deepcopy(current)
                mutate(old)
                path.write_bytes(packet.canonical(old))
                with self.assertRaises(packet.PacketError):
                    packet.previous(path, current)
            path.write_bytes(b" " * (packet.LIMIT + 1))
            with self.assertRaisesRegex(packet.PacketError, "previous-size-limit"):
                packet.previous(path, current)
            fifo = Path(temp) / "fifo"
            os.mkfifo(fifo)
            with self.assertRaisesRegex(packet.PacketError, "previous-not-regular-file"):
                packet.previous(fifo, current)

    def test_previous_tracks_rules_checks_reviews_signatures_additions_and_removals(self):
        old = packet.collect(FakeForge())
        cases = (
            ("rules", lambda p: p["sections"]["rules"]["value"]["AGENTS.md"]["value"].update(sha256="0" * 64)),
            ("statuses", lambda p: p["sections"]["statuses"]["value"]["items"][0].update(status="pending")),
            ("reviews", lambda p: p["sections"]["reviews"]["value"]["items"][0].update(dismissed=True)),
            ("commits", lambda p: p["sections"]["commits"]["value"]["items"][0]["forge_verification"]["value"].update(verified=True)),
            ("statuses", lambda p: p["sections"]["statuses"]["value"]["items"].pop()),
            ("reviews", lambda p: p["sections"]["reviews"]["value"]["items"].append({
                **p["sections"]["reviews"]["value"]["items"][0], "id": 11})),
        )
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "old.json"
            path.write_bytes(packet.canonical(old))
            for expected, mutate in cases:
                with self.subTest(section=expected):
                    current = copy.deepcopy(old)
                    mutate(current)
                    changes = packet.previous(path, current)["value"]["changes"]
                    self.assertEqual([expected], [item["field"] for item in changes])
                    self.assertNotEqual(changes[0]["before_sha256"], changes[0]["after_sha256"])

    def test_previous_validates_commit_verification_without_conflating_zero_and_false(self):
        current = packet.collect(FakeForge())
        old = copy.deepcopy(current)
        commit = old["sections"]["commits"]["value"]["items"][0]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "old.json"
            for field, invalid in (("verified", 0), ("verified", 1), ("reason", None)):
                with self.subTest(field=field, invalid=invalid):
                    actual = current["sections"]["commits"]["value"]["items"][0]
                    actual["forge_verification"]["value"]["verified"] = bool(invalid)
                    evidence = actual["forge_verification"]["value"].copy()
                    evidence[field] = invalid
                    commit["forge_verification"] = packet.observed(evidence)
                    path.write_bytes(packet.canonical(old))
                    with self.assertRaises(packet.PacketError):
                        packet.previous(path, current)
            for state in ("missing", "malformed", "unavailable"):
                with self.subTest(state=state):
                    commit["forge_verification"] = packet.gap(state, "not-reported")
                    path.write_bytes(packet.canonical(old))
                    changes = packet.previous(path, current)["value"]["changes"]
                    self.assertEqual(["commits"], [item["field"] for item in changes])

    def test_malformed_previous_state_types_are_controlled_not_unhashable(self):
        current = packet.collect(FakeForge())
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "old.json"
            for invalid in (None, False, 1, [], {}, ["observed"]):
                with self.subTest(state=invalid):
                    old = copy.deepcopy(current)
                    old["sections"]["rules"]["state"] = invalid
                    path.write_bytes(packet.canonical(old))
                    with self.assertRaises(packet.PacketError):
                        packet.previous(path, current)
            for raw in (b'{"number":1e999}', b'{"number":-1e999}'):
                with self.assertRaisesRegex(packet.PacketError, "malformed-json-number"):
                    packet.strict_json(raw)

    def test_lone_surrogate_review_body_is_malformed_evidence_not_a_crash(self):
        responses = wire()
        responses["pulls/7/reviews?limit=50&page=1"][0]["body"] = "\ud800"
        result = packet.collect(FakeForge(responses))
        self.assertEqual(("malformed", "malformed-string-encoding"),
                         (result["sections"]["reviews"]["state"], result["sections"]["reviews"]["reason"]))
        self.assertEqual("not-established", result["consistency"]["state"])

    def test_endpoint_and_identity_guards_before_any_command(self):
        for repo in ("https://example.invalid/a/b", "-x/y", "a/../b", "a/b?x", "a/$(id)"):
            with self.subTest(repo=repo), self.assertRaises(packet.PacketError):
                packet.Forge(repo, 7)
        for number in (0, -1, True, 2**31):
            with self.assertRaises(packet.PacketError):
                packet.Forge(REPO, number)
        forge = packet.Forge(REPO, 7)
        for tail in ("https://example.invalid", "branch_protections", "../secrets",
                     "pulls/8", "pulls/7/reviews?limit=50&page=0"):
            with self.subTest(tail=tail), patch.object(packet, "command", return_value=(b"{}", b"HTTP/1.1 200 OK\n")) as run:
                with self.assertRaisesRegex(packet.PacketError, "refused-endpoint"):
                    forge.get(tail)
                run.assert_not_called()

    def test_zero_exit_api_errors_and_missing_http_headers_are_not_clean(self):
        forge = packet.Forge(REPO, 7)
        for raw, headers, reason in (
            (b'{"message":"admin required","url":"https://example.invalid"}',
             b"HTTP/1.1 200 OK\n", "api-error-object"),
            (b"[]", b"HTTP/1.1 403 Forbidden\n", "http-unavailable"),
            (b"[]", b"", "http-unavailable"),
            (b"[]", b"HTTP/1.1 404 Not Found\n", "missing-or-hidden"),
            (b"NaN", b"HTTP/1.1 200 OK\n", "malformed-json-constant")):
            with self.subTest(reason=reason), patch.object(packet, "command", return_value=(raw, headers)):
                with self.assertRaisesRegex(packet.PacketError, reason):
                    forge.get("")

    def test_malformed_numeric_headers_stay_controlled_and_distinct_from_empty(self):
        forge = packet.Forge(REPO, 7)
        for invalid in ("9" * 5000, "²"):
            with self.subTest(header="status", value_length=len(invalid)), patch.object(
                    packet, "command", return_value=(b"{}", f"HTTP/1.1 {invalid} Bad\n".encode())):
                with self.assertRaisesRegex(packet.PacketError, "malformed-http-status"):
                    forge.get("")
            fake = FakeForge()
            fake.get = lambda _: ([], {"x-total-count": invalid})
            result = fake.pages("reviews", HEAD, packet.review_entry)
            self.assertEqual(("malformed", "malformed-list-total"), (result["state"], result["reason"]))

    def test_subprocess_timeout_and_pipe_size_are_bounded(self):
        with self.assertRaisesRegex(packet.PacketError, "request-timeout"):
            packet.command([sys.executable, "-c", "import time; time.sleep(2)"], timeout=0.02)
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), patch.object(packet, "LIMIT", 1024):
                with self.assertRaisesRegex(packet.PacketError, "response-size-limit"):
                    packet.command([sys.executable, "-c", f"import sys; sys.{stream}.write('x'*100000)"])

    def test_real_cli_uses_get_only_and_keeps_remote_code_and_shell_text_inert(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            responses = wire()
            marker = root / "executed"
            # The isolated PATH has no external utilities. Use shell builtins only.
            login = f"$(: > {shlex.quote(str(marker))}); echo oops"
            responses["pulls/7/reviews?limit=50&page=1"][0]["user"]["login"] = login
            responses[f"contents/.forgejo/scripts/review_receipt.py?ref={BASE}"]["content"] = base64.b64encode(
                f"from pathlib import Path; Path({str(marker)!r}).touch()".encode()).decode()
            fixture = root / "wire.json"
            fixture.write_text(json.dumps(responses))
            fake = root / "tea"
            fake.write_text("#!" + sys.executable + "\n" + '''import json, os, sys
from pathlib import Path
args = sys.argv[1:]
assert args[:6] == ['api', '--method', 'GET', '--include', '--repo', 'example/parcel']
assert len(args) == 7 and args[-1].startswith('repos/example/parcel')
with open(os.environ['PACKET_CALLS'], 'a') as stream:
    stream.write(json.dumps(args) + '\\n')
tail = args[-1][len('repos/example/parcel'):].lstrip('/')
data = json.loads(Path(os.environ['PACKET_WIRE']).read_text())[tail]
print('HTTP/1.1 200 OK', file=sys.stderr)
print('X-Total-Count: ' + str(len(data) if isinstance(data, list) else 0), file=sys.stderr)
print(json.dumps(data))
''')
            fake.chmod(0o755)
            fallback = root / "fallback"
            fallback.mkdir()
            fallback_marker = root / "fallback-ran"
            fallback_tea = fallback / "tea"
            fallback_tea.write_text("#!" + sys.executable + "\nfrom pathlib import Path\n"
                                    + f"Path({str(fallback_marker)!r}).touch()\nprint('{{}}')\n")
            fallback_tea.chmod(0o755)
            with patch.dict(os.environ, {"PATH": str(fallback)}):
                env = dict(os.environ, PATH=str(root),
                           PACKET_CALLS=str(root / "calls"), PACKET_WIRE=str(fixture))
            argv = [sys.executable, str(Path(packet.__file__)), "--repo", REPO, "--pull", "7"]
            first = subprocess.run(argv, env=env, capture_output=True, timeout=10)
            self.assertEqual((0, b""), (first.returncode, first.stderr))
            result = json.loads(first.stdout)
            reviews = result["sections"]["reviews"]["value"]["items"]
            self.assertEqual(login, next(r["login"] for r in reviews if r["id"] == 3))
            self.assertFalse(marker.exists())
            saved = root / "packet.json"
            saved.write_bytes(first.stdout)
            again = subprocess.run(argv + ["--previous", str(saved)], env=env, capture_output=True, timeout=10)
            self.assertEqual(0, again.returncode, again.stderr)
            self.assertEqual([], json.loads(again.stdout)["previous"]["value"]["changes"])
            self.assertTrue((root / "calls").read_text())
            calls = (root / "calls").read_bytes()
            fake.chmod(0o644)
            refused = subprocess.run(argv, env=env, capture_output=True, timeout=10)
            self.assertFalse(fallback_marker.exists(), "non-executable stub must not fall through PATH")
            self.assertEqual((2, b""), (refused.returncode, refused.stdout))
            self.assertIn(b"tea-unavailable", refused.stderr)
            self.assertEqual(calls, (root / "calls").read_bytes())


if __name__ == "__main__":
    unittest.main()
