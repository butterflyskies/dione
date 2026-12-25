"""Check review_gate.py's verdicts and which linux.yml jobs wait for it."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from urllib.request import OpenerDirector

import review_gate
import review_receipt
from test_review_receipt import BASE, HEAD, MAIN_TIP, api_pr, job_block, receipt, review, run_script


LINUX = Path(__file__).parent.parent / "workflows" / "linux.yml"
WAITING = ("lint", "test", "package", "msrv", "build", "candidate")
IMMEDIATE = ("hygiene", "format", "audit", "extension", "identities")


def api(pull: dict[str, object], reviews: list[object]) -> Callable[..., object]:
    """Serve one PR and its reviews, and refuse every write."""
    def fake(_opener: OpenerDirector, _base_url: str, token: str, path: str,
             payload: object = None, with_total: bool = False) -> object:
        if payload is not None or token != "automatic":
            raise AssertionError("the gate must only read, with the automatic token")
        if path == "repos/lacuna/dione/pulls/1":
            return pull
        if path == "repos/lacuna/dione/pulls/1/reviews?limit=50&page=1":
            return reviews, len(reviews)
        if path == "repos/lacuna/dione/pulls/1/reviews?limit=50&page=2":
            return [], len(reviews)
        raise AssertionError(f"unexpected API path: {path}")

    return fake


def run_gate(pull: dict[str, object], reviews: list[object], head: str = HEAD) -> tuple[int, str]:
    """Run main() for a pull_request event at `head`, returning its exit code and stdout."""
    stdout = io.StringIO()
    with tempfile.TemporaryDirectory() as directory:
        event = Path(directory) / "event.json"
        event.write_text(json.dumps({"pull_request": {"number": 1, "head": {"sha": head}}}), encoding="utf-8")
        env = {"FORGEJO_API_URL": review_receipt.PUBLIC_API, "FORGEJO_REPOSITORY": "lacuna/dione",
               "FORGEJO_EVENT_PATH": str(event), "FORGEJO_TOKEN": "automatic"}
        fake = api(pull, reviews)
        # complete_list calls the first name, the gate the second.
        with (patch.dict(os.environ, env, clear=True), patch.object(review_receipt, "api_request", side_effect=fake),
              patch.object(review_gate, "api_request", side_effect=fake), redirect_stdout(stdout)):
            code = review_gate.main()
    return code, stdout.getvalue()


class GateTests(unittest.TestCase):
    def test_a_current_approval_lets_the_long_jobs_run(self) -> None:
        self.assertEqual((0, "The long jobs can run\n"), run_gate(api_pr(), [review()]))

    def test_anything_less_keeps_them_waiting(self) -> None:
        old = "c" * 40
        for name, reviews, reason in (
            ("no review", [], "no current official approval"),
            ("approval of an earlier commit", [review(head=old, body=receipt(old))], "no current official approval"),
            ("approval without a receipt", [review(body="Looks good")], "missing receipt marker"),
            ("receipt for another base", [review(body=receipt(HEAD, MAIN_TIP))], "does not match PR base"),
            ("outsider's approval", [review(official=False)], "no current official approval"),
            ("author's approval", [review(author="author")], "cannot attest their own review"),
            ("changes requested", [review(), review("another", 2, "REQUEST_CHANGES")], "requested changes"),
        ):
            with self.subTest(name):
                code, output = run_gate(api_pr(), reviews)
                self.assertEqual(1, code)
                self.assertIn(reason, output)
                self.assertIn("re-run this job", output)

    def test_a_rerun_for_an_older_commit_does_not_use_the_newer_approval(self) -> None:
        code, output = run_gate(api_pr(), [review()], head="c" * 40)
        self.assertEqual(1, code)
        self.assertIn("this run is for cccccccc, but the PR is at aaaaaaaa", output)

    def test_a_branch_without_receipts_does_not_wait(self) -> None:
        pull = api_pr()
        pull["base"] = {"sha": BASE, "ref": "refactor/generic-durable-store"}
        self.assertEqual(0, run_gate(pull, [])[0])


class WorkflowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.linux = LINUX.read_text(encoding="utf-8")

    def test_every_job_that_compiles_dione_waits(self) -> None:
        for job in WAITING:
            with self.subTest(job=job):
                block = job_block(self.linux, job)
                self.assertIn("    needs: [review]\n", block)
                condition = "needs.review.result == 'success'" if job == "candidate" else "always()"
                self.assertEqual([f"${{{{ {condition} }}}}"], re.findall(r"^    if: (.*)$", block, re.MULTILINE))
        for job in IMMEDIATE:
            with self.subTest(job=job):
                self.assertNotIn("needs:", job_block(self.linux, job))
        # A new job must be put in one of the two groups.
        jobs = set(re.findall(r"^  ([a-z-]+):$", self.linux.split("\njobs:\n", 1)[1], re.MULTILINE))
        self.assertEqual({*WAITING, *IMMEDIATE, "review", "candidate-nudge", "required", "release-tag"}, jobs)

    def test_the_gate_runs_only_for_pull_requests_with_the_automatic_token(self) -> None:
        gate = job_block(self.linux, "review")
        for required in (
            "    if: ${{ forgejo.event_name == 'pull_request' }}\n",
            "    runs-on: [docker, docs-release]\n",
            "          persist-credentials: false\n",
            "          FORGEJO_TOKEN: ${{ forgejo.token }}\n",
            "        run: python3 -B .forgejo/scripts/review_gate.py\n",
        ):
            with self.subTest(required=required):
                self.assertIn(required, gate)
        for forbidden in ("enable-openid-connect", "secrets.", "vars."):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, gate)

    def test_without_the_approval_a_waiting_job_fails_and_is_not_skipped(self) -> None:
        # Forgejo's branch rule lets a skipped check pass. `candidate` may be
        # skipped: main's checker writes the status that counts for it.
        shell = shutil.which("sh")
        if shell is None:
            self.skipTest("no POSIX shell available")
        for job in WAITING:
            if job == "candidate":
                continue
            steps = job_block(self.linux, job).split("    steps:\n", 1)[1]
            first = steps.split("\n      - ", 1)[0] + "\n"
            self.assertIn("          EVENT_NAME: ${{ forgejo.event_name }}\n", first)
            self.assertIn("          APPROVAL: ${{ needs.review.result }}\n", first)
            self.assertNotIn("        if:", first)
            self.assertNotIn("continue-on-error", first)
            script = run_script(first)
            for event, approval, code in (
                ("pull_request", "success", 0), ("pull_request", "failure", 1), ("pull_request", "skipped", 1),
                ("pull_request", "cancelled", 1), ("pull_request", "", 1), ("push", "skipped", 0),
            ):
                with self.subTest(job=job, event=event, approval=approval):
                    result = subprocess.run([shell, "-c", script], env={"EVENT_NAME": event, "APPROVAL": approval},
                                            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
                    self.assertEqual(code, result.returncode, result.stderr)


if __name__ == "__main__":
    unittest.main()
