"""Check review-nudge.yml's structure and run its dispatch step against a stub curl."""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).parent.parent / "workflows" / "review-nudge.yml"
API_URL = "https://forgejo-http.forgejo.svc.cluster.local:3443/api/v1"
DISPATCH_URL = f"{API_URL}/repos/lacuna/dione/actions/workflows/review-receipt.yml/dispatches"
TOKEN = "fixture-token-not-a-secret"

# Records each argument on its own line and the config read from stdin, then
# prints the HTTP code the test chose, as `--write-out '%{http_code}'` would.
STUB_CURL = """#!/bin/sh
printf '%s\\n' "$@" > "$STUB_DIR/args"
cat > "$STUB_DIR/config"
printf '%s' "$STUB_CODE"
"""


def run_block(workflow: str) -> str:
    """Return the dedented script of the workflow's only run step."""
    lines = workflow.splitlines()
    start = next(index for index, line in enumerate(lines) if line.strip() == "run: |")
    indent = len(lines[start]) - len(lines[start].lstrip()) + 2
    body: list[str] = []
    for line in lines[start + 1:]:
        if line.strip() and len(line) - len(line.lstrip()) < indent:
            break
        body.append(line)
    return textwrap.dedent("\n".join(body)) + "\n"


class ReviewNudgeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.workflow = WORKFLOW.read_text(encoding="utf-8")
        self.script = run_block(self.workflow)
        shells = [shell for shell in ("sh", "bash") if shutil.which(shell)]
        if not shells:
            self.skipTest("no POSIX shell available")
        self.shells = shells

    def dispatch(self, shell: str, pr_number: str, code: str = "204") -> tuple[subprocess.CompletedProcess[str], Path]:
        directory = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, directory)
        stub = directory / "curl"
        stub.write_text(STUB_CURL, encoding="utf-8")
        stub.chmod(0o755)
        env = {
            "PATH": f"{directory}{os.pathsep}{os.environ.get('PATH', '')}",
            "STUB_DIR": str(directory),
            "STUB_CODE": code,
            "FORGEJO_API_URL": API_URL,
            "FORGEJO_REPOSITORY": "lacuna/dione",
            "FORGEJO_TOKEN": TOKEN,
            "PR_NUMBER": pr_number,
        }
        result = subprocess.run([shell, "-c", self.script], env=env, capture_output=True, text=True, timeout=30)
        return result, directory

    def test_nudge_listens_only_for_submitted_reviews_on_main(self) -> None:
        events = self.workflow.split("\non:\n", 1)[1].split("\njobs:", 1)[0].strip()
        self.assertEqual("pull_request_review:\n    types: [submitted]", events)
        for required in (
            "    if: ${{ forgejo.event.pull_request.base.ref == 'main' }}\n",
            "    runs-on: [docker, docs-release]\n",
            "    timeout-minutes: 5\n",
            "          FORGEJO_TOKEN: ${{ forgejo.token }}\n",
            "          FORGEJO_API_URL: ${{ forgejo.api_url }}\n",
            "          PR_NUMBER: ${{ forgejo.event.pull_request.number }}\n",
        ):
            with self.subTest(required=required):
                self.assertIn(required, self.workflow)
        # The nudge holds no credentials of its own and runs no PR code.
        for forbidden in ("enable-openid-connect", "uses:", "secrets.", "vars.", "${{", "checkout"):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, self.script)
        self.assertNotIn("enable-openid-connect", self.workflow)
        self.assertNotIn("uses:", self.workflow)
        self.assertNotIn("secrets.", self.workflow)

    def test_dispatch_names_main_and_only_the_pr_number(self) -> None:
        for shell in self.shells:
            for code in ("204", "201"):
                with self.subTest(shell=shell, code=code):
                    result, directory = self.dispatch(shell, "1034", code)
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertIn("re-check PR #1034", result.stdout)
                    args = (directory / "args").read_text(encoding="utf-8").splitlines()
                    self.assertEqual(DISPATCH_URL, args[-1])
                    self.assertEqual('{"ref":"main","inputs":{"pr":"1034"}}', args[args.index("--data") + 1])
                    self.assertEqual("=https", args[args.index("--proto") + 1])
                    self.assertNotIn("--location", args)
                    self.assertFalse(any(TOKEN in arg for arg in args))
                    self.assertEqual(f'header = "Authorization: token {TOKEN}"\n',
                                     (directory / "config").read_text(encoding="utf-8"))
                    self.assertNotIn(TOKEN, result.stdout + result.stderr)

    def test_refused_dispatch_fails_the_job(self) -> None:
        for shell in self.shells:
            for code in ("403", "404", "422", "000"):
                with self.subTest(shell=shell, code=code):
                    result, _ = self.dispatch(shell, "1034", code)
                    self.assertEqual(1, result.returncode)
                    self.assertIn(f"returned HTTP {code}", result.stderr)
                    self.assertNotIn(TOKEN, result.stdout + result.stderr)

    def test_malformed_pr_number_is_never_dispatched(self) -> None:
        for shell in self.shells:
            for pr_number in ("", "0", "01", "-1", "+1", "1a", "1 ", " 1", "1;id", "1\n2", "$(id)",
                              "12345678901", "١"):
                with self.subTest(shell=shell, pr_number=pr_number):
                    result, directory = self.dispatch(shell, pr_number)
                    self.assertEqual(1, result.returncode)
                    self.assertIn("not one to ten digits", result.stderr)
                    self.assertFalse((directory / "args").exists())
            with self.subTest(shell=shell, pr_number="9999999999"):
                result, _ = self.dispatch(shell, "9999999999")
                self.assertEqual(0, result.returncode, result.stderr)


if __name__ == "__main__":
    unittest.main()
