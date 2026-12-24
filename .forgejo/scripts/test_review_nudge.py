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

# Marks that it ran, records each argument on its own line and the config read
# from stdin, then prints the HTTP code the test chose, as `--write-out
# '%{http_code}'` would, and exits with the test's curl exit code.
STUB_CURL = """#!/bin/sh
printf 'ran\\n' >> "$STUB_MARKER"
printf '%s\\n' "$@" > "$STUB_DIR/args"
cat > "$STUB_DIR/config"
printf '%s' "$STUB_CODE"
exit "$STUB_EXIT"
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

    def dispatch(self, shell: str, pr_number: str, code: str = "204",
                 curl_exit: int = 0) -> tuple[subprocess.CompletedProcess[str], Path]:
        # A noexec /tmp makes PATH lookup skip the stub and reach the real curl.
        # REVIEW_TEST_TMPDIR can name an exec-capable directory for the stub,
        # such as one under the checkout.
        directory = Path(tempfile.mkdtemp(dir=os.environ.get("REVIEW_TEST_TMPDIR") or None))
        self.addCleanup(shutil.rmtree, directory)
        stub = directory / "curl"
        stub.write_text(STUB_CURL, encoding="utf-8")
        stub.chmod(0o755)
        marker = directory / "ran"
        env = {
            "PATH": f"{directory}{os.pathsep}{os.environ.get('PATH', '')}",
            "STUB_DIR": str(directory),
            "STUB_MARKER": str(marker),
            "STUB_CODE": code,
            "STUB_EXIT": str(curl_exit),
            "FORGEJO_API_URL": API_URL,
            "FORGEJO_REPOSITORY": "lacuna/dione",
            "FORGEJO_TOKEN": TOKEN,
            "PR_NUMBER": pr_number,
        }
        # Look the stub up as the step will, before running the step, so a host
        # that cannot execute it fails here instead of reaching the real curl.
        # Both runs close stdin: some bash builds source ~/.bashrc when stdin
        # is a socket, and that can put another curl ahead of the stub.
        subprocess.run([shell, "-c", "curl"], env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
        if not marker.exists():
            self.fail(f"the stub curl in {directory} did not run under {shell}; if that directory is on a "
                      "noexec mount, set REVIEW_TEST_TMPDIR to an exec-capable directory")
        for name in ("ran", "args", "config"):
            (directory / name).unlink(missing_ok=True)
        result = subprocess.run([shell, "-c", self.script], env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=30)
        return result, directory

    def curl_runs(self, directory: Path) -> int:
        """Count the step's calls to the stub, which the probe in dispatch() proved runnable."""
        marker = directory / "ran"
        return len(marker.read_text(encoding="utf-8").splitlines()) if marker.exists() else 0

    def assert_soft_failure(self, result: subprocess.CompletedProcess[str], reason: str) -> None:
        self.assertEqual(0, result.returncode, result.stderr)
        warnings = [line for line in result.stdout.splitlines() if line.startswith("::warning::")]
        self.assertEqual(1, len(warnings), result.stdout)
        self.assertIn(f"for PR #1034 ({reason}), so the six-lens gate was not re-run.", warnings[0])
        self.assertIn("Post a PR comment to refresh the Dione review / Six lenses status.", warnings[0])
        self.assertNotIn("Asked main's", result.stdout)
        self.assertNotIn(TOKEN, result.stdout + result.stderr)

    def test_nudge_listens_only_for_submitted_reviews_on_reviewed_bases(self) -> None:
        events = self.workflow.split("\non:\n", 1)[1].split("\njobs:", 1)[0].strip()
        self.assertEqual("pull_request_review:\n    types: [submitted]", events)
        for required in (
            "    if: ${{ forgejo.event.pull_request.base.ref == 'main'"
            " || forgejo.event.pull_request.base.ref == 'develop' }}\n",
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
                    self.assertEqual(1, self.curl_runs(directory))
                    self.assertIn("re-check PR #1034", result.stdout)
                    self.assertNotIn("::warning::", result.stdout)
                    args = (directory / "args").read_text(encoding="utf-8").splitlines()
                    self.assertEqual(DISPATCH_URL, args[-1])
                    self.assertEqual('{"ref":"main","inputs":{"pr":"1034"}}', args[args.index("--data") + 1])
                    self.assertEqual("=https", args[args.index("--proto") + 1])
                    self.assertNotIn("--location", args)
                    self.assertFalse(any(TOKEN in arg for arg in args))
                    self.assertEqual(f'header = "Authorization: token {TOKEN}"\n',
                                     (directory / "config").read_text(encoding="utf-8"))
                    self.assertNotIn(TOKEN, result.stdout + result.stderr)

    def test_refused_dispatch_warns_without_failing_the_job(self) -> None:
        for shell in self.shells:
            for code in ("403", "404", "422", "500", "200", "000"):
                with self.subTest(shell=shell, code=code):
                    result, directory = self.dispatch(shell, "1034", code)
                    self.assertEqual(1, self.curl_runs(directory))
                    self.assert_soft_failure(result, f"HTTP {code}")

    def test_transport_failure_warns_without_failing_the_job(self) -> None:
        # curl prints 000 and exits non-zero when it gets no HTTP response.
        for shell in self.shells:
            for curl_exit in (6, 7, 28, 35):
                with self.subTest(shell=shell, curl_exit=curl_exit):
                    result, directory = self.dispatch(shell, "1034", "000", curl_exit)
                    self.assertEqual(1, self.curl_runs(directory))
                    self.assert_soft_failure(result, f"curl exit {curl_exit}")
            with self.subTest(shell=shell, curl_exit=22, code="204"):
                result, _ = self.dispatch(shell, "1034", "204", 22)
                self.assert_soft_failure(result, "curl exit 22")

    def test_malformed_pr_number_is_never_dispatched(self) -> None:
        for shell in self.shells:
            for pr_number in ("", "0", "01", "-1", "+1", "1a", "1 ", " 1", "1;id", "1\n2", "$(id)",
                              "12345678901", "١"):
                with self.subTest(shell=shell, pr_number=pr_number):
                    result, directory = self.dispatch(shell, pr_number)
                    self.assertEqual(1, result.returncode)
                    self.assertIn("not one to ten digits", result.stderr)
                    self.assertEqual(0, self.curl_runs(directory))
                    self.assertFalse((directory / "args").exists())
            with self.subTest(shell=shell, pr_number="9999999999"):
                result, directory = self.dispatch(shell, "9999999999")
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertEqual(1, self.curl_runs(directory))


if __name__ == "__main__":
    unittest.main()
