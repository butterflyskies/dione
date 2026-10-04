#!/usr/bin/env python3
"""Read-only Git-object comparison using temporary synthetic checkouts."""

import hashlib
import os
import subprocess
import tempfile
from pathlib import Path


REPO = Path("<TOOLING_WORKSPACE>")
MAIN = "6339319299711c7b87826fb943fee0dd3b8b511d"
PR466 = "0f0163dc0ca718630ce8cf830374f18e118834c0"
PR414 = "5523d28e0e1da8174d6fd144d57070b3df11b953"
CAS = b"newline-bearing payload\r\nsecond line\r\n"
SCRIPT = b"#!/bin/sh\nprintf 'checkout probe\\n'\n"


def show(rev, path):
    result = subprocess.run(
        ["git", "-C", str(REPO), "show", f"{rev}:{path}"],
        capture_output=True,
        check=False,
    )
    if result.returncode:
        assert b"not in" in result.stderr, result.stderr
        return b""
    return result.stdout


def trial(label, attrs):
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=os.devnull,
        GIT_ATTR_NOSYSTEM="1",
    )
    with tempfile.TemporaryDirectory(prefix="pr414-cas-") as directory:
        root = Path(directory)
        template = root / "empty-template"
        template.mkdir()

        def git(*args):
            return subprocess.check_output(
                [
                    "git", "-c", "core.autocrlf=true", "-c", "core.safecrlf=false",
                    *args,
                ],
                cwd=root,
                env=env,
                stderr=subprocess.PIPE,
            )

        git("init", "--quiet", "--template", str(template), ".")
        if attrs:
            (root / ".gitattributes").write_bytes(attrs)
        path = Path("tests/fixtures/gaie-v11/cas-blobs") / hashlib.sha256(CAS).hexdigest()
        (root / path).parent.mkdir(parents=True)
        (root / path).write_bytes(CAS)
        (root / "probe.sh").write_bytes(SCRIPT)
        staged = [str(path), "probe.sh"]
        if attrs:
            staged.append(".gitattributes")
        git("add", "--", *staged)
        indexed = git("show", f":{path}")
        (root / path).unlink()
        (root / "probe.sh").unlink()
        git("checkout-index", "--all", "--force")
        checked = (root / path).read_bytes()
        script = (root / "probe.sh").read_bytes()
        print(
            f"{label}: cas_index_exact={indexed == CAS} "
            f"cas_checkout_exact={checked == CAS} "
            f"cas_digest_matches_name={hashlib.sha256(checked).hexdigest() == path.name} "
            f"script_lf_exact={script == SCRIPT}"
        )


main = show(MAIN, ".gitattributes")
pr466 = show(PR466, ".gitattributes")
pr414 = show(PR414, ".gitattributes")
assert not main
assert b"/tests/fixtures/** -text\n" in pr466
assert b"tests/fixtures/gaie-v11/cas-blobs/** -text\n" in pr414
mutant = pr466.replace(b"/tests/fixtures/** -text\n", b"")
trial("main633", main)
trial("pr414_5523", pr414)
trial("pr466_0f0163", pr466)
trial("pr466_without_fixture_rule", mutant)
