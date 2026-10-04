#!/usr/bin/env python3
"""Independently resolve Markdown links in the five reviewed Git blobs."""
import posixpath
import re
import subprocess
import sys
from urllib.parse import unquote

sha = "d735b0967c6e1f3475292f6e5fbd8e14f3b2865e"
paths = (
    "ARCHITECTURE.md",
    "CLAUDE.md",
    "docs/design/README.md",
    "docs/design/architecture.md",
    "docs/design/refactor-plan.md",
)


def git(*args):
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True
    ).stdout


def slug(text):
    text = re.sub(r"<[^>]*>", "", text).lower()
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return text.replace(" ", "-")


failures = []
count = 0
for path in paths:
    body = git("show", f"{sha}:{path}")
    for line_no, line in enumerate(body.splitlines(), 1):
        for target in re.findall(r"(?<!!)\[[^]]+\]\(([^)]+)\)", line):
            if re.match(r"^[a-z]+://", target):
                continue
            count += 1
            target_path, _, fragment = target.partition("#")
            resolved = posixpath.normpath(
                posixpath.join(posixpath.dirname(path), unquote(target_path))
            ) if target_path else path
            if resolved.startswith("../") or resolved == "..":
                failures.append(f"{path}:{line_no}: escapes tree: {target}")
                continue
            try:
                dest = git("show", f"{sha}:{resolved}")
            except subprocess.CalledProcessError:
                failures.append(f"{path}:{line_no}: missing blob: {target}")
                continue
            if fragment:
                headings = [slug(m.group(1)) for m in re.finditer(r"^#{1,6} +(.+?)\s*#*\s*$", dest, re.M)]
                if unquote(fragment).lower() not in headings:
                    failures.append(f"{path}:{line_no}: missing heading: {target}")
print(f"candidate={sha} checked_links={count} failures={len(failures)}")
for failure in failures:
    print(failure)
sys.exit(bool(failures))
