#!/usr/bin/env python3
"""Compare every tracked snapshot checkout byte-for-byte with its Git blob."""

from pathlib import Path
import subprocess
import sys


def git(*args: str) -> bytes:
    return subprocess.check_output(["git", *args])


paths = [
    path.decode()
    for path in git("ls-files", "-z", "--", "*.snap").split(b"\0")
    if path
]
mismatches = 0
for path in paths:
    committed = git("show", f"HEAD:{path}")
    checked_out = Path(path).read_bytes()
    if committed == checked_out:
        continue
    mismatches += 1
    attrs = git("check-attr", "text", "--", path).decode().strip()
    print(
        f"MISMATCH {path}: blob_lf={committed.count(bytes([10]))} "
        f"blob_crlf={committed.count(bytes([13, 10]))} "
        f"checkout_lf={checked_out.count(bytes([10]))} "
        f"checkout_crlf={checked_out.count(bytes([13, 10]))} {attrs}"
    )

print(f"snapshot_paths={len(paths)} byte_mismatches={mismatches}")
sys.exit(1 if mismatches else 0)
