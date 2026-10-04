import subprocess
from pathlib import Path

candidate = "5a4fa12dc67aa619c04527f114db15aee2c4d2dc"
base = "68e6da5efbbb59546abb5acd682ba6fa13a44350"
def run(args):
    print("COMMAND", repr(args), flush=True)
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    print(result.stdout.decode(), end="", flush=True)
    print("EXIT", result.returncode, flush=True)
    assert result.returncode == 0
    return result.stdout
assert run(["git", "rev-parse", candidate + "^"]).decode().strip() == "5478260413d85a29f23d50ad55367a65863c8a76"
assert run(["git", "merge-base", base, candidate]).decode().strip() == base
assert run(["git", "diff", "--name-only", base, candidate]).decode().splitlines() == ["CODING_STANDARDS.md"]
run(["git", "diff", "--check", base, candidate])
run(["git", "diff", base, candidate, "--", "CODING_STANDARDS.md"])
run(["git", "diff", "5478260413d85a29f23d50ad55367a65863c8a76", candidate, "--", "CODING_STANDARDS.md"])
for name, ranges in {
    ".forgejo/workflows/release-hygiene.yml": [(1, 37)],
    ".forgejo/scripts/release-hygiene.sh": [(1, 91)],
    ".forgejo/workflows/linux.yml": [(1, 44)],
    ".github/workflows/build.yml": [(1, 48)],
    "tests/verified_action_compile_fail.rs": [(1, 9)],
    "CODING_STANDARDS.md": [(100, 110), (310, 323), (365, 398)],
}.items():
    args=["git", "show", candidate + ":" + name]
    print("COMMAND", repr(args), "numbered excerpts", ranges, flush=True)
    data=subprocess.check_output(args)
    if name != "CODING_STANDARDS.md":
        assert data == Path(name).read_bytes(), "working source differs: " + name
    lines=data.decode().splitlines()
    for lo,hi in ranges:
        for n in range(lo,min(hi,len(lines))+1):
            print(f"{name}:{n}: {lines[n-1]}")
    print("EXIT 0; " + ("candidate documentation read" if name == "CODING_STANDARDS.md" else "working source matches candidate"), flush=True)
intake=Path("/home/USER/code/dione-refactor/.openrig/planning/audit-intake.json")
import hashlib
print("READ",str(intake),"SHA256",hashlib.sha256(intake.read_bytes()).hexdigest())
for n,line in enumerate(intake.read_text().splitlines(),1):
    if "Each PR requires its own verification" in line or "At least one construct review" in line:
        print(f"{intake}:{n}: {line}")
print("PASS object identity, source equality, changed-file scope and diff whitespace checks. Semantic verdict in verdict.txt. No builds or runtime tests.")
