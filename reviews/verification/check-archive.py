import hashlib
import json
from pathlib import Path
import subprocess
import tarfile

HEAD = "9ea2204ca18e90d2cb46c385f13e83efac5506f6"
ARCHIVE = Path("<AUTHOR_CLONE>/.openrig/target-pr467/package/dione-0.50.0.crate")
ROOT = Path("<RUNTIME_REVIEW_CLONE>")
PREFIX = "dione-0.50.0/"
matched = []
generated = []
mismatched = []
missing = []
private = []
with tarfile.open(ARCHIVE, "r:gz") as archive:
    for member in archive.getmembers():
        assert member.isfile(), member.name
        assert member.name.startswith(PREFIX), member.name
        name = member.name[len(PREFIX):]
        content = archive.extractfile(member).read()
        if name.startswith((".openrig/", ".codex/", ".git/", "target/")) or name in (".env", ".env.local") or "credentials" in name.lower():
            private.append(name)
        if name in (".cargo_vcs_info.json", "Cargo.toml"):
            generated.append(name)
            continue
        git_name = "Cargo.toml" if name == "Cargo.toml.orig" else name
        proc = subprocess.run(["git", "show", f"{HEAD}:{git_name}"], cwd=ROOT, capture_output=True)
        if proc.returncode != 0:
            missing.append(name)
        elif proc.stdout == content:
            matched.append(name)
        else:
            mismatched.append(name)
    vcs = json.loads(archive.extractfile(PREFIX + ".cargo_vcs_info.json").read())
    manifest = archive.extractfile(PREFIX + "Cargo.toml").read().decode()
result = {
    "head": HEAD,
    "archive": str(ARCHIVE),
    "archive_sha256": hashlib.sha256(ARCHIVE.read_bytes()).hexdigest(),
    "members": len(matched) + len(generated) + len(mismatched) + len(missing),
    "git_byte_matches": len(matched),
    "generated_members": generated,
    "missing_git_paths": missing,
    "mismatched_git_paths": mismatched,
    "private_paths": private,
    "vcs_sha1": vcs.get("git", {}).get("sha1"),
    "vcs_path_in_vcs": vcs.get("path_in_vcs"),
    "manifest_package_name": 'name = "dione"' in manifest,
    "manifest_package_version": 'version = "0.50.0"' in manifest,
}
output = Path(__file__).with_name("archive-check.json")
output.write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
