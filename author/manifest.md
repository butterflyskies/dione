# PR466 comment 7992 snapshot checkout correction

- PR: https://forgejo.svc.echoes/lacuna/dione/pulls/466
- Published head reviewed by Callisto: `9a391f66ded11e558560788ef2929530c93d4b3e`
- Corrective commit: `8d21c4f968c8f6a59230745e5bff69cc6cd9ee7a`
- Current-main base: `6339319299711c7b87826fb943fee0dd3b8b511d`
- Ordinary, conflict-free merge candidate: `0f0163dc0ca718630ce8cf830374f18e118834c0` (parents 8d21c4f, 6339319)
- Own branch/worktree: `audit/tooling-env21-ready`, `.openrig/item21a-ready/candidate`. Clean at exact candidate.

The baseline was a fresh local clone checked out detached at published head with `core.autocrlf=true`. `python3 .openrig/pr466-p3/check-snapshot-bytes.py` compared every tracked `*.snap` checkout byte sequence to `git show HEAD:path`, exited 1, and reported four source snapshot mismatches among 21 paths. Raw stdout is `baseline-red.log`; its SHA256 is `1390351b638f05ab4221b8cef1b431a395b8f32f1c9fd7a65d40991f5632cde6`.

The one-line change replaces `/tests/snapshots/*.snap -text` with `*.snap -text`. Fresh local clones with `core.autocrlf=true` checked out at 8d21c4f and at final 0f0163d each ran the same script with exit 0: `snapshot_paths=21 byte_mismatches=0`. Raw output is `candidate-green.log` and `merged-green.log`; each SHA256 is `22a7c7ec70f221f30e939172e3ff8779764ebbebef109791d4d73f89395f9e22`. Script SHA256 is `484664e0a1425b6ee93aadc80a2376f8fb10cdd8e1d11dc01345c3e2b0d7e3b1`.

`git diff 6339319 HEAD --check` exited 0. `git status --short` was empty. Representative source and tests snapshot paths return `text: unset` from `git check-attr`. The current-main-to-candidate diff contains only `.gitattributes` and `README.md`, preserving the Rust 1.98 README line. No Rust build is claimed. PR466 Forgejo Tests run302/job4153 remains failed independently of this checkout fix. Candidate awaits exact-SHA construct/house review and owner publication; no push or merge to main was performed.

`EVENT_NAME=pull_request PR_BASE=6339319299711c7b87826fb943fee0dd3b8b511d PR_HEAD=0f0163dc0ca718630ce8cf830374f18e118834c0 sh .forgejo/scripts/release-hygiene.sh` exited 0; raw `release-hygiene.log` SHA256 `8479a2f333250a71259938339ea8b721487e452be55b0e391b4e857c371fda43` reports that the current-main diff has no `src/` changes.
