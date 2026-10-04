# PR468 current-main integration, local review candidate

Owner-requested ordinary non-force integration of existing PR468 branch `audit/tooling-native-ci` in isolated checkout `<local-workspace>/dione-audit-tooling/.openrig/item18/candidate`.

- Authoritative Forgejo main was fetched **locally** from coordinator `<local-workspace>/dione-refactor` ref `refs/remotes/forgejo/main`, verified `6339319299711c7b87826fb943fee0dd3b8b511d` (version 0.49.0). No credential or network operation.
- Prior reviewed PR468 head `6b323999c70b1e814e69ecb952f5cfcb5d5cd49f` remains at `refs/openrig/pr468-pre-6339319`, with prior evidence untouched.
- `git merge --no-ff --no-edit 6339319299711c7b87826fb943fee0dd3b8b511d` produced clean merge commit `d85d8b52449dd0d6e12b7c0661c431bfc42db348`, parents old PR head then current main, tree `6b497ba14eca7de363f5434828bd4f0432d5e3bb`. `git merge-tree --write-tree` predicted that same tree and reported no conflicts. Checkout is clean.
- Main-to-head diff contains exactly `.github/workflows/build.yml` and `tests/public_package.rs`, 8 insertions and 9 deletions. The workflow switches the cross-compile matrix to native Ubuntu/macOS build jobs; the test assertions track that exact change. Full raw diff `current-main.diff`, SHA256 `aa1c6418e562792d83b9cf7bb5ae1b3549141dda6d1d6295f69493956e93a39b`.
- `git diff --check 6339319..d85d8b5` exited 0, raw empty `diff-check.log` SHA256 `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.
- `cargo fmt -- --check` exited 0, raw empty `fmt.log` with the same SHA256.
- `EVENT_NAME=pull_request PR_BASE=6339319299711c7b87826fb943fee0dd3b8b511d PR_HEAD=d85d8b52449dd0d6e12b7c0661c431bfc42db348 sh .forgejo/scripts/release-hygiene.sh` exited 0. Raw `release-hygiene.log` SHA256 `93cbfa537e8819bfd8af9dd2f5ffb97c010212ef5dcfa4bc3eff7bc75e6af9c7`; no `src/` diff, so no version/changelog metadata is required on this PR.

This is a **local candidate only**. No push, PR update, CI rerun, merge, protection or permission change occurred. Prior Forgejo Tests run 296/job 4128 remains failed; the separately successful Release Hygiene run 297 does not clear it. Focused merged-tree repetition evidence for the old head is in `../pr468-repro/manifest.md` and is not a full-CI pass. Request exact-head independent construct/source review now; owner controls publication and fresh full Forgejo CI on the final published head.
