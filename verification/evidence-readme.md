# Reviewer artifact notes

Each manifest lists only artifacts selected for publication. A .log is actual captured command output, possibly empty for a silent command. A report or derived JSON is analysis, not raw execution proof. Source and export SHA256 values identify the unchanged original and its path-redacted export. The owner publishes these copies and verifies immutable links; the reviewer has not published them.

Export redaction changes `/home/reviewer` to `/home/reviewer` and nothing else in command output. These are sanitized raw outputs, not byte-identical original logs. Original hashes remain in the manifest. Local account paths are removed, while clone labels and temporary fixture paths remain. Known credential-pattern inspection covers only allowlisted files and does not certify the absence of every possible secret. No credentials, broad environment dump, unrelated transcript, target directory, or complete .openrig tree is selected.

Rerun scripts are intended for an isolated checkout at the manifest's exact candidate. Restore their relative paths beneath that checkout's `.openrig/` directory. Run shell command files from the repository root. The scripts refuse a mismatched HEAD and use the checkout's default target with two Cargo jobs. Running tests still requires the operator's normal authorization and local socket access. Script inclusion does not mean it already ran; consult the report and raw outputs.

Item 1's approved focused run passed five tests. Its earlier sandbox run failed at fixture binding and did not exercise attachment behavior. Author baseline red output and complete author gate logs are separate author-owned artifacts. The reviewer did not independently rerun that red state.

Item 2's provisional reports belong to their named old SHAs. They are retained to explain the discovered defect and correction, not as proof of final combined execution. Final independent focused runtime evidence is in the final item2 manifest, including the sandbox EPERM run and the 67-pass unsandboxed rerun. Final full-gate logs and package evidence are worker-owned and must be linked separately by the publisher.

No additional agent was spawned for audit-trail review because the user prohibited new agents. The trail was checked against this session's visible actions and artifact contents. No independent cross-model trail review is claimed.
