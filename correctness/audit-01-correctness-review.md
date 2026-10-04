# Audit 1 correctness review

Candidate `61c1567a32fc862ffda7104dcf7361175dcf10b1`.
Base `68e6da5efbbb59546abb5acd682ba6fa13a44350`.
Queue `dione-audit-01-correctness-61c1567`.

Verdict is PASS for the assigned correctness review of this exact candidate. No confirmed correctness findings. This is not a combined verification verdict or publication/merge authorization. The independent helper probe passed; full HTTP-path and repository checks belong to the separate verification leg.

## Scope and evidence

Fetched the exact SHA from `/home/USER/code/dione-refactor-worker1` into this clone, then checked it out detached. `git log --oneline 68e6da5..HEAD` contains only `61c1567`. `git diff 68e6da5 HEAD --stat` identifies messaging.rs and the three version/changelog files. `git diff --check 68e6da5 HEAD` passed. Existing injected AGENTS.md and local .openrig files remain uncommitted. No product file was edited.

Read the complete candidate diff, worker report, role contract, review coordination policy, relevant architecture/threat-model passages, and actual downstream code. Older docs contain stale implementation descriptions, so source is the basis for the following conclusions. Author test reports are supplied context, not independently rerun evidence.

## Source analysis

- `src/mcp/tools/messaging.rs:1769` still checks outbound authorization before fetching the message. `ensure_outbound` at line 427 uses the immutable config snapshot and state read lock. The diff does not alter this gate or keep the lock across attachment I/O.
- `src/mcp/tools/messaging.rs:1792` still sanitizes each filename with `src/gate.rs:443`. That helper strips the specified characters, extracts the last filename component, and supplies a fallback. The new helper has only this production caller, so its raw string parameter is not a new external filename input.
- `src/mcp/tools/messaging.rs:1825` uses `create_new(true)` without a preceding existence check. Occupied candidate names retry only on AlreadyExists. Distinct attachment names can collide with generated numeric prefixes, but exclusive creation applies to all candidates and prevents clobbering in that case too. The loop begins retries at 1 rather than the old attachment index 0. No inspected caller assumes those old basenames.
- `src/mcp/tools/messaging.rs:1838` writes through the newly opened handle and awaits flush before returning a successful path. Pinned Tokio 1.53.1 source at `src/fs/file.rs:728` buffers a write into a blocking task and can acknowledge that buffer before the OS write completes. Its `Inner::poll_flush` at line 1104 awaits that task and returns its write result. The explicit flush is consequential, not redundant.
- `src/mcp/tools/messaging.rs:1843` drops the file and attempts removal after a reported write/flush failure, then returns the original error. It never adds that failed path to saved. Failed creation never enters this cleanup branch, so occupied files/directories/symlinks cannot be removed through a failed exclusive open.
- `src/mcp/tools/messaging.rs:1794` appends only successful paths. Download or save failure logs a warning and the loop continues. The top-level object remains saved-only. `src/mcp/dispatch.rs:321` and `src/mcp/protocol.rs:141` preserve dispatch and input schema.
- `src/mcp/tools/messaging.rs:1918` consumes explicit paths in send_file_with_hook_overrides. It applies the outbound check and `OutboundGate::check_file_send` at `src/gate.rs:327`, then reads the file. Canonicalized inbox descendants remain permitted. No changed filename parser, public Rust signature, dependency version, or serialized field was found.
- `src/mcp/server.rs:588` awaits requests inside the selected input branch. This change adds no request cancellation handling. At the public async function boundary, cancellation during exclusive open or write can leave an unreturned partial file. The author explicitly excludes cancellation cleanup and power-loss durability from this fix.

## Prepared independent probe

`.openrig/audit-01-probe/src/helper.rs` is extracted verbatim from this candidate, with its SHA-256 recorded in source-proof.json. The standalone Cargo project pins Tokio 1.53.1 and Camino 1.2.6 to candidate lockfile versions. It has no product edits and no network fixtures.

The probe checks 32 concurrent helper calls against an existing file, directory, live symlink, and dangling symlink. A separate child process limits file size to 8 bytes and ignores SIGXFSZ. A raw Tokio control distinguishes write_all completion from flush failure; the exact helper then attempts a 32-byte save, must report EFBIG, remove the new partial destination, preserve the occupied file, and allow a later 4-byte save. The parent retains its original process limit. This is helper-level evidence only; it does not replace verification's full download_attachment HTTP path.

Checker granted the slot at 00:17Z. Ran `CARGO_BUILD_JOBS=2 cargo build --offline --manifest-path .openrig/audit-01-probe/Cargo.toml`, exit 0. Build log is `.openrig/audit-01-probe/build.log`. Its default target directory is inside this clone's disposable probe. No shared target was used. Checked the extracted helper against `git show 61c1567a32fc862ffda7104dcf7361175dcf10b1:src/mcp/tools/messaging.rs` byte-for-byte and verified its recorded hash. All probe dependency versions also occur in the candidate lockfile.

Ran `python3 .openrig/audit-01-probe/run.py`, exit 0. Both child processes exited 0. Results and preserved fixture paths are in `.openrig/audit-01-probe/results.json`.

Observed output:

```text
PASS: 32 concurrent saves have unique paths and exact bytes; prior file, directory, live and dangling symlinks preserved
CONTROL: write_all returned Ok; flush returned EFBIG; partial file contains 8 bytes
PASS: post-open EFBIG propagates, partial file removed, prior bytes preserved, later write succeeds
```

This failure is an actual post-open OS write failure surfaced by flush, not a filename/create error. The parent process limits remained unchanged. No sandbox escalation or production service was needed. Build and child processes have exited. The slot is released to checker.

Checker separately reported that verification independently passed all five exact-candidate focused HTTP-path tests. That is peer-supplied evidence; it is not claimed as my own run. The Prove It Works principle led to executing the exact helper and checking its results before issuing this scoped pass.

## Residual boundaries

This review does not establish crash durability, atomic visibility to directory scanners, cancellation cleanup, or safety against an actor who can rename or replace inbox entries while the process writes. Cleanup uses a pathname after dropping the handle; concurrent local pathname substitution is outside the reviewed exclusive-creation guarantee. Cleanup failure is ignored, leaving an unreturned partial file that later exclusive saves skip. Such a file remains available to a caller that independently discovers its path.

The numeric retry search has no bound and scans occupied prefixes. Filename length can exceed the OS component limit when a prefix is appended. These are capacity and edge-input limitations, not observed clobbering defects. Download memory bounds/deadlines are unchanged and belong to later backlog work. External consumers were not inventoried. No production services, credential reads, permission settings, shared targets, pushes, publication, or merges were used.

Prove It Works selected exact source extraction and an executable failure probe rather than accepting the author's summary. The no-comments workflow was applied as a local inspection only under the explicit no-new-agents and no-product-edits rules; no new product comments were introduced by this candidate.
