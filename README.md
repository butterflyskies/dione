# Dione audit 21a — checkout line endings and WSL guidance

Exact candidate `ec139f2ac449340af63919764d18d2ccd64235a3` on main `68e6da5efbbb59546abb5acd682ba6fa13a44350`. This independent PR changes only `.gitattributes` and README. Item 21b will address formatter/CI alignment separately.

- [Actual fresh `core.autocrlf=true` checkout command and exit records](author/checkout-proof/commands.json), [fixture list](author/checkout-proof/fixture-list.log), [script list](author/checkout-proof/script-list.log), [plain format output](author/checkout-proof/plain-fmt-check.log), and [author report](author/report.txt).
- [Known baseline `cargo xfmt --check` failure output](author/checkout-proof/xfmt-check.log), retained without claiming success; unchanged `src/coordination.rs` is its cause.
- [Independent reviewer verdict](reviewer/verdict.md) and [numbered raw review output](reviewer/00.log).
- [Checker exact-SHA verification output](checker/item21a-final-verify.json), [verification source](checker/item21a-final-verify.py), and [combined construct verdict](checker/item21a-ec139f2-final-verdict.txt).

No compiled or package check was run for this two-file documentation/attributes change. `just` was unavailable, and no actual CI run is claimed. Empty captured logs are paired with command/exit records; they are not summaries. Human review is pending and this PR must not be merged. [Manifest](manifest.json) records original and published hashes and path-only redactions.
