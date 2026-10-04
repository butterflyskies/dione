#!/bin/sh
{
    date -u
    git rev-parse HEAD
    rustc --version
    cargo --version
    cargo nextest --version
    printf '%s\n' 'CARGO_BUILD_JOBS=2; own default targets; DIONE_LIVE_TEST_THREAD_ID unset; live app-server probe excluded; ignored Discord smoke test not enabled.'
} > .openrig/audit-02-final-run-environment.log
sh -x .openrig/audit-02-final-checks.sh > .openrig/audit-02-final-commands.log 2>&1
verification_status=$?
printf '%s\n' "$verification_status" > .openrig/audit-02-final-exit.txt
date -u >> .openrig/audit-02-final-run-environment.log
rig send dev-worker2@dione-refactoring "Final c3f11f4 verification process finished with exit $verification_status. Inspect final stage/raw logs, verify package provenance, release lane after all processes exit, refresh allowlisted evidence and hand off exact SHA/base."
exit "$verification_status"
