# Selected-job CI waits (informational, opt-in)

This adapter reports **selected CI job finished**, not a whole workflow finished,
required checks green, review approved, or merge ready. Branch-protection policy
and whether the caller is a PR author/reviewer are not determined here. Existing
MCP tool access authorizes this seat's explicit request, not a broadcast.

## Protocol and identity

`ci_wait_selected_job` takes a fresh canonical non-nil UUID `request_id`, positive
`pull`, `run`, and `job` IDs. Use the native API run ID, not a UI run index
when those differ. One configured Forgejo repository is in scope.
Registration reads the current open PR, native run and jobs, then rechecks the PR.
It records the initial native job status separately from wait state; idempotent
replies label it `registered_status`, not a fresh status claim.
It verifies the run's PR payload head/base, not `run.commit_sha` (a target workflow
may execute base-side source). The selected job must have a nonzero native
`task_id`. That task identity is the attempt pin; no workflow run-attempt counter
is invented. Unselected jobs may still have task zero.

Delivered content and metadata identify the validated configured HTTPS origin/repository
(no credentials/query/fragment) and canonical explicit wait UUID, not just an
internal replay digest. The label is configuration attribution, not a claim of
published-source or deployed-service qualification.

The wait belongs to this prepared Dione **seat/process/state directory**. It uses
the existing resident inbox and follows that seat's current bound thread across
rebind/molt, as the existing platform bridges do. It is NOT a frozen registration
thread capability. There is no arbitrary recipient argument. Never activate this
state directory under a different principal or copy its wait state to another
seat.

A repeated request ID with the same selection returns its existing pins/state;
reusing it for a different selection refuses. An already-terminal new registration
uses another fresh observation and may admit one event for that explicit new wait.
Same-head reruns require a new wait: a later task, head, or base stales the old wait.
Changed/closed/unbound PR evidence also stales it. API errors refuse the current
observation without treating missing evidence as success. These are bounded HTTP
snapshots, not an atomic Forgejo transaction or a guarantee that nothing changes
after the final read. The PR base pin is current PR metadata, not proof of which merged base CI executed
against; commit/start timestamps do not establish that. No gate or permission
depends on the notification.

`ci_withdraw_wait` takes `request_id`. It serializes against observation/admission
and cancels pending work only. Already admitted or uncertain work returns
`too_late_or_unknown`; it cannot retract an inbox event. Withdrawn and stale waits
never automatically re-wait. No author/reviewer auto-subscription is implemented.

## Trigger, persistence, and limits

`POST /forgejo/ci` accepts the native `X-Forgejo-Signature` SHA-256 HMAC over the
unchanged raw body and `X-Forgejo-Event-Type` action_run_success,
action_run_failure, or action_run_recover. Payload run ID is a hint to find existing
waits; payload outcomes, recipients, repository fields, and URLs grant no authority.
Only fixed-origin, fixed-repository API refetches supply current observations.
Those bounded API responses include full PR/run JSON in memory (including the
run event payload); only validated pins/status/state are retained or delivered.
Descriptions, raw response bodies, credentials, and payload URLs are not logged
or forwarded.
The endpoint accepts at most 64 KiB, each API response at most 1 MiB, and each API
request has a ten-second timeout and no redirects. One observation uses four GETs.
Registration uses two observations. Each owned operation has a shared thirty-second
HTTP-observation budget across its batch; expiry refuses remaining observations.
This is not an exact wall-clock guarantee for filesystem/inbox completion. At most eight accepted operations wait/run;
Each observation/admission is serialized, but a hint batch releases the registry
on error and reacquires it before the next wait. Withdrawals or other hints may
interleave there; continuation rechecks the retained state before acting. One hint
examines at most 128 retained wait records.
Each external GET emits debug-level closed operation/outcome/elapsed metadata,
including failures and cancelled observations; raw token/URL/body/title data are
not log fields and typed failures remain available to callers.
Large bodies and capacity failures refuse rather than strip or reinterpret data.

There is **no timer, status polling, or startup network sweep**. A run-completion
hint may notice a selected job later than the instant that job finishes. Lost
hooks mean delayed/missing notification until another applicable hint; native
recover is a second hint for the same semantic job result, not a new wait.
Pending waits survive restart, but there is no autonomous restart scan or retry.

The private `ci-selected-waits.json` and exclusive lock share the host state-dir.
At most 128 request IDs (including completed/withdrawn/stale tombstones) are
retained. Capacity exhaustion requires an explicit operator retention decision;
this unit does not delete evidence or automatically recycle request keys. The
fixed-source scope is stored and checked on reload. Request IDs, SHA pins, and
native positive numeric IDs validate on construction and restore.

Under Oh My Pi, a notice is settled once it is written to the session, because
the extension doesn't acknowledge CI notices. A successful write isn't proof that
the session received it. A crash between the write and the session reading it can
lose the notice.

Before admission the wait is durably marked `admission_unknown`. Existing Inbox
admission then owns durable delivery and replay suppression with a typed
`forgejo_ci` key (fixed-source scope plus explicit request ID). Only committed or
known duplicate admission advances to `committed`. Any definite `InboxError` precommit
refusal restores `pending` (without an automatic retry). An ambiguous admission outcome, crash, or lost completion
leaves unknown, which never automatically retries; a new explicit wait is a new
user decision and could duplicate an earlier uncertain notification. Storage
uncertainty freezes mutations until a restart. A write that fails before the new file is in place removes
its temporary file, and the previous file stays valid. A temporary file that a crash left behind blocks
startup of the entire Dione process, including
Discord, pending operator review, with no automatic cleanup. Accepted operations outlive caller
cancellation. A single synchronized admission seal covers the open check, permit
acquisition, and tracked spawn; sealing rejects later commands before any source,
store, or Inbox effects. Listener termination seals and signals ingress cancellation
before draining the finite already-accepted set. Tracker closure alone is not an
admission boundary.

## Activation remains separate

Omit the optional `[ci]` TOML table to leave CI tools, listener, and CI store
inactive, even if CI secret environment variables are present. Static settings
are validated through the normal configuration parser and applied at startup;
adding/changing/removing the table requires a restart, not a hot reload.

```toml
[ci]
source_url = "https://forgejo.example/" # HTTPS origin only; no userinfo/path/query.
repository = "owner/repository"       # One literal owner/repository.
listen_addr = "127.0.0.1:3981"         # Default; explicit exposure needs review.
```

The source/repository/listener are not environment overrides. `DIONE_CI_URL`,
`DIONE_CI_REPOSITORY`, and `DIONE_CI_LISTEN_ADDR` do not enable or configure CI.
Only credentials remain in protected environment values (never reports/arguments):

- `DIONE_CI_READ_TOKEN`: credential restricted to needed PR/action reads.
- `DIONE_CI_WEBHOOK_SECRET`: independent random webhook secret, at least 32 bytes.

Configured CI uses the same prepared resident host boundary as other platforms.
In `--mode oh-my-pi`, CI also requires `--resident-control-socket <path>` for
the private saved-session control channel. CI-only startup refuses to proceed
without it, independently of whether Teams or Slack are enabled.

That option alone delivers nothing: the Oh My Pi host has to connect to the
socket too. Load the bundled extension and set both variables in the **Oh My Pi
host environment**:

- `DIONE_RESIDENT_CONTROL_SOCKET`: the same absolute path as the option.
- `DIONE_RESIDENT_SESSION_STORAGE=file`: only if Oh My Pi really stores its
  sessions as local files. The main session must already be saved.

[Saved-session delivery](../extensions/oh-my-pi/README.md#saved-session-teams-delivery)
describes both. CI needs no Teams credentials or Teams listener.

Any non-loopback listener activation requires explicit reviewed exposure and
normal service/network controls. TOML does not accept CI credential fields.

A suitably equipped human/admin must choose the seat/state-dir, configure secret
provisioning and read access, expose the authenticated endpoint, register the
native action hooks, deploy the reviewed bytes, and perform a bounded smoke check
with a deliberately opted-in test job. None is activated by this patch. Exact
remaining asks should be consolidated at lacuna/docs#137 with the existing
`trundle/needs-decision` convention, not fragmented pings. Disable by removing CI
enablement and restarting through the normal operator path; preserve state.

The existing PR-history notifier, review gates, release flow, and required-check policy
remain separate components and owners.

## Failure and availability limits

A failed second registration observation leaves the newly persisted wait pending;
the error is returned, not silently accepted as a completion. A later genuine hint
may observe it; there is no automatic observation retry. An idempotent registration
retry reports the retained state, not a fresh observation. An operator can withdraw
that pending wait and explicitly select a new wait if desired.

Per-wait observation or known admission failures do not prevent other pending waits
from being examined in the same hint's remaining observation budget. An unhealthy
registry still stops mutation globally. The 30-second observation budget begins
after the serialization lock is acquired: eight accepted operations can therefore
consume roughly four minutes of observation time on shutdown. Storage and Inbox
operations have no hard wall-clock bound. On cancellation the listener waits at most five seconds for axum's connection
drain. This bounds our join only: axum's detached request tasks may retain sockets
and runtime state until they finish or the process's Tokio runtime is dropped.
This is not per-connection release evidence. Accepted Bridge-owned work is sealed
and drained separately.

Signed hook replay is not an outcome authority and cannot duplicate an admitted wait,
but can consume bounded observation slots and cause Busy responses. This endpoint
does not claim replay-resistant availability: deploy it behind the operator's normal
network access and rate controls. No hook replay cache or automatic re-wait is used.
