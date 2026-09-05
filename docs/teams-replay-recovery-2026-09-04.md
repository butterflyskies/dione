# Teams replay and reply-authority recovery

## Scope

This candidate prevents a retried Microsoft Teams Activity from creating a
second resident notification or a second reply authority. It also preserves an
unconsumed opaque reply handle across a Dione process restart. It does not add
general delivery persistence, change Microsoft authentication, or expose a
Connector `serviceUrl` to the resident consumer.

## Durable records

The inbox records a provider-scoped event key separately from the notification
payload. A Teams key contains the authorized tenant, bot, conversation, and
Activity identifiers. Discord snowflakes remain in their own key variant, so
equal provider-local identifiers cannot collide.

The reply-authority store records the opaque handle, the matching provider
event key, expiry, the Microsoft App ID that authenticated the original
audience, and the sealed conversation reference required for one reply. It
deliberately omits the user-authored message body. The file is
atomically replaced, synchronized to disk, and mode `0600` on Unix. Loading
rejects unsupported schemas, invalid key/reference bindings, malformed URLs,
symlink sources, and non-regular files. The store accepts at most 256 pending
records, each at most 16 KiB when serialized. Its actual read and write ceiling
is therefore derived as `256 * 16 KiB * 2`, allowing an equal amount for map
keys and JSON framing, or 8 MiB. Loading uses a bounded read and rejects growth
past that ceiling, so a FIFO cannot block startup and a corrupt file cannot
allocate without bound.

The inbox lock remains the single-process ownership boundary. The main process
opens the inbox before the reply-authority store, so two Dione processes cannot
legitimately mutate these files concurrently.

Inbox and reply-authority filesystem work is dispatched through a serialized
blocking lane per store rather than running on Tokio workers. Startup loads use
the same blocking boundary. Worker loss, join failure, and reply-store poison
are reported as typed failures; no persistence task is detached from its
caller.

## Admission and crash windows

Admission uses this order:

1. Authenticate and authorize the Activity.
2. Derive its provider-scoped event key.
3. Return success immediately if that key is already queued or acknowledged.
4. Prune only acknowledged identities whose 30-day local retention has
   elapsed, then require both retained-identity capacity and an exact live
   resident route.
5. Persist a new sealed reply authority.
6. Insert the notification and event key atomically into the durable inbox.
7. If insertion reports a race duplicate or fails, durably discard the fresh,
   unexposed authority.

The ordering gives these failure properties:

| Window | Durable result | Recovery behavior |
| --- | --- | --- |
| Before authority persistence | Nothing accepted | Connector retry may admit normally |
| After authority persistence, before queue insertion | Unexposed authority only | It cannot wake the resident or be invoked; expiry or a later write prunes it |
| Queue insertion failure | No notification; authority cleanup is attempted durably | Connector receives failure and may retry; a cleanup-write failure can leave only an unexposed authority that expiry reclaims |
| Restart before delivery | Notification and original handle survive | The original work can be leased after restart |
| Restart after delivery, before reply | Queue lease and original handle survive | No duplicate Activity can mint another handle |
| Duplicate while queued or leased | Existing records unchanged | HTTP admission succeeds without resident wake |
| Duplicate within 30 days after local acknowledgement | Processed event key remains durable | HTTP admission succeeds without resident wake |
| Retained-identity capacity exhausted | No new authority or notification | HTTP admission fails closed until an identity expires |

Acknowledged Teams event identities are retained for 30 days from Dione's local
acknowledgement time. At most 10,000 retained Teams identities may exist: this
total includes all queued or leased work regardless of age and all unexpired
acknowledged records. A distinct Activity arriving at capacity fails before
Dione creates reply authority or wakes the resident; duplicate Activities still
return success. Legacy acknowledged identities that predate the timestamped
record format receive the upgrade/load time as their conservative retention
start, and that migration is persisted immediately.

This contract bounds durable duplicate state but deliberately does not promise
suppression of a Microsoft replay arriving more than 30 days after Dione's
local acknowledgement. Such an Activity can be admitted as fresh work after
its retained identity expires. Discord keeps its pre-existing 10,000-message
dedup window; the provider namespaces remain separate.

Tests exercise queued and acknowledged duplicates across reload, equal IDs in
different providers and conversations, queue-failure cleanup, restart before
delivery, restart after delivery before reply, and duplicates before delivery,
after delivery, after reply, and after acknowledgement.

## Speech semantics

Reply authority is durably consumed before the external Microsoft send. A
successful send therefore cannot be repeated through the same handle, even if
Dione crashes before inbox acknowledgement. The intentional reliability
tradeoff is that a crash, timeout, or ambiguous network failure after durable
consumption can lose the reply. The system chooses possible lost speech over
duplicate speech.

Every reply revalidates the restored app identity, tenant, channel, URL shape,
and service host against the current policy before token acquisition or network
egress. Changing policy can therefore revoke previously admitted but unused
authority.

Reply handles retain their existing 15-minute expiry. A restart does not extend
that grant. An outage beyond the expiry can leave a queued notification whose
handle is no longer usable; this candidate does not broaden the authority
lifetime to hide that condition.

Rollback to a pre-persistence Teams binary is safe only when no Teams reply
authority is pending. Older binaries ignore the new inbox fields but cannot
resolve handles from `teams-reply-authorities.json`. Deployment and rollback
evidence must therefore show an empty Teams authority store, or preserve this
candidate until pending grants have been consumed or expired.

## Acceptance evidence

The focused acceptance set is:

- queued and acknowledged Teams IDs remain deduplicated across reload;
- provider and conversation scope prevent identifier collisions;
- duplicate admission never retains a fresh opaque handle;
- a distinct Activity at 10,000 retained Teams identities fails before reply
  authority creation or resident wake;
- only acknowledged identities older than 30 days are pruned, while queued and
  leased identities remain deduplicated;
- legacy untimestamped identities receive and persist the upgrade/load time as
  their retention start;
- the sealed authority survives restart without copying message text;
- the handle is absent after durable consumption and another reload;
- an outbound failure after consumption does not restore the handle;
- queue admission failure leaves no callable handle;
- changed policy rejects a restored reference before egress; and
- malformed or symlinked authority state fails closed;
- non-regular, oversized, over-count, or oversized-record authority state
  fails closed; and
- the 10,000-identity capacity and 30-day expiry survive reload.

This is repository evidence only. It does not supersede the earlier correlated
live Teams receipt, and it does not claim a new Microsoft-edge canary.
