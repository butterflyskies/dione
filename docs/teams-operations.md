# Microsoft Teams runtime attachment

Dione enables the Teams resident transport only when `TEAMS_APP_ID` is set.
Teams shares the existing Codex queue, exact thread binding, resident-control
surface, and process cancellation with Discord; it does not create a second
resident.

## Required configuration

Set these non-secret values in the service environment:

- `TEAMS_APP_ID` — the Dione-specific Azure Bot application ID.
- `TEAMS_TENANT_ID` — its single Entra tenant.
- `TEAMS_ALLOWED_CONVERSATION_ID` — the one exact Teams conversation accepted
  for resident delivery and correlated replies.
- `TEAMS_ALLOWED_SERVICE_HOST` — the exact Bot Connector service host allowed
  to receive correlated replies.
- `TEAMS_LISTEN_ADDR` — optional local HTTP listen address; defaults to
  `127.0.0.1:3978`.

The public Azure Bot messaging endpoint must terminate trusted HTTPS and proxy
only `/api/messages` to that local listener. Keep the listener on loopback when
the TLS proxy runs on the same host.

Do not reuse another bot's identity or credential. Removing `TEAMS_APP_ID`
disables Teams without disabling Discord.

## Client-secret sources

Exactly one client-secret source may be present when Teams is enabled:

1. `TEAMS_CLIENT_SECRET` preserves the direct environment contract used by
   bounded development and proof launchers.
2. A systemd credential named `teams-client-secret` is the normal-service
   source. systemd supplies its private runtime directory through
   `CREDENTIALS_DIRECTORY`; Dione reads the fixed credential filename from
   there without placing the secret in the unit or process environment.

Dione rejects a missing, empty, non-UTF-8, NUL-containing, non-regular, or
larger-than-16-KiB credential. It also rejects ambiguous configuration when the
direct environment value and systemd credential are both present. Errors never
include credential contents.

A user-service drop-in can attach an encrypted credential without changing the
base unit:

```ini
[Service]
Environment=TEAMS_APP_ID=<dione-bot-application-id>
Environment=TEAMS_TENANT_ID=<single-tenant-id>
Environment=TEAMS_ALLOWED_CONVERSATION_ID=<exact-conversation-id>
Environment=TEAMS_ALLOWED_SERVICE_HOST=<connector-service-host>
Environment=TEAMS_LISTEN_ADDR=127.0.0.1:3978
LoadCredentialEncrypted=teams-client-secret:/path/to/teams-client-secret.cred
```

Credential creation, rotation, and revocation remain operator actions. Never
commit the plaintext or encrypted credential artifact to this repository.

## Startup and rollback checks

Before directing Microsoft traffic to a new service revision, verify all of the
following from that exact binary and unit definition:

- Discord reaches gateway ready and resident control binds the intended socket.
- The Codex queue reports the intended exact live thread and sole primary
  consumer.
- Teams logs its loopback listener as bound.
- The public proxy targets only that listener and has an explicit removal or
  disable command.

If any check fails, remove the Teams drop-in and public proxy mapping, restore
the prior binary/unit definition, reload the service manager, and verify the
Discord resident and exact thread before attempting another activation.
