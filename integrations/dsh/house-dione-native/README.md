# house-dione-native

DSH plugin for one durable resident agent to consume Dione's fenced logical
queue directly. The plugin spawns the pinned Dione binary in `--mode dsh` with
the `dsh-plugin` authority profile, persists its renewal secret before first
registration, and owns one serial lease/model/settlement lane.

The plugin never becomes primary by registration. An operator must perform the
transactional handoff separately. Parser failures enter sticky Dione
quarantine; published redelivery skips the model and acknowledges the existing
canonical publication.

Example DSH profile fragment:

```yaml
- insert:
    - id: house-dione-native
      name: file:///srv/janus-seat/plugins/house-dione-native/index.mjs
      config:
        sessionId: janus-durable
        logicalConsumer: janus-dsh
        secretPath: /srv/janus-seat/state/dione-native/renewal-secret
        dioneCommand: /srv/janus-seat/bin/dione
        dioneStateDir: /srv/janus-seat/state/dione
        evidenceRoot: /srv/janus-seat/state/dione-native/private-evidence
```

Install this directory byte-for-byte and pin the Dione binary to the reviewed
commit recorded by the adoption receipt. Do not copy a live secret or queue.
