use dione::codex::domain::{
    NativeInbox, PrivateEvidencePointer, RuntimeConsumerId, migrate_legacy_inbox,
};
use serde_json::{Value, json};

const POPULATED_LEGACY: &[u8] = include_bytes!("fixtures/codex-inbox/legacy-populated.json");
const EXPECTED_NATIVE: &[u8] = include_bytes!("fixtures/codex-inbox/native-expected.json");

#[test]
fn current_decoder_migration_preserves_full_populated_legacy_state() {
    let migrated = migrate_legacy_inbox(POPULATED_LEGACY).unwrap();
    let expected: Value = serde_json::from_slice(EXPECTED_NATIVE).unwrap();
    assert_eq!(serde_json::to_value(&migrated).unwrap(), expected);
    assert_eq!(migrated.schema_version(), 2);
    assert!(migrated.logical_consumers().is_empty());
    assert!(migrated.generations().is_empty());
    assert_eq!(
        migrated.legacy_primary_consumer().unwrap().as_str(),
        "codex-consumer-7"
    );
    let metadata = migrated.legacy_metadata();
    assert_eq!(
        (
            metadata.next_id,
            metadata.next_lease_generation,
            metadata.next_consumer_generation
        ),
        (2, 12, 8)
    );
    assert_eq!(metadata.consumers.len(), 1);
    assert_eq!(metadata.processed_message_ids, [json!("9001")]);
    assert_eq!(migrated.events().len(), 2);
    assert_eq!(
        serde_json::to_value(migrated.events()[0].id).unwrap(),
        json!(0)
    );
    assert!(migrated.events()[0].legacy_lease.is_none());
    assert_eq!(migrated.events()[1].discord_message_id, Some(json!("9003")));
    assert_eq!(
        migrated.events()[1].live_thread_id,
        Some(json!("thread-live"))
    );
    let lease = migrated.events()[1].legacy_lease.as_ref().unwrap();
    assert_eq!(lease["token"], "legacy-token");
    assert_eq!(lease["consumer_id"], "codex-consumer-7");
    assert_eq!(lease["expires_at"], "2026-09-01T00:02:00Z");
}

#[test]
fn populated_conversion_roundtrips_without_claiming_durable_cutover() {
    let candidate = migrate_legacy_inbox(POPULATED_LEGACY).unwrap();
    let reloaded: NativeInbox =
        serde_json::from_value(serde_json::to_value(&candidate).unwrap()).unwrap();
    assert!(reloaded == candidate);
}

#[test]
fn malformed_nested_lease_and_coordinates_follow_current_decoder() {
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["entries"][1]["lease"]["expires_at"] = json!("not-a-time");
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["entries"][1]["live_thread_id"] = json!("contains spaces");
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["entries"][1]["discord_message_id"] = json!("0");
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
}

#[test]
fn unknown_legacy_authority_fields_fail_closed_before_typed_decode() {
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["authority"] = json!("primary");
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["consumers"][0]["logical_consumer"] = json!("invented");
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
    let mut source: Value = serde_json::from_slice(POPULATED_LEGACY).unwrap();
    source["entries"][1]["lease"]["primary"] = json!(true);
    assert!(migrate_legacy_inbox(&serde_json::to_vec(&source).unwrap()).is_err());
}

#[test]
fn private_evidence_pointer_is_an_opaque_private_coordinate() {
    assert!(PrivateEvidencePointer::parse(&format!("private-evidence:{}", "a".repeat(64))).is_ok());
    for invalid in [
        "raw terminal output",
        "https://example.com/evidence",
        "private-evidence:../../secret",
        "private-evidence:\n",
    ] {
        assert!(PrivateEvidencePointer::parse(invalid).is_err());
    }
}

fn populated_native() -> Value {
    json!({
      "schema_version":2,
      "logical_consumers":[
        {"name":"active","renewal_secret_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","lifecycle":{"state":"active","current_generation":"g-active"}},
        {"name":"quarantined","renewal_secret_hash":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","lifecycle":{"state":"quarantined","current_generation":null,"quarantine":{"event_id":0,"observed_generation_id":"g-q","reason":"publication_ambiguous","evidence":{"kind":"publication_ambiguous","nonce":"nonce-0"},"session":"session-1","turn":"turn-1","created_at":"2026-09-01T00:00:00Z"}}},
        {"name":"retired","renewal_secret_hash":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee","lifecycle":{"state":"retired"}}],
      "generations":[
        {"id":"g-active","logical_consumer":"active","runtime_consumer_id":"codex-consumer-1","expires_at":"2026-09-01T01:00:00Z","primary":true},
        {"id":"g-q","logical_consumer":"quarantined","runtime_consumer_id":"codex-consumer-2","expires_at":"2026-09-01T01:00:00Z","primary":false}],
      "events":[
        {"id":0,"payload":{},"discord_message_id":null,"live_thread_id":null,"assignment":{"kind":"native","logical_consumer":"quarantined","generation_id":"g-q"},"legacy_lease":null},
        {"id":1,"payload":{},"discord_message_id":null,"live_thread_id":null,"assignment":{"kind":"native","logical_consumer":"active","generation_id":"g-active"},"legacy_lease":null},
        {"id":2,"payload":{},"discord_message_id":null,"live_thread_id":null,"assignment":{"kind":"native","logical_consumer":"active","generation_id":"g-active"},"legacy_lease":null}],
      "publication_sagas":[
        {"event_id":0,"generation_id":"g-q","target_id":42,"content_hash":"1111111111111111111111111111111111111111111111111111111111111111","nonce":"nonce-0","started_at":"2026-09-01T00:00:00Z","session":"session-1","turn":"turn-1","attempts_started":2,"publication":{"state":"ambiguous"}},
        {"event_id":1,"generation_id":"g-active","target_id":42,"content_hash":"2222222222222222222222222222222222222222222222222222222222222222","nonce":"nonce-1","started_at":"2026-09-01T00:00:00Z","session":"session-1","turn":"turn-1","attempts_started":1,"publication":{"state":"intent","active_attempt":1,"attempt_expires_at":"2026-09-01T00:02:00Z"}},
        {"event_id":2,"generation_id":"g-active","target_id":42,"content_hash":"3333333333333333333333333333333333333333333333333333333333333333","nonce":"nonce-2","started_at":"2026-09-01T00:00:00Z","session":"session-1","turn":"turn-1","attempts_started":1,"publication":{"state":"published","message_id":99}}],
      "legacy_primary_consumer":null,
      "legacy_metadata":{"next_id":3,"next_lease_generation":0,"next_consumer_generation":0,"live_thread_id":null,"consumers":[],"processed_message_ids":[]}
    })
}

#[test]
fn populated_native_graph_roundtrips_all_states() {
    let parsed: NativeInbox = serde_json::from_value(populated_native()).unwrap();
    assert!(serde_json::from_value::<NativeInbox>(serde_json::to_value(parsed).unwrap()).is_ok());
}

#[test]
fn illegal_graphs_and_zero_snowflakes_fail_closed() {
    let base = populated_native();
    let mut bad = base.clone();
    bad["logical_consumers"][1]["name"] = json!("active");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["generations"][1]["id"] = json!("g-active");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["generations"][0]["logical_consumer"] = json!("missing");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["generations"][1]["primary"] = json!(true);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["logical_consumers"][0]["lifecycle"]["current_generation"] = json!("g-q");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["logical_consumers"][0]["lifecycle"]["state"] = json!("quarantined");
    bad["logical_consumers"][0]["lifecycle"]["quarantine"] =
        base["logical_consumers"][1]["lifecycle"]["quarantine"].clone();
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["events"][1]["id"] = json!(0);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["publication_sagas"][0]["event_id"] = json!(99);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["publication_sagas"][1]["event_id"] = json!(0);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["publication_sagas"][1]["target_id"] = json!(0);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base;
    bad["publication_sagas"][2]["publication"]["message_id"] = json!(0);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}

#[test]
fn publication_attempt_count_is_closed() {
    let base = populated_native();
    let mut bad = base.clone();
    bad["publication_sagas"][1]["attempts_started"] = json!(0);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base;
    bad["publication_sagas"][1]["attempts_started"] = json!(3);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}

#[test]
fn quarantine_assignment_and_publication_correlations_fail_closed() {
    let base = populated_native();
    let mut bad = base.clone();
    bad["events"][0]["assignment"] = json!({"kind":"unassigned"});
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["events"][0]["assignment"]["logical_consumer"] = json!("active");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["events"][0]["assignment"]["generation_id"] = json!("g-active");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["logical_consumers"][1]["lifecycle"]["quarantine"]["observed_generation_id"] =
        json!("missing");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["logical_consumers"][1]["lifecycle"]["current_generation"] = json!("g-active");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["publication_sagas"][0]["publication"]["state"] = json!("intent");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["logical_consumers"][1]["lifecycle"]["quarantine"]["reason"] = json!("parser_violation");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base;
    bad["publication_sagas"][1]["generation_id"] = json!("g-q");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}

#[test]
fn every_native_assignment_and_publication_saga_has_one_exact_owner() {
    let base = populated_native();
    let mut bad = base.clone();
    bad["events"][2]["assignment"]["generation_id"] = json!("missing");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["events"][2]["assignment"]["logical_consumer"] = json!("quarantined");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["events"][2]["assignment"] = json!({"kind":"unassigned"});
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base;
    bad["events"][2]["assignment"] =
        json!({"kind":"legacy_runtime_consumer","runtime_consumer_id":"codex-consumer-1"});
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}

#[test]
fn graph_identity_uniqueness_and_runtime_grammar_fail_closed() {
    assert!(RuntimeConsumerId::parse("codex.consumer.1").is_err());
    let base = populated_native();
    let mut bad = base.clone();
    bad["generations"][1]["runtime_consumer_id"] = json!("codex-consumer-1");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base.clone();
    bad["publication_sagas"][1]["nonce"] = json!("nonce-0");
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
    let mut bad = base;
    bad["publication_sagas"][1]["publication"] = json!({"state":"published","message_id":99});
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}

#[test]
fn unknown_native_schema_version_fails_closed() {
    let mut bad = populated_native();
    bad["schema_version"] = json!(3);
    assert!(serde_json::from_value::<NativeInbox>(bad).is_err());
}
