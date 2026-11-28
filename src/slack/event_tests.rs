use super::*;
use serde_json::{Value, json};

fn installation() -> SlackInstallation {
    SlackInstallation {
        team_id: "T1".parse().unwrap(),
        bot_user_id: "UBOT".parse().unwrap(),
    }
}

fn policy() -> SlackPolicy {
    SlackPolicy {
        allowed_channels: ["C1".parse().unwrap()].into(),
        allowed_users: ["UALLOWED".parse().unwrap()].into(),
        admins: ["UADMIN".parse().unwrap()].into(),
    }
}

fn callback(event: Value) -> EventCallback {
    serde_json::from_value(json!({
        "type": "event_callback",
        "team_id": "T1",
        "event_id": "Ev1",
        "event": event,
    }))
    .unwrap()
}

fn mention(user: &str, channel: &str) -> Value {
    json!({"type":"app_mention","user":user,"text":"<@UBOT> hello","ts":"1700000000.000100","channel":channel,"event_ts":"1700000000.000100"})
}

fn direct(user: &str) -> Value {
    json!({"type":"message","channel_type":"im","user":user,"text":"hi","ts":"1700000001.000200","channel":"D1"})
}

fn run(event: Value) -> Result<SlackMessage, Skip> {
    classify(&installation(), &policy(), &callback(event))
}

#[test]
fn allowed_mention_and_dm_are_admitted_with_their_thread_root() {
    let admitted = run(mention("UALLOWED", "C1")).unwrap();
    assert_eq!(
        admitted,
        SlackMessage {
            team_id: "T1".parse().unwrap(),
            channel_id: "C1".parse().unwrap(),
            user_id: "UALLOWED".parse().unwrap(),
            surface: SlackSurface::Mention,
            message_ts: "1700000000.000100".parse().unwrap(),
            thread_ts: "1700000000.000100".parse().unwrap(),
            revision: SlackRevision::Posted,
            text: "<@UBOT> hello".into(),
            is_admin: false,
        }
    );
    let mut threaded = mention("UADMIN", "C1");
    threaded["thread_ts"] = json!("1600000000.000001");
    let admitted = run(threaded).unwrap();
    assert_eq!(admitted.thread_ts.as_str(), "1600000000.000001");
    assert!(admitted.is_admin);

    let dm = run(direct("UALLOWED")).unwrap();
    assert_eq!(dm.surface, SlackSurface::DirectMessage);
    assert_eq!(dm.channel_id.as_str(), "D1");
    assert_eq!(dm.thread_ts.as_str(), "1700000001.000200");
}

#[test]
fn unknown_senders_channels_workspaces_and_bots_are_denied() {
    assert_eq!(run(mention("USTRANGER", "C1")), Err(Skip::UnknownSender));
    assert_eq!(run(direct("USTRANGER")), Err(Skip::UnknownSender));
    assert_eq!(run(mention("UALLOWED", "C2")), Err(Skip::UnlistedChannel));
    assert_eq!(run(mention("UBOT", "C1")), Err(Skip::OwnMessage));
    let mut bot = direct("UALLOWED");
    bot["bot_id"] = json!("B1");
    assert_eq!(run(bot), Err(Skip::BotMessage));
    let mut external = mention("UALLOWED", "C1");
    external["user_team"] = json!("T2");
    assert_eq!(run(external), Err(Skip::ExternalSender));
    let mut source = direct("UALLOWED");
    source["source_team"] = json!("T2");
    assert_eq!(run(source), Err(Skip::ExternalSender));

    let mut other = callback(mention("UALLOWED", "C1"));
    other.team_id = "T2".into();
    assert_eq!(
        classify(&installation(), &policy(), &other),
        Err(Skip::OtherWorkspace)
    );
    let mut shared = callback(mention("UALLOWED", "C1"));
    shared.is_ext_shared_channel = Some(true);
    assert_eq!(
        classify(&installation(), &policy(), &shared),
        Err(Skip::SharedChannel)
    );
    let mut same_team = mention("UALLOWED", "C1");
    same_team["user_team"] = json!("T1");
    assert!(run(same_team).is_ok());
}

#[test]
fn plain_channel_messages_and_dm_mentions_do_not_double_admit() {
    let mut plain = direct("UALLOWED");
    plain["channel_type"] = json!("channel");
    plain["channel"] = json!("C1");
    assert_eq!(run(plain), Err(Skip::NotDirected));
    let mut dm_mention = mention("UALLOWED", "D1");
    dm_mention["channel_type"] = json!("im");
    assert_eq!(run(dm_mention), Err(Skip::Unsupported));
    assert_eq!(
        run(json!({"type":"reaction_added","user":"UALLOWED","channel":"C1"})),
        Err(Skip::Unsupported)
    );
}

#[test]
fn edits_and_deletes_carry_their_own_revision() {
    let edit = run(json!({
        "type":"message","subtype":"message_changed","channel":"C1","channel_type":"channel",
        "message":{"user":"UALLOWED","text":"<@UBOT> hello again","ts":"1700000000.000100","edited":{"user":"UALLOWED","ts":"1700000005.000000"}},
        "previous_message":{"user":"UALLOWED","text":"<@UBOT> hello","ts":"1700000000.000100"}
    }))
    .unwrap();
    assert_eq!(
        edit.revision,
        SlackRevision::Edited {
            edited_ts: "1700000005.000000".parse().unwrap()
        }
    );
    assert_eq!(edit.text, "<@UBOT> hello again");
    assert_ne!(edit.key(), run(mention("UALLOWED", "C1")).unwrap().key());

    let unfurl = run(json!({
        "type":"message","subtype":"message_changed","channel":"D1","channel_type":"im",
        "message":{"user":"UALLOWED","text":"hi","ts":"1700000001.000200"}
    }));
    assert_eq!(unfurl, Err(Skip::NotEdited));
    let unrelated = run(json!({
        "type":"message","subtype":"message_changed","channel":"C1","channel_type":"channel",
        "message":{"user":"UALLOWED","text":"chatter","ts":"1.1","edited":{"ts":"2.2"}},
        "previous_message":{"user":"UALLOWED","text":"chatter","ts":"1.1"}
    }));
    assert_eq!(unrelated, Err(Skip::NotDirected));

    let deleted = run(json!({
        "type":"message","subtype":"message_deleted","channel":"D1","channel_type":"im",
        "deleted_ts":"1700000001.000200",
        "previous_message":{"user":"UALLOWED","text":"hi","ts":"1700000001.000200"}
    }))
    .unwrap();
    assert_eq!(deleted.revision, SlackRevision::Deleted);
    assert_eq!(deleted.text, "");
    assert_eq!(deleted.message_ts.as_str(), "1700000001.000200");
    let stranger_delete = run(json!({
        "type":"message","subtype":"message_deleted","channel":"D1","channel_type":"im",
        "deleted_ts":"1.1","previous_message":{"user":"USTRANGER","text":"hi","ts":"1.1"}
    }));
    assert_eq!(stranger_delete, Err(Skip::UnknownSender));
}

#[test]
fn malformed_and_oversize_events_are_skipped() {
    let mut missing = mention("UALLOWED", "C1");
    missing.as_object_mut().unwrap().remove("ts");
    assert_eq!(run(missing), Err(Skip::Malformed));
    let mut float = mention("UALLOWED", "C1");
    float["ts"] = json!("1.7e9");
    assert_eq!(run(float), Err(Skip::Malformed));
    let mut large = direct("UALLOWED");
    large["text"] = json!("x".repeat(262_145));
    assert_eq!(run(large), Err(Skip::Oversize));
}

#[test]
fn destinations_are_rechecked_against_current_policy() {
    let mention = run(mention("UALLOWED", "C1")).unwrap().destination();
    let dm = run(direct("UALLOWED")).unwrap().destination();
    assert!(policy().admits_destination(&mention));
    assert!(policy().admits_destination(&dm));
    let mut revoked = policy();
    revoked.allowed_channels.clear();
    assert!(!revoked.admits_destination(&mention));
    assert!(revoked.admits_destination(&dm));
    revoked.allowed_users.clear();
    assert!(!revoked.admits_destination(&dm));
}
