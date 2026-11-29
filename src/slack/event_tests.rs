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
        allowed_channels: ["C1".parse().unwrap(), "CFREE".parse().unwrap()].into(),
        free_response_channels: ["CFREE".parse().unwrap()].into(),
        allowed_users: ["UALLOWED".parse().unwrap()].into(),
        admins: ["UADMIN".parse().unwrap()].into(),
        direct_message_user: Some("UALLOWED".parse().unwrap()),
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
    let mut moved = policy();
    moved.direct_message_user = Some("UADMIN".parse().unwrap());
    assert!(!moved.admits_destination(&dm));
    assert!(moved.admits_destination(&mention));
}

#[test]
fn only_the_direct_message_user_is_admitted_in_dms() {
    assert_eq!(run(direct("UADMIN")), Err(Skip::UnknownSender));
    assert!(run(mention("UADMIN", "C1")).unwrap().is_admin);
    let mut none = policy();
    none.direct_message_user = None;
    assert_eq!(
        classify(&installation(), &none, &callback(direct("UALLOWED"))),
        Err(Skip::UnknownSender)
    );
}

fn plain(user: &str, channel: &str, text: &str) -> Value {
    json!({"type":"message","channel_type":"channel","user":user,"text":text,"ts":"1700000002.000300","channel":channel})
}

#[test]
fn free_response_channels_admit_unmentioned_messages_and_mention_only_channels_do_not() {
    let admitted = run(plain("UALLOWED", "CFREE", "hi")).unwrap();
    assert_eq!(admitted.channel_id.as_str(), "CFREE");
    assert_eq!(admitted.revision, SlackRevision::Posted);
    assert_eq!(admitted.text, "hi");
    assert_eq!(run(plain("UALLOWED", "C1", "hi")), Err(Skip::NotDirected));
    assert_eq!(
        run(plain("USTRANGER", "CFREE", "hi")),
        Err(Skip::UnknownSender)
    );
    let mut bot = plain("UALLOWED", "CFREE", "hi");
    bot["bot_id"] = json!("B1");
    assert_eq!(run(bot), Err(Skip::BotMessage));
    assert_eq!(run(plain("UBOT", "CFREE", "hi")), Err(Skip::OwnMessage));

    let edit = run(json!({
        "type":"message","subtype":"message_changed","channel":"CFREE","channel_type":"channel",
        "message":{"user":"UALLOWED","text":"hi again","ts":"1.1","edited":{"ts":"2.2"}},
        "previous_message":{"user":"UALLOWED","text":"hi","ts":"1.1"}
    }))
    .unwrap();
    assert_eq!(
        edit.revision,
        SlackRevision::Edited {
            edited_ts: "2.2".parse().unwrap()
        }
    );
    let deleted = run(json!({
        "type":"message","subtype":"message_deleted","channel":"CFREE","channel_type":"channel",
        "deleted_ts":"1.1","previous_message":{"user":"UALLOWED","text":"hi","ts":"1.1"}
    }))
    .unwrap();
    assert_eq!(deleted.revision, SlackRevision::Deleted);
}

#[test]
fn a_mention_in_a_free_response_channel_is_admitted_once() {
    let text = "<@UBOT> hello";
    let mut app_mention = mention("UALLOWED", "CFREE");
    app_mention["ts"] = json!("1700000002.000300");
    let admitted: Vec<_> = [app_mention, plain("UALLOWED", "CFREE", text)]
        .into_iter()
        .filter_map(|event| run(event).ok())
        .collect();
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].text, text);
    assert_eq!(
        run(mention("UALLOWED", "CFREE")),
        Err(Skip::DuplicateMention)
    );
}
