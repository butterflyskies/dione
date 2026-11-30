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
        ..SlackPolicy::default()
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
    classify(&installation(), &policy(), &|_, _| false, &callback(event))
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
            bot_id: None,
            external: false,
            surface: SlackSurface::Mention,
            message_ts: "1700000000.000100".parse().unwrap(),
            thread_ts: "1700000000.000100".parse().unwrap(),
            revision: SlackRevision::Posted,
            event_ts: Some("1700000000.000100".parse().unwrap()),
            text: "<@UBOT> hello".into(),
            is_admin: false,
            sender_name: None,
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
    assert_eq!(run(direct("USTRANGER")), Err(Skip::AccessRequested));
    assert_eq!(run(mention("UALLOWED", "C2")), Err(Skip::UnlistedChannel));
    assert_eq!(run(mention("UBOT", "C1")), Err(Skip::OwnMessage));
    let mut bot = mention("UHELPER", "C1");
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
        classify(&installation(), &policy(), &|_, _| false, &other),
        Err(Skip::OtherWorkspace)
    );
    let mut shared = callback(mention("UALLOWED", "C1"));
    shared.is_ext_shared_channel = Some(true);
    assert_eq!(
        classify(&installation(), &policy(), &|_, _| false, &shared),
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
    let mut moved = policy();
    moved.direct_message_user = Some("UADMIN".parse().unwrap());
    assert!(!moved.admits_destination(&dm));
    assert!(moved.admits_destination(&mention));
}

#[test]
fn only_the_direct_message_user_is_admitted_in_dms() {
    assert_eq!(run(direct("UADMIN")), Err(Skip::AccessRequested));
    assert!(run(mention("UADMIN", "C1")).unwrap().is_admin);
    let mut none = policy();
    none.direct_message_user = None;
    assert_eq!(
        classify(
            &installation(),
            &none,
            &|_, _| false,
            &callback(direct("UALLOWED"))
        ),
        Err(Skip::AccessRequested)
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
    let mut bot = plain("UHELPER", "CFREE", "hi");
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

fn with(change: impl FnOnce(&mut SlackPolicy)) -> SlackPolicy {
    let mut policy = policy();
    change(&mut policy);
    policy
}

fn run_with(policy: &SlackPolicy, event: Value) -> Result<SlackMessage, Skip> {
    classify(&installation(), policy, &|_, _| false, &callback(event))
}

#[test]
fn ignore_from_overrides_every_list_and_revokes_replies() {
    let admitted = run(mention("UADMIN", "C1")).unwrap().destination();
    let ignoring = with(|policy| {
        policy.ignore_from = ["UADMIN".parse().unwrap(), "UALLOWED".parse().unwrap()].into();
    });
    assert_eq!(
        run_with(&ignoring, mention("UADMIN", "C1")),
        Err(Skip::IgnoredSender)
    );
    assert_eq!(
        run_with(&ignoring, plain("UALLOWED", "CFREE", "hi")),
        Err(Skip::IgnoredSender)
    );
    assert_eq!(
        run_with(&ignoring, direct("UALLOWED")),
        Err(Skip::IgnoredSender)
    );
    assert!(!ignoring.admits_destination(&admitted));
    assert!(policy().admits_destination(&admitted));
}

#[test]
fn a_channel_admits_any_workspace_member_unless_its_allow_from_names_senders() {
    let open = run(mention("USTRANGER", "C1")).unwrap();
    assert_eq!(open.user_id.as_str(), "USTRANGER");
    assert!(!open.is_admin);
    assert!(policy().admits_destination(&open.destination()));
    assert!(run(plain("USTRANGER", "CFREE", "hi")).is_ok());
    assert_eq!(run(direct("USTRANGER")), Err(Skip::AccessRequested));

    let narrowed = with(|policy| {
        policy.channel_allow_from =
            [("C1".parse().unwrap(), ["UOUTSIDER".parse().unwrap()].into())].into();
    });
    // The channel's own list admits a sender no other list names, and only
    // that sender, admins included.
    let listed = run_with(&narrowed, mention("UOUTSIDER", "C1")).unwrap();
    assert!(narrowed.admits_destination(&listed.destination()));
    for other in ["UALLOWED", "UADMIN", "USTRANGER"] {
        assert_eq!(
            run_with(&narrowed, mention(other, "C1")),
            Err(Skip::UnknownSender),
            "{other}"
        );
    }
    assert!(!narrowed.admits_destination(&open.destination()));
    assert!(run_with(&narrowed, plain("USTRANGER", "CFREE", "hi")).is_ok());
    assert_eq!(
        run_with(&narrowed, direct("UOUTSIDER")),
        Err(Skip::AccessRequested)
    );
    assert!(run_with(&narrowed, direct("UALLOWED")).is_ok());
}

fn patterns() -> SlackPolicy {
    with(|policy| {
        policy.mention_patterns = Some(regex::RegexSet::new([r"(?i)\bdione\b"]).unwrap());
    })
}

#[test]
fn a_mention_pattern_directs_an_unmentioned_channel_message() {
    let named = run_with(&patterns(), plain("UALLOWED", "C1", "Dione, status?")).unwrap();
    assert_eq!(named.surface, SlackSurface::Mention);
    assert_eq!(named.revision, SlackRevision::Posted);
    assert_eq!(named.text, "Dione, status?");
    assert_eq!(
        run(plain("UALLOWED", "C1", "Dione, status?")),
        Err(Skip::NotDirected)
    );
    assert_eq!(
        run_with(&patterns(), plain("UALLOWED", "C1", "chatter")),
        Err(Skip::NotDirected)
    );
    assert_eq!(
        run_with(&patterns(), plain("USTRANGER", "C2", "dione?")),
        Err(Skip::UnlistedChannel)
    );
    // An `@` mention that also matches arrives once, from its `app_mention`.
    let both = "<@UBOT> dione";
    let mut app_mention = mention("UALLOWED", "C1");
    app_mention["text"] = json!(both);
    let admitted: Vec<_> = [app_mention, plain("UALLOWED", "C1", both)]
        .into_iter()
        .filter_map(|event| run_with(&patterns(), event).ok())
        .collect();
    assert_eq!(admitted.len(), 1);

    let edit = run_with(
        &patterns(),
        json!({
            "type":"message","subtype":"message_changed","channel":"C1","channel_type":"channel",
            "message":{"user":"UALLOWED","text":"never mind","ts":"1.1","edited":{"ts":"2.2"}},
            "previous_message":{"user":"UALLOWED","text":"dione?","ts":"1.1"}
        }),
    )
    .unwrap();
    assert_eq!(edit.text, "never mind");
    let deleted = run_with(
        &patterns(),
        json!({
            "type":"message","subtype":"message_deleted","channel":"C1","channel_type":"channel",
            "deleted_ts":"1.1","previous_message":{"user":"UALLOWED","text":"dione?","ts":"1.1"}
        }),
    )
    .unwrap();
    assert_eq!(deleted.revision, SlackRevision::Deleted);
}

#[test]
fn external_users_admit_listed_slack_connect_traffic_only_when_allowed() {
    let external = with(|policy| policy.external_users = SlackExternalUsers::AllowListed);
    let mut shared = callback(mention("UALLOWED", "C1"));
    shared.is_ext_shared_channel = Some(true);
    assert_eq!(
        classify(&installation(), &policy(), &|_, _| false, &shared),
        Err(Skip::SharedChannel)
    );
    assert!(classify(&installation(), &external, &|_, _| false, &shared).is_ok());
    let mut guest = mention("UALLOWED", "C1");
    guest["user_team"] = json!("T2");
    assert_eq!(run(guest.clone()), Err(Skip::ExternalSender));
    assert!(run_with(&external, guest).is_ok());
    let mut stranger = mention("USTRANGER", "C1");
    stranger["user_team"] = json!("T2");
    assert_eq!(run_with(&external, stranger), Err(Skip::UnknownSender));
    let mut other = callback(mention("UALLOWED", "C1"));
    other.team_id = "T2".into();
    assert_eq!(
        classify(&installation(), &external, &|_, _| false, &other),
        Err(Skip::OtherWorkspace)
    );
}

#[test]
fn a_bot_is_admitted_when_its_user_id_is_listed() {
    let mut helper = plain("UHELPER", "CFREE", "build passed");
    helper["bot_id"] = json!("B1");
    assert_eq!(run(helper.clone()), Err(Skip::BotMessage));

    let listed = with(|policy| {
        policy.allowed_users.insert("UHELPER".parse().unwrap());
    });
    let admitted = run_with(&listed, helper.clone()).unwrap();
    assert_eq!(admitted.user_id.as_str(), "UHELPER");
    assert_eq!(admitted.bot_id, Some("B1".parse().unwrap()));
    assert!(!admitted.is_admin);
    assert!(listed.admits_destination(&admitted.destination()));
    assert!(!policy().admits_destination(&admitted.destination()));

    let mut legacy = helper.clone();
    legacy["subtype"] = json!("bot_message");
    assert!(run_with(&listed, legacy.clone()).is_ok());
    legacy.as_object_mut().unwrap().remove("user");
    assert_eq!(run_with(&listed, legacy), Err(Skip::BotMessage));

    // A channel's allow_from admits a bot it names, there only.
    let mut in_c1 = mention("UHELPER", "C1");
    in_c1["bot_id"] = json!("B1");
    let channel_listed = with(|policy| {
        policy.channel_allow_from =
            [("C1".parse().unwrap(), ["UHELPER".parse().unwrap()].into())].into();
    });
    assert!(run_with(&channel_listed, in_c1.clone()).is_ok());
    assert_eq!(
        run_with(&channel_listed, helper.clone()),
        Err(Skip::BotMessage)
    );
    assert_eq!(run(in_c1), Err(Skip::BotMessage));

    let mut own = helper;
    own["user"] = json!("UBOT");
    assert_eq!(run_with(&listed, own), Err(Skip::OwnMessage));
    let mut bot_dm = direct("UHELPER");
    bot_dm["bot_id"] = json!("B1");
    assert_eq!(run_with(&listed, bot_dm), Err(Skip::BotMessage));
}

#[test]
fn each_revision_is_dated_by_the_event_slack_sent() {
    let mut late = mention("UALLOWED", "C1");
    late["event_ts"] = json!("1700000003.000000");
    assert_eq!(
        run(late).unwrap().event_ts,
        Some("1700000003.000000".parse().unwrap())
    );
    let edit = run(json!({
        "type":"message","subtype":"message_changed","channel":"D1","channel_type":"im",
        "message":{"user":"UALLOWED","text":"hi","ts":"1.1","edited":{"ts":"2.2"}}
    }))
    .unwrap();
    assert_eq!(edit.event_ts, Some("2.2".parse().unwrap()));
    let deleted = json!({
        "type":"message","subtype":"message_deleted","channel":"D1","channel_type":"im",
        "deleted_ts":"1.1","previous_message":{"user":"UALLOWED","text":"hi","ts":"1.1"}
    });
    assert_eq!(run(deleted.clone()).unwrap().event_ts, None);
    let mut dated = deleted;
    dated["event_ts"] = json!("9.9");
    assert_eq!(run(dated).unwrap().event_ts, Some("9.9".parse().unwrap()));
}

#[test]
fn event_time_is_shown_in_the_configured_timezone() {
    let message = run(mention("UALLOWED", "C1")).unwrap();
    let chicago = crate::config::LoadedConfig::from_raw(
        toml::from_str("timezone = 'America/Chicago'").unwrap(),
    );
    assert_eq!(
        message.occurred_at(&chicago).to_string(),
        "2023-11-14T16:13:20.000100-06:00"
    );
    let utc = crate::config::LoadedConfig::from_raw(Default::default());
    assert_eq!(
        message.occurred_at(&utc).to_string(),
        "2023-11-14T22:13:20.000100+00:00"
    );
}

#[test]
fn a_message_in_a_thread_dione_posted_in_is_directed() {
    let dione_thread = |channel: &SlackChannelId, thread: &SlackTs| {
        channel.as_str() == "C1" && thread.as_str() == "1600000000.000001"
    };
    let classify_in =
        |event: Value| classify(&installation(), &policy(), &dione_thread, &callback(event));
    let mut reply = plain("USTRANGER", "C1", "thanks");
    reply["thread_ts"] = json!("1600000000.000001");
    let admitted = classify_in(reply.clone()).unwrap();
    assert_eq!(admitted.surface, SlackSurface::Mention);
    assert_eq!(admitted.thread_ts.as_str(), "1600000000.000001");
    assert_eq!(run(reply.clone()), Err(Skip::NotDirected));

    let mut other_thread = reply.clone();
    other_thread["thread_ts"] = json!("1600000000.000002");
    assert_eq!(classify_in(other_thread), Err(Skip::NotDirected));
    let mut other_channel = reply.clone();
    other_channel["channel"] = json!("C9");
    assert_eq!(classify_in(other_channel), Err(Skip::NotDirected));
    assert_eq!(
        classify_in(plain("USTRANGER", "C1", "chatter")),
        Err(Skip::NotDirected)
    );
    // A mention in the thread is admitted once, from its `app_mention`.
    let mut mentioned = reply.clone();
    mentioned["text"] = json!("<@UBOT> thanks");
    assert_eq!(classify_in(mentioned), Err(Skip::NotDirected));
    let mut ignored = reply;
    ignored["user"] = json!("UIGNORED");
    let ignoring = with(|policy| policy.ignore_from = ["UIGNORED".parse().unwrap()].into());
    assert_eq!(
        classify(
            &installation(),
            &ignoring,
            &dione_thread,
            &callback(ignored)
        ),
        Err(Skip::IgnoredSender)
    );

    let edit = classify_in(json!({
        "type":"message","subtype":"message_changed","channel":"C1","channel_type":"channel",
        "message":{"user":"USTRANGER","text":"thanks!","ts":"1.1","thread_ts":"1600000000.000001","edited":{"ts":"2.2"}},
        "previous_message":{"user":"USTRANGER","text":"thanks","ts":"1.1","thread_ts":"1600000000.000001"}
    }))
    .unwrap();
    assert_eq!(edit.text, "thanks!");
    let deleted = classify_in(json!({
        "type":"message","subtype":"message_deleted","channel":"C1","channel_type":"channel",
        "deleted_ts":"1.1","previous_message":{"user":"USTRANGER","text":"thanks","ts":"1.1","thread_ts":"1600000000.000001"}
    }))
    .unwrap();
    assert_eq!(deleted.revision, SlackRevision::Deleted);
}

#[test]
fn dm_policy_queues_drops_or_turns_off_dms_from_unknown_senders() {
    assert_eq!(run(direct("USTRANGER")), Err(Skip::AccessRequested));
    let mut bot = direct("UHELPER");
    bot["bot_id"] = json!("B1");
    assert_eq!(run(bot), Err(Skip::BotMessage));
    let edit = json!({
        "type":"message","subtype":"message_changed","channel":"D1","channel_type":"im",
        "message":{"user":"USTRANGER","text":"hi?","ts":"1.1","edited":{"ts":"2.2"}}
    });
    assert_eq!(run(edit), Err(Skip::UnknownSender));
    let ignoring = with(|policy| policy.ignore_from = ["USTRANGER".parse().unwrap()].into());
    assert_eq!(
        run_with(&ignoring, direct("USTRANGER")),
        Err(Skip::IgnoredSender)
    );

    let dropping = with(|policy| policy.dm_policy = crate::config::DmPolicy::Drop);
    assert_eq!(
        run_with(&dropping, direct("USTRANGER")),
        Err(Skip::UnknownSender)
    );
    assert!(run_with(&dropping, direct("UALLOWED")).is_ok());

    let off = |config: &str| {
        toml::from_str::<crate::config::Config>(config)
            .unwrap()
            .slack
            .policy()
            .unwrap()
    };
    for disabled in [
        "[slack]\nallowed_users = ['UALLOWED', 'UOTHER']\ndm_policy = 'disabled'",
        "[slack]\nallowed_users = ['UALLOWED', 'UOTHER']\ndirect_message_users = []",
    ] {
        let policy = off(disabled);
        assert_eq!(policy.direct_message_user, None, "{disabled}");
        for user in ["UALLOWED", "USTRANGER"] {
            assert_eq!(
                run_with(&policy, direct(user)),
                Err(Skip::UnknownSender),
                "{disabled}: {user}"
            );
        }
    }
    assert_eq!(
        off("[slack]\nallowed_users = ['UALLOWED']").dm_policy,
        crate::config::DmPolicy::Queue
    );
}
