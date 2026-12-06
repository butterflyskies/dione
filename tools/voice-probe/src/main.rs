//! Card #854: prove that songbird can do DAVE join, receive and send before
//! voice is built on it. Joins one voice channel N times, plays a known clip,
//! counts decoded audio per user, tracks members who join mid-call, and
//! writes one `JoinReceipt` per join. A probe, not product code.
//!
//! Audio is decoded only to count it and is never stored. See
//! `docs/design/voice-transport.md` for the run command and the pass rule.

use chrono::{DateTime, Utc};
use clap::Parser;
use color_eyre::eyre::{Result, WrapErr, eyre};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serenity::{
    all::{
        Cache, ChannelId, Client, Context, EventHandler, GatewayIntents, GuildId, UserId,
        VoiceState,
    },
    async_trait,
    http::Http,
    model::channel::Channel,
};
use songbird::{
    Config, CoreEvent, Event, EventContext, EventHandler as VoiceEventHandler, SerenityInit,
    Songbird, TrackEvent,
    driver::{DecodeConfig, DecodeMode},
    input::{Input, RawAdapter},
    tracks::PlayMode,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    io::Cursor,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, mpsc},
    time::sleep,
};
use tracing::{Level, info, warn};
use tracing_subscriber::{
    EnvFilter, Layer, filter::filter_fn, fmt, layer::Context as LayerContext, prelude::*,
};

const JOIN_TIMEOUT: Duration = Duration::from_secs(30);
const DAVE_READY_TIMEOUT: Duration = Duration::from_secs(30);
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const FIRST_MESSAGES: usize = 10;
const MAX_MESSAGE_CHARS: usize = 400;
const PASS_JOINS: usize = 10;

#[derive(Parser)]
#[command(about = "DAVE join/receive/send probe for songbird (card #854)")]
struct Args {
    /// File holding the bot token. Read once; never printed or logged.
    #[arg(long, required_unless_present = "summarize")]
    token_file: Option<PathBuf>,
    /// Guild of the channel. Looked up from the channel when omitted.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    guild: Option<u64>,
    /// Voice channel to join.
    #[arg(long, required_unless_present = "summarize", value_parser = clap::value_parser!(u64).range(1..))]
    channel: Option<u64>,
    /// User whose audio is decoded and counted in PCM bytes. Repeatable.
    #[arg(long = "authorized-user", value_parser = clap::value_parser!(u64).range(1..))]
    authorized_users: Vec<u64>,
    #[arg(long, default_value_t = 10)]
    joins: u32,
    /// Seconds to receive after DAVE is ready.
    #[arg(long, default_value_t = 45)]
    window_secs: u64,
    /// Seconds between a leave and the next join.
    #[arg(long, default_value_t = 5)]
    pause_secs: u64,
    /// WAV clip (16-bit PCM) to send. Default: three 440 Hz beeps.
    #[arg(long)]
    clip: Option<PathBuf>,
    /// Directory for join-NN.json and summary.json.
    #[arg(long)]
    out: PathBuf,
    /// Rebuild summary.json from the receipts in --out and exit. Use after
    /// filling in `heard_by_human`.
    #[arg(long)]
    summarize: bool,
}

// ---- data shape -----------------------------------------------------------

/// Everything one join proved or failed to prove.
#[derive(Debug, Serialize, Deserialize)]
struct JoinReceipt {
    join_index: u32,
    guild_id: u64,
    guild_resolved_from_channel: bool,
    channel_id: u64,
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
    /// Set when the join itself failed; the fields below are then empty.
    join_error: Option<String>,
    join_ms: Option<u64>,
    dave: DaveReceipt,
    /// SSRC to user, as songbird saw it in speaking events.
    ssrc_user: BTreeMap<u32, u64>,
    speakers: Vec<SpeakerReceipt>,
    errors: ErrorReceipt,
    clip_sent: bool,
    clip_error: Option<String>,
    mid_call_joiners: Vec<MidCallJoiner>,
    members_at_join: Vec<u64>,
    driver_reconnects: u32,
    leave_ok: bool,
    /// For join 2 onwards: this join, after a leave, reached DAVE ready.
    /// `None` for the first join.
    rejoin_ok: Option<bool>,
    /// A human fills this in: did anyone hear the clip.
    heard_by_human: Option<bool>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct DaveReceipt {
    /// Version Discord negotiated at session description; 0 means no DAVE.
    protocol_version: Option<u16>,
    /// First moment the session was ready and could encrypt, from join start.
    ready_after_ms: Option<u64>,
    timeline: Vec<DaveStateEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DaveStateEvent {
    t_ms: u64,
    cause: String,
    protocol_version: u16,
    ready: bool,
    can_encrypt: bool,
    ok: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct SpeakerReceipt {
    /// `None` when songbird never named the SSRC.
    user_id: Option<u64>,
    ssrcs: Vec<u32>,
    authorized: bool,
    decoded_frames: u64,
    /// Ticks where the user was speaking but no audio came out.
    undecoded_frames: u64,
    /// Only counted for authorized users.
    pcm_bytes: Option<u64>,
    first_decoded_ms: Option<u64>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ErrorReceipt {
    /// songbird/davey warn and error events, plus DAVE frame drops.
    count: u64,
    count_after_dave_ready: u64,
    by_message: BTreeMap<String, u64>,
    first_messages: Vec<LoggedEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LoggedEvent {
    t_ms: u64,
    level: String,
    target: String,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct MidCallJoiner {
    user_id: u64,
    joined_after_ms: u64,
    /// Audio from this user was decoded after they joined.
    decoded: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct Summary {
    joins: usize,
    clean_joins: usize,
    /// 10 or more joins, all clean.
    pass: bool,
    awaiting_human: usize,
    per_join: Vec<JoinVerdict>,
    error_kinds: BTreeMap<String, u64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct JoinVerdict {
    join_index: u32,
    dave_ready: bool,
    authorized_user_decoded: bool,
    clip_sent: bool,
    heard_by_human: Option<bool>,
    /// `None`: nobody joined mid-call, so the MLS Append path was not exercised.
    mid_call_joiner_decoded: Option<bool>,
    rejoin_ok: Option<bool>,
    leave_ok: bool,
    errors: u64,
    clean: bool,
}

impl JoinReceipt {
    fn verdict(&self) -> JoinVerdict {
        let dave_ready = self.dave.ready_after_ms.is_some();
        let authorized_user_decoded = self
            .speakers
            .iter()
            .any(|s| s.authorized && s.decoded_frames > 0);
        let mid_call_joiner_decoded = (!self.mid_call_joiners.is_empty())
            .then(|| self.mid_call_joiners.iter().all(|j| j.decoded));
        let clean = self.join_error.is_none()
            && dave_ready
            && authorized_user_decoded
            && self.clip_sent
            && self.heard_by_human == Some(true)
            && mid_call_joiner_decoded == Some(true)
            && self.rejoin_ok != Some(false)
            && self.leave_ok;
        JoinVerdict {
            join_index: self.join_index,
            dave_ready,
            authorized_user_decoded,
            clip_sent: self.clip_sent,
            heard_by_human: self.heard_by_human,
            mid_call_joiner_decoded,
            rejoin_ok: self.rejoin_ok,
            leave_ok: self.leave_ok,
            errors: self.errors.count,
            clean,
        }
    }
}

fn summarize(receipts: &[JoinReceipt]) -> Summary {
    let per_join: Vec<_> = receipts.iter().map(JoinReceipt::verdict).collect();
    let clean_joins = per_join.iter().filter(|v| v.clean).count();
    let mut error_kinds = BTreeMap::new();
    for (message, n) in receipts.iter().flat_map(|r| &r.errors.by_message) {
        *error_kinds.entry(message.clone()).or_insert(0) += n;
    }
    Summary {
        joins: receipts.len(),
        clean_joins,
        pass: receipts.len() >= PASS_JOINS && clean_joins == receipts.len(),
        awaiting_human: receipts
            .iter()
            .filter(|r| r.heard_by_human.is_none())
            .count(),
        per_join,
        error_kinds,
    }
}

fn receipt_path(out: &Path, index: u32) -> PathBuf {
    out.join(format!("join-{index:02}.json"))
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    std::fs::write(path, serde_json::to_vec_pretty(value)?)
        .wrap_err_with(|| format!("writing {}", path.display()))
}

fn existing_receipts(out: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(out)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if name.starts_with("join-") && name.ends_with(".json") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

/// Reads every receipt in `out` and rewrites `summary.json`.
fn write_summary(out: &Path) -> Result<Summary> {
    let receipts = existing_receipts(out)?
        .iter()
        .map(|p| Ok(serde_json::from_slice(&std::fs::read(p)?)?))
        .collect::<Result<Vec<JoinReceipt>>>()?;
    let summary = summarize(&receipts);
    write_json(&out.join("summary.json"), &summary)?;
    Ok(summary)
}

// ---- tracing capture ------------------------------------------------------

/// Tracing layer that keeps songbird's warn/error events and its DAVE state
/// events for the join in progress. Stock songbird logs nothing for #310.
#[derive(Clone)]
struct Capture {
    state: Arc<Mutex<CaptureState>>,
    /// Scrubbed from every captured message.
    secret: Arc<str>,
}

#[derive(Default)]
struct CaptureState {
    started: Option<Instant>,
    dave: DaveReceipt,
    errors: ErrorReceipt,
}

#[derive(Default)]
struct FieldText {
    message: String,
    fields: Vec<String>,
}

impl tracing::field::Visit for FieldText {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.fields.push(format!("{}={value:?}", field.name()));
        }
    }
}

impl FieldText {
    /// `(message, "message k=v ...")`
    fn text(&self) -> (&str, String) {
        (
            &self.message,
            [self.message.clone()]
                .into_iter()
                .chain(self.fields.iter().cloned())
                .collect::<Vec<_>>()
                .join(" "),
        )
    }

    fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
    }
}

impl Capture {
    fn new(token: &str) -> Self {
        Self {
            state: Arc::default(),
            secret: token.into(),
        }
    }

    fn begin(&self, started: Instant) {
        *self.state.lock().unwrap() = CaptureState {
            started: Some(started),
            ..CaptureState::default()
        };
    }

    fn finish(&self) -> (DaveReceipt, ErrorReceipt) {
        let mut state = self.state.lock().unwrap();
        state.started = None;
        let taken = std::mem::take(&mut *state);
        (taken.dave, taken.errors)
    }

    fn dave_ready_after_ms(&self) -> Option<u64> {
        self.state.lock().unwrap().dave.ready_after_ms
    }

    async fn wait_dave_ready(&self, timeout: Duration) -> Option<u64> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(ms) = self.dave_ready_after_ms() {
                return Some(ms);
            }
            sleep(Duration::from_millis(50)).await;
        }
        None
    }

    fn scrub(&self, text: &str) -> String {
        let text = if self.secret.is_empty() {
            text.to_owned()
        } else {
            text.replace(&*self.secret, "[redacted]")
        };
        text.chars().take(MAX_MESSAGE_CHARS).collect()
    }
}

impl<S: tracing::Subscriber> Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: LayerContext<'_, S>) {
        let meta = event.metadata();
        let mut fields = FieldText::default();
        event.record(&mut fields);
        let (message, full) = fields.text();

        let mut state = self.state.lock().unwrap();
        let Some(started) = state.started else { return };
        let t_ms = started.elapsed().as_millis() as u64;

        if meta.target() == "songbird::dave" {
            match message {
                "DAVE negotiated" => {
                    state.dave.protocol_version = fields
                        .field("protocol_version")
                        .and_then(|v| v.parse().ok());
                }
                "DAVE state" => {
                    let flag = |name| fields.field(name) == Some("true");
                    let entry = DaveStateEvent {
                        t_ms,
                        cause: fields
                            .field("cause")
                            .unwrap_or_default()
                            .trim_matches('"')
                            .to_owned(),
                        protocol_version: fields
                            .field("protocol_version")
                            .and_then(|v| v.parse().ok())
                            .unwrap_or_default(),
                        ready: flag("ready"),
                        can_encrypt: flag("can_encrypt"),
                        ok: flag("ok"),
                    };
                    if entry.ready && entry.can_encrypt && state.dave.ready_after_ms.is_none() {
                        state.dave.ready_after_ms = Some(t_ms);
                    }
                    state.dave.timeline.push(entry);
                }
                _ => {}
            }
            return;
        }

        // Warn and error events, plus the debug line songbird's fork emits
        // each time it drops a DAVE frame it cannot decrypt.
        if *meta.level() > Level::WARN && !message.contains("frame dropped") {
            return;
        }
        let full = self.scrub(&full);
        let errors = &mut state.errors;
        errors.count += 1;
        *errors.by_message.entry(self.scrub(message)).or_insert(0) += 1;
        let first_of_kind = errors.by_message[&self.scrub(message)] == 1;
        let after_ready = state.dave.ready_after_ms.is_some_and(|ready| t_ms >= ready);
        let errors = &mut state.errors;
        if after_ready {
            errors.count_after_dave_ready += 1;
        }
        if first_of_kind && errors.first_messages.len() < FIRST_MESSAGES {
            errors.first_messages.push(LoggedEvent {
                t_ms,
                level: meta.level().to_string(),
                target: meta.target().to_owned(),
                message: full,
            });
        }
    }
}

// ---- receive counting -----------------------------------------------------

#[derive(Default)]
struct SsrcCount {
    decoded_frames: u64,
    undecoded_frames: u64,
    pcm_bytes: u64,
    first_decoded_ms: Option<u64>,
}

struct AudioStats {
    started: Instant,
    ssrc_user: BTreeMap<u32, u64>,
    per_ssrc: BTreeMap<u32, SsrcCount>,
    reconnects: u32,
}

/// Counts audio per SSRC and maps SSRC to user. Keeps numbers, never audio.
#[derive(Clone)]
struct StatsHandler(Arc<Mutex<AudioStats>>);

#[async_trait]
impl VoiceEventHandler for StatsHandler {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        let mut stats = self.0.lock().unwrap();
        let now_ms = stats.started.elapsed().as_millis() as u64;
        match ctx {
            EventContext::SpeakingStateUpdate(speaking) => {
                if let Some(user) = speaking.user_id {
                    stats.ssrc_user.insert(speaking.ssrc, user.0);
                }
            }
            EventContext::VoiceTick(tick) => {
                for (ssrc, voice) in &tick.speaking {
                    let count = stats.per_ssrc.entry(*ssrc).or_default();
                    match voice.decoded_voice.as_deref() {
                        Some(pcm) if !pcm.is_empty() => {
                            count.decoded_frames += 1;
                            count.pcm_bytes += std::mem::size_of_val(pcm) as u64;
                            count.first_decoded_ms.get_or_insert(now_ms);
                        }
                        _ => count.undecoded_frames += 1,
                    }
                }
            }
            EventContext::DriverReconnect(_) => stats.reconnects += 1,
            _ => {}
        }
        None
    }
}

/// Folds per-SSRC counts into per-user rows. Audio from users outside
/// `authorized` keeps its frame counts but drops its byte count.
fn speakers(stats: &AudioStats, authorized: &HashSet<u64>) -> Vec<SpeakerReceipt> {
    let mut by_user: BTreeMap<Option<u64>, SpeakerReceipt> = BTreeMap::new();
    for (ssrc, count) in &stats.per_ssrc {
        let user = stats.ssrc_user.get(ssrc).copied();
        let is_authorized = user.is_some_and(|u| authorized.contains(&u));
        let row = by_user.entry(user).or_insert_with(|| SpeakerReceipt {
            user_id: user,
            ssrcs: Vec::new(),
            authorized: is_authorized,
            decoded_frames: 0,
            undecoded_frames: 0,
            pcm_bytes: is_authorized.then_some(0),
            first_decoded_ms: None,
        });
        row.ssrcs.push(*ssrc);
        row.decoded_frames += count.decoded_frames;
        row.undecoded_frames += count.undecoded_frames;
        if let Some(bytes) = &mut row.pcm_bytes {
            *bytes += count.pcm_bytes;
        }
        row.first_decoded_ms = match (row.first_decoded_ms, count.first_decoded_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    by_user.into_values().collect()
}

// ---- members joining mid-call ---------------------------------------------

/// Watches voice-state updates for users who enter the channel after the bot.
struct Presence {
    channel: ChannelId,
    bot: UserId,
    window: Mutex<Option<Window>>,
}

struct Window {
    started: Instant,
    /// Members already in the channel. A member who leaves is dropped, so
    /// that coming back counts as joining.
    baseline: HashSet<UserId>,
    joiners: Vec<(UserId, u64)>,
}

impl Presence {
    fn open(&self, started: Instant, baseline: HashSet<UserId>) {
        *self.window.lock().unwrap() = Some(Window {
            started,
            baseline,
            joiners: Vec::new(),
        });
    }

    fn close(&self) -> Vec<(UserId, u64)> {
        self.window
            .lock()
            .unwrap()
            .take()
            .map(|w| w.joiners)
            .unwrap_or_default()
    }

    fn observe(&self, state: &VoiceState) {
        if state.user_id == self.bot {
            return;
        }
        let mut guard = self.window.lock().unwrap();
        let Some(window) = guard.as_mut() else { return };
        if state.channel_id != Some(self.channel) {
            window.baseline.remove(&state.user_id);
        } else if !window.baseline.contains(&state.user_id)
            && !window.joiners.iter().any(|(u, _)| *u == state.user_id)
        {
            let at = window.started.elapsed().as_millis() as u64;
            window.joiners.push((state.user_id, at));
        }
    }
}

struct Handler {
    cache_ready: Arc<Notify>,
    presence: Arc<Presence>,
}

#[async_trait]
impl EventHandler for Handler {
    async fn cache_ready(&self, _ctx: Context, _guilds: Vec<GuildId>) {
        self.cache_ready.notify_one();
    }

    async fn voice_state_update(&self, _ctx: Context, _old: Option<VoiceState>, new: VoiceState) {
        self.presence.observe(&new);
    }
}

// ---- the clip -------------------------------------------------------------

/// Interleaved f32 little-endian PCM, which is what songbird's `RawAdapter` reads.
struct Clip {
    f32le: Vec<u8>,
    sample_rate: u32,
    channels: u32,
}

impl Clip {
    /// Three 440 Hz beeps, 0.3 s each with 0.2 s gaps, mono 48 kHz.
    fn beeps() -> Self {
        const RATE: u32 = 48_000;
        let mut f32le = Vec::new();
        for _ in 0..3 {
            for n in 0..RATE * 3 / 10 {
                let sample = 0.3 * (std::f32::consts::TAU * 440.0 * n as f32 / RATE as f32).sin();
                f32le.extend_from_slice(&sample.to_le_bytes());
            }
            f32le.extend(std::iter::repeat_n(0u8, (RATE as usize / 5) * 4));
        }
        Self {
            f32le,
            sample_rate: RATE,
            channels: 1,
        }
    }

    /// Reads a 16-bit PCM WAV file.
    fn from_wav(bytes: &[u8]) -> Result<Self> {
        if bytes.get(..4) != Some(b"RIFF") || bytes.get(8..12) != Some(b"WAVE") {
            return Err(eyre!("clip is not a RIFF/WAVE file"));
        }
        let (mut channels, mut sample_rate, mut data) = (0u32, 0u32, None);
        let mut pos = 12;
        while let Some(header) = bytes.get(pos..pos + 8) {
            let size = u32::from_le_bytes(header[4..8].try_into()?) as usize;
            let body = bytes
                .get(pos + 8..(pos + 8 + size).min(bytes.len()))
                .unwrap_or_default();
            match &header[..4] {
                b"fmt " if body.len() >= 16 => {
                    let format = u16::from_le_bytes(body[0..2].try_into()?);
                    let bits = u16::from_le_bytes(body[14..16].try_into()?);
                    if format != 1 || bits != 16 {
                        return Err(eyre!(
                            "clip must be 16-bit PCM (format {format}, {bits} bits)"
                        ));
                    }
                    channels = u32::from(u16::from_le_bytes(body[2..4].try_into()?));
                    sample_rate = u32::from_le_bytes(body[4..8].try_into()?);
                }
                b"data" => data = Some(body),
                _ => {}
            }
            pos += 8 + size + (size & 1);
        }
        let data = data
            .filter(|_| channels > 0)
            .ok_or_else(|| eyre!("clip has no fmt or data chunk"))?;
        let (samples, _) = data.as_chunks::<2>();
        let f32le = samples
            .iter()
            .flat_map(|s| (f32::from(i16::from_le_bytes(*s)) / 32768.0).to_le_bytes())
            .collect();
        Ok(Self {
            f32le,
            sample_rate,
            channels,
        })
    }

    fn duration(&self) -> Duration {
        let samples = self.f32le.len() as u64 / 4 / u64::from(self.channels);
        Duration::from_millis(samples * 1000 / u64::from(self.sample_rate))
    }

    fn input(&self) -> Input {
        RawAdapter::new(
            Cursor::new(self.f32le.clone()),
            self.sample_rate,
            self.channels,
        )
        .into()
    }
}

/// Reports how the clip's track ended.
struct ClipEnded(mpsc::UnboundedSender<Result<(), String>>);

#[async_trait]
impl VoiceEventHandler for ClipEnded {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::Track(tracks) = ctx {
            for (state, _) in *tracks {
                match &state.playing {
                    PlayMode::End => drop(self.0.send(Ok(()))),
                    PlayMode::Errored(e) => drop(self.0.send(Err(e.to_string()))),
                    _ => {}
                }
            }
        }
        None
    }
}

// ---- one join -------------------------------------------------------------

struct Probe {
    manager: Arc<Songbird>,
    cache: Arc<Cache>,
    capture: Capture,
    presence: Arc<Presence>,
    guild: GuildId,
    guild_resolved_from_channel: bool,
    channel: ChannelId,
    authorized: HashSet<u64>,
    clip: Clip,
    window: Duration,
}

impl Probe {
    fn members_in_channel(&self) -> HashSet<UserId> {
        self.cache
            .guild(self.guild)
            .map(|g| {
                g.voice_states
                    .values()
                    .filter(|v| {
                        v.channel_id == Some(self.channel) && v.user_id != self.presence.bot
                    })
                    .map(|v| v.user_id)
                    .collect()
            })
            .unwrap_or_default()
    }

    async fn run_join(&self, index: u32) -> JoinReceipt {
        let t0 = Instant::now();
        let started_at = Utc::now();
        self.capture.begin(t0);
        let stats = Arc::new(Mutex::new(AudioStats {
            started: t0,
            ssrc_user: BTreeMap::new(),
            per_ssrc: BTreeMap::new(),
            reconnects: 0,
        }));

        let call = self.manager.get_or_insert(self.guild);
        for event in [
            CoreEvent::SpeakingStateUpdate,
            CoreEvent::VoiceTick,
            CoreEvent::DriverReconnect,
        ] {
            call.lock()
                .await
                .add_global_event(event.into(), StatsHandler(stats.clone()));
        }

        info!(join = index, "joining");
        let join_error =
            match tokio::time::timeout(JOIN_TIMEOUT, self.manager.join(self.guild, self.channel))
                .await
            {
                Ok(Ok(_)) => None,
                Ok(Err(e)) => Some(e.to_string()),
                Err(_) => Some(format!("join timed out after {JOIN_TIMEOUT:?}")),
            };
        let join_ms = join_error
            .is_none()
            .then(|| t0.elapsed().as_millis() as u64);

        let members = self.members_in_channel();
        let mut clip_result = None;
        if join_error.is_none() {
            self.presence.open(t0, members.clone());
            let ready = self.capture.wait_dave_ready(DAVE_READY_TIMEOUT).await;
            info!(join = index, dave_ready_ms = ?ready, "DAVE wait over; sending clip, speak now, and have a second person join");

            let (tx, mut rx) = mpsc::unbounded_channel();
            let track = call.lock().await.play_input(self.clip.input());
            for event in [TrackEvent::End, TrackEvent::Error] {
                if let Err(e) = track.add_event(Event::Track(event), ClipEnded(tx.clone())) {
                    warn!(error = %e, "could not watch the clip track");
                }
            }
            sleep(self.window).await;
            clip_result = Some(rx.try_recv().unwrap_or_else(|_| {
                Err(format!(
                    "clip did not finish within the {:?} window",
                    self.window
                ))
            }));
        }
        let joiners = self.presence.close();

        let leave_ok = self.manager.remove(self.guild).await.is_ok();
        let ended_at = Utc::now();
        let (dave, errors) = self.capture.finish();

        let stats = stats.lock().unwrap();
        let speakers = speakers(&stats, &self.authorized);
        let mid_call_joiners = joiners
            .into_iter()
            .map(|(user, joined_after_ms)| MidCallJoiner {
                user_id: user.get(),
                joined_after_ms,
                decoded: speakers
                    .iter()
                    .any(|s| s.user_id == Some(user.get()) && s.decoded_frames > 0),
            })
            .collect();
        let clip_error = clip_result.as_ref().and_then(|r| r.clone().err());
        JoinReceipt {
            join_index: index,
            guild_id: self.guild.get(),
            guild_resolved_from_channel: self.guild_resolved_from_channel,
            channel_id: self.channel.get(),
            started_at,
            ended_at,
            join_error,
            join_ms,
            rejoin_ok: (index > 1).then(|| dave.ready_after_ms.is_some()),
            dave,
            ssrc_user: stats.ssrc_user.clone(),
            speakers,
            errors,
            clip_sent: matches!(clip_result, Some(Ok(()))),
            clip_error,
            mid_call_joiners,
            members_at_join: members
                .iter()
                .map(|u| u.get())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            driver_reconnects: stats.reconnects,
            leave_ok,
            heard_by_human: None,
        }
    }
}

// ---- main -----------------------------------------------------------------

fn read_token(path: &Path) -> Result<SecretString> {
    let raw = std::fs::read_to_string(path).wrap_err("reading --token-file")?;
    let token = raw.trim();
    if token.is_empty() {
        return Err(eyre!("--token-file is empty"));
    }
    Ok(SecretString::from(token.to_owned()))
}

/// `--guild` wins; otherwise ask Discord which guild owns the channel.
async fn resolve_guild(
    http: &Http,
    channel: ChannelId,
    given: Option<u64>,
) -> Result<(GuildId, bool)> {
    if let Some(id) = given {
        return Ok((GuildId::new(id), false));
    }
    match http
        .get_channel(channel)
        .await
        .wrap_err("GET /channels/{id} to find the guild")?
    {
        Channel::Guild(c) => Ok((c.guild_id, true)),
        _ => Err(eyre!("channel {channel} is not a guild channel")),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;
    let args = Args::parse();

    if args.summarize {
        let summary = write_summary(&args.out)?;
        println!("{}", serde_json::to_string_pretty(&summary)?);
        return Ok(());
    }

    let token = read_token(
        &args
            .token_file
            .ok_or_else(|| eyre!("--token-file is required"))?,
    )?;
    let channel = ChannelId::new(args.channel.ok_or_else(|| eyre!("--channel is required"))?);
    if args.authorized_users.is_empty() {
        return Err(eyre!("pass at least one --authorized-user"));
    }
    std::fs::create_dir_all(&args.out)?;
    if !existing_receipts(&args.out)?.is_empty() {
        return Err(eyre!(
            "{} already holds receipts; use a new --out",
            args.out.display()
        ));
    }
    let clip = match &args.clip {
        Some(path) => Clip::from_wav(&std::fs::read(path).wrap_err("reading --clip")?)?,
        None => Clip::beeps(),
    };

    let capture = Capture::new(token.expose_secret());
    tracing_subscriber::registry()
        .with(capture.clone().with_filter(filter_fn(|m| {
            (m.target().starts_with("songbird") || m.target().starts_with("davey"))
                && *m.level() <= Level::DEBUG
        })))
        .with(
            fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())),
        )
        .init();

    let http = Http::new(token.expose_secret());
    let (guild, guild_resolved_from_channel) = resolve_guild(&http, channel, args.guild).await?;
    let bot = http.get_current_user().await.wrap_err("GET /users/@me")?.id;
    info!(%guild, %channel, resolved_from_channel = guild_resolved_from_channel, "target");

    let presence = Arc::new(Presence {
        channel,
        bot,
        window: Mutex::new(None),
    });
    let cache_ready = Arc::new(Notify::new());
    let manager = Songbird::serenity_from_config(
        Config::default().decode_mode(DecodeMode::Decode(DecodeConfig::default())),
    );
    let mut client = Client::builder(
        token.expose_secret(),
        GatewayIntents::GUILDS | GatewayIntents::GUILD_VOICE_STATES,
    )
    .event_handler(Handler {
        cache_ready: cache_ready.clone(),
        presence: presence.clone(),
    })
    .register_songbird_with(manager.clone())
    .await?;
    let cache = client.cache.clone();
    let shards = client.shard_manager.clone();
    let gateway = tokio::spawn(async move { client.start().await });

    tokio::time::timeout(READY_TIMEOUT, cache_ready.notified())
        .await
        .map_err(|_| eyre!("gateway cache not ready after {READY_TIMEOUT:?}"))?;

    let probe = Probe {
        manager,
        cache,
        capture,
        presence,
        guild,
        guild_resolved_from_channel,
        channel,
        authorized: args.authorized_users.iter().copied().collect(),
        clip,
        window: Duration::from_secs(args.window_secs),
    };
    info!(clip_secs = probe.clip.duration().as_secs_f32(), "starting");
    for index in 1..=args.joins {
        if index > 1 {
            sleep(Duration::from_secs(args.pause_secs)).await;
        }
        let receipt = probe.run_join(index).await;
        write_json(&receipt_path(&args.out, index), &receipt)?;
        let verdict = receipt.verdict();
        info!(join = index, ?verdict, "receipt written");
    }

    shards.shutdown_all().await;
    gateway.await??;
    let summary = write_summary(&args.out)?;
    println!(
        "{} of {} joins clean so far ({} awaiting heard_by_human); edit heard_by_human in each join-NN.json, then rerun with --summarize --out {}",
        summary.clean_joins,
        summary.joins,
        summary.awaiting_human,
        args.out.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(index: u32) -> JoinReceipt {
        JoinReceipt {
            join_index: index,
            guild_id: 1,
            guild_resolved_from_channel: true,
            channel_id: 2,
            started_at: Utc::now(),
            ended_at: Utc::now(),
            join_error: None,
            join_ms: Some(900),
            dave: DaveReceipt {
                protocol_version: Some(1),
                ready_after_ms: Some(1200),
                timeline: Vec::new(),
            },
            ssrc_user: BTreeMap::from([(7, 42)]),
            speakers: vec![SpeakerReceipt {
                user_id: Some(42),
                ssrcs: vec![7],
                authorized: true,
                decoded_frames: 100,
                undecoded_frames: 0,
                pcm_bytes: Some(1_000),
                first_decoded_ms: Some(2_000),
            }],
            errors: ErrorReceipt::default(),
            clip_sent: true,
            clip_error: None,
            mid_call_joiners: vec![MidCallJoiner {
                user_id: 43,
                joined_after_ms: 5_000,
                decoded: true,
            }],
            members_at_join: vec![42],
            driver_reconnects: 0,
            leave_ok: true,
            rejoin_ok: None,
            heard_by_human: Some(true),
        }
    }

    #[test]
    fn a_fully_proven_join_is_clean() {
        assert!(receipt(1).verdict().clean);
    }

    #[test]
    fn each_pass_rule_clause_can_fail_a_join() {
        type Breaker = fn(&mut JoinReceipt);
        let breakers: [(&str, Breaker); 6] = [
            ("dave never ready", |r| r.dave.ready_after_ms = None),
            ("authorized user silent", |r| {
                r.speakers[0].decoded_frames = 0
            }),
            ("clip not sent", |r| r.clip_sent = false),
            ("clip not heard", |r| r.heard_by_human = Some(false)),
            ("joiner not decoded", |r| {
                r.mid_call_joiners[0].decoded = false
            }),
            ("rejoin failed", |r| r.rejoin_ok = Some(false)),
        ];
        for (name, breaker) in breakers {
            let mut r = receipt(2);
            breaker(&mut r);
            assert!(!r.verdict().clean, "{name} should fail the join");
        }
    }

    #[test]
    fn nobody_joining_mid_call_is_not_a_pass() {
        let mut r = receipt(1);
        r.mid_call_joiners.clear();
        assert!(!r.verdict().clean);
        assert_eq!(r.verdict().mid_call_joiner_decoded, None);
    }

    #[test]
    fn unfilled_heard_by_human_blocks_the_pass() {
        let mut r = receipt(1);
        r.heard_by_human = None;
        assert!(!r.verdict().clean);
        assert_eq!(summarize(&[r]).awaiting_human, 1);
    }

    #[test]
    fn pass_needs_ten_clean_joins() {
        let nine: Vec<_> = (1..=9).map(receipt).collect();
        assert!(!summarize(&nine).pass);
        let ten: Vec<_> = (1..=10).map(receipt).collect();
        let summary = summarize(&ten);
        assert!(summary.pass);
        assert_eq!(summary.clean_joins, 10);
    }

    #[test]
    fn unauthorized_audio_keeps_frames_but_no_byte_count() {
        let stats = AudioStats {
            started: Instant::now(),
            ssrc_user: BTreeMap::from([(1, 10), (2, 20)]),
            per_ssrc: BTreeMap::from([
                (
                    1,
                    SsrcCount {
                        decoded_frames: 3,
                        pcm_bytes: 30,
                        ..SsrcCount::default()
                    },
                ),
                (
                    2,
                    SsrcCount {
                        decoded_frames: 5,
                        pcm_bytes: 50,
                        ..SsrcCount::default()
                    },
                ),
                (
                    3,
                    SsrcCount {
                        undecoded_frames: 2,
                        ..SsrcCount::default()
                    },
                ),
            ]),
            reconnects: 0,
        };
        let rows = speakers(&stats, &HashSet::from([10]));
        let row = |user| rows.iter().find(|r| r.user_id == user).unwrap();
        assert_eq!(
            (row(Some(10)).decoded_frames, row(Some(10)).pcm_bytes),
            (3, Some(30))
        );
        assert_eq!(
            (row(Some(20)).decoded_frames, row(Some(20)).pcm_bytes),
            (5, None)
        );
        assert_eq!(
            (row(None).undecoded_frames, row(None).authorized),
            (2, false)
        );
    }

    #[test]
    fn capture_keeps_dave_state_and_failures_and_hides_the_token() {
        let capture = Capture::new("SECRET-TOKEN");
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            capture.begin(Instant::now());
            tracing::info!(target: "songbird::dave", protocol_version = 1u16, "DAVE negotiated");
            tracing::debug!(target: "songbird::driver::tasks::udp_rx", ssrc = 5u32, "DAVE decryption failed; frame dropped");
            tracing::info!(
                target: "songbird::dave", cause = "welcome", protocol_version = 1u16,
                ready = true, can_encrypt = true, ok = true, "DAVE state"
            );
            tracing::debug!(target: "songbird::driver::tasks::udp_rx", ssrc = 5u32, "DAVE decryption failed; frame dropped");
            tracing::warn!(target: "songbird::driver", "bad packet SECRET-TOKEN");
            tracing::debug!(target: "songbird::driver", "ordinary debug line");
        });

        let (dave, errors) = capture.finish();
        assert_eq!(dave.protocol_version, Some(1));
        assert!(dave.ready_after_ms.is_some());
        assert_eq!(dave.timeline.len(), 1);
        assert_eq!(dave.timeline[0].cause, "welcome");
        assert_eq!(errors.count, 3);
        assert_eq!(errors.count_after_dave_ready, 2);
        assert_eq!(
            errors.by_message["DAVE decryption failed; frame dropped"],
            2
        );
        assert_eq!(errors.first_messages.len(), 2);
        assert!(
            errors
                .first_messages
                .iter()
                .all(|m| !m.message.contains("SECRET-TOKEN"))
        );
        assert!(
            errors
                .by_message
                .keys()
                .all(|m| !m.contains("SECRET-TOKEN"))
        );
    }

    #[test]
    fn beeps_last_one_and_a_half_seconds() {
        assert_eq!(Clip::beeps().duration(), Duration::from_millis(1500));
    }

    /// songbird finds a decoder only for codecs symphonia was built with, so a
    /// missing feature fails here instead of silently in a live call.
    #[tokio::test]
    async fn songbird_can_decode_the_clip() {
        let input = Clip::beeps()
            .input()
            .make_playable_async(
                songbird::input::codecs::get_codec_registry(),
                songbird::input::codecs::get_probe(),
            )
            .await
            .unwrap();
        assert!(input.is_playable());
    }

    #[test]
    fn wav_clip_round_trips_through_the_parser() {
        let samples: [i16; 4] = [0, 16384, -16384, 32767];
        let data: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let mut wav = b"RIFF".to_vec();
        wav.extend((36 + data.len() as u32).to_le_bytes());
        wav.extend(b"WAVEfmt ");
        wav.extend(16u32.to_le_bytes());
        wav.extend([1, 0, 1, 0]);
        wav.extend(48_000u32.to_le_bytes());
        wav.extend(96_000u32.to_le_bytes());
        wav.extend([2, 0, 16, 0]);
        wav.extend(b"data");
        wav.extend((data.len() as u32).to_le_bytes());
        wav.extend(&data);

        let clip = Clip::from_wav(&wav).unwrap();
        assert_eq!(
            (clip.sample_rate, clip.channels, clip.f32le.len()),
            (48_000, 1, 16)
        );
        assert!(Clip::from_wav(b"not a wav file").is_err());
    }
}
