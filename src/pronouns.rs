use crate::{
    http_bounds::{CappedReadError, read_capped},
    recent_map::RecentMap,
};
use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use thiserror::Error;
use tokio::sync::{Mutex, Semaphore};

const PRONOUNDB_LOOKUP: &str = "https://pronoundb.org/api/v2/lookup";
/// Largest answer read. An answer covers one user and is normally under 1 KiB.
const MAX_RESPONSE_BYTES: u64 = 16 * 1024;
/// Answers remembered at once, and separately failures. The oldest goes first.
const MAX_CACHED_USERS: usize = 1024;
/// Requests to PronounDB open at the same time.
const MAX_CONCURRENT_REQUESTS: usize = 8;
/// Users being looked up at the same time, those waiting for a free request
/// included. Past this, a message from anyone else goes out without pronouns.
const MAX_RUNNING_LOOKUPS: usize = 64;
/// How long a failed lookup is not repeated. It is short so that one failure
/// doesn't hide someone's pronouns for the whole cache TTL, and not zero so
/// that an outage doesn't delay every message.
const FAILURE_TTL: Duration = Duration::from_secs(60);

/// Documented PronounDB v2 English pronoun sets.
/// Source: <https://pronoundb.org/wiki/api-docs>
fn pronoundb_set_to_display(set: &str) -> Option<&'static str> {
    match set {
        "he" => Some("he/him"),
        "it" => Some("it/its"),
        "she" => Some("she/her"),
        "they" => Some("they/them"),
        "any" => Some("any pronouns"),
        "other" => Some("other pronouns"),
        "ask" => Some("ask me my pronouns"),
        "avoid" => Some("avoid pronouns, use my name"),
        _ => None,
    }
}

/// Converts a PronounDB v2 `sets.en` array into a display string.
/// Multiple sets are joined with " or " (e.g. "she/her or they/them").
fn sets_to_display(sets: &[String]) -> Option<String> {
    let parts: Vec<&str> = sets
        .iter()
        .filter_map(|s| pronoundb_set_to_display(s))
        .collect();
    if parts.is_empty() {
        return None;
    }
    Some(parts.join(" or "))
}

/// Why a lookup gave no answer.
#[derive(Debug, Error)]
enum LookupError {
    #[error("no answer before the deadline")]
    Deadline(#[from] tokio::time::error::Elapsed),
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    #[error("status {0}")]
    Status(reqwest::StatusCode),
    #[error(transparent)]
    Body(#[from] CappedReadError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Everything known about users, under one lock, so a lookup is always either
/// remembered, running or not yet started.
struct Lookups {
    /// Answers per user, "none" included, reused for the cache TTL.
    answers: RecentMap<u64, Option<String>>,
    /// Users whose last lookup failed.
    failures: RecentMap<u64, ()>,
    /// Lookups under way. Each ends by the deadline and removes itself.
    running: HashMap<u64, Shared<BoxFuture<'static, Option<String>>>>,
}

/// PronounDB v2 API adapter.
#[derive(Clone)]
pub struct PronounProvider {
    client: reqwest::Client,
    endpoint: String,
    lookups: Arc<Mutex<Lookups>>,
    requests: Arc<Semaphore>,
    deadline: Duration,
}

impl PronounProvider {
    pub fn new(deadline_ms: u64, cache_ttl: Duration) -> Self {
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .user_agent("dione/0.24.0 (https://github.com/butterflyskies/dione)")
            .timeout(Duration::from_millis(deadline_ms))
            .build()
            .expect("failed to build reqwest client");
        Self {
            client,
            endpoint: PRONOUNDB_LOOKUP.to_owned(),
            lookups: Arc::new(Mutex::new(Lookups {
                answers: RecentMap::new(Some(MAX_CACHED_USERS), Some(cache_ttl)),
                failures: RecentMap::new(Some(MAX_CACHED_USERS), Some(FAILURE_TTL.min(cache_ttl))),
                running: HashMap::new(),
            })),
            requests: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            deadline: Duration::from_millis(deadline_ms),
        }
    }

    /// Look up pronouns for a single Discord user ID.
    /// Returns `None` if not found, not configured, provider error, timeout, or
    /// too many other users being looked up.
    /// Callers asking about the same user at the same time share one request.
    pub async fn lookup(&self, user_id: u64) -> Option<String> {
        let running = {
            let mut lookups = self.lookups.lock().await;
            let now = Instant::now();
            if let Some(answer) = lookups.answers.get(&user_id, now) {
                return answer.clone();
            }
            if lookups.failures.get(&user_id, now).is_some() {
                return None;
            }
            match lookups.running.get(&user_id).cloned() {
                Some(running) => running,
                None if lookups.running.len() >= MAX_RUNNING_LOOKUPS => return None,
                None => {
                    let running = self.start(user_id);
                    lookups.running.insert(user_id, running.clone());
                    running
                }
            }
        };
        running.await
    }

    /// Runs the lookup in its own task, so it finishes and is remembered even
    /// if the caller that started it goes away.
    fn start(&self, user_id: u64) -> Shared<BoxFuture<'static, Option<String>>> {
        tokio::spawn(self.clone().run(user_id))
            .map(|answer| answer.unwrap_or_default())
            .boxed()
            .shared()
    }

    async fn run(self, user_id: u64) -> Option<String> {
        // The deadline includes the wait for a free request.
        let answer = tokio::time::timeout(self.deadline, async {
            let _permit = self.requests.acquire().await;
            self.fetch_from_api(user_id).await
        })
        .await
        .unwrap_or_else(|elapsed| Err(elapsed.into()));

        let mut lookups = self.lookups.lock().await;
        lookups.running.remove(&user_id);
        match answer {
            Ok(answer) => {
                lookups
                    .answers
                    .insert(user_id, answer.clone(), Instant::now());
                answer
            }
            Err(error) => {
                tracing::debug!(user_id, %error, "pronoundb lookup failed");
                lookups.failures.insert(user_id, (), Instant::now());
                None
            }
        }
    }

    /// The user's pronouns, or `Ok(None)` when PronounDB has none for them.
    async fn fetch_from_api(&self, user_id: u64) -> Result<Option<String>, LookupError> {
        let url = format!("{}?platform=discord&ids={user_id}", self.endpoint);
        let response = self.client.get(&url).send().await?;
        // A redirect that can't be followed arrives here as an answer too.
        if !response.status().is_success() {
            return Err(LookupError::Status(response.status()));
        }
        let body = read_capped(response, MAX_RESPONSE_BYTES).await?;
        let body: serde_json::Value = serde_json::from_slice(&body)?;

        let sets: Vec<String> = body
            .pointer(&format!("/{user_id}/sets/en"))
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|set| set.as_str().map(String::from))
            .collect();
        Ok(sets_to_display(&sets))
    }
}

/// Top-level pronoun service that combines config + provider.
pub struct PronounService {
    provider: PronounProvider,
    excluded_users: std::collections::HashSet<u64>,
}

impl PronounService {
    pub fn new(
        excluded_users: std::collections::HashSet<u64>,
        deadline_ms: u64,
        cache_ttl: Duration,
    ) -> Self {
        Self {
            provider: PronounProvider::new(deadline_ms, cache_ttl),
            excluded_users,
        }
    }

    /// Returns the display name with pronouns appended, if available.
    /// Queries PronounDB for all users except those in the exclude list.
    pub async fn resolve_display_name(&self, user_id: u64, display_name: &str) -> String {
        if self.excluded_users.contains(&user_id) {
            return display_name.to_string();
        }

        let pronouns = self.provider.lookup(user_id).await;
        crate::core::identity_display::display_name_with_pronouns(display_name, pronouns.as_deref())
    }

    pub fn is_excluded(&self, user_id: u64) -> bool {
        self.excluded_users.contains(&user_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn test_pronoundb_set_mapping() {
        assert_eq!(pronoundb_set_to_display("he"), Some("he/him"));
        assert_eq!(pronoundb_set_to_display("she"), Some("she/her"));
        assert_eq!(pronoundb_set_to_display("they"), Some("they/them"));
        assert_eq!(pronoundb_set_to_display("it"), Some("it/its"));
        assert_eq!(pronoundb_set_to_display("any"), Some("any pronouns"));
        assert_eq!(pronoundb_set_to_display("other"), Some("other pronouns"));
        assert_eq!(pronoundb_set_to_display("ask"), Some("ask me my pronouns"));
        assert_eq!(
            pronoundb_set_to_display("avoid"),
            Some("avoid pronouns, use my name")
        );
        assert_eq!(pronoundb_set_to_display("unknown_set"), None);
    }

    #[test]
    fn test_sets_to_display_single() {
        let sets = vec!["she".to_string()];
        assert_eq!(sets_to_display(&sets), Some("she/her".to_string()));
    }

    #[test]
    fn test_sets_to_display_multiple() {
        let sets = vec!["she".to_string(), "they".to_string()];
        assert_eq!(
            sets_to_display(&sets),
            Some("she/her or they/them".to_string())
        );
    }

    #[test]
    fn test_sets_to_display_empty() {
        let sets: Vec<String> = vec![];
        assert_eq!(sets_to_display(&sets), None);
    }

    #[test]
    fn test_sets_to_display_unknown_only() {
        let sets = vec!["xyzzy".to_string()];
        assert_eq!(sets_to_display(&sets), None);
    }

    #[test]
    fn test_sets_to_display_mixed_known_unknown() {
        let sets = vec!["they".to_string(), "xyzzy".to_string()];
        assert_eq!(sets_to_display(&sets), Some("they/them".to_string()));
    }

    #[tokio::test]
    async fn test_service_skips_excluded_users() {
        let mut excluded = std::collections::HashSet::new();
        excluded.insert(12345u64);
        let service = PronounService::new(excluded, 500, Duration::from_secs(300));
        let result = service.resolve_display_name(12345, "TestUser").await;
        assert_eq!(result, "TestUser");
    }

    #[tokio::test]
    async fn test_service_non_excluded_but_provider_fails() {
        let service = PronounService::new(
            std::collections::HashSet::new(),
            100,
            Duration::from_secs(300),
        );
        let result = service.resolve_display_name(12345, "TestUser").await;
        assert_eq!(result, "TestUser");
    }
    #[tokio::test]
    async fn cached_pronouns_do_not_override_explicit_display_suffix() {
        let service = PronounService::new(
            std::collections::HashSet::new(),
            100,
            Duration::from_secs(300),
        );
        service.provider.lookups.lock().await.answers.insert(
            42,
            Some("she/her".to_owned()),
            Instant::now(),
        );
        assert_eq!(
            service.resolve_display_name(42, "Carol (xe/it)").await,
            "Carol (xe/it)"
        );
        assert_eq!(
            service.resolve_display_name(42, "Alex (admin)").await,
            "Alex (admin) (she/her)"
        );
    }

    /// A fake PronounDB in which everyone uses "she/her".
    struct FakePronounDb {
        endpoint: String,
        /// One entry per request received.
        requests: Arc<std::sync::Mutex<Vec<u64>>>,
        /// Each response takes one permit.
        gate: Arc<Semaphore>,
    }

    impl FakePronounDb {
        /// Answers each request with `respond(json)`.
        async fn start(respond: fn(String) -> String) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}/lookup", listener.local_addr().unwrap());
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let gate = Arc::new(Semaphore::new(0));
            let (received, open) = (Arc::clone(&requests), Arc::clone(&gate));
            tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let (received, open) = (Arc::clone(&received), Arc::clone(&open));
                    tokio::spawn(async move {
                        let mut request = [0u8; 4096];
                        let read = stream.read(&mut request).await.unwrap();
                        let request = String::from_utf8_lossy(&request[..read]).into_owned();
                        let user_id: u64 = request
                            .split_once("&ids=")
                            .and_then(|(_, rest)| rest.split_whitespace().next())
                            .and_then(|id| id.parse().ok())
                            .unwrap();
                        received.lock().unwrap().push(user_id);
                        open.acquire().await.unwrap().forget();
                        let json = format!(r#"{{"{user_id}":{{"sets":{{"en":["she"]}}}}}}"#);
                        // The client may have given up already.
                        let _ = stream.write_all(respond(json).as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            });
            Self {
                endpoint,
                requests,
                gate,
            }
        }

        /// One that answers at once.
        async fn open(respond: fn(String) -> String) -> Self {
            let fake = Self::start(respond).await;
            fake.gate.add_permits(1000);
            fake
        }

        fn provider(&self, deadline_ms: u64) -> PronounProvider {
            let mut provider = PronounProvider::new(deadline_ms, Duration::from_secs(300));
            provider.endpoint = self.endpoint.clone();
            provider
        }

        fn received(&self) -> usize {
            self.requests.lock().unwrap().len()
        }

        /// Waits for `count` requests, then long enough for one too many to show.
        async fn settle_at(&self, count: usize) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while self.received() < count {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the expected requests arrive");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(self.received(), count);
        }
    }

    fn sized(body: String) -> String {
        with_status("200 OK", &body)
    }

    fn with_status(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn chunked(body: String) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
             {:x}\r\n{body}\r\n0\r\n\r\n",
            body.len()
        )
    }

    /// The same JSON, padded with spaces to `bytes`. It stays valid.
    fn padded(json: String, bytes: u64) -> String {
        format!("{json:<width$}", width = usize::try_from(bytes).unwrap())
    }

    /// How the fake answers, and what is expected of it.
    type Case<T> = (fn(String) -> String, T);

    #[tokio::test]
    async fn an_answer_over_the_size_limit_is_refused() {
        let respond: [Case<Option<&str>>; 4] = [
            (
                |json| sized(padded(json, MAX_RESPONSE_BYTES)),
                Some("she/her"),
            ),
            (|json| sized(padded(json, MAX_RESPONSE_BYTES + 1)), None),
            (
                |json| chunked(padded(json, MAX_RESPONSE_BYTES)),
                Some("she/her"),
            ),
            (|json| chunked(padded(json, MAX_RESPONSE_BYTES + 1)), None),
        ];
        for (case, (respond, expected)) in respond.into_iter().enumerate() {
            let fake = FakePronounDb::open(respond).await;
            let answer = fake.provider(10_000).lookup(7).await;
            assert_eq!(answer.as_deref(), expected, "case {case}");
        }
    }

    /// Only a 2xx answer counts, whatever its body says. Anything else is a
    /// failure and is forgotten after a minute, unlike a real "none".
    #[tokio::test]
    async fn only_a_successful_answer_is_remembered_for_the_cache_ttl() {
        let respond: [Case<bool>; 4] = [
            (|_| with_status("200 OK", "{}"), true),
            (|json| with_status("302 Found", &json), false),
            (|_| with_status("300 Multiple Choices", "{}"), false),
            (
                |json| with_status("500 Internal Server Error", &json),
                false,
            ),
        ];
        for (case, (respond, is_answer)) in respond.into_iter().enumerate() {
            let fake = FakePronounDb::open(respond).await;
            let provider = fake.provider(10_000);
            assert_eq!(provider.lookup(7).await, None, "case {case}");

            let mut lookups = provider.lookups.lock().await;
            let (now, later) = (Instant::now(), Instant::now() + FAILURE_TTL);
            let failed = lookups.failures.get(&7, now).is_some();
            assert_eq!(failed, !is_answer, "case {case}");
            assert_eq!(lookups.failures.get(&7, later), None, "case {case}");
            let answered = lookups.answers.get(&7, later).is_some();
            assert_eq!(answered, is_answer, "case {case}");
        }
    }

    #[tokio::test]
    async fn the_cache_drops_the_oldest_user_at_its_limit() {
        let fake = FakePronounDb::open(sized).await;
        let provider = fake.provider(10_000);
        for user_id in 1..=MAX_CACHED_USERS as u64 {
            let mut lookups = provider.lookups.lock().await;
            lookups.answers.insert(user_id, None, Instant::now());
        }

        let newest = MAX_CACHED_USERS as u64 + 1;
        assert_eq!(provider.lookup(newest).await.as_deref(), Some("she/her"));

        let mut lookups = provider.lookups.lock().await;
        assert_eq!(lookups.answers.len(), MAX_CACHED_USERS);
        assert_eq!(lookups.answers.get(&1, Instant::now()), None);
        assert!(lookups.answers.get(&newest, Instant::now()).is_some());
    }

    #[tokio::test]
    async fn only_a_few_requests_are_open_at_once() {
        let fake = FakePronounDb::start(sized).await;
        let provider = fake.provider(10_000);
        let users = 1..=MAX_CONCURRENT_REQUESTS as u64 + 3;
        let lookups = futures_util::future::join_all(users.map(|user| provider.lookup(user)));

        let (answers, ()) = tokio::join!(lookups, async {
            fake.settle_at(MAX_CONCURRENT_REQUESTS).await;
            fake.gate.add_permits(1000);
        });

        assert_eq!(answers.len(), MAX_CONCURRENT_REQUESTS + 3);
        assert!(answers.iter().all(|answer| answer.is_some()));
    }

    #[tokio::test]
    async fn past_the_limit_only_users_already_being_looked_up_get_an_answer() {
        let fake = FakePronounDb::start(sized).await;
        let provider = fake.provider(10_000);
        let (first, newcomer) = (1, MAX_RUNNING_LOOKUPS as u64 + 1);
        let lookups =
            futures_util::future::join_all((first..newcomer).map(|user| provider.lookup(user)));

        let (answers, ()) = tokio::join!(lookups, async {
            fake.settle_at(MAX_CONCURRENT_REQUESTS).await;
            assert_eq!(provider.lookup(newcomer).await, None);
            let running = provider.lookups.lock().await.running.len();
            assert_eq!(running, MAX_RUNNING_LOOKUPS);

            let (shared, ()) = tokio::join!(provider.lookup(first), async {
                fake.gate.add_permits(1000);
            });
            assert_eq!(shared.as_deref(), Some("she/her"));
        });
        assert!(answers.iter().all(|answer| answer.is_some()));
        assert_eq!(fake.received(), MAX_RUNNING_LOOKUPS);

        // Being turned away is not remembered as a failure.
        let answer = provider.lookup(newcomer).await;
        assert_eq!(answer.as_deref(), Some("she/her"));
    }

    #[tokio::test]
    async fn messages_from_one_user_share_one_request() {
        let fake = FakePronounDb::start(sized).await;
        let provider = fake.provider(10_000);
        let lookups = futures_util::future::join_all((0..5).map(|_| provider.lookup(7)));

        let (answers, ()) = tokio::join!(lookups, async {
            fake.settle_at(1).await;
            fake.gate.add_permits(1000);
        });

        assert_eq!(answers, vec![Some("she/her".to_owned()); 5]);
        assert_eq!(fake.received(), 1);
        assert!(provider.lookups.lock().await.running.is_empty());
    }

    /// Waiting for a free request counts towards the deadline, and a failure
    /// is not asked again at once.
    #[tokio::test]
    async fn a_stuck_provider_delays_no_message_past_the_deadline() {
        let fake = FakePronounDb::start(sized).await;
        let deadline = Duration::from_secs(1);
        let provider = fake.provider(1_000);
        let users = 1..=MAX_CONCURRENT_REQUESTS as u64 * 2;

        let started = Instant::now();
        let answers =
            futures_util::future::join_all(users.clone().map(|user| provider.lookup(user))).await;
        assert!(answers.iter().all(|answer| answer.is_none()));
        assert!(started.elapsed() < deadline * 2);

        // A lookup that got a slot just before its deadline may still be arriving.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let received = fake.received();
        for user in users {
            assert_eq!(provider.lookup(user).await, None);
        }
        assert_eq!(fake.received(), received);
        let mut lookups = provider.lookups.lock().await;
        assert_eq!(
            lookups.answers.get(&1, Instant::now()),
            None,
            "a failure is not remembered as an answer"
        );
    }

    #[tokio::test]
    async fn an_excluded_user_is_never_looked_up() {
        let fake = FakePronounDb::open(sized).await;
        let service = PronounService {
            provider: fake.provider(10_000),
            excluded_users: [7].into(),
        };

        assert_eq!(service.resolve_display_name(7, "Robin").await, "Robin");
        assert_eq!(fake.received(), 0);
        assert_eq!(
            service.resolve_display_name(8, "Robin").await,
            "Robin (she/her)"
        );
    }
}
