use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::sync::RwLock;

const DEFAULT_NAMEPLATES_URL: &str =
    "https://raw.githubusercontent.com/butterflyskies/construct-nameplates/main/nameplates.yaml";

/// Maximum allowed response body size (64 KiB) — prevents unbounded allocation
/// from a bloated or malicious nameplates file.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// Maximum length of a single pronoun set string after sanitisation.
const MAX_PRONOUN_LEN: usize = 32;

/// Maximum number of pronoun sets per nameplate entry.
const MAX_PRONOUN_SETS: usize = 8;

/// Characters stripped from nameplate strings to prevent Discord
/// markdown/mention injection flowing into the sender-identity field.
fn sanitize_nameplate_string(s: &str, max_len: usize) -> String {
    s.chars()
        .filter(|c| !matches!(c, '@' | '`' | '\n' | '\r' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}'))
        .take(max_len)
        .collect()
}

#[derive(Debug, Clone, Deserialize)]
struct RawNameplate {
    #[serde(default)]
    pronouns: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Nameplate {
    pub pronouns: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct NameplatesFile {
    #[serde(default)]
    nameplates: HashMap<String, RawNameplate>,
}

struct CachedNameplates {
    entries: Arc<HashMap<u64, Nameplate>>,
    fetched_at: Instant,
}

/// Provides construct nameplate data from the construct-nameplates repo.
pub struct NameplateProvider {
    client: reqwest::Client,
    cache: RwLock<Option<CachedNameplates>>,
    url: String,
    ttl: Duration,
    deadline: Duration,
}

impl NameplateProvider {
    pub fn new(deadline_ms: u64, cache_ttl: Duration) -> Self {
        Self::with_url(deadline_ms, cache_ttl, DEFAULT_NAMEPLATES_URL.to_string())
    }

    pub fn with_url(deadline_ms: u64, cache_ttl: Duration, url: String) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(concat!(
                "dione/",
                env!("CARGO_PKG_VERSION"),
                " (https://github.com/butterflyskies/dione)"
            ))
            .timeout(Duration::from_millis(deadline_ms))
            .build()
            .expect("failed to build reqwest client for nameplates");
        Self {
            client,
            cache: RwLock::new(None),
            url,
            ttl: cache_ttl,
            deadline: Duration::from_millis(deadline_ms),
        }
    }

    pub async fn lookup(&self, user_id: u64) -> Option<Nameplate> {
        let entries = self.get_or_fetch().await;
        entries.get(&user_id).cloned()
    }

    async fn get_or_fetch(&self) -> Arc<HashMap<u64, Nameplate>> {
        // Fast path: read lock, check TTL.
        {
            let cache = self.cache.read().await;
            if let Some(ref cached) = *cache {
                if cached.fetched_at.elapsed() < self.ttl {
                    return Arc::clone(&cached.entries);
                }
            }
        }

        // Slow path: fetch and update cache.
        match self.fetch_nameplates().await {
            Some(entries) => {
                let entries = Arc::new(entries);
                let mut cache = self.cache.write().await;
                *cache = Some(CachedNameplates {
                    entries: Arc::clone(&entries),
                    fetched_at: Instant::now(),
                });
                entries
            }
            None => {
                // Negative cache: record the attempt time so we don't retry
                // on every message. Serve stale entries if available.
                let mut cache = self.cache.write().await;
                match cache.as_mut() {
                    Some(cached) => {
                        // Serve stale data, but refresh the timestamp so we
                        // don't re-fetch until the next TTL window.
                        cached.fetched_at = Instant::now();
                        Arc::clone(&cached.entries)
                    }
                    None => {
                        // No prior data — cache an empty map.
                        let empty = Arc::new(HashMap::new());
                        *cache = Some(CachedNameplates {
                            entries: Arc::clone(&empty),
                            fetched_at: Instant::now(),
                        });
                        empty
                    }
                }
            }
        }
    }

    async fn fetch_nameplates(&self) -> Option<HashMap<u64, Nameplate>> {
        let resp =
            match tokio::time::timeout(self.deadline, self.client.get(&self.url).send()).await {
                Ok(Ok(resp)) if resp.status().is_success() => resp,
                Ok(Ok(resp)) => {
                    tracing::debug!(
                        status = %resp.status(),
                        "nameplates fetch returned non-success status"
                    );
                    return None;
                }
                Ok(Err(e)) => {
                    tracing::debug!(error = %e, "nameplates fetch failed");
                    return None;
                }
                Err(_) => {
                    tracing::debug!("nameplates fetch timed out");
                    return None;
                }
            };

        // Check Content-Length before buffering (if the header is present).
        if let Some(len) = resp.content_length() {
            if len as usize > MAX_RESPONSE_BYTES {
                tracing::warn!(
                    content_length = len,
                    max = MAX_RESPONSE_BYTES,
                    "nameplates response too large, skipping"
                );
                return None;
            }
        }

        let body = match resp.text().await {
            Ok(t) if t.len() <= MAX_RESPONSE_BYTES => t,
            Ok(t) => {
                tracing::warn!(
                    body_len = t.len(),
                    max = MAX_RESPONSE_BYTES,
                    "nameplates response body too large after read"
                );
                return None;
            }
            Err(e) => {
                tracing::debug!(error = %e, "nameplates response read failed");
                return None;
            }
        };

        let file: NameplatesFile = match serde_yaml::from_str(&body) {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(error = %e, "nameplates yaml parse failed");
                return None;
            }
        };

        parse_nameplates(file)
    }
}

/// Parse and sanitize nameplate entries from the deserialized file.
/// Separated from the fetch path for testability.
fn parse_nameplates(file: NameplatesFile) -> Option<HashMap<u64, Nameplate>> {
    let entries: HashMap<u64, Nameplate> = file
        .nameplates
        .into_iter()
        .filter_map(|(id_str, raw)| {
            match id_str.parse::<u64>() {
                Ok(id) => {
                    let pronouns: Vec<String> = raw
                        .pronouns
                        .into_iter()
                        .take(MAX_PRONOUN_SETS)
                        .map(|p| sanitize_nameplate_string(&p, MAX_PRONOUN_LEN))
                        .filter(|p| !p.is_empty())
                        .collect();
                    Some((id, Nameplate { pronouns }))
                }
                Err(_) => {
                    tracing::warn!(key = %id_str, "nameplates entry has non-numeric id, skipping");
                    None
                }
            }
        })
        .collect();

    Some(entries)
}

/// Formats a display name with pronouns appended.
/// Separated from the service for testability.
fn format_nameplate_name(display_name: &str, pronouns: &[String]) -> String {
    if pronouns.is_empty() {
        display_name.to_string()
    } else {
        let joined = pronouns.join(" or ");
        format!("{display_name} ({joined})")
    }
}

/// Top-level nameplate service that provides construct nameplate lookups,
/// respecting the same exclusion list as the pronoun service.
pub struct NameplateService {
    provider: NameplateProvider,
    excluded_users: HashSet<u64>,
}

impl NameplateService {
    pub fn new(excluded_users: HashSet<u64>, deadline_ms: u64, cache_ttl: Duration) -> Self {
        Self {
            provider: NameplateProvider::new(deadline_ms, cache_ttl),
            excluded_users,
        }
    }

    #[cfg(test)]
    pub fn with_url(
        excluded_users: HashSet<u64>,
        deadline_ms: u64,
        cache_ttl: Duration,
        url: String,
    ) -> Self {
        Self {
            provider: NameplateProvider::with_url(deadline_ms, cache_ttl, url),
            excluded_users,
        }
    }

    /// Returns the display name with pronouns appended for a bot user, if a
    /// nameplate exists and the user is not excluded.
    pub async fn resolve_display_name(&self, user_id: u64, display_name: &str) -> String {
        if self.excluded_users.contains(&user_id) {
            return display_name.to_string();
        }

        match self.provider.lookup(user_id).await {
            Some(plate) => format_nameplate_name(display_name, &plate.pronouns),
            None => display_name.to_string(),
        }
    }

    pub fn is_excluded(&self, user_id: u64) -> bool {
        self.excluded_users.contains(&user_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Parse tests (exercise parse_nameplates, not just serde derives) ──

    #[test]
    fn test_parse_nameplates_basic() {
        let yaml = r#"
nameplates:
  "1517387857839390800":
    pronouns:
      - she/her
"#;
        let file: NameplatesFile = serde_yaml::from_str(yaml).unwrap();
        let entries = parse_nameplates(file).unwrap();
        assert_eq!(entries.len(), 1);

        let plate = entries.get(&1517387857839390800u64).unwrap();
        assert_eq!(plate.pronouns, vec!["she/her"]);
    }

    #[test]
    fn test_parse_empty_nameplates() {
        let yaml = "nameplates: {}";
        let file: NameplatesFile = serde_yaml::from_str(yaml).unwrap();
        let entries = parse_nameplates(file).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_parse_multiple_pronouns() {
        let yaml = r#"
nameplates:
  "123":
    pronouns:
      - she/her
      - they/them
"#;
        let file: NameplatesFile = serde_yaml::from_str(yaml).unwrap();
        let entries = parse_nameplates(file).unwrap();
        let plate = entries.get(&123u64).unwrap();
        assert_eq!(plate.pronouns, vec!["she/her", "they/them"]);
    }

    #[test]
    fn test_parse_no_pronouns() {
        let yaml = r#"
nameplates:
  "123":
    pronouns: []
"#;
        let file: NameplatesFile = serde_yaml::from_str(yaml).unwrap();
        let entries = parse_nameplates(file).unwrap();
        let plate = entries.get(&123u64).unwrap();
        assert!(plate.pronouns.is_empty());
    }

    #[test]
    fn test_parse_non_numeric_key_skipped() {
        let yaml = r#"
nameplates:
  "lain":
    pronouns:
      - she/her
  "456":
    pronouns:
      - they/them
"#;
        let file: NameplatesFile = serde_yaml::from_str(yaml).unwrap();
        let entries = parse_nameplates(file).unwrap();
        // The "lain" entry should be skipped, "456" should survive.
        assert_eq!(entries.len(), 1);
        assert!(entries.contains_key(&456u64));
    }

    // ── Sanitization tests ──

    #[test]
    fn test_sanitize_strips_dangerous_chars() {
        assert_eq!(
            sanitize_nameplate_string("@everyone she/her", MAX_PRONOUN_LEN),
            "everyone she/her"
        );
        assert_eq!(
            sanitize_nameplate_string("she/her\ninjected line", MAX_PRONOUN_LEN),
            "she/herinjected line"
        );
        assert_eq!(
            sanitize_nameplate_string("`code injection`", MAX_PRONOUN_LEN),
            "code injection"
        );
    }

    #[test]
    fn test_sanitize_truncates_long_strings() {
        let long_pronoun = "a".repeat(100);
        let result = sanitize_nameplate_string(&long_pronoun, MAX_PRONOUN_LEN);
        assert_eq!(result.len(), MAX_PRONOUN_LEN);
    }

    // ── Display-name formatting tests ──

    #[test]
    fn test_format_nameplate_name_single_pronoun() {
        let result = format_nameplate_name("Lain", &["she/her".to_string()]);
        assert_eq!(result, "Lain (she/her)");
    }

    #[test]
    fn test_format_nameplate_name_multiple_pronouns() {
        let result = format_nameplate_name(
            "Syne",
            &["she/her".to_string(), "they/them".to_string()],
        );
        assert_eq!(result, "Syne (she/her or they/them)");
    }

    #[test]
    fn test_format_nameplate_name_no_pronouns() {
        let result = format_nameplate_name("TestBot", &[]);
        assert_eq!(result, "TestBot");
    }

    // ── Service-level tests ──

    #[test]
    fn test_service_excluded_user_returns_original() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut excluded = HashSet::new();
            excluded.insert(12345u64);
            // Use an unreachable URL — the exclusion check should return
            // before any fetch is attempted.
            let service = NameplateService::with_url(
                excluded,
                50,
                Duration::from_secs(3600),
                "http://[::1]:1/does-not-exist".to_string(),
            );
            let result = service.resolve_display_name(12345, "ExcludedBot").await;
            assert_eq!(result, "ExcludedBot");
        });
    }

    #[test]
    fn test_service_non_excluded_but_provider_fails() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let service = NameplateService::with_url(
                HashSet::new(),
                50,
                Duration::from_secs(3600),
                "http://[::1]:1/does-not-exist".to_string(),
            );
            let result = service.resolve_display_name(99999, "Unknown").await;
            assert_eq!(result, "Unknown");
        });
    }
}
