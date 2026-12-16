//! Shared bounds for outbound HTTP: client policy, response-body caps, Retry-After parsing and
//! the 429 retry loop used by PluralKit and the GAIE archive.

use reqwest::{
    ClientBuilder, RequestBuilder, Response, StatusCode,
    header::{HeaderMap, RETRY_AFTER},
    redirect::Policy,
};
use std::time::{Duration, Instant};
use thiserror::Error;

/// Longest wait `send_retrying_429` makes before a retry.
const MAX_RETRY_429_DELAY: Duration = Duration::from_secs(30);
/// First `Doubling` fallback wait.
const INITIAL_RETRY_429_DELAY: Duration = Duration::from_millis(100);

/// The wait after a 429 that carries no usable Retry-After, chosen per caller.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Retry429Fallback {
    /// 100 ms, doubling per attempt.
    Doubling,
    /// The same wait before every retry.
    Fixed(Duration),
}

/// A rustls client that follows no redirect, sends no referer and bounds every request by
/// `total`. Callers add their own values (headers, `https_only`, connect timeout) before `build`.
pub(crate) fn bounded_client_builder(total: Duration) -> ClientBuilder {
    reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(Policy::none())
        .referer(false)
        .timeout(total)
}

/// Why a capped body read failed.
#[derive(Debug, Error)]
pub(crate) enum CappedReadError {
    /// The declared or accumulated size passed the limit; `observed` is that size.
    #[error("response body of at least {observed} bytes exceeds its limit")]
    TooLarge { observed: u64 },
    #[error("response body read failed")]
    Transport(#[source] reqwest::Error),
}

/// Reads a response body of at most `limit` bytes. A Content-Length over the limit is refused
/// before reading; otherwise chunks accumulate until one would pass the limit.
pub(crate) async fn read_capped(
    mut response: Response,
    limit: u64,
) -> Result<Vec<u8>, CappedReadError> {
    let declared = response.content_length();
    if let Some(observed) = declared.filter(|length| *length > limit) {
        return Err(CappedReadError::TooLarge { observed });
    }
    let capacity = declared
        .and_then(|length| usize::try_from(length).ok())
        .unwrap_or(0);
    let mut body = Vec::with_capacity(capacity);
    while let Some(chunk) = response.chunk().await.map_err(CappedReadError::Transport)? {
        let observed = u64::try_from(body.len())
            .unwrap_or(u64::MAX)
            .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        if observed > limit {
            return Err(CappedReadError::TooLarge { observed });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Parses Retry-After as finite non-negative decimal seconds or an HTTP-date. A past date
/// gives zero; a value too large for `Duration` saturates.
pub(crate) fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse::<f64>() {
        if !seconds.is_finite() || seconds < 0.0 {
            return None;
        }
        return Some(Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX));
    }

    let retry_at = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    Some(
        retry_at
            .signed_duration_since(chrono::Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO),
    )
}

/// Sends the request `build` makes, retrying only 429 responses, for at most `max_attempts`
/// sends. Returns the first non-429 response, or the last 429 once attempts run out.
pub(crate) async fn send_retrying_429(
    build: impl Fn() -> RequestBuilder,
    max_attempts: u32,
    fallback: Retry429Fallback,
) -> Result<Response, reqwest::Error> {
    let mut attempt = 0u32;
    loop {
        let started = Instant::now();
        let response = build().send().await?;
        tracing::debug!(
            http.status = %response.status(),
            http.endpoint = %safe_http_endpoint(response.url()),
            elapsed_ms = started.elapsed().as_millis(),
            attempt,
            "HTTP request completed"
        );
        if response.status() != StatusCode::TOO_MANY_REQUESTS
            || attempt.saturating_add(1) >= max_attempts
        {
            return Ok(response);
        }
        tokio::time::sleep(retry_429_delay(response.headers(), attempt, fallback)).await;
        attempt += 1;
    }
}

/// The wait before retry `attempt + 1`: Retry-After, or with no usable header the caller's
/// fallback, clamped to 30 s.
fn retry_429_delay(headers: &HeaderMap, attempt: u32, fallback: Retry429Fallback) -> Duration {
    parse_retry_after(headers)
        .unwrap_or_else(|| match fallback {
            Retry429Fallback::Doubling => INITIAL_RETRY_429_DELAY
                .saturating_mul(2u32.checked_pow(attempt).unwrap_or(u32::MAX)),
            Retry429Fallback::Fixed(delay) => delay,
        })
        .min(MAX_RETRY_429_DELAY)
}

/// The origin and path of `url`, without credentials, query or fragment, for logs.
pub(crate) fn safe_http_endpoint(url: &reqwest::Url) -> String {
    format!("{}{}", url.origin().ascii_serialization(), url.path())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use test_case::test_case;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    /// Serves each scripted raw response to one connection, in order, and counts requests.
    async fn scripted_server(responses: Vec<Vec<u8>>) -> (reqwest::Url, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let served = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&served);
        tokio::spawn(async move {
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await.unwrap();
                counter.fetch_add(1, Ordering::SeqCst);
                stream.write_all(&response).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        let url = reqwest::Url::parse(&format!("http://{address}/resource")).unwrap();
        (url, served)
    }

    fn sized(status: &str, extra_headers: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    async fn get(url: reqwest::Url) -> Response {
        reqwest::get(url).await.unwrap()
    }

    #[tokio::test]
    async fn read_capped_allows_a_body_of_exactly_the_limit() {
        let (url, _) = scripted_server(vec![sized("200 OK", "", "abcd")]).await;

        let body = read_capped(get(url).await, 4).await.unwrap();

        assert_eq!(body, b"abcd");
    }

    #[tokio::test]
    async fn read_capped_refuses_a_content_length_over_the_limit_before_reading() {
        let (url, _) = scripted_server(vec![sized("200 OK", "", "abcde")]).await;

        let error = read_capped(get(url).await, 4).await.unwrap_err();

        assert!(matches!(error, CappedReadError::TooLarge { observed: 5 }));
    }

    #[tokio::test]
    async fn read_capped_refuses_chunks_that_pass_the_limit_without_content_length() {
        let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n".to_vec();
        let (url, _) = scripted_server(vec![chunked]).await;

        let error = read_capped(get(url).await, 4).await.unwrap_err();

        assert!(matches!(error, CappedReadError::TooLarge { observed: 5 }));
    }

    #[tokio::test]
    async fn read_capped_reports_a_truncated_body_as_transport() {
        let truncated =
            b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc".to_vec();
        let (url, _) = scripted_server(vec![truncated]).await;

        let error = read_capped(get(url).await, 64).await.unwrap_err();

        assert!(matches!(error, CappedReadError::Transport(_)));
    }

    fn retry_after(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test_case("7", Some(Duration::from_secs(7)); "integer seconds")]
    #[test_case(" 1.5 ", Some(Duration::from_millis(1500)); "trimmed decimal seconds")]
    #[test_case("0", Some(Duration::ZERO); "zero")]
    #[test_case("Wed, 21 Oct 2015 07:28:00 GMT", Some(Duration::ZERO); "past date")]
    #[test_case("soon", None; "garbage")]
    #[test_case("-1", None; "negative")]
    #[test_case("NaN", None; "nan")]
    #[test_case("inf", None; "infinite")]
    fn parse_retry_after_reads_seconds_and_dates(value: &str, expected: Option<Duration>) {
        assert_eq!(parse_retry_after(&retry_after(value)), expected);
    }

    #[test]
    fn parse_retry_after_reads_a_future_http_date() {
        let at = chrono::Utc::now() + chrono::Duration::seconds(120);
        let headers = retry_after(&at.to_rfc2822());

        let delay = parse_retry_after(&headers).unwrap();

        assert!(delay > Duration::from_secs(110) && delay <= Duration::from_secs(120));
    }

    #[test]
    fn parse_retry_after_is_absent_without_the_header() {
        assert_eq!(parse_retry_after(&HeaderMap::new()), None);
    }

    const FIXED_7S: Retry429Fallback = Retry429Fallback::Fixed(Duration::from_secs(7));

    #[test_case(retry_after("2.5"), 0, Retry429Fallback::Doubling, Duration::from_millis(2500); "header honored")]
    #[test_case(retry_after("2.5"), 0, FIXED_7S, Duration::from_millis(2500); "header beats a fixed fallback")]
    #[test_case(retry_after("600"), 0, Retry429Fallback::Doubling, Duration::from_secs(30); "header clamped to 30 s")]
    #[test_case(HeaderMap::new(), 0, Retry429Fallback::Doubling, Duration::from_millis(100); "fallback first attempt")]
    #[test_case(HeaderMap::new(), 3, Retry429Fallback::Doubling, Duration::from_millis(800); "fallback doubles")]
    #[test_case(HeaderMap::new(), 20, Retry429Fallback::Doubling, Duration::from_secs(30); "fallback capped at 30 s")]
    #[test_case(HeaderMap::new(), 0, FIXED_7S, Duration::from_secs(7); "fixed fallback first attempt")]
    #[test_case(retry_after("soon"), 3, FIXED_7S, Duration::from_secs(7); "fixed fallback stays fixed")]
    #[test_case(HeaderMap::new(), 0, Retry429Fallback::Fixed(Duration::from_secs(60)), Duration::from_secs(30); "fixed fallback capped at 30 s")]
    fn retry_429_delay_clamps_the_header_and_falls_back_per_caller(
        headers: HeaderMap,
        attempt: u32,
        fallback: Retry429Fallback,
        expected: Duration,
    ) {
        assert_eq!(retry_429_delay(&headers, attempt, fallback), expected);
    }

    #[tokio::test]
    async fn send_retrying_429_returns_the_first_non_429_response() {
        let limited = sized("429 Too Many Requests", "Retry-After: 0\r\n", "");
        let (url, served) = scripted_server(vec![limited, sized("200 OK", "", "done")]).await;
        let client = reqwest::Client::new();

        let response = send_retrying_429(|| client.get(url.clone()), 5, Retry429Fallback::Doubling)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(served.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn send_retrying_429_returns_the_last_429_once_attempts_run_out() {
        let limited = sized("429 Too Many Requests", "Retry-After: 0\r\n", "");
        let (url, served) = scripted_server(vec![
            limited.clone(),
            limited.clone(),
            limited,
            sized("200 OK", "", "never sent"),
        ])
        .await;
        let client = reqwest::Client::new();

        let response = send_retrying_429(|| client.get(url.clone()), 3, Retry429Fallback::Doubling)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(served.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn safe_http_endpoint_strips_credentials_query_and_fragment() {
        let url = reqwest::Url::parse(
            "https://user:password@cdn.discordapp.com/attachments/1/a.txt?ex=abc&sig=secret#frag",
        )
        .unwrap();
        let safe = safe_http_endpoint(&url);

        assert_eq!(safe, "https://cdn.discordapp.com/attachments/1/a.txt");
        assert!(!safe.contains("password"));
        assert!(!safe.contains("sig="));
        assert!(!safe.contains("frag"));
    }
}
