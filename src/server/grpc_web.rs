//! Browser access to the primary listener through gRPC-Web.

use http::{HeaderValue, Method, Request, Response, StatusCode, Version, header, uri::Authority};
use serde::Deserialize;
use std::{collections::HashSet, net::SocketAddr, sync::Arc, time::Duration};
use tonic_web::GrpcWebLayer;
use tower::{
    ServiceBuilder,
    layer::util::{Identity, Stack},
};
use tower_http::{
    cors::{AllowHeaders, AllowOrigin, CorsLayer, ExposeHeaders},
    validate_request::{ValidateRequest, ValidateRequestHeaderLayer},
};

/// `[server.grpc_web]`: disabled unless explicitly enabled.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GrpcWebSettings {
    pub enabled: bool,
    pub allowed_origins: Vec<String>,
    pub allowed_hosts: Vec<String>,
}

/// The validated form of [`GrpcWebSettings`] for an enabled listener.
#[derive(Clone, Debug)]
pub(super) struct GrpcWebPolicy {
    origins: Arc<Vec<HeaderValue>>,
    hosts: Arc<HashSet<String>>,
}

/// The layers of [`GrpcWebPolicy::layer`], outermost first.
pub(super) type GrpcWebLayers = Stack<
    GrpcWebLayer,
    Stack<CorsLayer, Stack<ValidateRequestHeaderLayer<GrpcWebPolicy>, Identity>>,
>;

impl GrpcWebSettings {
    /// Validates the entries even while disabled, so a mistake surfaces
    /// before the feature is switched on.
    pub(super) fn policy(&self, listen: SocketAddr) -> Result<Option<GrpcWebPolicy>, String> {
        let origins = self
            .allowed_origins
            .iter()
            .map(|origin| parse_origin(origin))
            .collect::<Result<Vec<_>, _>>()?;
        let mut hosts = self
            .allowed_hosts
            .iter()
            .map(|host| parse_host(host))
            .collect::<Result<HashSet<_>, _>>()?;
        if !self.enabled {
            return Ok(None);
        }
        if origins.is_empty() {
            return Err("server.grpc_web.allowed_origins must not be empty when enabled".into());
        }
        if hosts.is_empty() {
            hosts = default_hosts(listen);
        }
        Ok(Some(GrpcWebPolicy {
            origins: Arc::new(origins),
            hosts: Arc::new(hosts),
        }))
    }
}

fn parse_origin(value: &str) -> Result<HeaderValue, String> {
    let invalid = |reason: &str| format!("server.grpc_web.allowed_origins: {value:?} {reason}");
    if value == "*" {
        return Err(invalid("is not allowed; list each origin"));
    }
    let origin = value.to_ascii_lowercase();
    let (authority, default_port) = if let Some(authority) = origin.strip_prefix("http://") {
        (authority, 80)
    } else if let Some(authority) = origin.strip_prefix("https://") {
        (authority, 443)
    } else {
        return Err(invalid("must start with http:// or https://"));
    };
    let authority = parse_authority(authority)
        .map_err(|reason| invalid(&format!("must be an origin without a path: {reason}")))?;
    // Browsers omit the default port, so such an entry would never match.
    if authority.port_u16() == Some(default_port) {
        return Err(invalid("must omit the default port"));
    }
    HeaderValue::from_str(&origin).map_err(|error| invalid(&error.to_string()))
}

fn parse_host(value: &str) -> Result<String, String> {
    parse_authority(value)
        .map_err(|reason| format!("server.grpc_web.allowed_hosts: {value:?} {reason}"))?;
    Ok(canonical_host(value))
}

/// The form in which allowed hosts are stored and request hosts compared:
/// lowercase, and without `:80`, which browsers omit because the listener is
/// plain HTTP.
fn canonical_host(host: &str) -> String {
    let host = host.to_ascii_lowercase();
    match host.strip_suffix(":80") {
        Some(without_port) => without_port.to_owned(),
        None => host,
    }
}

/// Accepts only `host` or `host:port`; `Authority` alone would also accept
/// user information, an empty host and a non-numeric port.
fn parse_authority(value: &str) -> Result<Authority, String> {
    if value.contains(['/', '?', '#', '@']) || value.contains(char::is_whitespace) {
        return Err("must be host or host:port".into());
    }
    let authority = value
        .parse::<Authority>()
        .map_err(|error| error.to_string())?;
    if authority.host().is_empty() {
        return Err("has no host".into());
    }
    let has_port = authority.as_str().len() > authority.host().len();
    if has_port && authority.port_u16().is_none() {
        return Err("has an invalid port".into());
    }
    Ok(authority)
}

/// What a browser sends as `Host` for the listen address.
fn default_hosts(listen: SocketAddr) -> HashSet<String> {
    let mut hosts = HashSet::from([listen.to_string()]);
    if listen.ip().is_loopback() {
        let port = listen.port();
        hosts.extend(["localhost", "127.0.0.1", "[::1]"].map(|host| format!("{host}:{port}")));
    }
    hosts.iter().map(|host| canonical_host(host)).collect()
}

impl GrpcWebPolicy {
    /// The Host and Origin checks first, so they run before CORS answers a
    /// preflight; then CORS; then the gRPC-Web translation, which also rejects
    /// HTTP/1.x requests that are not gRPC-Web, so a page cannot call an RPC
    /// with a `text/plain` POST that needs no preflight.
    pub(super) fn layer(&self) -> GrpcWebLayers {
        ServiceBuilder::new()
            .layer(ValidateRequestHeaderLayer::custom(self.clone()))
            .layer(self.cors())
            .layer(GrpcWebLayer::new())
            .into_inner()
    }

    fn cors(&self) -> CorsLayer {
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(self.origins.iter().cloned()))
            .allow_methods([Method::POST])
            // gRPC metadata travels in arbitrary request headers.
            .allow_headers(AllowHeaders::mirror_request())
            .expose_headers(ExposeHeaders::list([
                header::HeaderName::from_static("grpc-status"),
                header::HeaderName::from_static("grpc-message"),
                header::HeaderName::from_static("grpc-status-details-bin"),
            ]))
            // Safe to cache: the origin is enforced on every request.
            .max_age(Duration::from_secs(24 * 60 * 60))
    }

    /// HTTP/2 is exempt because browsers cannot speak cleartext HTTP/2. A
    /// request without `Origin` does not come from a browser page.
    fn allows<B>(&self, request: &Request<B>) -> bool {
        if request.version() >= Version::HTTP_2 {
            return true;
        }
        let headers = request.headers();
        let host_allowed = headers
            .get(header::HOST)
            .and_then(|host| host.to_str().ok())
            .is_some_and(|host| self.hosts.contains(&canonical_host(host)));
        let origin_allowed = headers.get(header::ORIGIN).is_none_or(|origin| {
            self.origins
                .iter()
                .any(|allowed| allowed.as_bytes().eq_ignore_ascii_case(origin.as_bytes()))
        });
        host_allowed && origin_allowed
    }
}

/// Forbids, before routing, HTTP/1.x requests whose `Host` is not allowed, so
/// a DNS-rebound page cannot reach the listener, and those whose `Origin` is
/// not allowed, so cross-site requests do not rely on the browser's preflight
/// alone; CORS only decides which responses a page may read.
impl<B> ValidateRequest<B> for GrpcWebPolicy {
    type ResponseBody = tonic::body::Body;

    fn validate(&mut self, request: &mut Request<B>) -> Result<(), Response<Self::ResponseBody>> {
        if self.allows(request) {
            return Ok(());
        }
        let mut forbidden = Response::new(Self::ResponseBody::default());
        *forbidden.status_mut() = StatusCode::FORBIDDEN;
        Err(forbidden)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use tonic::body::Body;
    use tower::{Layer as _, Service, ServiceExt as _, service_fn};

    const LOOPBACK: &str = "127.0.0.1:50051";
    const ORIGIN: &str = "http://localhost:5173";
    const HOST: &str = "localhost:50051";

    fn enabled(origins: &[&str], hosts: &[&str]) -> GrpcWebSettings {
        GrpcWebSettings {
            enabled: true,
            allowed_origins: origins.iter().map(|value| value.to_string()).collect(),
            allowed_hosts: hosts.iter().map(|value| value.to_string()).collect(),
        }
    }

    fn policy(settings: &GrpcWebSettings, listen: &str) -> Result<GrpcWebPolicy, String> {
        settings
            .policy(listen.parse().expect("listen address"))
            .map(|policy| policy.expect("enabled settings yield a policy"))
    }

    fn loopback_policy() -> GrpcWebPolicy {
        policy(&enabled(&[ORIGIN], &[]), LOOPBACK).unwrap()
    }

    fn ok_service()
    -> impl Service<Request<()>, Response = Response<Body>, Error = Infallible> + Clone {
        service_fn(|_: Request<()>| async { Ok::<_, Infallible>(Response::new(Body::default())) })
    }

    fn hosts(policy: &GrpcWebPolicy) -> HashSet<&str> {
        policy.hosts.iter().map(String::as_str).collect()
    }

    fn assert_rejected(settings: GrpcWebSettings, expected: &str) {
        let error = policy(&settings, LOOPBACK).expect_err("settings must be rejected");
        assert!(error.contains(expected), "`{expected}` not in: {error}");
    }

    #[test]
    fn disabled_by_default() {
        let settings: GrpcWebSettings = toml::from_str("").expect("empty table");
        assert!(!settings.enabled);
        assert!(
            settings
                .policy(LOOPBACK.parse().unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn rejects_unknown_keys() {
        let error = toml::from_str::<GrpcWebSettings>("allowed_origin = []")
            .expect_err("a misspelt key must not be ignored");
        assert!(error.to_string().contains("allowed_origin"), "{error}");
    }

    #[test]
    fn accepts_one_origin() {
        let policy = policy(&enabled(&[ORIGIN], &[]), LOOPBACK).unwrap();
        assert_eq!(*policy.origins, [ORIGIN]);
    }

    #[test]
    fn rejects_enabled_without_origins() {
        assert_rejected(enabled(&[], &[]), "allowed_origins must not be empty");
    }

    #[test]
    fn rejects_invalid_origins() {
        for origin in [
            "*",
            "localhost:5173",
            "ftp://localhost",
            "http://",
            "http://localhost:5173/",
            "http://localhost/app",
            "http://localhost?x=1",
            "http://localhost#x",
            "http://user@localhost",
            "http://local host",
            "http://localhost:port",
            "http://localhost:80",
            "https://localhost:443",
        ] {
            assert_rejected(enabled(&[origin], &[]), "allowed_origins");
        }
    }

    #[test]
    fn rejects_invalid_hosts() {
        for host in [
            "",
            "user@localhost:50051",
            "localhost/x",
            "local host",
            ":50051",
            "localhost:port",
        ] {
            assert_rejected(enabled(&[ORIGIN], &[host]), "allowed_hosts");
        }
    }

    #[test]
    fn rejects_invalid_entries_while_disabled() {
        let settings = GrpcWebSettings {
            enabled: false,
            ..enabled(&["*"], &[])
        };
        assert!(settings.policy(LOOPBACK.parse().unwrap()).is_err());
    }

    #[test]
    fn lowercases_origins_and_hosts() {
        let policy = policy(
            &enabled(&["HTTP://LocalHost:5173"], &["LocalHost:50051"]),
            LOOPBACK,
        )
        .unwrap();
        assert_eq!(*policy.origins, [ORIGIN]);
        assert_eq!(hosts(&policy), HashSet::from(["localhost:50051"]));
    }

    #[test]
    fn defaults_hosts_to_loopback_names_of_the_listen_port() {
        let ipv4 = policy(&enabled(&[ORIGIN], &[]), "127.0.0.1:50051").unwrap();
        assert_eq!(
            hosts(&ipv4),
            HashSet::from(["127.0.0.1:50051", "localhost:50051", "[::1]:50051"])
        );
        let ipv6 = policy(&enabled(&[ORIGIN], &[]), "[::1]:7000").unwrap();
        assert_eq!(
            hosts(&ipv6),
            HashSet::from(["127.0.0.1:7000", "localhost:7000", "[::1]:7000"])
        );
    }

    #[test]
    fn defaults_hosts_to_the_listen_address_when_not_loopback() {
        let policy = policy(&enabled(&[ORIGIN], &[]), "0.0.0.0:50051").unwrap();
        assert_eq!(hosts(&policy), HashSet::from(["0.0.0.0:50051"]));
    }

    #[test]
    fn port_80_is_the_same_as_no_port() {
        let loopback = policy(&enabled(&[ORIGIN], &[]), "127.0.0.1:80").unwrap();
        assert_eq!(
            hosts(&loopback),
            HashSet::from(["127.0.0.1", "localhost", "[::1]"])
        );
        let ipv6 = policy(&enabled(&[ORIGIN], &[]), "[::]:80").unwrap();
        assert_eq!(hosts(&ipv6), HashSet::from(["[::]"]));
        let explicit = policy(&enabled(&[ORIGIN], &["Tracker.test:80"]), LOOPBACK).unwrap();
        assert_eq!(hosts(&explicit), HashSet::from(["tracker.test"]));

        for host in ["localhost", "localhost:80", "LOCALHOST:80"] {
            let request = Request::builder()
                .header(header::HOST, host)
                .body(())
                .unwrap();
            assert!(loopback.allows(&request), "{host}");
        }
    }

    #[test]
    fn explicit_hosts_replace_the_defaults() {
        let policy = policy(&enabled(&[ORIGIN], &["tracker.test:8080"]), LOOPBACK).unwrap();
        assert_eq!(hosts(&policy), HashSet::from(["tracker.test:8080"]));
    }

    async fn guard_status(
        version: Version,
        host: Option<&str>,
        origin: Option<&str>,
    ) -> StatusCode {
        let mut request = Request::builder().version(version).uri("/any");
        if let Some(host) = host {
            request = request.header(header::HOST, host);
        }
        if let Some(origin) = origin {
            request = request.header(header::ORIGIN, origin);
        }
        ValidateRequestHeaderLayer::custom(loopback_policy())
            .layer(ok_service())
            .oneshot(request.body(()).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn guard_accepts_allowed_hosts_and_origins_case_insensitively() {
        for host in [HOST, "LOCALHOST:50051", "127.0.0.1:50051"] {
            for origin in [None, Some(ORIGIN), Some("HTTP://LOCALHOST:5173")] {
                assert_eq!(
                    guard_status(Version::HTTP_11, Some(host), origin).await,
                    StatusCode::OK,
                    "{host} {origin:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn guard_forbids_other_or_missing_hosts_over_http1() {
        for version in [Version::HTTP_10, Version::HTTP_11] {
            for host in [Some("evil.test:50051"), Some("localhost:1"), None] {
                assert_eq!(
                    guard_status(version, host, Some(ORIGIN)).await,
                    StatusCode::FORBIDDEN,
                    "{version:?} {host:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn guard_forbids_other_origins_over_http1() {
        for origin in ["http://evil.test", "null", "http://localhost:5174"] {
            assert_eq!(
                guard_status(Version::HTTP_11, Some(HOST), Some(origin)).await,
                StatusCode::FORBIDDEN,
                "{origin}"
            );
        }
    }

    #[tokio::test]
    async fn guard_leaves_http2_alone() {
        assert_eq!(
            guard_status(
                Version::HTTP_2,
                Some("evil.test:50051"),
                Some("http://evil.test")
            )
            .await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn cors_allows_only_listed_origins() {
        let cors = loopback_policy().cors().layer(ok_service());
        let preflight = |origin: &str| {
            Request::builder()
                .method("OPTIONS")
                .uri("/any")
                .header(header::ORIGIN, origin)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "x-grpc-web")
                .body(())
                .unwrap()
        };

        let allowed = cors.clone().oneshot(preflight(ORIGIN)).await.unwrap();
        let headers = allowed.headers();
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], ORIGIN);
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_METHODS], "POST");
        assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_HEADERS], "x-grpc-web");
        assert_eq!(headers[header::ACCESS_CONTROL_MAX_AGE], "86400");

        let other = cors.oneshot(preflight("http://evil.test")).await.unwrap();
        assert!(
            !other
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
    }

    #[tokio::test]
    async fn cors_exposes_grpc_status_headers() {
        let response = loopback_policy()
            .cors()
            .layer(ok_service())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/any")
                    .header(header::ORIGIN, ORIGIN)
                    .body(())
                    .unwrap(),
            )
            .await
            .unwrap();
        let exposed = response.headers()[header::ACCESS_CONTROL_EXPOSE_HEADERS]
            .to_str()
            .unwrap()
            .to_owned();
        for name in ["grpc-status", "grpc-message", "grpc-status-details-bin"] {
            assert!(exposed.contains(name), "`{name}` not in {exposed}");
        }
    }
}
