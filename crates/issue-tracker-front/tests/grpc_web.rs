//! gRPC-Web on the primary listener, exercised against the server binary over
//! real TCP connections.

mod support;

use std::{net::SocketAddr, time::Duration};

use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use issue_tracker_proto::{
    manager_v1::GetContractInfoArgs, rpc_v1::manager_info_service_client::ManagerInfoServiceClient,
};
use support::{
    server::{
        RunningServer, deployable_config, free_addresses, grpc_web_section, start_server,
        write_config,
    },
    workspace_with_dotenv_logging,
};
use tempfile::TempDir;
use tokio::net::TcpStream;

const ORIGIN: &str = "http://localhost:5173";
const OTHER_ORIGIN: &str = "http://attacker.test";
const GET_CONTRACT_INFO: &str = "/issue_tracker.rpc.v1.ManagerInfoService/GetContractInfo";
/// A gRPC frame carrying an empty message.
const EMPTY_MESSAGE_FRAME: [u8; 5] = [0, 0, 0, 0, 0];

/// A server with a Gateway; `grpc_web` adds `[server.grpc_web]` for
/// [`ORIGIN`]. The workspace must outlive the server.
struct Fixture {
    _server: RunningServer,
    _workspace: TempDir,
    primary: SocketAddr,
    control: SocketAddr,
    worker: SocketAddr,
}

fn start(grpc_web: bool) -> Fixture {
    let (workspace, _) = workspace_with_dotenv_logging();
    let addresses = free_addresses();
    let mut config = deployable_config(&workspace.path().join("data"), addresses);
    if grpc_web {
        config += &grpc_web_section(ORIGIN);
    }
    let config = write_config(workspace.path(), &config);
    let server = start_server(workspace.path(), &config, &addresses);
    let [primary, control, worker] = addresses;
    Fixture {
        _server: server,
        _workspace: workspace,
        primary,
        control,
        worker,
    }
}

fn localhost(address: SocketAddr) -> String {
    format!("localhost:{}", address.port())
}

/// Sends one HTTP/1.1 request on a fresh connection. A listener that does not
/// speak HTTP/1.1 yields an error instead of a response.
async fn http1(
    address: SocketAddr,
    request: Request<Full<Bytes>>,
) -> Result<Response<Bytes>, hyper::Error> {
    let stream = TcpStream::connect(address).await.expect("connect");
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("HTTP/1.1 handshake");
    tokio::spawn(connection);
    let exchange = async {
        let response = sender.send_request(request).await?;
        let (parts, body) = response.into_parts();
        let body = body.collect().await?.to_bytes();
        Ok(Response::from_parts(parts, body))
    };
    tokio::time::timeout(Duration::from_secs(10), exchange)
        .await
        .expect("the listener must answer or close the connection")
}

/// A `GetContractInfo` call with an empty message.
fn post(host: &str, origin: &str, content_type: &str) -> Request<Full<Bytes>> {
    Request::post(GET_CONTRACT_INFO)
        .header(header::HOST, host)
        .header(header::ORIGIN, origin)
        .header(header::CONTENT_TYPE, content_type)
        .header("x-grpc-web", "1")
        .body(Full::new(Bytes::from_static(&EMPTY_MESSAGE_FRAME)))
        .unwrap()
}

fn grpc_web_call(host: &str, origin: &str) -> Request<Full<Bytes>> {
    post(host, origin, "application/grpc-web+proto")
}

fn preflight(host: &str, origin: &str) -> Request<Full<Bytes>> {
    Request::builder()
        .method(Method::OPTIONS)
        .uri(GET_CONTRACT_INFO)
        .header(header::HOST, host)
        .header(header::ORIGIN, origin)
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            "content-type,x-grpc-web",
        )
        .body(Full::default())
        .unwrap()
}

/// The trailers frame of a gRPC-Web response body, as text.
fn grpc_web_trailers(body: &[u8]) -> String {
    let mut rest = body;
    while rest.len() >= 5 {
        let length = u32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
        let (frame, next) = rest[5..].split_at(length);
        if rest[0] & 0x80 != 0 {
            return String::from_utf8_lossy(frame).into_owned();
        }
        rest = next;
    }
    panic!("the response has no trailers frame: {body:?}");
}

fn assert_status(
    response: Result<Response<Bytes>, hyper::Error>,
    expected: StatusCode,
) -> Response<Bytes> {
    let response = response.expect("an HTTP/1.1 response");
    assert_eq!(response.status(), expected, "{response:?}");
    response
}

#[tokio::test]
async fn grpc_web_call_succeeds_over_http1_from_the_allowed_origin() {
    let fixture = start(true);

    for host in [
        localhost(fixture.primary),
        format!("127.0.0.1:{}", fixture.primary.port()),
    ] {
        let response = assert_status(
            http1(fixture.primary, grpc_web_call(&host, ORIGIN)).await,
            StatusCode::OK,
        );

        assert_eq!(
            response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            ORIGIN
        );
        let trailers = grpc_web_trailers(response.body());
        assert!(trailers.contains("grpc-status:0"), "{trailers}");
    }
}

#[tokio::test]
async fn preflight_from_the_allowed_origin_gets_cors_headers() {
    let fixture = start(true);

    let response = assert_status(
        http1(
            fixture.primary,
            preflight(&localhost(fixture.primary), ORIGIN),
        )
        .await,
        StatusCode::OK,
    );

    let headers = response.headers();
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], ORIGIN);
    assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_METHODS], "POST");
}

#[tokio::test]
async fn http1_requests_from_another_origin_are_forbidden() {
    let fixture = start(true);
    let host = localhost(fixture.primary);

    for request in [
        preflight(&host, OTHER_ORIGIN),
        grpc_web_call(&host, OTHER_ORIGIN),
    ] {
        assert_status(http1(fixture.primary, request).await, StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn http1_requests_with_another_host_are_forbidden() {
    let fixture = start(true);
    let rebound = format!("attacker.test:{}", fixture.primary.port());

    for request in [
        preflight(&rebound, ORIGIN),
        grpc_web_call(&rebound, ORIGIN),
        post(&rebound, ORIGIN, "application/grpc"),
    ] {
        assert_status(http1(fixture.primary, request).await, StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn http1_requests_that_are_not_grpc_web_are_rejected() {
    let fixture = start(true);
    let host = localhost(fixture.primary);

    // Browsers send text/plain POSTs to any origin without a preflight.
    for content_type in ["text/plain", "application/grpc"] {
        assert_status(
            http1(fixture.primary, post(&host, ORIGIN, content_type)).await,
            StatusCode::BAD_REQUEST,
        );
    }
}

#[tokio::test]
async fn http2_grpc_still_works_when_grpc_web_is_enabled() {
    let fixture = start(true);

    let mut client = ManagerInfoServiceClient::connect(format!("http://{}", fixture.primary))
        .await
        .expect("connect over HTTP/2");

    client
        .get_contract_info(GetContractInfoArgs::default())
        .await
        .expect("HTTP/2 gRPC call");
}

#[tokio::test]
async fn http1_is_refused_when_grpc_web_is_disabled() {
    let fixture = start(false);

    let response = http1(
        fixture.primary,
        grpc_web_call(&localhost(fixture.primary), ORIGIN),
    )
    .await;

    assert!(response.is_err(), "{response:?}");
}

#[tokio::test]
async fn gateway_listeners_do_not_accept_grpc_web() {
    let fixture = start(true);

    for address in [fixture.control, fixture.worker] {
        let response = http1(address, grpc_web_call(&localhost(address), ORIGIN)).await;

        assert!(response.is_err(), "{address}: {response:?}");
    }
}
