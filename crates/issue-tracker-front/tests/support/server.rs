//! Configurations and a running server for the tests that call its listeners.

use std::{
    fs,
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::{Child, Stdio},
    thread,
    time::{Duration, Instant},
};

use super::server_command;

/// Listener addresses that are free when the test starts.
pub fn free_addresses() -> [SocketAddr; 3] {
    let listeners = [(); 3].map(|_| TcpListener::bind("127.0.0.1:0").expect("bind free port"));
    listeners.map(|listener| listener.local_addr().expect("local address"))
}

pub fn server_section(primary: SocketAddr) -> String {
    format!("[server]\nlisten = \"{primary}\"\n")
}

pub fn gateway_section(control: SocketAddr, worker: SocketAddr) -> String {
    format!(
        "[[gateway_endpoints]]\ngateway_id = \"check-config\"\ncontrol_listen = \"{control}\"\nworker_listen = \"{worker}\"\n"
    )
}

pub fn tracker_section(data_root: &Path) -> String {
    format!(
        r#"
[tracker]
data_root = "{data_root}"
secret_filter_mode = 1

[tracker.lease_policy]
default_lease = {{ millis = 120000 }}
minimum_lease = {{ millis = 120000 }}
maximum_lease = {{ millis = 300000 }}
maximum_heartbeat_interval = {{ millis = 40000 }}

[tracker.pagination_policy]
default_page_size = 50
maximum_page_size = 100

[tracker.resource_limits]
max_string_bytes = 4096
max_body_bytes = 65536
max_uri_bytes = 4096
max_token_bytes = 4096
max_handle_bytes = 4096
max_repeated_item_count = 100
max_export_bytes = 1048576
max_export_item_count = 10000
max_artifact_bytes = 1048576
max_artifact_count = 100
max_total_count_scan_items = 10000
"#,
        data_root = data_root.display()
    )
}

const MANAGER_SECTION: &str = r#"
[tracker.manager_settings]
data_root = ""
store_identities = []
default_page_size = 50
maximum_page_size = 100
maximum_payload_bytes = 65536
maximum_repeated_item_count = 100
secret_filter_mode = 2
operation_lease = { millis = 30000 }
outbox_lease = { millis = 30000 }

[tracker.manager_settings.resource_limits]
max_string_bytes = 4096
max_body_bytes = 65536
max_uri_bytes = 4096
max_repeated_item_count = 100
max_page_size = 100

[tracker.manager_settings.retry_budget]
max_attempts = 3
base_backoff = { millis = 100 }
max_backoff = { millis = 1000 }
"#;

/// A complete configuration with a primary listener, one Gateway and manager
/// settings, like the ones operators deploy.
pub fn deployable_config(data_root: &Path, addresses: [SocketAddr; 3]) -> String {
    let [primary, control, worker] = addresses;
    [
        server_section(primary),
        gateway_section(control, worker),
        tracker_section(data_root),
        MANAGER_SECTION.to_owned(),
    ]
    .concat()
}

/// `[server.grpc_web]` enabled for one browser origin, with the default hosts.
pub fn grpc_web_section(origin: &str) -> String {
    format!("\n[server.grpc_web]\nenabled = true\nallowed_origins = [\"{origin}\"]\n")
}

pub fn write_config(workspace: &Path, contents: &str) -> String {
    let path = workspace.join("tracker.toml");
    fs::write(&path, contents).expect("write config");
    path.to_string_lossy().into_owned()
}

/// Stops the child server when the test ends, even when it fails.
pub struct RunningServer(Child);

impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_until_listening(address: SocketAddr, server: &mut RunningServer) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while TcpStream::connect(address).is_err() {
        if let Some(status) = server.0.try_wait().expect("poll server") {
            panic!("the server exited before listening: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "the server did not start listening"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Starts the server with `config` and waits until every listener accepts
/// connections; the server stops when the returned guard is dropped.
pub fn start_server(workspace: &Path, config: &str, listeners: &[SocketAddr]) -> RunningServer {
    let mut server = RunningServer(
        server_command(workspace, &["--config", config])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start server"),
    );
    for &address in listeners {
        wait_until_listening(address, &mut server);
    }
    server
}
