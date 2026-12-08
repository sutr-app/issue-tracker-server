mod support;

use std::{fs, path::Path, process::Output};

use support::{
    USAGE, run_server,
    server::{
        deployable_config, free_addresses, gateway_section, grpc_web_section, server_section,
        start_server, tracker_section, write_config,
    },
    workspace_with_dotenv_logging,
};

fn check(workspace: &Path, config: &str) -> Output {
    run_server(workspace, &["--check-config", config])
}

fn assert_accepted(output: &Output) {
    assert!(
        output.status.success(),
        "a valid config must exit 0: {output:?}"
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "ok\n");
}

/// Exit 1 with the reason on stderr and nothing on stdout.
fn assert_failed(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(1), "a failed check must exit 1");
    assert!(
        output.stdout.is_empty(),
        "nothing goes to stdout on failure"
    );
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(!stderr.is_empty(), "the reason must be reported");
    stderr
}

fn assert_rejected(output: &Output, expected: &str) {
    let stderr = assert_failed(output);
    assert!(
        stderr.contains(expected),
        "stderr must name the problem `{expected}`: {stderr}"
    );
}

fn assert_usage_error(output: &Output) {
    assert_eq!(
        output.status.code(),
        Some(1),
        "usage errors keep exit code 1"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(USAGE), "usage must be reported: {stderr}");
}

#[test]
fn accepts_a_valid_config_without_creating_the_data_root_or_logs() {
    let (workspace, log_directory) = workspace_with_dotenv_logging();
    let data_root = workspace.path().join("data");
    let config = write_config(
        workspace.path(),
        &deployable_config(&data_root, free_addresses()),
    );

    let output = check(workspace.path(), &config);

    assert_accepted(&output);
    assert!(
        !data_root.exists(),
        "the check must not create the data root"
    );
    assert!(
        !log_directory.exists(),
        "the check must exit before loading .env and creating log files"
    );
}

#[test]
fn leaves_an_existing_data_root_untouched() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let data_root = workspace.path().join("data");
    fs::create_dir(&data_root).expect("create data root");
    let config = write_config(
        workspace.path(),
        &deployable_config(&data_root, free_addresses()),
    );

    let output = check(workspace.path(), &config);

    assert_accepted(&output);
    let entries = fs::read_dir(&data_root).expect("read data root").count();
    assert_eq!(entries, 0, "the check must not write into the data root");
}

#[test]
fn accepts_a_tracker_without_manager_or_gateway() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let [primary, _, _] = free_addresses();
    let config = server_section(primary) + &tracker_section(&workspace.path().join("data"));
    let config = write_config(workspace.path(), &config);

    assert_accepted(&check(workspace.path(), &config));
}

#[test]
fn rejects_inconsistent_lease_relations() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let data_root = workspace.path().join("data");
    let config = deployable_config(&data_root, free_addresses()).replace(
        "minimum_lease = { millis = 120000 }",
        "minimum_lease = { millis = 200000 }",
    );
    let config = write_config(workspace.path(), &config);

    let output = check(workspace.path(), &config);

    assert_rejected(&output, "lease");
    assert!(
        !data_root.exists(),
        "a rejected check must not create the data root"
    );
}

#[test]
fn rejects_duplicate_listener_addresses() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let [primary, control, _] = free_addresses();
    let config = write_config(
        workspace.path(),
        &deployable_config(&workspace.path().join("data"), [primary, control, primary]),
    );

    assert_rejected(
        &check(workspace.path(), &config),
        "duplicate listener address",
    );
}

#[test]
fn rejects_manager_settings_validated_at_startup() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let data_root = workspace.path().join("data");
    let config = deployable_config(&data_root, free_addresses()).replace(
        "[tracker.manager_settings]\ndata_root = \"\"",
        "[tracker.manager_settings]\ndata_root = \"/elsewhere\"",
    );
    let config = write_config(workspace.path(), &config);

    assert_rejected(
        &check(workspace.path(), &config),
        "manager data_root must match tracker.data_root",
    );
}

#[test]
fn rejects_gateway_endpoints_without_manager_settings() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let [primary, control, worker] = free_addresses();
    let config = server_section(primary)
        + &gateway_section(control, worker)
        + &tracker_section(&workspace.path().join("data"));
    let config = write_config(workspace.path(), &config);

    assert_rejected(
        &check(workspace.path(), &config),
        "gateway_endpoints require tracker.manager_settings",
    );
}

#[test]
fn accepts_enabled_grpc_web() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let config = deployable_config(&workspace.path().join("data"), free_addresses())
        + &grpc_web_section("http://localhost:5173");
    let config = write_config(workspace.path(), &config);

    assert_accepted(&check(workspace.path(), &config));
}

#[test]
fn rejects_grpc_web_without_allowed_origins() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let config = deployable_config(&workspace.path().join("data"), free_addresses())
        + "\n[server.grpc_web]\nenabled = true\n";
    let config = write_config(workspace.path(), &config);

    assert_rejected(
        &check(workspace.path(), &config),
        "allowed_origins must not be empty",
    );
}

#[test]
fn rejects_a_relative_data_root() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let config = write_config(
        workspace.path(),
        &deployable_config(Path::new("relative/data"), free_addresses()),
    );

    assert_rejected(
        &check(workspace.path(), &config),
        "tracker.data_root must be absolute",
    );
}

#[test]
fn rejects_malformed_toml() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let config = write_config(workspace.path(), "[server\nlisten = ");

    assert_failed(&check(workspace.path(), &config));
}

#[test]
fn rejects_a_missing_config_file() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let missing = workspace.path().join("missing.toml");

    assert_failed(&check(workspace.path(), &missing.to_string_lossy()));
}

#[test]
fn check_config_without_path_is_a_usage_error() {
    let (workspace, _) = workspace_with_dotenv_logging();

    assert_usage_error(&run_server(workspace.path(), &["--check-config"]));
}

#[test]
fn check_config_with_extra_arguments_is_a_usage_error() {
    let (workspace, _) = workspace_with_dotenv_logging();

    let output = run_server(workspace.path(), &["--check-config", "a.toml", "extra"]);

    assert_usage_error(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("\\n"),
        "the usage must not be printed with escaped line breaks: {stderr}"
    );
}

#[test]
fn accepts_the_config_of_a_running_server() {
    let (workspace, _) = workspace_with_dotenv_logging();
    let data_root = workspace.path().join("data");
    let addresses = free_addresses();
    let config = write_config(workspace.path(), &deployable_config(&data_root, addresses));
    let _server = start_server(workspace.path(), &config, &addresses);
    let entries = fs::read_dir(&data_root).expect("read data root").count();
    assert!(entries > 0, "the running server must hold the data root");

    assert_accepted(&check(workspace.path(), &config));
}
