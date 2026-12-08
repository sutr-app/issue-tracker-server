# Issue Tracker Runner

[日本語](README_ja.md)

Issue Tracker Runner is a local tonic gRPC server for AI agents and business applications that need to manage issues consistently. It uses TaskChampion SQLite as its source of truth and provides issue creation, state transitions, temporary ownership, comments, relations, history, and backups.

The listener address is configurable; its default is a loopback address. A proxy is responsible for TLS, authentication, authorization, and any external exposure.

## Features

- **Issue management**: Create, update, retrieve, and list issues; manage state transitions, priorities, history, and stable pagination.
- **Collaboration**: Manage directed issue relations, comments, temporary lease-based claims, heartbeats, and releases.
- **Safe updates**: Use revisions and operation IDs to safely handle retries and detect conflicts or relation cycles.
- **Data portability**: Create validated SQLite backup artifacts and export issues, relations, and history as JSON.
- **Manager integration**: When manager settings are supplied, use candidates, evidence, durable operations, an outbox, and delivery to an external backend. Call `manager_get_contract_info` to check availability and health.
- **Listener surfaces**: When manager settings are supplied, the primary trusted-consumer listener exposes `ManagerConsumerService`, `ManagerTrustedReadService`, `IssueExtract`, `ManagerInfoService`, and `OutboxMaintenanceService`. `ManagerConsumerService` includes the trusted-consumer-only `UpdateCandidate`, `ListEvidence`, and `AddIssueRelation` operations. Each configured Gateway worker listener exposes `IssueGateway` only—`ListReady`, `Claim`, `Heartbeat`, `Release`, `Transition`, `CompleteExecutionToAwaitingReview`, and `BlockForInput`—plus read-only `grpc.reflection.v1.ServerReflection` for that service's descriptor closure.
- **IssueGateway**: A reduced surface available when manager settings are on. Callers do not send manager write context, actor fields, or lease handles. Create synthesizes evidence on the server; claim returns a process-local capability id. The contract lives in [`issue_gateway.proto`](protobuf/rpc/v1/issue_gateway.proto).
- **IssueExtract**: When manager settings are on, evaluates the complete candidate input under a versioned structured policy. It records an immutable policy snapshot and truncation data in an ExtractionRun, and may register an `UNREVIEWED` issue. Disabled extraction returns a non-persistent skipped outcome. It does not run an LLM. The contract lives in [`issue_extract.proto`](protobuf/rpc/v1/issue_extract.proto).

## Install

Prebuilt binaries are attached to each [GitHub Release](https://github.com/sutr-app/issue-tracker-server/releases).

| Asset | Requirements |
|---|---|
| `issue-tracker-server-x86_64-unknown-linux-musl.tar.gz` | Linux on x86_64. Statically linked; no libc requirement. |
| `issue-tracker-server-aarch64-unknown-linux-musl.tar.gz` | Linux on aarch64. Statically linked; no libc requirement. |
| `issue-tracker-server-aarch64-apple-darwin.tar.gz` | macOS 11 or later on Apple Silicon. |

Each archive contains the `issue-tracker-server` binary, the license, the READMEs, and `THIRD-PARTY-LICENSES.txt` with the copyright and license texts of the third-party crates linked into the binary. Verify the download with `SHA256SUMS` from the same release, and optionally verify its build provenance with the GitHub CLI:

```text
sha256sum --ignore-missing -c SHA256SUMS
gh attestation verify issue-tracker-server-<target>.tar.gz --repo sutr-app/issue-tracker-server
tar -xzf issue-tracker-server-<target>.tar.gz
issue-tracker-server-<target>/issue-tracker-server --version
```

On macOS, check the asset you downloaded with `shasum`:

```text
grep ' issue-tracker-server-aarch64-apple-darwin.tar.gz$' SHA256SUMS | shasum -a 256 -c
```

The macOS binary is ad-hoc signed and not notarized. If a browser download is blocked by Gatekeeper, download it with `curl` or remove the quarantine attribute with `xattr -d com.apple.quarantine`.

## Usage

1. Install a release binary (see [Install](#install)) or build it. Building requires a Rust toolchain supporting edition 2024 and `protoc` (Protocol Buffers compiler).

   ```text
   cargo build --workspace --release
   ```

2. Create a TOML configuration file and run `issue-tracker-server --config <path>`. The default listener is `127.0.0.1:50051`.
   To validate a configuration file without starting the server, run `issue-tracker-server --check-config <path>`. It runs the startup checks, prints `ok` and exits with 0, or prints the problem to stderr and exits with 1. It does not open, lock or create the data root, so it also works for the configuration of a running server. It does not check whether the listener ports are free or whether the stored data matches the configuration; startup still checks those.
   For file and OTLP logging configured through `.env`, see the [logging operations guide](docs/logging-operations.md).
3. Call `GetContractInfo` through a gRPC client to verify the contract, then invoke purpose-specific RPCs such as `CreateIssue`, `ListIssues`, and `TransitionIssue`.
4. To use manager features, configure `manager_settings`. The server keeps the ownership-maintenance and durable outbox worker resident; confirm that manager `GetContractInfo` reports `HEALTH_STATUS_HEALTHY` and `ACTIVATION_STATUS_READY` before issuing backend writes. `RunOutboxCycle` remains available for an explicit maintenance cycle.

Every method uses typed protobuf input and output. Callers must handle each method's success or error outcome.

A typical workflow is to call `create_issue`, let a worker call `claim_issue`, use `heartbeat_issue_claim` when needed, then call `transition_issue` and `release_issue_claim` for ordinary state changes. When an IssueGateway worker submits completed-run evidence for review, use `CompleteExecutionToAwaitingReview` instead of `Transition`. Every write requires an operation ID to identify retries.

### Awaiting-review completion

Workers that have completed a run with evidence must use the dedicated
`IssueGateway/CompleteExecutionToAwaitingReview` RPC. Send
`state_contract_version: "awaiting_review/v1"`, the active capability, the
latest issue revision, the run ID, the full commit ID, and the evidence and
completion report. The server validates the current claim and revision, then
atomically records `AWAITING_REVIEW`, its history/evidence, and claim removal.
This state remains a native TaskChampion `Pending` task, but is excluded from
`ListReady`, cannot be claimed, and cannot be entered through the generic
`Transition` RPC. It leaves only through a review decision: `OPEN` (rework),
`DONE` (approved), or `CANCELED`; moving it to any other state is rejected.

Completion fields are bounded: `run_id` up to 256 bytes, a 40- or 64-character
hexadecimal commit ID, 1–1000 evidence references of up to 2048 bytes each,
up to 1000 verified evidence entries, and evidence summaries, URIs, unverified
reasons, and residual risks of up to 16 KiB each.

The RPC consumes its process-local capability. If the response is lost, retry
with the same idempotency key and identical request (apart from the expired
capability); the server returns the immutable receipt only while the endpoint's
Gateway registration identity is unchanged. A changed run, commit, report, or
registration is an idempotency conflict. If the RPC fails before reaching the
Manager, the capability is kept and the same request may be retried. Do not persist or reuse raw lease
handles.

Roll this contract out as a writer/consumer gate: first upgrade and drain all
older Gateway writers, and ensure every reader understands state value 7 and
fails closed on unknown state values. Then enable consumers to call the new RPC
with `awaiting_review/v1`. Do not mix old and new writers against the same
Tracker root or roll an older binary back after `AWAITING_REVIEW` has been
written; the retained v7 schema fingerprint is not a feature-negotiation token.
Take a backup before the coordinated rollout.

### Human-input wait

A worker that needs a human decision calls `IssueGateway/BlockForInput` with
its active capability, the latest revision, and a question (`kind`, a
display-safe `summary` of up to 1,024 characters, an optional `detail` of up to
16 KiB, and an optional `run_id`). The server moves the Issue from
`IN_PROGRESS` to `BLOCKED`, records the question, and releases the whole claim
in one commit, and the Issue's `human_input.waiting` becomes true. The
capability is consumed on success and when the outcome is unknown after the
request reached the Manager (earlier failures keep it); an
identical retry in the same capability epoch returns the original result. A
`BLOCKED` entered through the generic `Transition` keeps its claim and is not a
human-input wait.

A trusted consumer resumes the wait with `ManagerConsumerService.TransitionIssue`
(`BLOCKED → OPEN`), optionally attaching `human_input_answer`. An answer is
accepted only when resuming a human-input wait, and a `human_input_question`
sent to the primary listener is rejected.

Issues also report `execution` counters (`claim_count`, `review_return_count`,
`counted_since`) and, while awaiting review, `latest_awaiting_review` with the
latest completion. A claim increments `claim_count`; `BLOCKED → OPEN` and
`CANCELED → OPEN` reset both counters; `AWAITING_REVIEW → OPEN` resets
`claim_count` and increments `review_return_count`. A completion whose encoded
size exceeds 256 KiB is reported only by run ID, commit ID, and time with
`truncated` set; do not decide from a truncated value.

## Important notes

- Use a dedicated directory for `data_root`. The same root cannot be written concurrently by another writer.
- Manager contract `issue-tracker-manager/v14` uses SQLite schema v31. A v30 (or v29) manager root is upgraded in place; the migration validates operation-history projections and adds the direct/state/order index. Older roots are incompatible and require a new data root. See the [gRPC server specification](docs/grpc-server-spec.md) for the procedure.
- A `ClaimService` lease handle is returned only in a successful response. Do not expect to retrieve it again or reuse it through a retry. `IssueGateway/Claim` returns a capability id instead; that id is lost on process restart.
- Backups create artifacts. The API returns artifact metadata, not artifact bytes, and does not restore a live root. For artifact storage and restoration through the Rust library API, see the [backup and restore guide](docs/backup-restore-operations.md).
- Authentication, authorization, tenant isolation, and user confirmation are the responsibility of the proxy or consumer.
- gRPC-Web on the primary listener (`[server.grpc_web]`, disabled by default) is meant for a single user's browser on a loopback address. It restricts the `Host` and `Origin` headers of HTTP/1.x requests but does not authenticate callers, so do not use it in place of authentication. See [listener exposure](docs/grpc-server-spec.md#primary-listener-の-grpc-web) for the settings.

## API reference

- Core issue API and runner settings: [`protobuf/v1`](protobuf/v1)
- Manager API: [`protobuf/manager/v1`](protobuf/manager/v1)
- IssueGateway (reduced surface): [`protobuf/rpc/v1/issue_gateway.proto`](protobuf/rpc/v1/issue_gateway.proto)
- IssueExtract (apply extraction): [`protobuf/rpc/v1/issue_extract.proto`](protobuf/rpc/v1/issue_extract.proto)
- Service-specific RPC definitions: [`protobuf/rpc/v1`](protobuf/rpc/v1)

See the [gRPC server specification](docs/grpc-server-spec.md) and [protobuf service layout](docs/protobuf-service-layout.md) for listener boundaries and service split.

The protobuf definitions above are the source of truth for every method's input, output, and errors.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
