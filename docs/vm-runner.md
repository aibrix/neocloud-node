# VM Runner Bootstrap

Date：2026-06-05

The VM runner bootstrap is the provider-neutral base for VM-backed GPU providers such as Lambda Cloud. It converts a `core.WorkloadRequest` into cloud-init that can be passed when launching a VM instance.

Lambda Cloud's public documentation states that API-launched instances can use cloud-init for launch-time configuration, and that instances might take several minutes to launch. This makes a VM runner model more appropriate than pretending Lambda Cloud is a direct container API.

## Model

1. Provider adapter launches one VM for one workload.
2. Provider adapter passes generated cloud-init to the VM launch request.
3. cloud-init reuses Docker and the NVIDIA runtime when the base image already provides both; otherwise it installs them.
4. cloud-init pulls the requested image.
5. cloud-init runs the container with `--gpus all`.
6. cloud-init posts a `Running` payload when the bootstrap starts, then posts a terminal payload when the container exits.
7. Provider adapter terminates the VM when the workload completes or the Kubernetes workload is deleted.

## Generated Cloud-Init

Phase 4 cloud-init contains:

- a Docker and NVIDIA runtime presence check
- conditional `docker.io` and `nvidia-container-runtime` installation for base images that do not provide both
- `docker pull <image>`
- `docker run --rm --gpus all`
- literal env var propagation
- command and args
- callback `curl` with workload ID, runner phase and exit code

## Callback Contract

NeoCloud Node serves a provider-neutral runner callback endpoint:

`POST /neocloud-node/v1/runner/status`

Payload:

```json
{
  "workloadID": "default/pod-uid",
  "phase": "Running",
  "message": "runner started"
}
```

Terminal payload:

```json
{
  "workloadID": "default/pod-uid",
  "phase": "Succeeded",
  "exitCode": 0,
  "message": "optional detail"
}
```

The `Running` message says whether the bootstrap reused the base image's Docker and NVIDIA runtime or installed them. The controller resolves `workloadID` as `<namespace>/<podUID>` and updates the durable binding:

- `phase=Running` -> `CloudPodBinding.status.phase=Running` with `Ready=True/RunnerRunning` and `RunnerCallback=True`
- `phase=Succeeded` -> `CloudPodBinding.status.phase=Succeeded`, `exitCode=0`, and `RunnerCallback=True`
- `phase=Failed` -> `CloudPodBinding.status.phase=Failed` with a `RunnerExitCode` condition (unless the payload supplies a more specific `reason`), `exitCode` when non-zero, and `RunnerCallback=True`

For backward compatibility, payloads without `phase` are still interpreted from `exitCode`: `0` means `Succeeded`, non-zero means `Failed`. Duplicate or late callbacks after a binding reaches a terminal phase (`Succeeded`/`Failed`) or begins deleting are ignored idempotently.

### Timeout and Failure Semantics

- **Callback auth failure**: missing or invalid `X-NeoCloud-Runner-Signature`, or a timestamp outside the 10-minute skew window, is rejected with HTTP `401` without mutating the binding.
- **Bootstrap / runner timeout**: when `--runner-bootstrap-timeout` (`GPU_BURST_RUNNER_BOOTSTRAP_TIMEOUT`) is set to a positive duration, newly launched VM-runner workloads (marked `RunnerCallback=False/RunnerPending` at creation) that remain `Running` past that duration from `StartedAt` without receiving a callback are marked `Failed` with `ProviderError=True/RunnerTimeout`, `Ready=False/RunnerTimeout`, and `Terminal=True` so terminal cleanup can reclaim the VM. Non-VM providers, callback-free workloads, and pre-upgrade bindings without `RunnerCallback` are never timed out.
- **Bootstrap failure**: cloud-init posts `phase=Failed` with a non-zero `exitCode` and detail `message`, which transitions the binding to `Failed` with `ProviderError=True`.

### Authentication

Unsigned callbacks are accepted only when no callback secret is configured. Production deployments should set `--runner-callback-secret` or `GPU_BURST_RUNNER_CALLBACK_SECRET`.

When a secret is configured, the runner must send:

| Header | Value |
| --- | --- |
| `X-NeoCloud-Runner-Timestamp` | Unix seconds at signing time |
| `X-NeoCloud-Runner-Signature` | `v1=<hex hmac-sha256>` |

The signed message is:

```text
<timestamp>.<raw request body>
```

The HMAC key is the configured callback secret. The controller rejects missing signatures, invalid signatures and timestamps outside a 10 minute clock-skew window. This protects against accidental cross-workload callback writes and basic replay.

### Provider Integration Rules

- VM-backed providers such as Lambda pass the callback URL and optional secret into cloud-init.
- Container-backed providers such as RunPod should not rely on provider pod lifecycle alone for batch completion. RunPod direct pods currently expose a durable pod resource state (`RUNNING`) rather than a reliable container exit state through the REST pod object. Batch completion should therefore use the same runner callback contract, either through a generated wrapper command or a small runner binary.
- Serving workloads can skip runner completion callbacks and remain `Running` until deleted.

## Validation

`BuildCloudInit` rejects:

| Missing field | Error code |
| --- | --- |
| workload ID | `MissingWorkloadID` |
| callback URL | `MissingCallbackURL` |
| container image | `MissingImage` |

## Current Limitations

- No SSH fallback.
- No log streaming.
- Callback signing is supported, but secret delivery is still operator-managed env/flag configuration.
- No checkpoint hook.
- No retry or timeout supervisor on the VM.
- Phase-aware callback (`Running`, `Succeeded`, `Failed`) and bootstrap timeout (`--runner-bootstrap-timeout`) are supported; periodic mid-run heartbeat renewal is not yet implemented.
- No structured runner binary yet; Phase 4 uses shell/cloud-init only.
