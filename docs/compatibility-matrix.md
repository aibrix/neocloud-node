# AIBrix NeoCloud Node Compatibility Matrix

Date:2026-06-05

This matrix documents the Phase 1 Pod transformation contract. NeoCloud Node accepts standard Kubernetes workload objects at the integration layer, but the core transformer supports only the subset that can be mapped honestly to remote cloud GPU providers.

Unsupported fields must fail with a stable `UnsupportedSpecError` code and field path. They must not be silently ignored.

## Supported In Phase 1

| Kubernetes Pod field | Core field | Notes |
| --- | --- | --- |
| `metadata.namespace` | `Binding.Namespace` | Used for binding identity and future scoping. |
| `metadata.name` | `Binding.Name` | Used for observability only. |
| `metadata.uid` | `Binding.WorkloadUID` | Used as the idempotency key source. |
| `metadata.annotations[cloud.aibrix.ai/provider]` | `WorkloadRequest.Provider` | Provider hint, for example `runpod`. |
| `metadata.annotations[cloud.aibrix.ai/gpu-type]` | `WorkloadRequest.GPUType` | Provider-neutral GPU model hint. |
| `metadata.annotations[cloud.aibrix.ai/max-price]` | `WorkloadRequest.MaxPrice` | String for now; later phases can parse and normalize. |
| `metadata.annotations[cloud.aibrix.ai/region]` | `WorkloadRequest.RegionHint` | Region/datacenter hint. |
| `spec.restartPolicy: Never` | `WorkloadRequest.RestartPolicy` | Default when omitted. |
| `spec.restartPolicy: OnFailure` | `WorkloadRequest.RestartPolicy` | Accepted. See [Restart semantics](#restart-semantics). |
| `spec.restartPolicy: Always` | `WorkloadRequest.RestartPolicy` | Accepted for serving Pods, including Deployment-managed Pods. See [Restart semantics](#restart-semantics). |
| `spec.imagePullSecrets[*].name` | `WorkloadRequest.ImagePullSecrets` | Provider adapter decides whether it can map registry auth. |
| `spec.containers[0].image` | `WorkloadRequest.Image` | Required. |
| `spec.containers[0].command` | `WorkloadRequest.Command` | Preserved as-is. |
| `spec.containers[0].args` | `WorkloadRequest.Args` | Preserved as-is. |
| `spec.containers[0].env[*].value` | `WorkloadRequest.Env` | Literal values. |
| `spec.containers[0].env[*].valueFrom.secretKeyRef`, `configMapKeyRef` | `WorkloadRequest.EnvRefs` | See [Environment sources](#environment-sources). |
| `spec.containers[0].env[*].valueFrom.fieldRef` | `WorkloadRequest.Env` | `metadata.name`, `metadata.namespace`, `metadata.uid`, `metadata.labels['<key>']`, `metadata.annotations['<key>']`, `spec.nodeName`, `spec.serviceAccountName`. Resolved from the Pod. |
| `spec.containers[0].envFrom` (`secretRef`, `configMapRef`) | `WorkloadRequest.EnvFrom` | See [Environment sources](#environment-sources). |
| `spec.containers[0].ports` | `WorkloadRequest.Ports` | Published by the provider. See [Remote endpoints](#remote-endpoints). |
| `spec.containers[0].resources.requests/limits[nvidia.com/gpu]` | `WorkloadRequest.GPUCount` | Must be greater than zero. |
| `spec.containers[0].readinessProbe` (`httpGet`, `tcpSocket`) | Pod `Ready` condition | See [Readiness](#readiness). |

## Rejected In Phase 1

| Kubernetes Pod field | Error code | Field path |
| --- | --- | --- |
| more than one main container | `UnsupportedContainerCount` | `spec.containers` |
| `spec.containers[0].image` missing | `MissingImage` | `spec.containers[0].image` |
| GPU request missing or zero | `MissingGPURequest` | `spec.containers[0].resources.limits[nvidia.com/gpu]` |
| `env[*].valueFrom.resourceFieldRef`, `fileKeyRef`, or a `fieldRef` on `status.*` | `UnsupportedEnvValueFrom` | `spec.containers[0].env[i].valueFrom` (first source index) |
| `spec.initContainers` | `UnsupportedInitContainers` | `spec.initContainers` |
| `spec.volumes` | `UnsupportedVolumes` | `spec.volumes` |
| `spec.hostNetwork: true` | `UnsupportedHostNetwork` | `spec.hostNetwork` |
| `spec.containers[0].livenessProbe` | `UnsupportedLivenessProbe` | `spec.containers[0].livenessProbe` |
| `spec.containers[0].startupProbe` | `UnsupportedStartupProbe` | `spec.containers[0].startupProbe` |
| `exec` or `grpc` readiness probe | `UnsupportedReadinessProbe` | `spec.containers[0].readinessProbe` |
| readiness probe port that is not a declared container port | `UnsupportedReadinessProbe` | `spec.containers[0].readinessProbe.<handler>.port` |
| `spec.containers[0].securityContext.privileged: true` | `UnsupportedPrivilegedContainer` | `spec.containers[0].securityContext.privileged` |

## Deleting a Pod Whose Create Was Interrupted

A create request can reach the provider without its remote ID ever being
recorded, for example when the controller stops in between. Deleting the Pod
then asks the provider for a remote workload named after the binding and
deletes what it finds, so that no instance is left billing. Every configured
provider is searched, because a create is dispatched before its attempt is
recorded and a fallback can land on a provider the binding never names. A
remote workload that the provider has not made visible yet is not found; the
orphan sweeper stays the backstop for that window.

## Missing Capacity

When every provider candidate refuses to create the remote workload because
it has no capacity or limits the request rate, the Pod stays `Pending`. Its container waits with the error
class as the reason (for example `Capacity`) and the provider message, and a
Warning event is recorded for each attempt. The controller tries the whole
placement again, fallback providers included, after 15 s, then doubling up to
every 5 min. Once `--create-retry-window` (`GPU_BURST_CREATE_RETRY_WINDOW`,
default `30m`) has passed since the first attempt, the next failure fails the
Pod. `0` fails it at once, as do authentication, quota and unsupported-spec
errors. Timeouts and transient errors also fail it at once: the remote
workload may have been created, and another create could duplicate it. Retries run on the status sync, so `--status-sync-interval=0` also
fails the Pod at once.

## Restart Semantics

The controller never recreates a remote workload in place. What happens when
the container exits depends on the provider and on `restartPolicy`.

On RunPod the controller creates the remote workload with the Pod's
`restartPolicy` as RunPod's `restarts.policy`, so RunPod applies it to the
container:

- with `Always`, RunPod restarts the exited container in place. The Pod stays
  `Running`, and the container's `restartCount` follows RunPod's
  `restarts.count`, as kubelet would, with a `ContainerRestarted` event;
- with `OnFailure`, RunPod restarts the container after a non-zero exit, which
  is counted the same way, and stops it after exit code 0;
- with `Never`, RunPod stops the container when it exits.

When RunPod stops the container because of the policy, it reports the exit
code: the Pod becomes `Succeeded` after exit code 0, and `Failed` with reason
`Error`, the code in the message, and `terminated.exitCode` set otherwise.
On Vast.ai, when `--vast-callback-url` is configured, `restartPolicy: Never`
Pods with an explicit `command` are wrapped in a `/bin/sh` launcher that reports
`Running` and the container's exit code (`Succeeded` on 0, `Failed` with
`exitCode` otherwise) through the signed runner callback endpoint (requires
`curl`, and `python3` when `--runner-callback-secret` is set, in the image).

Remote workloads created before the policy was passed run with RunPod's
default `ALWAYS`. For those, a restart of a `Never` or `OnFailure` Pod stops the
remote workload and fails the Pod with reason `ContainerExited`, because the
exit code is unknown. RunPod updates `restarts.count` a few seconds after the
exit, so the command may run again during that time before it is stopped.
The reported uptime is not used, because it can go backwards while the same
container keeps running. When a provider cannot report restarts,
an exited container is reported only if the provider reports the workload as
stopped or failed.

When the remote workload itself stops or fails without a known exit code, for
example RunPod `EXITED` after a stop, the Pod is reported as `Failed`:

- A Deployment's ReplicaSet treats the `Failed` Pod as inactive and creates a
  replacement Pod. The replacement gets a new remote workload, so it pulls the
  image and loads the model again.
- A Job counts the `Failed` Pod against `backoffLimit` and creates a new Pod.
- A bare Pod stays `Failed`. Nothing recreates it.
- A rollout creates a new remote workload for every new Pod. The old remote
  workload is deleted when its Pod is deleted.

ReplicaSets do not delete `Failed` Pods, and the remote workload of a `Failed`
Pod is deleted only together with the Pod. A stopped RunPod Pod no longer bills
GPU time but keeps its disk. Delete `Failed` Pods to release that storage until
terminal cleanup is implemented
([#52](https://github.com/aibrix/neocloud-node/issues/52)).

## Remote Endpoints

When the provider assigns a public address, the controller records every
published container port in `CloudPodBinding.status.endpoints` and in the Pod
annotation `cloud.aibrix.ai/endpoints`, for example:

```json
[{"containerPort":8000,"protocol":"TCP","host":"203.0.113.10","port":40123}]
```

The first endpoint with an IP address becomes `status.podIP`. It is set once
and not changed afterwards. Providers usually publish a container port on a
different public port, so `podIP:containerPort` is reachable only when the
published port equals the container port. Callers that need the remapped port
can either read the annotation or reach the Pod through a selector-less
Kubernetes Service annotated with `cloud.aibrix.ai/pod-selector` (standard
label selector syntax, for example `app=qwen`). For each matching remote Pod,
the controller maintains a dedicated `EndpointSlice` carrying the Pod's public
IP, readiness state, and remapped published port so `kube-proxy` forwards
in-cluster Service traffic transparently. Services with a `spec.selector` and
headless Services (`clusterIP: None`) are not modified.

Endpoints are removed from the binding and the annotation once the workload
stops (`Failed`, `Succeeded`, or deleted remotely), even if the provider still
reports the ports. `status.podIP` stays, matching kubelet.

Published ports are reachable from the internet. Protect them in the workload,
for example with an API key, or with provider firewalls where they exist.

| Provider | Endpoints |
| --- | --- |
| RunPod | `publicIp` and `portMappings` of TCP ports. |
| Vast.ai | Not reported yet. |
| Lambda Cloud | VM public IP and declared TCP ports mapped 1:1 by the runner. The provider firewall must permit access. |

## Readiness

Without a readiness probe, a Pod is `Ready` as soon as the provider reports the
remote workload as running. For serving Pods that is too early: the image is
still being pulled and the model is still loading.

With an `httpGet` or `tcpSocket` readiness probe, the controller runs the probe
itself against the published endpoint of the probe port (see
[Remote endpoints](#remote-endpoints)). The Pod stays `Running` but not `Ready`
until the provider publishes that port and the probe passes. The controller
honors `initialDelaySeconds`, `periodSeconds`, `timeoutSeconds`,
`successThreshold` and `failureThreshold`, like kubelet. The probe travels from
the controller to the provider's public address, so allow for that latency in
`timeoutSeconds`. HTTPS probes do not verify the certificate, as in kubelet.

`exec` and `grpc` readiness probes cannot run from outside the remote host and
are rejected. The probe port must be declared in `ports`, otherwise the provider
does not publish it.

Liveness and startup probes are rejected for all handlers rather than silently
ignored. The controller marks the Pod `Failed` and emits a Warning event naming
the unsupported field before creating any remote resource. This is controller
validation, not admission validation: `kubectl apply` can succeed. Inspect
`kubectl describe pod` and remove the field from the workload template. For a
Deployment, update the template to stop repeated replacement of failed Pods.

## Provider Events

Inspect `kubectl describe pod` for provider warnings:

| Reason | Meaning |
| --- | --- |
| `FallbackAttempt` | The controller tries another placement candidate after a create failure. The Pod can still become Ready. |
| `ProviderStatusSyncFailed` | The provider status request failed. The controller keeps the last known Pod status and reports the error class without the provider response body. |
| `RemoteNotFound` | The provider confirmed the instance is missing. The Pod fails and its `CloudPodBinding` records `RemoteDeleted=True`. |
| `Preempted` | The provider reclaimed a spot or interruptible instance. The Pod fails with reason `Preempted` and condition `DisruptionTarget=True`, its `CloudPodBinding` records `Preempted=True`, and `gpu_burst_node_preemptions_total` is incremented by `provider` and `gpu_type`. Jobs can ignore preemptions with `podFailurePolicy` matching `onPodConditions: [{type: DisruptionTarget}]`. |

Preemption detection per provider:

| Provider | Preemption signal |
| --- | --- |
| Lambda Cloud | Instance status `preempted`. |
| Vast.ai | Interruptible (`is_bid` / `bid_price > 0`) instance with an `outbid` / `preempt` `status_msg`, or `actual_status=stopped` while `intended_status=running`. |
| RunPod | Not applicable on REST v2 (spot Pods are not supported). |

The controller suppresses repeated status warnings for the same Pod and error
class until a successful refresh or a change in error class. A confirmed
missing instance is reported once per Pod UID during the controller run.

## Environment Sources

The controller reads Secrets and ConfigMaps referenced by `env[*].valueFrom`
and `envFrom` from the Pod namespace when it creates the remote workload, and
merges them like kubelet: `envFrom` sources in order, then `env` entries, with
later entries winning. `envFrom` keys that are not valid variable names are
skipped. `optional` references to missing Secrets, ConfigMaps or keys are
skipped.

- **Values are sent to the provider.** The provider receives them as plain
  container environment variables, and anyone with access to the provider
  account can read them, for example in the provider console.
- **Values are not stored in Kubernetes objects.** `CloudPodBinding` keeps only
  the Secret and ConfigMap names and keys.
- **Values are read once.** Changing a Secret later does not update a running
  remote workload, as with kubelet. A replacement Pod reads the new value.
- **A missing required reference fails the Pod** with reason
  `CreateContainerConfigError` and no remote workload is created. Create the
  Secret or ConfigMap before the Pod. A Deployment replaces the failed Pod and
  tries again.

The controller's ClusterRole allows it to read Secrets in all namespaces.

`$(VAR)` references in `env`, `command` and `args` are not expanded.

## Bindings Written Before The Node Was Recorded

Each CloudPodBinding carries the virtual node that created it in the
`cloud.aibrix.ai/node-name` annotation. The periodic check that deletes the
remote workload of a Pod that disappeared while the controller was down only
considers bindings of its own node, so a binding written by a release that did
not record the node is skipped. The controller records the node on such a
binding the first time it syncs its Pod again, which closes the gap for every
Pod that still exists when the new version starts. A binding whose Pod was
already force-deleted before the upgrade keeps no owner: its remote workload
stays until an operator deletes it, because the orphan sweeper counts a remote
that a binding still references as in use.

## Non-Goals For Phase 1

- Kubernetes Service / ClusterIP connectivity to remote pods.
- CNI, CSI, PVC, hostPath or projected service account token semantics.
- Multi-container sidecar semantics.
- Privileged or host namespace workloads.
- Provider-specific placement/fallback. That starts after this transformer contract is stable.

## Container logs

Optional RunPod, Lambda, and Vast.ai backends provide container logs through the
kubelet HTTPS endpoint. Lambda requires authenticated runner delivery from a new
VM; Vast.ai returns bounded log snapshots (without follow or per-line
timestamps). See [container logs](container-logs.md) for setup, bounded
retention, snapshot limitations, supported parameters and control-plane TLS
requirements. On RunPod, `kubectl exec` runs one-shot commands through the
provider exec API and interactive sessions over SSH; see
[container exec](runpod-adapter.md#container-exec). Attach and port-forward
remain unsupported.
