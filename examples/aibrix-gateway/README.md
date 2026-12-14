# Serving on NeoCloud GPUs Behind AIBrix Envoy Gateway

This example runs a 2-replica vLLM Deployment (`Qwen/Qwen2.5-1.5B-Instruct`) on RunPod GPUs via `neocloud-node` and routes traffic through AIBrix Envoy Gateway.

## Prerequisites

- A Kubernetes cluster (a local `kind` cluster with at least 4 GiB RAM works well) with `neocloud-node` installed (`--provider=runpod`, virtual node name `neocloud-node`, advertising at least 2 GPUs).
- Applying the model sample creates 2 paid RunPod GPU instances.

## Install AIBrix and Envoy Gateway

If AIBrix is not installed on your cluster yet, install Envoy Gateway and AIBrix core using the official release manifests (see the [AIBrix installation guide](https://aibrix.readthedocs.io/latest/getting_started/installation/installation.html) for platform-specific details):

```bash
VERSION=v0.8.0
kubectl apply --server-side -f "https://github.com/vllm-project/aibrix/releases/download/${VERSION}/aibrix-dependency-${VERSION}.yaml"
kubectl apply --server-side -f "https://github.com/vllm-project/aibrix/releases/download/${VERSION}/aibrix-core-crds-${VERSION}.yaml"
kubectl apply -f "https://github.com/vllm-project/aibrix/releases/download/${VERSION}/aibrix-core-${VERSION}.yaml"
```

`v0.8.0` is sufficient for **standard `HTTPRoute -> Service` routing** (Mode 1 below). For **direct `routing-strategy` routing over `ORIGINAL_DST`** (Mode 2 below), switch `aibrix-gateway-plugins` to a `nightly` image (or a release that includes [vllm-project/aibrix#3863](https://github.com/vllm-project/aibrix/pull/3863)):

```bash
kubectl -n aibrix-system set image deployment/aibrix-gateway-plugins \
  gateway-plugin=aibrix/gateway-plugins:nightly
```

Wait until Envoy Gateway and the AIBrix gateway plugin are ready:

```bash
kubectl -n envoy-gateway-system rollout status deployment/envoy-gateway --timeout=5m
kubectl -n aibrix-system rollout status deployment/aibrix-gateway-plugins --timeout=5m
```

## Deploy the model and route

```bash
kubectl apply -f examples/aibrix-gateway/qwen-vllm-deployment.yaml
kubectl -n default rollout status deployment/qwen25-15b --timeout=5m
```

Verify that `neocloud-node` published the remapped RunPod endpoints onto both Pods and reconciled the managed `EndpointSlice` for the selector-less `Service`:

```bash
kubectl -n default get pods -l model.aibrix.ai/name=qwen25-15b \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.annotations.cloud\.aibrix\.ai/endpoints}{"\n"}{end}'
kubectl -n default get endpointslices -l kubernetes.io/service-name=qwen25-15b
```

## Send requests through AIBrix Gateway

Port-forward the Envoy Gateway proxy Service (or use its LoadBalancer IP if available):

```bash
ENVOY_SVC=$(kubectl -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=aibrix-eg -o jsonpath='{.items[0].metadata.name}')
kubectl -n envoy-gateway-system port-forward "svc/$ENVOY_SVC" 8888:80
```

### 1. Standard `HTTPRoute` -> `Service` routing

Works with any AIBrix Envoy Gateway release: Envoy routes to the selector-less `Service`, whose managed `EndpointSlice` points directly at each RunPod instance's remapped public `host:port`.

```bash
curl -sS http://127.0.0.1:8888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen25-15b","messages":[{"role":"user","content":"What is 2+2?"}],"max_tokens":16}'
```

### 2. Direct routing with AIBrix `routing-strategy`

Requires AIBrix gateway support for reading `cloud.aibrix.ai/endpoints` ([vllm-project/aibrix#3863](https://github.com/vllm-project/aibrix/pull/3863)), so `ORIGINAL_DST` and the engine metrics scraper dial the remapped public port instead of `PodIP:8000`:

```bash
curl -i -sS http://127.0.0.1:8888/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'routing-strategy: least-request' \
  -d '{"model":"qwen25-15b","messages":[{"role":"user","content":"What is 7*6?"}],"max_tokens":16}'
```

The response headers will show `target-pod-ip: <public-ip>:<remapped-port>`.

## Optional: WAN / NAT keep-alive tuning for neocloud backends

When routing via `ORIGINAL_DST` over public internet + provider NAT (RunPod, Vast.ai), you may occasionally see `HTTP 503` (`upstream_reset_before_response_started{connection_termination}`, Envoy flag `UC`) on idle connection reuse. This happens because Envoy's default upstream `idle_timeout` is 1 hour while vLLM/uvicorn closes idle HTTP/1.1 connections after 5 seconds; over WAN NAT, FIN packets can arrive late or be dropped, leaving Envoy with a half-closed socket.

These overrides are **neocloud/WAN-specific** and are intentionally not enabled in AIBrix's default in-cluster gateway config:

- **Backend-side option:** raise vLLM's keep-alive timeout if your deployment allows it, or keep Envoy's upstream idle timeout strictly below uvicorn's 5s default.
- **Gateway-side override (optional):** patch `EnvoyPatchPolicy/aibrix-epp` in `aibrix-system` to set `idle_timeout: 4s` on `original_destination_cluster` and add a retry on `reset,connect-failure` on `original_route`:

```bash
kubectl -n aibrix-system get envoypatchpolicy aibrix-epp -o json | python3 -c '
import json, sys
p = json.load(sys.stdin)
for patch in p["spec"]["jsonPatches"]:
    val = patch.get("operation", {}).get("value", {})
    if isinstance(val, dict) and val.get("name") == "original_route":
        val["route"]["retry_policy"] = {
            "retry_on": "reset,connect-failure",
            "num_retries": 2,
        }
    if isinstance(val, dict) and val.get("name") == "original_destination_cluster":
        val["typed_extension_protocol_options"] = {
            "envoy.extensions.upstreams.http.v3.HttpProtocolOptions": {
                "@type": "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions",
                "common_http_protocol_options": {"idle_timeout": "4s"},
                "explicit_http_config": {"http_protocol_options": {}},
            }
        }
json.dump(p, sys.stdout)
' | kubectl apply -f -
```

> **Trade-off note:** `retry_on: reset` retries any upstream connection close before response headers are received against the same `target-pod`. Avoid enabling it globally if you serve non-idempotent POST endpoints through `original_route` or have long-prefill workloads where an OOM crash could trigger duplicate heavy prefills.

## Clean up

```bash
kubectl delete -f examples/aibrix-gateway/qwen-vllm-deployment.yaml --wait=true --timeout=120s
kubectl get cloudpodbindings -A
```
