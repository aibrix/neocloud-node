# Run Qwen with vLLM or SGLang on RunPod

These examples run `Qwen/Qwen2.5-1.5B-Instruct` on one NVIDIA A40 using an
existing neocloud Helm installation. Workload Pods run in the `default`
namespace; the controller and its credential Secret remain in `aibrix-system`.
They use explicit engine image versions:

| Example | Image | API port |
| --- | --- | --- |
| [vLLM](qwen-vllm.yaml) | `vllm/vllm-openai:v0.32.0` | 8000/TCP |
| [SGLang](qwen-sglang.yaml) | `lmsysorg/sglang:v0.5.23` | 8000/TCP |

Pinned releases: [vLLM v0.32.0](https://github.com/vllm-project/vllm/releases/tag/v0.32.0)
and [SGLang v0.5.23](https://github.com/sgl-project/sglang/releases/tag/v0.5.23).

## Prerequisites

- One Helm release in `aibrix-system`, configured with `provider: runpod` and
  virtual node name `neocloud-node`.
- A user-managed RunPod credential Secret referenced by the Helm values.
  Credentials belong to the controller; neither example needs the RunPod key.
  The controller polls configured Secrets automatically every 15s (no restart
  needed). See the [Helm guide](../../charts/neocloud-node/README.md).
- An available A40 in RunPod Secure Cloud and sufficient account balance.
  Applying a sample creates a paid remote instance. Run the examples one at a
  time when the virtual node advertises one GPU.

Both examples deliberately omit inference API authentication for a short smoke
test. Their exposed endpoint is unauthenticated; delete the test Pod afterward.
They use FP16, a 2,048-token context, and disable CUDA graphs to simplify startup.

The provider toleration allows these explicitly selected workloads onto the
RunPod virtual node. The second toleration is a DOKS-specific workaround for
[issue #73](https://github.com/aibrix/neocloud-node/issues/73). On other clusters,
remove that toleration. Do not alter DOKS-managed readiness rules or fake node
conditions to clear the taint.

## Start one engine

From the repository root, select one file:

```bash
SAMPLE=examples/inference/qwen-vllm.yaml
POD=qwen-vllm
# Alternatively:
# SAMPLE=examples/inference/qwen-sglang.yaml
# POD=qwen-sglang

kubectl apply -f "$SAMPLE"
kubectl get pod "$POD" -w
```

Stop the watch with Ctrl-C. `Running` means RunPod started the instance. Image
pull and model initialization take several minutes after that. Both samples
declare a `/health` readiness probe, which the controller runs against the
published port, so the Pod becomes `Ready` (`1/1`) only when the model server
answers.

```bash
kubectl wait --for=condition=Ready "pod/$POD" --timeout=15m
```

Once RunPod assigns a public address, the controller sets the Pod IP and
writes every published port to the `cloud.aibrix.ai/endpoints` annotation.
RunPod publishes container port **8000** on a different public port, so read
the mapped port instead of assuming 8000:

```bash
kubectl get pod "$POD" \
  -o jsonpath='{.metadata.annotations.cloud\.aibrix\.ai/endpoints}{"\n"}'
# [{"containerPort":8000,"protocol":"TCP","host":"<public-ip>","port":<mapped-port>}]

BASE_URL="http://<public-ip>:<mapped-port>"
curl --fail --max-time 15 "$BASE_URL/v1/models"
```

The same list is in the binding status. Both samples request Secure Cloud.

```bash
kubectl get cloudpodbindings \
  -l "cloud.aibrix.ai/pod-name=$POD" -o jsonpath='{.items[0].status.endpoints}'
```

A successful response lists `Qwen/Qwen2.5-1.5B-Instruct`.

## Send a request

The same OpenAI-compatible request works for both engines:

```bash
curl --fail --max-time 120 "$BASE_URL/v1/chat/completions" \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "Qwen/Qwen2.5-1.5B-Instruct",
    "messages": [{"role": "user", "content": "What is 2 + 2? Answer with only the number."}],
    "temperature": 0,
    "max_tokens": 64
  }'
```

Check that the response contains `choices[0].message.content` with the answer
`4`. For a second request, try `请用中文用一句话解释什么是 GPU。`.

### Send a request through a Kubernetes Service

Each example also creates a selector-less Kubernetes `Service` annotated with
`cloud.aibrix.ai/pod-selector: app=$POD`. NeoCloud Node reconciles a managed
`EndpointSlice` pointing to RunPod's remapped public IP and port so in-cluster
clients (and gateways such as Envoy Gateway / AIBrix) can call the standard
cluster DNS name on port `8000`:

```bash
kubectl get endpointslices -l "kubernetes.io/service-name=$POD"
kubectl run curl-test --rm -i --restart=Never --image=curlimages/curl -- \
  curl -sf "http://$POD.default.svc.cluster.local:8000/v1/models"
```

Container logs are available with the opt-in
[kubelet log endpoint](../../docs/container-logs.md), subject to provider API access.
`exec` and `port-forward` remain unsupported. Inspect `kubectl describe pod "$POD"`
and `kubectl get cloudpodbindings -o yaml` if the Pod never becomes `Ready`.

## Clean up before trying the other engine

```bash
kubectl delete -f "$SAMPLE" --wait=true --timeout=120s
kubectl get cloudpodbindings \
  -l "cloud.aibrix.ai/pod-name=$POD"
```

Confirm that the binding disappears **and** the corresponding instance is gone
in RunPod. A stopped instance can still incur storage charges; it should be
deleted. If cleanup fails, resolve or delete that specific remote instance in
RunPod before starting another test. Keep the Helm release and provider Secret
for future tests.

## Lambda deployments

The same pinned engine images/model/flags can run on a Lambda virtual node with
the VM runner. Select `provider: lambda`, the configured Lambda node and GPU
type, and attach a firewall ruleset permitting TCP8000 from your controller and
test client. See the [Lambda guide](../../docs/lambda-adapter.md#container-ports)
for direct port mapping, image entrypoints, driver570 CUDA compatibility setup
and readiness requirements. These Lambda features require a controller build
that includes the runner log and declared-port support; release0.1.0 lacks them.
