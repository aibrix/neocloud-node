# AGENTS.md

NeoCloud Node is a Virtual Kubelet controller in Go. It runs Kubernetes GPU Pods
as paid instances on RunPod, Vast.ai, and Lambda Cloud.

## Commands

Requires Go 1.26.11+ and Kustomize 5.4+. Helm 3 is needed for chart checks.

```bash
make build             # controller binary in bin/neocloud-node
make fmt               # gofmt cmd, pkg, deploy
make test              # all Go tests
make verify            # format, tidy, vet, manifest check, tests, build
make test-race         # race detector; also required by CI
make manifests         # regenerate deploy/neocloud-node.yaml
make actionlint        # after editing .github/workflows
```

Run one package or one test:

```bash
go test -count=1 ./pkg/core
go test -count=1 ./pkg/core -run '^TestName$'
```

Before finishing a Go change, run `make verify` and `make test-race`.

After editing `charts/` or the CRD:

```bash
helm lint charts/neocloud-node --strict
helm template neocloud charts/neocloud-node --namespace aibrix-system --include-crds > /dev/null
cmp config/crd/bases/cloud.aibrix.ai_cloudpodbindings.yaml charts/neocloud-node/crds/cloudpodbindings.yaml
```

Python tests are not part of `make verify` or CI. Run them when touching that code
(the first needs `pytest`):

```bash
python3 -m pytest tools/neocloud-trace/tests
python3 hack/e2e/runpod-smoke_test.py
```

## Paid resources

`hack/e2e/*-smoke.sh` creates billed GPU instances. Never run these scripts, set
`RUNPOD_E2E`, `LAMBDA_E2E`, or `VAST_E2E`, or apply manifests from `examples/` to
a cluster unless the user explicitly asks. To exercise the lifecycle for free, use
the fake provider (`docs/development.md#fake-provider`).

## Layout

- `cmd/neocloud-node`, `pkg/app`: entry point, flags, wiring, credentials
- `pkg/vk`: Virtual Kubelet provider wrapper, Pod status, events, endpoints
- `pkg/core`: provider-neutral lifecycle, bindings, placement, orphan sweeper
- `pkg/providers/{runpod,vast,lambda}`: provider adapters
- `pkg/kube`: Pod transformation and env sources
- `pkg/store/kubernetes`: `CloudPodBinding` store
- `pkg/resource`: offer catalog, cost, planning
- `pkg/runner`: VM runner bootstrap and status
- `config/`: Kustomize bases; `charts/neocloud-node`: Helm chart
- `tools/neocloud-trace`: standalone Python tool; see its `DEVELOPMENT.md`

## Conventions

- Keep provider-specific behavior inside `pkg/providers/<name>`.
- Keep Kubernetes API access in the Virtual Kubelet/provider wrapper and binding
  store layers.
- Preserve idempotency: a restart or retry must never create a second paid
  resource for the same Pod UID.
- Never silently ignore an unsupported Pod field. Return a clear reason and
  surface it through status or events.
- Add or update tests for changes to lifecycle, transformation, provider error
  classification, or cleanup.
- Add an RBAC verb only when a controller call needs it, and cover it in
  `deploy/manifests_test.go`.
- Do not edit `deploy/neocloud-node.yaml` by hand. Change `config/`, run
  `make manifests`, and commit both.
- Keep the two CRD copies in `config/crd/bases` and `charts/neocloud-node/crds`
  identical.
- Never commit API keys, provider logs, trace outputs, or paid resource IDs.

## Commits and pull requests

- Use a conventional prefix: `feat:`, `fix:`, `perf:`, `refactor:`, `docs:`,
  `test:`, `ci:`, or `build:`.
- Sign off commits with `git commit -s`.
- Before committing, run `gitleaks git --staged --redact` and review
  `git diff --cached`.
- PRs target `main` on `aibrix/neocloud-node`. Fill in the Summary and Testing
  sections of the template.

See `CONTRIBUTING.md` and `docs/development.md` for details.
