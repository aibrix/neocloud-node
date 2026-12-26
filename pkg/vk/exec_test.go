package vk

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/virtual-kubelet/virtual-kubelet/node/api"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

type fakeAttachIO struct {
	stdin   io.Reader
	stdout  io.Writer
	stderr  io.Writer
	tty     bool
	resize  chan api.TermSize
	hasSize bool
}

func (a *fakeAttachIO) Stdin() io.Reader       { return a.stdin }
func (a *fakeAttachIO) Stdout() io.WriteCloser { return nopWriteCloser{a.stdout} }
func (a *fakeAttachIO) Stderr() io.WriteCloser { return nopWriteCloser{a.stderr} }
func (a *fakeAttachIO) TTY() bool              { return a.tty }
func (a *fakeAttachIO) Resize() <-chan api.TermSize {
	if a.hasSize {
		return a.resize
	}
	return nil
}

type nopWriteCloser struct{ w io.Writer }

func (n nopWriteCloser) Write(p []byte) (int, error) {
	if n.w == nil {
		return len(p), nil
	}
	return n.w.Write(p)
}
func (n nopWriteCloser) Close() error { return nil }

type recordingExecutor struct {
	target core.ExecTarget
	opts   core.ExecOptions
	err    error
}

func (r *recordingExecutor) Exec(ctx context.Context, target core.ExecTarget, opts core.ExecOptions) error {
	r.target = target
	r.opts = opts
	return r.err
}

func TestExecResolveSelectedProviderWithoutLifecycleCalls(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	pod := gpuPod("exec", "uid-exec")
	pod.Spec.NodeName = "test-node"
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", WorkloadUID: "uid-exec", RemoteID: "runpod-remote", Placement: core.Placement{Provider: "runpod"}}); err != nil {
		t.Fatal(err)
	}
	executor := &recordingExecutor{}
	adapter := core.NewFakeProvider("runpod")
	p, err := NewProvider(Config{Store: store, Adapter: adapter, NodeName: "test-node", PodClient: kubefake.NewSimpleClientset(pod).CoreV1(), Executors: map[string]core.ProviderExecutor{"runpod": executor}})
	if err != nil {
		t.Fatal(err)
	}
	attach := &fakeAttachIO{stdin: strings.NewReader("input"), stdout: &strings.Builder{}, tty: true, hasSize: true, resize: make(chan api.TermSize, 1)}
	attach.resize <- api.TermSize{Width: 120, Height: 40}
	err = p.RunInContainer(ctx, "default", "exec", "", []string{"bash"}, attach)
	if err != nil {
		t.Fatal(err)
	}
	if executor.target.RemoteID != "runpod-remote" || executor.target.WorkloadUID != "uid-exec" || executor.target.ContainerName != "main" {
		t.Fatalf("target=%+v", executor.target)
	}
	if !executor.opts.TTY || executor.opts.Stdin == nil || executor.opts.Resize == nil {
		t.Fatalf("options=%+v", executor.opts)
	}
	select {
	case size := <-executor.opts.Resize:
		if size.Width != 120 || size.Height != 40 {
			t.Fatalf("size=%+v", size)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("resize not forwarded")
	}
	if adapter.CreateCount() != 0 {
		t.Fatal("exec allocated workload")
	}
}

func TestExecUnsupportedProvider(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	pod := gpuPod("exec", "uid-exec")
	pod.Spec.NodeName = "test-node"
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", WorkloadUID: "uid-exec", RemoteID: "remote", Placement: core.Placement{Provider: "runpod"}}); err != nil {
		t.Fatal(err)
	}
	p, err := NewProvider(Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "test-node", PodClient: kubefake.NewSimpleClientset(pod).CoreV1()})
	if err != nil {
		t.Fatal(err)
	}
	err = p.RunInContainer(ctx, "default", "exec", "", []string{"bash"}, &fakeAttachIO{})
	if err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("error=%v", err)
	}
}

func TestExecExitErrorPassesThroughUnwrapped(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	pod := gpuPod("exec", "uid-exec")
	pod.Spec.NodeName = "test-node"
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", WorkloadUID: "uid-exec", RemoteID: "remote", Placement: core.Placement{Provider: "runpod"}}); err != nil {
		t.Fatal(err)
	}
	exitErr := &core.ExecExitError{Code: 3}
	p, err := NewProvider(Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "test-node", PodClient: kubefake.NewSimpleClientset(pod).CoreV1(), Executors: map[string]core.ProviderExecutor{"runpod": &recordingExecutor{err: exitErr}}})
	if err != nil {
		t.Fatal(err)
	}
	err = p.RunInContainer(ctx, "default", "exec", "", []string{"false"}, &fakeAttachIO{})
	// Virtual Kubelet's exec handler uses a direct type assertion, so the
	// exit error must not be wrapped.
	if err != exitErr {
		t.Fatalf("error=%v", err)
	}
}

func TestExecRejectsStaleUIDWrongNodeAndContainer(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	pod := gpuPod("exec", "uid-exec")
	pod.Spec.NodeName = "test-node"
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", WorkloadUID: "uid-exec", RemoteID: "remote", Placement: core.Placement{Provider: "runpod"}}); err != nil {
		t.Fatal(err)
	}
	executor := &recordingExecutor{}
	p, err := NewProvider(Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "test-node", PodClient: kubefake.NewSimpleClientset(pod).CoreV1(), Executors: map[string]core.ProviderExecutor{"runpod": executor}})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name      string
		namespace string
		pod       string
		container string
	}{
		{name: "wrong namespace", namespace: "other", pod: "exec"},
		{name: "unknown pod", pod: "other"},
		{name: "unknown container", pod: "exec", container: "other"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			namespace := tc.namespace
			if namespace == "" {
				namespace = "default"
			}
			if err := p.RunInContainer(ctx, namespace, tc.pod, tc.container, []string{"bash"}, &fakeAttachIO{}); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	other := gpuPod("exec-other", "uid-exec")
	other.Spec.NodeName = "other-node"
	otherClient := kubefake.NewSimpleClientset(other).CoreV1()
	p2, err := NewProvider(Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "test-node", PodClient: otherClient, Executors: map[string]core.ProviderExecutor{"runpod": executor}})
	if err != nil {
		t.Fatal(err)
	}
	if err := p2.RunInContainer(ctx, "default", "exec-other", "", []string{"bash"}, &fakeAttachIO{}); err == nil {
		t.Fatal("expected error for pod on another node")
	}
	if executor.opts.Command != nil {
		t.Fatal("executor called for rejected requests")
	}
}
