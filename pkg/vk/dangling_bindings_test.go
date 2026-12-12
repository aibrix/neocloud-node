package vk

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestDeleteDanglingBindings(t *testing.T) {
	livePod := func(name string, uid types.UID) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, UID: uid}}
	}
	tests := []struct {
		name       string
		apiPods    []runtime.Object
		getErr     error
		nodeName   string
		wantDelete bool
	}{
		{name: "pod gone", wantDelete: true},
		{name: "pod recreated with another UID", apiPods: []runtime.Object{livePod("work", "uid-new")}, wantDelete: true},
		{name: "pod still exists", apiPods: []runtime.Object{livePod("work", "uid-work")}},
		{name: "pod lookup fails", getErr: errors.New("apiserver unavailable")},
		{name: "binding of another node", nodeName: "node-b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := core.NewMemoryBindingStore()
			adapter := core.NewFakeProvider("runpod")
			client := kubefake.NewSimpleClientset(tt.apiPods...)
			if tt.getErr != nil {
				client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tt.getErr
				})
			}
			owner := tt.nodeName
			if owner == "" {
				owner = "node-a"
			}
			creator := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: owner})
			if err := creator.CreatePod(ctx, gpuPod("work", "uid-work")); err != nil {
				t.Fatalf("CreatePod() error = %v", err)
			}
			created, err := store.GetByWorkloadUID(ctx, "default", "uid-work")
			if err != nil {
				t.Fatalf("GetByWorkloadUID() error = %v", err)
			}

			provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: adapter, NodeName: "node-a", PodClient: client.CoreV1()})
			provider.deleteDanglingBindings(ctx)

			_, err = store.GetByWorkloadUID(ctx, "default", "uid-work")
			remote, getErr := adapter.Get(ctx, created.RemoteID)
			if tt.wantDelete {
				if !errors.Is(err, core.ErrBindingNotFound) {
					t.Fatalf("binding lookup error = %v, want ErrBindingNotFound", err)
				}
				if getErr == nil && remote.Phase != core.RemoteDeleted {
					t.Fatalf("remote %s phase = %s, want deleted", created.RemoteID, remote.Phase)
				}
				return
			}
			if err != nil {
				t.Fatalf("binding lookup error = %v, want binding kept", err)
			}
			if getErr != nil || remote.Phase == core.RemoteDeleted {
				t.Fatalf("remote %s = %v, %v, want kept", created.RemoteID, remote.Phase, getErr)
			}
		})
	}
}

func TestDeleteDanglingBindingsKeepsBindingsWithoutNodeName(t *testing.T) {
	ctx := context.Background()
	store := core.NewMemoryBindingStore()
	if _, _, err := store.CreateOrGet(ctx, core.Binding{Namespace: "default", Name: "legacy", WorkloadUID: "uid-legacy", RemoteID: "remote-legacy"}); err != nil {
		t.Fatalf("CreateOrGet() error = %v", err)
	}
	provider := newTestProviderWithConfig(t, Config{Store: store, Adapter: core.NewFakeProvider("runpod"), NodeName: "node-a", PodClient: kubefake.NewSimpleClientset().CoreV1()})
	provider.deleteDanglingBindings(ctx)
	if _, err := store.GetByWorkloadUID(ctx, "default", "uid-legacy"); err != nil {
		t.Fatalf("legacy binding lookup error = %v, want kept", err)
	}
}
