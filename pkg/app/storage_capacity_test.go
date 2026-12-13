package app

import (
	"testing"

	"github.com/virtual-kubelet/virtual-kubelet/node/nodeutil"
	corev1 "k8s.io/api/core/v1"
)

func TestEphemeralStorageSchedulingQuota(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int64
		bad   bool
	}{
		{"0", 0, false},
		{"100Gi", 100 << 30, false},
		{"-1Gi", 0, true},
		{"invalid", 0, true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			options, err := ParseOptions([]string{"--advertise-ephemeral-storage=" + tc.value}, emptyEnv)
			if err != nil {
				t.Fatal(err)
			}
			config := &nodeutil.NodeConfig{}
			err = configureNodeSpec(config, options)
			if tc.bad {
				if err == nil {
					t.Fatal("expected invalid capacity error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, resources := range []corev1.ResourceList{config.NodeSpec.Status.Capacity, config.NodeSpec.Status.Allocatable} {
				got := resources[corev1.ResourceEphemeralStorage]
				if got.Value() != tc.want {
					t.Fatalf("ephemeral storage = %s, want %d", got.String(), tc.want)
				}
			}
		})
	}
}
