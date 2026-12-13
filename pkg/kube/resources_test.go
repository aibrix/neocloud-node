package kube

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestHostResourceRequests(t *testing.T) {
	pod := &corev1.Pod{}
	pod.Spec.Containers = []corev1.Container{{Image: "test-image", Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceMemory:           resource.MustParse("16Gi"),
			corev1.ResourceEphemeralStorage: resource.MustParse("80Gi"),
			corev1.ResourceCPU:              resource.MustParse("2500m"),
		},
		Limits: corev1.ResourceList{
			"nvidia.com/gpu":      resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("32Gi"),
		},
	}}}
	binding, err := (Transformer{}).TransformPod(pod)
	if err != nil {
		t.Fatal(err)
	}
	r := binding.Request
	if r.MemoryBytes != 16<<30 || r.EphemeralStorageBytes != 80<<30 || r.CPUMilli != 2500 {
		t.Fatalf("host requests lost: %+v", r)
	}
	delete(pod.Spec.Containers[0].Resources.Requests, corev1.ResourceMemory)
	binding, err = (Transformer{}).TransformPod(pod)
	if err != nil {
		t.Fatal(err)
	}
	if binding.Request.MemoryBytes != 32<<30 {
		t.Fatalf("memory limit fallback = %d", binding.Request.MemoryBytes)
	}
}
