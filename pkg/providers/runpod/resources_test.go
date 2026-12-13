package runpod

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestCreateHostResourcesV2(t *testing.T) {
	for _, tc := range []struct {
		name           string
		request        core.WorkloadRequest
		disk, ram, cpu float64
	}{
		{
			name: "single GPU",
			request: core.WorkloadRequest{
				Image:                 "aibrix/kvcached-runtime:nightly",
				GPUCount:              1,
				GPUType:               "NVIDIA RTX A5000",
				MemoryBytes:           16 << 30,
				EphemeralStorageBytes: 80 << 30,
				CPUMilli:              2500,
			},
			disk: 86,
			ram:  18,
			cpu:  3,
		},
		{
			name: "multiple GPUs",
			request: core.WorkloadRequest{
				Image:                 "aibrix/kvcached-runtime:nightly",
				GPUCount:              2,
				GPUType:               "NVIDIA RTX A5000",
				MemoryBytes:           16 << 30,
				EphemeralStorageBytes: 80 << 30,
				CPUMilli:              2500,
			},
			disk: 86,
			ram:  9,
			cpu:  2,
		},
		{
			name: "unspecified uses default disk and omits gpu minima",
			request: core.WorkloadRequest{
				Image:    "aibrix/kvcached-runtime:nightly",
				GPUCount: 1,
				GPUType:  "NVIDIA RTX A5000",
			},
			disk: defaultContainerDiskGB,
			ram:  0,
			cpu:  0,
		},
		{
			name: "template with explicit ephemeral storage overrides disk",
			request: core.WorkloadRequest{
				Image:                 "aibrix/kvcached-runtime:nightly",
				GPUCount:              1,
				GPUType:               "NVIDIA RTX A5000",
				EphemeralStorageBytes: 80 << 30,
				ProviderHints:         map[string]string{core.AnnotationRunPodTemplateID: "tpl-123"},
			},
			disk: 86,
			ram:  0,
			cpu:  0,
		},
		{
			name: "template without ephemeral storage omits disk",
			request: core.WorkloadRequest{
				Image:         "aibrix/kvcached-runtime:nightly",
				GPUCount:      1,
				GPUType:       "NVIDIA RTX A5000",
				ProviderHints: map[string]string{core.AnnotationRunPodTemplateID: "tpl-123"},
			},
			disk: 0,
			ram:  0,
			cpu:  0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var payload map[string]any
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"test-pod","status":"RUNNING"}`))
			}))
			defer server.Close()

			_, err := NewClient(Config{BaseURL: server.URL}).Create(context.Background(), "test-uid", tc.request)
			if err != nil {
				t.Fatal(err)
			}

			gotDisk, diskPresent := payload["disk"]
			if tc.disk == 0 {
				if diskPresent {
					t.Errorf("disk must be omitted, got %v", gotDisk)
				}
			} else if gotDisk != tc.disk {
				t.Errorf("disk = %v, want %v", gotDisk, tc.disk)
			}

			gpuObj, _ := payload["gpu"].(map[string]any)
			for key, want := range map[string]float64{"minRamPerGpu": tc.ram, "minVcpuCountPerGpu": tc.cpu} {
				got, present := gpuObj[key]
				if want == 0 {
					if present {
						t.Errorf("gpu.%s must be omitted, got %v", key, got)
					}
					continue
				}
				if got != want {
					t.Errorf("gpu.%s = %v, want %v", key, got, want)
				}
			}
		})
	}
}

func TestCreateHostResourcesBoundsV2(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request core.WorkloadRequest
	}{
		{
			name: "minRamPerGpu exceeds v2 max",
			request: core.WorkloadRequest{
				Image:       "test",
				GPUCount:    1,
				GPUType:     "NVIDIA RTX A5000",
				MemoryBytes: (maxRunPodMinRAMPerGPU + 1) * 1_000_000_000,
			},
		},
		{
			name: "minVcpuCountPerGpu exceeds v2 max",
			request: core.WorkloadRequest{
				Image:    "test",
				GPUCount: 1,
				GPUType:  "NVIDIA RTX A5000",
				CPUMilli: (maxRunPodMinVCPUPerGPU + 1) * 1000,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newCreatePodRequest("pod-1", tc.request)
			var unsupported *core.UnsupportedSpecError
			if !errors.As(err, &unsupported) || unsupported.Code != "UnsupportedRunPodSpec" {
				t.Fatalf("expected UnsupportedRunPodSpec, got %v", err)
			}
		})
	}
}
