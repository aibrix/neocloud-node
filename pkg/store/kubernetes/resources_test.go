package kubernetes

import (
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestHostResourcesSurviveBindingRoundTrip(t *testing.T) {
	request := core.WorkloadRequest{
		GPUCount:              2,
		MemoryBytes:           16 << 30,
		EphemeralStorageBytes: 80 << 30,
		CPUMilli:              2500,
	}
	restored := requestFromMap(requestToMap(request))
	if restored.MemoryBytes != request.MemoryBytes ||
		restored.EphemeralStorageBytes != request.EphemeralStorageBytes ||
		restored.CPUMilli != request.CPUMilli {
		t.Fatalf("host resources lost on recovery: %+v", restored)
	}
}
