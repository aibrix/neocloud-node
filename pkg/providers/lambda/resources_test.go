package lambda

import (
	"context"
	"errors"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestUnsupportedHostResourcesRejectedBeforeAllocation(t *testing.T) {
	for _, request := range []core.WorkloadRequest{{MemoryBytes: 1}, {EphemeralStorageBytes: 1}, {CPUMilli: 1}} {
		// An uninitialized client would fail if rejection tried to call the cloud.
		_, err := (&Client{}).Create(context.Background(), "test-uid", request)
		var unsupported *core.UnsupportedSpecError
		if !errors.As(err, &unsupported) || unsupported.Code != "UnsupportedHostResources" {
			t.Fatalf("expected explicit host-resource rejection, got %v", err)
		}
	}
}
