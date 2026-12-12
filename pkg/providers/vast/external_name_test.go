package vast

import (
	"strings"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

// A truncated name must still identify one workload: cleanup looks a remote up
// by this name when its ID was never recorded.
func TestManagedResourceNameKeepsIdentityWhenTruncated(t *testing.T) {
	client := &Client{}
	namespace := strings.Repeat("a", 51)
	first := client.ManagedResourceName(namespace + "/11111111-1111-1111-1111-111111111111")
	second := client.ManagedResourceName(namespace + "/22222222-2222-2222-2222-222222222222")
	if first == second {
		t.Fatalf("both keys produced %q, want distinct names", first)
	}
	for _, name := range []string{first, second} {
		if len(name) > maximumExternalNameLength {
			t.Fatalf("name %q length = %d, want at most %d", name, len(name), maximumExternalNameLength)
		}
		if !strings.HasPrefix(name, core.ManagedExternalNamePrefix) {
			t.Fatalf("name %q lost the managed prefix", name)
		}
	}
}
