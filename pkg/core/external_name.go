package core

import (
	"crypto/sha256"
	"fmt"
	"strings"
)

const (
	ManagedExternalNamePrefix = "neocloud-node-"

	clusterTagPrefix = "-cid-"
	clusterTagLength = 12
)

// ClusterTag returns a fixed-width lowercase hex tag for clusterID so external
// names can carry a cluster identity without prefix ambiguity or truncation
// across providers with 63-character name limits.
func ClusterTag(clusterID string) string {
	clusterID = strings.TrimSpace(clusterID)
	if clusterID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("neocloud-cluster:" + clusterID))
	return fmt.Sprintf("%x", sum[:clusterTagLength/2])
}

func ManagedIdempotencyKey(clusterID, namespace, workloadUID string) string {
	base := namespace + "/" + workloadUID
	if tag := ClusterTag(clusterID); tag != "" {
		return clusterTagPrefix + tag + "/" + base
	}
	return base
}

func WorkloadIdentityFromIdempotencyKey(idempotencyKey string) string {
	if _, rest, ok := splitClusterTagPrefix(idempotencyKey, '/'); ok && strings.Contains(rest, "/") {
		return rest
	}
	return idempotencyKey
}

func ClusterTagFromExternalName(name string) string {
	rest, ok := strings.CutPrefix(name, ManagedExternalNamePrefix)
	if !ok {
		return ""
	}
	tag, _, ok := splitClusterTagPrefix(rest, '-')
	if !ok {
		return ""
	}
	return tag
}

func ClusterTagFromIdempotencyKey(idempotencyKey string) string {
	tag, rest, ok := splitClusterTagPrefix(idempotencyKey, '/')
	if !ok || !strings.Contains(rest, "/") {
		return ""
	}
	return tag
}

func splitClusterTagPrefix(value string, sep byte) (string, string, bool) {
	after, ok := strings.CutPrefix(value, clusterTagPrefix)
	if !ok || len(after) <= clusterTagLength || after[clusterTagLength] != sep {
		return "", "", false
	}
	tag := after[:clusterTagLength]
	for i := 0; i < len(tag); i++ {
		c := tag[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", "", false
		}
	}
	return tag, after[clusterTagLength+1:], true
}

func ManagedExternalName(idempotencyKey string) string {
	name := strings.ToLower(idempotencyKey)
	replacer := strings.NewReplacer("/", "-", "_", "-", ".", "-", ":", "-")
	name = replacer.Replace(name)
	return ManagedExternalNamePrefix + name
}

func IsManagedExternalName(name string) bool {
	return strings.HasPrefix(name, ManagedExternalNamePrefix)
}
