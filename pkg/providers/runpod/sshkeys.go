package runpod

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"golang.org/x/crypto/ssh"
)

// sshKeysResponse follows GET /v2/account/ssh-keys.
type sshKeysResponse struct {
	Keys []string `json:"keys"`
}

// ListSSHKeys returns the SSH public keys registered on the RunPod account.
// Requires an API key with the authentication:read scope.
func (c *Client) ListSSHKeys(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/account/ssh-keys", nil)
	if err != nil {
		return nil, err
	}
	c.setHeaders(req)
	var out sshKeysResponse
	if err := c.doJSON(req, http.StatusOK, &out); err != nil {
		return nil, err
	}
	return out.Keys, nil
}

// EnsureSSHKeyRegistered registers publicKey on the account unless an equal
// key is already present. It reports whether the key set changed.
//
// PUT /v2/account/ssh-keys replaces the full set, so the existing keys are
// always sent back; a bare PUT would delete keys other clients registered.
// RunPod provisions account keys only into pods created afterwards with
// startSsh, so registration must happen before those pods exist.
func (c *Client) EnsureSSHKeyRegistered(ctx context.Context, publicKey string) (bool, error) {
	if _, _, _, _, err := ssh.ParseAuthorizedKey(bytes.TrimSpace([]byte(publicKey))); err != nil {
		return false, fmt.Errorf("invalid SSH public key: %w", err)
	}
	existing, err := c.ListSSHKeys(ctx)
	if err != nil {
		return false, err
	}
	for _, key := range existing {
		if sameAuthorizedKey(key, publicKey) {
			return false, nil
		}
	}
	payload, err := json.Marshal(sshKeysResponse{Keys: append(append([]string{}, existing...), publicKey)})
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/account/ssh-keys", bytes.NewReader(payload))
	if err != nil {
		return false, err
	}
	c.setHeaders(req)
	if err := c.doJSON(req, http.StatusOK, nil); err != nil {
		return false, err
	}
	return true, nil
}

// sameAuthorizedKey compares two authorized_keys lines by key material,
// ignoring the comment.
func sameAuthorizedKey(a, b string) bool {
	keyA, _, _, _, errA := ssh.ParseAuthorizedKey([]byte(a))
	keyB, _, _, _, errB := ssh.ParseAuthorizedKey([]byte(b))
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(keyA.Marshal(), keyB.Marshal())
}
