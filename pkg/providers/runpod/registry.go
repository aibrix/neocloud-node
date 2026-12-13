package runpod

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/aibrix/neocloud-node/pkg/core"
)

type registryEntry struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type listRegistriesResponse struct {
	Registries []registryEntry `json:"registries"`
}

type createRegistryRequest struct {
	Name     string `json:"name"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type updateRegistryRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// ensureRegistryAuth upserts a deterministic RunPod container registry credential
// scoped to the cluster, namespace, Secret name, and registry scope.
func (c *Client) ensureRegistryAuth(ctx context.Context, idempotencyKey string, creds core.RegistryCredentials) (string, error) {
	regName := managedRegistryAuthName(idempotencyKey, creds)

	if existingID, found, err := c.findRegistryAuthByName(ctx, regName); err != nil {
		return "", sanitizeRegistryError("list-registries", err)
	} else if found {
		if err := c.updateRegistryAuth(ctx, existingID, creds); err != nil {
			return "", sanitizeRegistryError("update-registry", err)
		}
		return existingID, nil
	}

	createdID, err := c.createRegistryAuth(ctx, regName, creds)
	if err == nil {
		return createdID, nil
	}
	if core.ClassifyError(err) == core.ErrorClassConflict {
		if existingID, found, findErr := c.findRegistryAuthByName(ctx, regName); findErr == nil && found {
			if updateErr := c.updateRegistryAuth(ctx, existingID, creds); updateErr != nil {
				return "", sanitizeRegistryError("update-registry", updateErr)
			}
			return existingID, nil
		}
	}
	return "", sanitizeRegistryError("create-registry", err)
}

func (c *Client) findRegistryAuthByName(ctx context.Context, name string) (string, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/registries", nil)
	if err != nil {
		return "", false, err
	}
	c.setHeaders(req)

	var resp listRegistriesResponse
	if err := c.doJSON(req, http.StatusOK, &resp); err != nil {
		return "", false, err
	}
	for _, entry := range resp.Registries {
		if entry.Name == name && strings.TrimSpace(entry.ID) != "" {
			return entry.ID, true, nil
		}
	}
	return "", false, nil
}

func (c *Client) createRegistryAuth(ctx context.Context, name string, creds core.RegistryCredentials) (string, error) {
	body, err := json.Marshal(createRegistryRequest{
		Name:     name,
		Username: creds.Username,
		Password: creds.Password,
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/registries", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	c.setHeaders(req)

	var created registryEntry
	if err := c.doJSON(req, http.StatusCreated, &created); err != nil {
		return "", err
	}
	if strings.TrimSpace(created.ID) == "" {
		return "", &core.ProviderError{
			Provider:  providerName,
			Operation: "create-registry",
			Class:     core.ErrorClassTransient,
			Message:   "RunPod returned an empty registry credential ID",
		}
	}
	return created.ID, nil
}

func (c *Client) updateRegistryAuth(ctx context.Context, id string, creds core.RegistryCredentials) error {
	body, err := json.Marshal(updateRegistryRequest{
		Username: creds.Username,
		Password: creds.Password,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.baseURL+"/registries/"+id, bytes.NewReader(body))
	if err != nil {
		return err
	}
	c.setHeaders(req)
	return c.doJSON(req, http.StatusOK, nil)
}

// sanitizeRegistryError strips raw HTTP response bodies from registry API
// errors so echoed credentials can never reach binding status or Pod events.
func sanitizeRegistryError(operation string, err error) error {
	if err == nil {
		return nil
	}
	class := core.ClassifyError(err)
	return &core.ProviderError{
		Provider:  providerName,
		Operation: operation,
		Class:     class,
		Message:   fmt.Sprintf("RunPod registry auth %s failed (%s)", operation, class),
	}
}

func managedRegistryAuthName(idempotencyKey string, creds core.RegistryCredentials) string {
	clusterTag := core.ClusterTagFromExternalName(core.ManagedExternalName(idempotencyKey))
	workloadIdentity := core.WorkloadIdentityFromIdempotencyKey(idempotencyKey)
	namespace, _, _ := strings.Cut(workloadIdentity, "/")
	sum := sha256.Sum256([]byte(clusterTag + "\x00" + namespace + "\x00" + creds.SecretName + "\x00" + creds.Registry))
	if clusterTag != "" {
		return fmt.Sprintf("neocloud-node-%s-reg-%x", clusterTag, sum[:12])
	}
	return fmt.Sprintf("neocloud-node-reg-%x", sum[:12])
}
