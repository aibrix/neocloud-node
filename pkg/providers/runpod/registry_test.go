package runpod

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestClientCreateUpsertsRegistryAuthFromImagePullSecrets(t *testing.T) {
	t.Parallel()

	t.Run("creates new registry auth when absent", func(t *testing.T) {
		var createdReg createRegistryRequest
		var podPayload map[string]any

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/registries":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"registries":[]}`))
			case r.Method == http.MethodPost && r.URL.Path == "/registries":
				if err := json.NewDecoder(r.Body).Decode(&createdReg); err != nil {
					t.Fatalf("decode create registry: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"reg_new_123","name":"` + createdReg.Name + `"}`))
			case r.Method == http.MethodPost && r.URL.Path == "/pods":
				if err := json.NewDecoder(r.Body).Decode(&podPayload); err != nil {
					t.Fatalf("decode create pod: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"pod_1","name":"n","status":"PROVISIONING"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		client := NewClient(Config{BaseURL: server.URL, APIKey: "token"})
		remote, err := client.Create(context.Background(), core.ManagedIdempotencyKey("cluster-a", "ml", "uid-1"), core.WorkloadRequest{
			Image:    "ghcr.io/aibrix/private:v1",
			GPUCount: 1,
			GPUType:  "NVIDIA A40",
			RegistryAuth: &core.RegistryCredentials{
				SecretName: "ghcr-pull",
				Registry:   "ghcr.io",
				Username:   "octocat",
				Password:   "secret-token",
			},
		})
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		if createdReg.Username != "octocat" || createdReg.Password != "secret-token" || createdReg.Name == "" {
			t.Fatalf("created registry = %#v", createdReg)
		}
		assertPayloadString(t, podPayload, "registry", "reg_new_123")
		if remote.Request.RegistryAuth != nil {
			t.Fatalf("returned remote retained RegistryAuth: %#v", remote.Request.RegistryAuth)
		}
	})

	t.Run("updates existing registry auth on match", func(t *testing.T) {
		key := core.ManagedIdempotencyKey("cluster-a", "ml", "uid-2")
		creds := core.RegistryCredentials{
			SecretName: "ghcr-pull",
			Registry:   "ghcr.io",
			Username:   "octocat",
			Password:   "rotated-token",
		}
		wantName := managedRegistryAuthName(key, creds)

		var patched updateRegistryRequest
		var podPayload map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/registries":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"registries":[{"id":"reg_existing","name":"` + wantName + `"}]}`))
			case r.Method == http.MethodPatch && r.URL.Path == "/registries/reg_existing":
				if err := json.NewDecoder(r.Body).Decode(&patched); err != nil {
					t.Fatalf("decode patch registry: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"reg_existing","name":"` + wantName + `"}`))
			case r.Method == http.MethodPost && r.URL.Path == "/pods":
				if err := json.NewDecoder(r.Body).Decode(&podPayload); err != nil {
					t.Fatalf("decode create pod: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"pod_2","name":"n","status":"PROVISIONING"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		client := NewClient(Config{BaseURL: server.URL, APIKey: "token"})
		_, err := client.Create(context.Background(), key, core.WorkloadRequest{
			Image:        "ghcr.io/aibrix/private:v1",
			GPUCount:     1,
			GPUType:      "NVIDIA A40",
			RegistryAuth: &creds,
		})
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		if patched.Username != "octocat" || patched.Password != "rotated-token" {
			t.Fatalf("patched registry = %#v", patched)
		}
		assertPayloadString(t, podPayload, "registry", "reg_existing")
	})

	t.Run("explicit runpod-registry-auth-id annotation takes precedence", func(t *testing.T) {
		registryCalls := 0
		var podPayload map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/registries" {
				registryCalls++
				http.Error(w, "should not be called", http.StatusInternalServerError)
				return
			}
			if r.Method == http.MethodPost && r.URL.Path == "/pods" {
				_ = json.NewDecoder(r.Body).Decode(&podPayload)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"pod_3","name":"n","status":"PROVISIONING"}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer server.Close()

		client := NewClient(Config{BaseURL: server.URL, APIKey: "token"})
		_, err := client.Create(context.Background(), "ml/uid-3", core.WorkloadRequest{
			Image:    "ghcr.io/aibrix/private:v1",
			GPUCount: 1,
			GPUType:  "NVIDIA A40",
			ProviderHints: map[string]string{
				core.AnnotationRunPodRegistryAuthID: "reg_explicit",
			},
			RegistryAuth: &core.RegistryCredentials{
				SecretName: "ghcr-pull",
				Registry:   "ghcr.io",
				Username:   "octocat",
				Password:   "secret-token",
			},
		})
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		if registryCalls != 0 {
			t.Fatalf("registry API calls = %d, want 0 when annotation is set", registryCalls)
		}
		assertPayloadString(t, podPayload, "registry", "reg_explicit")
	})

	t.Run("scopes registry auth names across namespaces and sanitizes errors", func(t *testing.T) {
		creds := core.RegistryCredentials{
			SecretName: "ghcr-pull",
			Registry:   "ghcr.io",
			Username:   "secret-user",
			Password:   "super-secret-password",
		}
		nameA := managedRegistryAuthName(core.ManagedIdempotencyKey("cluster-a", "ns-a", "uid-1"), creds)
		nameB := managedRegistryAuthName(core.ManagedIdempotencyKey("cluster-a", "ns-b", "uid-2"), creds)
		if nameA == nameB {
			t.Fatalf("cross-namespace registry auth names collided: %q", nameA)
		}

		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Path == "/registries" {
				_, _ = w.Write([]byte(`{"registries":[]}`))
				return
			}
			http.Error(w, `{"detail":"echoed secret-user super-secret-password"}`, http.StatusForbidden)
		}))
		defer server.Close()

		client := NewClient(Config{BaseURL: server.URL, APIKey: "token"})
		_, err := client.Create(context.Background(), core.ManagedIdempotencyKey("cluster-a", "ns-a", "uid-1"), core.WorkloadRequest{
			Image:        "ghcr.io/aibrix/private:v1",
			GPUCount:     1,
			GPUType:      "NVIDIA A40",
			RegistryAuth: &creds,
		})
		if err == nil || core.ClassifyError(err) != core.ErrorClassAuth {
			t.Fatalf("Create() error = %v, want ErrorClassAuth", err)
		}
		if strings.Contains(err.Error(), "super-secret-password") || strings.Contains(err.Error(), "secret-user") {
			t.Fatalf("registry error leaked credentials: %v", err)
		}
	})
}
