package core

import (
	"context"
	"encoding/base64"
	"testing"
)

func TestResolveRegistryAuthMatchesDockerConfigJSONAndDockerCfg(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	encoded := base64.StdEncoding.EncodeToString([]byte("octocat:ghp_secret"))
	sources := &fakeEnvSources{
		secrets: map[string]map[string]string{
			"ml/ghcr-pull": {
				".dockerconfigjson": `{"auths":{"https://ghcr.io/v2/":{"auth":"` + encoded + `"}}}`,
			},
			"ml/dockerhub-legacy": {
				".dockercfg": `{"https://index.docker.io/v1/":{"username":"hubuser","password":"hubpass"}}`,
			},
			"ml/malformed": {
				".dockerconfigjson": `{not-json`,
			},
		},
	}

	t.Run("matches ghcr.io via base64 auth", func(t *testing.T) {
		creds, err := ResolveRegistryAuth(ctx, sources, "ml", WorkloadRequest{
			Image:            "ghcr.io/vllm-project/aibrix:v0.2.0",
			ImagePullSecrets: []string{"missing-secret", "ghcr-pull"},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v", err)
		}
		if creds == nil || creds.SecretName != "ghcr-pull" || creds.Registry != "ghcr.io" || creds.Username != "octocat" || creds.Password != "ghp_secret" {
			t.Fatalf("creds = %#v, want ghcr-pull/ghcr.io/octocat", creds)
		}
	})

	t.Run("normalizes docker.io default host from legacy dockercfg", func(t *testing.T) {
		creds, err := ResolveRegistryAuth(ctx, sources, "ml", WorkloadRequest{
			Image:            "busybox:1.36",
			ImagePullSecrets: []string{"ghcr-pull", "dockerhub-legacy"},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v", err)
		}
		if creds == nil || creds.SecretName != "dockerhub-legacy" || creds.Registry != "docker.io" || creds.Username != "hubuser" || creds.Password != "hubpass" {
			t.Fatalf("creds = %#v, want dockerhub-legacy/docker.io/hubuser", creds)
		}
	})

	t.Run("unmatched registry returns nil without error", func(t *testing.T) {
		creds, err := ResolveRegistryAuth(ctx, sources, "ml", WorkloadRequest{
			Image:            "public.ecr.aws/docker/library/busybox:latest",
			ImagePullSecrets: []string{"ghcr-pull"},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v", err)
		}
		if creds != nil {
			t.Fatalf("creds = %#v, want nil for unmatched registry", creds)
		}
	})

	t.Run("malformed dockerconfigjson returns config error", func(t *testing.T) {
		_, err := ResolveRegistryAuth(ctx, sources, "ml", WorkloadRequest{
			Image:            "ghcr.io/org/app:latest",
			ImagePullSecrets: []string{"malformed"},
		})
		if err == nil || ClassifyError(err) != ErrorClassConfig {
			t.Fatalf("ResolveRegistryAuth() error = %v, want ErrorClassConfig", err)
		}
	})

	t.Run("explicit runpod registry auth annotation skips secret resolution", func(t *testing.T) {
		creds, err := ResolveRegistryAuth(ctx, sources, "ml", WorkloadRequest{
			Image:            "ghcr.io/org/app:latest",
			ImagePullSecrets: []string{"malformed"},
			ProviderHints: map[string]string{
				AnnotationRunPodRegistryAuthID: "reg_explicit",
			},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v, want nil when explicit ID is set", err)
		}
		if creds != nil {
			t.Fatalf("creds = %#v, want nil", creds)
		}
	})

	t.Run("path-scoped entries pick most specific matching repository deterministically", func(t *testing.T) {
		scopedSources := &fakeEnvSources{
			secrets: map[string]map[string]string{
				"ml/scoped": {
					".dockerconfigjson": `{"auths":{"ghcr.io":{"username":"host","password":"p0"},"ghcr.io/team-a":{"username":"teama","password":"pa"},"ghcr.io/team-b":{"username":"teamb","password":"pb"}}}`,
				},
			},
		}
		creds, err := ResolveRegistryAuth(ctx, scopedSources, "ml", WorkloadRequest{
			Image:            "ghcr.io/team-b/service:v2",
			ImagePullSecrets: []string{"scoped"},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v", err)
		}
		if creds == nil || creds.Username != "teamb" || creds.Registry != "ghcr.io/team-b" {
			t.Fatalf("creds = %#v, want teamb for ghcr.io/team-b", creds)
		}
		fallbackCreds, err := ResolveRegistryAuth(ctx, scopedSources, "ml", WorkloadRequest{
			Image:            "ghcr.io/team-c/service:v2",
			ImagePullSecrets: []string{"scoped"},
		})
		if err != nil {
			t.Fatalf("ResolveRegistryAuth() error = %v", err)
		}
		if fallbackCreds == nil || fallbackCreds.Username != "host" || fallbackCreds.Registry != "ghcr.io" {
			t.Fatalf("fallbackCreds = %#v, want host for ghcr.io", fallbackCreds)
		}
	})
}

func TestLifecycleEnsureCreatedPassesRegistryAuthWithoutPersistingSecrets(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryBindingStore()
	provider := NewFakeProvider("runpod")
	sources := &fakeEnvSources{
		secrets: map[string]map[string]string{
			"ml/private-reg": {
				".dockerconfigjson": `{"auths":{"ghcr.io":{"username":"bot","password":"top-secret"}}}`,
			},
		},
	}

	var captured *RegistryCredentials
	wrapped := &capturingCreateProvider{
		inner: provider,
		onCreate: func(req WorkloadRequest) {
			captured = req.RegistryAuth
		},
	}

	service := NewLifecycleService(store, wrapped, WithEnvSourceReader(sources))
	binding, err := service.EnsureCreated(ctx, Binding{
		Namespace:   "ml",
		Name:        "private-pod",
		WorkloadUID: "uid-priv-1",
		Request: WorkloadRequest{
			Image:            "ghcr.io/aibrix/private:v1",
			GPUCount:         1,
			GPUType:          "NVIDIA A40",
			Provider:         "runpod",
			ImagePullSecrets: []string{"private-reg"},
		},
	})
	if err != nil {
		t.Fatalf("EnsureCreated() error = %v", err)
	}
	if captured == nil || captured.Username != "bot" || captured.Password != "top-secret" || captured.Registry != "ghcr.io" {
		t.Fatalf("captured RegistryAuth = %#v, want bot/top-secret/ghcr.io", captured)
	}
	if binding.Request.RegistryAuth != nil {
		t.Fatalf("binding.Request.RegistryAuth = %#v, want nil (never persisted)", binding.Request.RegistryAuth)
	}
	stored, err := store.GetByWorkloadUID(ctx, "ml", "uid-priv-1")
	if err != nil {
		t.Fatalf("store.GetByWorkloadUID() error = %v", err)
	}
	if stored.Request.RegistryAuth != nil {
		t.Fatalf("stored.Request.RegistryAuth = %#v, want nil", stored.Request.RegistryAuth)
	}
}

type capturingCreateProvider struct {
	inner    ProviderAdapter
	onCreate func(WorkloadRequest)
}

func (p *capturingCreateProvider) Create(ctx context.Context, key string, req WorkloadRequest) (RemoteResource, error) {
	if p.onCreate != nil {
		p.onCreate(req)
	}
	return p.inner.Create(ctx, key, req)
}

func (p *capturingCreateProvider) Get(ctx context.Context, remoteID string) (RemoteResource, error) {
	return p.inner.Get(ctx, remoteID)
}

func (p *capturingCreateProvider) Delete(ctx context.Context, remoteID string) error {
	return p.inner.Delete(ctx, remoteID)
}
