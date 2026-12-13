package core

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
)

const (
	dockerConfigJSONKey = ".dockerconfigjson"
	dockerCfgKey        = ".dockercfg"
	defaultDockerHost   = "docker.io"
)

type dockerConfigJSON struct {
	Auths map[string]dockerAuthEntry `json:"auths"`
}

type dockerAuthEntry struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Auth     string `json:"auth"`
}

// ResolveRegistryAuth resolves the most specific matching container registry
// credential from request.ImagePullSecrets for request.Image. When an explicit
// RunPod registry auth ID annotation is present, secret resolution is skipped
// so explicit IDs always take precedence. Missing secrets or secrets without a
// matching registry entry are skipped so public images still pull when a
// ServiceAccount attaches default imagePullSecrets.
func ResolveRegistryAuth(ctx context.Context, reader EnvSourceReader, namespace string, request WorkloadRequest) (*RegistryCredentials, error) {
	if len(request.ImagePullSecrets) == 0 || reader == nil {
		return nil, nil
	}
	if strings.TrimSpace(request.ProviderHints[AnnotationRunPodRegistryAuthID]) != "" {
		return nil, nil
	}
	targetHost, targetRepo := imageRegistryRef(request.Image)
	if targetHost == "" {
		return nil, nil
	}

	for _, secretName := range request.ImagePullSecrets {
		secretName = strings.TrimSpace(secretName)
		if secretName == "" {
			continue
		}
		data, err := reader.SecretData(ctx, namespace, secretName)
		if err != nil {
			if errors.Is(err, ErrEnvSourceNotFound) {
				continue
			}
			return nil, err
		}
		creds, err := matchRegistryAuthSecret(secretName, targetHost, targetRepo, data)
		if err != nil {
			return nil, err
		}
		if creds != nil {
			return creds, nil
		}
	}
	return nil, nil
}

func matchRegistryAuthSecret(secretName string, targetHost string, targetRepo string, data map[string]string) (*RegistryCredentials, error) {
	var auths map[string]dockerAuthEntry
	if raw, ok := data[dockerConfigJSONKey]; ok && strings.TrimSpace(raw) != "" {
		var cfg dockerConfigJSON
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			return nil, &ProviderError{
				Operation: "registry-auth",
				Class:     ErrorClassConfig,
				Message:   fmt.Sprintf("invalid %s in imagePullSecret %q", dockerConfigJSONKey, secretName),
				Err:       err,
			}
		}
		auths = cfg.Auths
	} else if raw, ok := data[dockerCfgKey]; ok && strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &auths); err != nil {
			return nil, &ProviderError{
				Operation: "registry-auth",
				Class:     ErrorClassConfig,
				Message:   fmt.Sprintf("invalid %s in imagePullSecret %q", dockerCfgKey, secretName),
				Err:       err,
			}
		}
	} else {
		return nil, nil
	}

	keys := make([]string, 0, len(auths))
	for rawKey := range auths {
		keys = append(keys, rawKey)
	}
	sort.Strings(keys)

	var best *RegistryCredentials
	bestPathLen := -1
	for _, rawKey := range keys {
		entryHost, entryPath := parseAuthKey(rawKey)
		if entryHost != targetHost {
			continue
		}
		if entryPath != "" && targetRepo != entryPath && !strings.HasPrefix(targetRepo, entryPath+"/") {
			continue
		}
		username, password, ok := extractDockerAuth(auths[rawKey])
		if !ok {
			continue
		}
		if len(entryPath) > bestPathLen {
			registryScope := targetHost
			if entryPath != "" {
				registryScope = targetHost + "/" + entryPath
			}
			best = &RegistryCredentials{
				SecretName: secretName,
				Registry:   registryScope,
				Username:   username,
				Password:   password,
			}
			bestPathLen = len(entryPath)
		}
	}
	return best, nil
}

func extractDockerAuth(entry dockerAuthEntry) (string, string, bool) {
	username := strings.TrimSpace(entry.Username)
	password := entry.Password
	if (username == "" || password == "") && strings.TrimSpace(entry.Auth) != "" {
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(entry.Auth))
		if err == nil {
			if user, pass, ok := strings.Cut(string(decoded), ":"); ok {
				if username == "" {
					username = user
				}
				if password == "" {
					password = pass
				}
			}
		}
	}
	if username == "" || password == "" {
		return "", "", false
	}
	return username, password, true
}

func imageRegistryRef(image string) (string, string) {
	ref := strings.TrimSpace(image)
	if ref == "" {
		return "", ""
	}
	if idx := strings.Index(ref, "@"); idx >= 0 {
		ref = ref[:idx]
	}
	// Strip tag after the final slash.
	lastSlash := strings.LastIndex(ref, "/")
	if lastColon := strings.LastIndex(ref, ":"); lastColon > lastSlash {
		ref = ref[:lastColon]
	}
	firstSlash := strings.Index(ref, "/")
	if firstSlash <= 0 {
		return defaultDockerHost, strings.ToLower(ref)
	}
	firstSegment := ref[:firstSlash]
	rest := strings.Trim(ref[firstSlash+1:], "/")
	if strings.ContainsAny(firstSegment, ".:") || strings.EqualFold(firstSegment, "localhost") {
		return normalizeRegistryHost(firstSegment), strings.ToLower(rest)
	}
	return defaultDockerHost, strings.ToLower(ref)
}

func parseAuthKey(raw string) (string, string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	host := trimmed
	path := ""
	if strings.Contains(trimmed, "://") {
		if parsed, err := url.Parse(trimmed); err == nil && parsed.Host != "" {
			host = parsed.Host
			path = parsed.Path
		}
	} else if slash := strings.Index(trimmed, "/"); slash >= 0 {
		host = trimmed[:slash]
		path = trimmed[slash:]
	}
	normHost := normalizeRegistryHost(host)
	normPath := strings.ToLower(strings.Trim(path, "/"))
	// Legacy Docker registry API paths ("v1", "v2") represent the whole host.
	if normPath == "v1" || normPath == "v2" {
		normPath = ""
	}
	return normHost, normPath
}

func normalizeRegistryHost(raw string) string {
	host := strings.ToLower(strings.TrimSpace(raw))
	switch host {
	case "index.docker.io", "registry-1.docker.io", "docker.io":
		return defaultDockerHost
	default:
		return host
	}
}
