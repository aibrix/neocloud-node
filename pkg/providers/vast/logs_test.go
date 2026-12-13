package vast

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestClientOpenLogsPollsSnapshotAndStripsAuthHeader(t *testing.T) {
	t.Parallel()

	s3Attempts := 0
	var s3AuthHeader string
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Attempts++
		s3AuthHeader = r.Header.Get("Authorization")
		if s3Attempts == 1 {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte("line-1\nline-2\nline-3\n"))
	}))
	defer s3Server.Close()

	var requestBody map[string]any
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/instances/request_logs/65575579/" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer vast-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&requestBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"success":true,"result_url":"` + s3Server.URL + `/logs.txt"}`))
	}))
	defer apiServer.Close()

	client := NewClient(Config{BaseURL: apiServer.URL, V1BaseURL: apiServer.URL, APIKey: "vast-secret"})
	client.logPollInterval = 5 * time.Millisecond

	tail := 2
	rc, err := client.OpenLogs(context.Background(), core.LogTarget{RemoteID: "65575579"}, core.LogOptions{Tail: &tail})
	if err != nil {
		t.Fatalf("OpenLogs() error = %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if string(got) != "line-2\nline-3\n" {
		t.Fatalf("logs = %q, want %q", string(got), "line-2\nline-3\n")
	}
	if s3Attempts != 2 {
		t.Fatalf("s3Attempts = %d, want 2", s3Attempts)
	}
	if s3AuthHeader != "" {
		t.Fatalf("Authorization header leaked to S3 URL: %q", s3AuthHeader)
	}
	if requestBody["tail"] != "2" || requestBody["daemon_logs"] != "false" {
		t.Fatalf("requestBody = %#v", requestBody)
	}
}

func TestClientOpenLogsValidationAndLimits(t *testing.T) {
	t.Parallel()

	client := NewClient(Config{BaseURL: "https://console.vast.ai/api/v0", APIKey: "token"})
	target := core.LogTarget{RemoteID: "123"}

	if _, err := client.OpenLogs(context.Background(), target, core.LogOptions{Follow: true}); err == nil || !strings.Contains(err.Error(), "follow") {
		t.Fatalf("Follow error = %v, want follow unsupported error", err)
	}
	if _, err := client.OpenLogs(context.Background(), target, core.LogOptions{Timestamps: true}); err == nil || !strings.Contains(err.Error(), "timestamp") {
		t.Fatalf("Timestamps error = %v, want timestamp unsupported error", err)
	}
	if _, err := client.OpenLogs(context.Background(), target, core.LogOptions{SinceTime: time.Now()}); err == nil || !strings.Contains(err.Error(), "timestamp") {
		t.Fatalf("SinceTime error = %v, want timestamp unsupported error", err)
	}
	zero := 0
	rc, err := client.OpenLogs(context.Background(), target, core.LogOptions{Tail: &zero})
	if err != nil {
		t.Fatalf("Tail=0 error = %v", err)
	}
	data, _ := io.ReadAll(rc)
	_ = rc.Close()
	if len(data) != 0 {
		t.Fatalf("Tail=0 returned %q, want empty", string(data))
	}
	if err := validateVastLogURL("http://example.com/logs.txt", "https://console.vast.ai/api/v0"); err == nil {
		t.Fatal("validateVastLogURL accepted http URL for https baseURL")
	}
	if err := validateVastLogURL("https://169.254.169.254/latest/meta-data", "https://console.vast.ai/api/v0"); err == nil {
		t.Fatal("validateVastLogURL accepted untrusted host")
	}
	if err := validateVastLogURL("https://s3.amazonaws.com/public.vast.ai/instance_logs/abc.log", "https://console.vast.ai/api/v0"); err != nil {
		t.Fatalf("validateVastLogURL rejected trusted S3 host: %v", err)
	}

	// Transport errors must not expose signed query parameters.
	redacted := redactedLogDownloadError(&url.Error{
		Op:  "Get",
		URL: "https://s3.amazonaws.com/bucket/log?X-Amz-Signature=supersecret",
		Err: io.ErrUnexpectedEOF,
	})
	if strings.Contains(redacted.Error(), "supersecret") || strings.Contains(redacted.Error(), "X-Amz-Signature") {
		t.Fatalf("redacted error leaked signed URL: %v", redacted)
	}
}
