package runner

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
)

func TestWrapContainerCommandBuildsSignedLauncher(t *testing.T) {
	t.Parallel()

	argv, err := WrapContainerCommand(CloudInitConfig{
		WorkloadID:     "ml/pod-uid-1",
		CallbackURL:    "https://controller.example.com/neocloud-node/v1/runner/status",
		CallbackSecret: "s3cr3t",
		Request: core.WorkloadRequest{
			Command: []string{"python3", "-u"},
			Args:    []string{"train.py", "--msg", "hello 'world'"},
		},
	})
	if err != nil {
		t.Fatalf("WrapContainerCommand() error = %v", err)
	}
	if len(argv) != 3 || argv[0] != "/bin/sh" || argv[1] != "-c" {
		t.Fatalf("argv = %#v, want [/bin/sh -c <script>]", argv)
	}
	script := argv[2]
	for _, want := range []string{
		`'python3' '-u' 'train.py' '--msg' 'hello '"'"'world'"'"''`,
		`command -v curl >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1`,
		`"phase":"Running"`,
		`if [ "$code" -eq 0 ]; then phase=Succeeded; else phase=Failed; fi`,
		`X-NeoCloud-Runner-Signature`,
		`https://controller.example.com/neocloud-node/v1/runner/status`,
		`exit $code`,
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("wrapper script missing %q:\n%s", want, script)
		}
	}
}

func TestWrapContainerCommandExecutesAndReportsExitCodes(t *testing.T) {
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl not installed")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}

	const secret = "test-signing-secret"
	for _, tc := range []struct {
		name      string
		shellCmd  string
		wantPhase core.RunnerPhase
		wantCode  int
	}{
		{name: "exit 0 succeeds", shellCmd: "exit 0", wantPhase: core.RunnerPhaseSucceeded, wantCode: 0},
		{name: "exit 42 fails with code", shellCmd: "exit 42", wantPhase: core.RunnerPhaseFailed, wantCode: 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var events []core.RunnerStatus
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer r.Body.Close()
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				ts := r.Header.Get("X-NeoCloud-Runner-Timestamp")
				sig := r.Header.Get("X-NeoCloud-Runner-Signature")
				mac := hmac.New(sha256.New, []byte(secret))
				_, _ = mac.Write([]byte(ts + "." + string(body)))
				wantSig := "v1=" + hex.EncodeToString(mac.Sum(nil))
				if !hmac.Equal([]byte(sig), []byte(wantSig)) {
					http.Error(w, "invalid signature", http.StatusUnauthorized)
					return
				}
				var report StatusReport
				if err := json.Unmarshal(body, &report); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				status, err := report.CoreStatus()
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				mu.Lock()
				events = append(events, status)
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			argv, err := WrapContainerCommand(CloudInitConfig{
				WorkloadID:     "default/uid-exec",
				CallbackURL:    server.URL,
				CallbackSecret: secret,
				Request: core.WorkloadRequest{
					Command: []string{"/bin/sh", "-c"},
					Args:    []string{tc.shellCmd},
				},
			})
			if err != nil {
				t.Fatalf("WrapContainerCommand() error = %v", err)
			}

			cmd := exec.CommandContext(context.Background(), argv[0], argv[1:]...)
			err = cmd.Run()
			gotExit := 0
			if err != nil {
				if exitErr, ok := err.(*exec.ExitError); ok {
					gotExit = exitErr.ExitCode()
				} else {
					t.Fatalf("exec failed: %v", err)
				}
			}
			if gotExit != tc.wantCode {
				t.Fatalf("process exit code = %d, want %d", gotExit, tc.wantCode)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(events) != 2 {
				t.Fatalf("callbacks = %#v, want Running + terminal", events)
			}
			if events[0].Phase != core.RunnerPhaseRunning {
				t.Fatalf("first callback = %#v, want Running", events[0])
			}
			if events[1].Phase != tc.wantPhase || events[1].ExitCode != tc.wantCode {
				t.Fatalf("terminal callback = %#v, want %s/%d", events[1], tc.wantPhase, tc.wantCode)
			}
		})
	}
}

func TestWrapContainerCommandRejectsMissingFields(t *testing.T) {
	t.Parallel()

	if _, err := WrapContainerCommand(CloudInitConfig{
		CallbackURL: "https://example.com",
		Request:     core.WorkloadRequest{Command: []string{"echo", "ok"}},
	}); err == nil {
		t.Fatal("expected error for missing workload ID")
	}
	if _, err := WrapContainerCommand(CloudInitConfig{
		WorkloadID: "default/uid",
		Request:    core.WorkloadRequest{Command: []string{"echo", "ok"}},
	}); err == nil {
		t.Fatal("expected error for missing callback URL")
	}
	if _, err := WrapContainerCommand(CloudInitConfig{
		WorkloadID:  "default/uid",
		CallbackURL: "https://example.com",
		Request:     core.WorkloadRequest{},
	}); err == nil {
		t.Fatal("expected error for empty command")
	}
}

func TestSupportsExitCodeWrapper(t *testing.T) {
	t.Parallel()

	if !SupportsExitCodeWrapper(core.WorkloadRequest{Command: []string{"sh"}, RestartPolicy: string(core.RestartPolicyNever)}) {
		t.Fatal("expected Never with command to be supported")
	}
	if !SupportsExitCodeWrapper(core.WorkloadRequest{Command: []string{"sh"}}) {
		t.Fatal("expected empty default restartPolicy with command to be supported")
	}
	if SupportsExitCodeWrapper(core.WorkloadRequest{Command: []string{"sh"}, RestartPolicy: string(core.RestartPolicyOnFailure)}) {
		t.Fatal("expected OnFailure to skip wrapper")
	}
	if SupportsExitCodeWrapper(core.WorkloadRequest{Command: []string{"sh"}, RestartPolicy: string(core.RestartPolicyAlways)}) {
		t.Fatal("expected Always serving workload to skip wrapper")
	}
	if SupportsExitCodeWrapper(core.WorkloadRequest{RestartPolicy: string(core.RestartPolicyNever)}) {
		t.Fatal("expected empty command to skip wrapper")
	}
}
