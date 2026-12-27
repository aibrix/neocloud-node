package runpod

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aibrix/neocloud-node/pkg/core"
	"golang.org/x/crypto/ssh"
)

func TestExecAPIRunsCommandAndPropagatesOutput(t *testing.T) {
	var got podExecRequest
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pods/pod-test/exec" || r.Method != http.MethodPost {
			t.Errorf("request=%s %s", r.Method, r.URL)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("missing auth header")
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"stdout":"out\n","stderr":"err\n","exitCode":0,"timedOut":false,"truncated":false}`)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL, APIKey: "test-key"})
	var stdout, stderr strings.Builder
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{
		Command: []string{"nvidia-smi", "-L"},
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Command) != 2 || got.Command[0] != "nvidia-smi" || got.TimeoutSeconds != execAPITimeoutSeconds {
		t.Fatalf("request=%+v", got)
	}
	if stdout.String() != "out\n" || stderr.String() != "err\n" {
		t.Fatalf("stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
}

func TestExecAPIExitCodeReturnsExecExitErrorUnwrapped(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"stdout":"","stderr":"boom\n","exitCode":3,"timedOut":false,"truncated":false}`)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"false"}})
	// Virtual Kubelet type-asserts the exit error; it must not be wrapped.
	exitErr, ok := err.(*core.ExecExitError)
	if !ok || exitErr.Code != 3 {
		t.Fatalf("error=%v (%T)", err, err)
	}
}

func TestExecAPITimeout(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"stdout":"partial","stderr":"","exitCode":null,"timedOut":true,"truncated":false}`)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	var stdout strings.Builder
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"sleep", "120"}, Stdout: &stdout})
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error=%v", err)
	}
	if stdout.String() != "partial" {
		t.Fatalf("stdout=%q", stdout.String())
	}
}

func TestExecAPIConflictRetriesOnce(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"title":"container starting"}`)
			return
		}
		fmt.Fprint(w, `{"stdout":"done","stderr":"","exitCode":0,"timedOut":false,"truncated":false}`)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	var stdout strings.Builder
	if err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"true"}, Stdout: &stdout}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || stdout.String() != "done" {
		t.Fatalf("calls=%d stdout=%q", calls, stdout.String())
	}
}

func TestExecAPIForbiddenMentionsTerminalPermission(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"true"}})
	if err == nil || !strings.Contains(err.Error(), "Terminal permission") {
		t.Fatalf("error=%v", err)
	}
}

func TestExecValidation(t *testing.T) {
	c := NewClient(Config{})
	if err := c.Exec(context.Background(), core.ExecTarget{}, core.ExecOptions{Command: []string{"true"}}); err == nil {
		t.Fatal("expected missing remote ID error")
	}
	if err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{}); err == nil {
		t.Fatal("expected missing command error")
	}
}

func TestExecInteractiveRequiresSSHKey(t *testing.T) {
	c := NewClient(Config{})
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"bash"}, TTY: true})
	if err == nil || !strings.Contains(err.Error(), "--runpod-ssh-private-key-file") {
		t.Fatalf("error=%v", err)
	}
	err = c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"cat"}, Stdin: strings.NewReader("x")})
	if err == nil || !strings.Contains(err.Error(), "--runpod-ssh-private-key-file") {
		t.Fatalf("error=%v", err)
	}
}

func TestExecSSHBlockMissingAsksForRecreate(t *testing.T) {
	keyFile := writeTestPrivateKey(t)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"pod-test","name":"test","status":"RUNNING","ssh":null}`)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL, SSHPrivateKeyFile: keyFile})
	err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{Command: []string{"bash"}, TTY: true})
	if err == nil || !strings.Contains(err.Error(), "startSsh") {
		t.Fatalf("error=%v", err)
	}
}

func TestShellQuoteJoin(t *testing.T) {
	got := shellQuoteJoin([]string{"sh", "-c", "echo 'hi' > /tmp/a b", ""})
	want := `'sh' '-c' 'echo '"'"'hi'"'"' > /tmp/a b' ''`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSelectSSHEndpoint(t *testing.T) {
	direct := &podSSHEndpoint{Host: "203.0.113.10", Port: 40123, Username: "root"}
	proxy := &podSSHEndpoint{Host: "ssh.runpod.io", Port: 22, Username: "token-abc"}
	if got := selectSSHEndpoint(&podSSH{Direct: direct, Proxy: proxy}, "root"); got == nil || got.host != "203.0.113.10" || got.port != 40123 || got.username != "root" {
		t.Fatalf("direct not preferred: %+v", got)
	}
	if got := selectSSHEndpoint(&podSSH{Proxy: proxy}, "root"); got == nil || got.host != "ssh.runpod.io" || got.username != "token-abc" {
		t.Fatalf("proxy not used: %+v", got)
	}
	if got := selectSSHEndpoint(nil, "root"); got != nil {
		t.Fatalf("nil block: %+v", got)
	}
	if got := selectSSHEndpoint(&podSSH{Direct: &podSSHEndpoint{}}, "root"); got != nil {
		t.Fatalf("invalid endpoints: %+v", got)
	}
}

func TestCreateSetsStartSSHWhenSSHConfigured(t *testing.T) {
	keyFile := writeTestPrivateKey(t)
	var payload map[string]json.RawMessage
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"id":"pod-test","name":"test","status":"RUNNING"}`)
	}))
	defer s.Close()
	request := core.WorkloadRequest{Image: "img", GPUType: "NVIDIA A40", GPUCount: 1}
	c := NewClient(Config{BaseURL: s.URL, SSHPrivateKeyFile: keyFile})
	if _, err := c.Create(context.Background(), "uid-1", request); err != nil {
		t.Fatal(err)
	}
	if string(payload["startSsh"]) != "true" {
		t.Fatalf("startSsh=%s", payload["startSsh"])
	}
	payload = nil
	c = NewClient(Config{BaseURL: s.URL})
	if _, err := c.Create(context.Background(), "uid-2", request); err != nil {
		t.Fatal(err)
	}
	if _, present := payload["startSsh"]; present {
		t.Fatalf("startSsh must be omitted without SSH configuration: %s", payload["startSsh"])
	}
}

func TestExecSSHEndToEnd(t *testing.T) {
	keyFile := writeTestPrivateKey(t)
	clientKey, err := ssh.ParsePrivateKey(mustReadFile(t, keyFile))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("stdin echo and exit code", func(t *testing.T) {
		host, port := startTestSSHServer(t, clientKey.PublicKey(), func(command string, stdin io.Reader) (string, uint32) {
			data, _ := io.ReadAll(stdin)
			return "cmd=" + command + " stdin=" + string(data), 7
		})
		c := NewClient(Config{BaseURL: podSSHServer(t, host, port).URL, SSHPrivateKeyFile: keyFile})
		var stdout strings.Builder
		err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{
			Command: []string{"echo", "hello world"},
			Stdin:   strings.NewReader("input-data"),
			Stdout:  &stdout,
		})
		exitErr, ok := err.(*core.ExecExitError)
		if !ok || exitErr.Code != 7 {
			t.Fatalf("error=%v (%T)", err, err)
		}
		if want := `cmd='echo' 'hello world' stdin=input-data`; stdout.String() != want {
			t.Fatalf("stdout=%q, want %q", stdout.String(), want)
		}
	})
	t.Run("tty", func(t *testing.T) {
		host, port := startTestSSHServer(t, clientKey.PublicKey(), func(command string, stdin io.Reader) (string, uint32) {
			return "shell:" + command, 0
		})
		c := NewClient(Config{BaseURL: podSSHServer(t, host, port).URL, SSHPrivateKeyFile: keyFile})
		resize := make(chan core.TerminalSize, 1)
		resize <- core.TerminalSize{Width: 132, Height: 43}
		var stdout strings.Builder
		err := c.Exec(context.Background(), core.ExecTarget{RemoteID: "pod-test"}, core.ExecOptions{
			Command: []string{"bash"},
			TTY:     true,
			Resize:  resize,
			Stdout:  &stdout,
		})
		if err != nil {
			t.Fatal(err)
		}
		if stdout.String() != "shell:'bash'" {
			t.Fatalf("stdout=%q", stdout.String())
		}
	})
}

func writeTestPrivateKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "id_rsa")
	der := x509.MarshalPKCS1PrivateKey(key)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// podSSHServer serves the single-pod GET with an ssh block pointing at the
// given address, and fails any other request.
func podSSHServer(t *testing.T, host string, port int) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pods/pod-test" {
			t.Errorf("request=%s", r.URL)
		}
		fmt.Fprintf(w, `{"id":"pod-test","name":"test","status":"RUNNING","ssh":{"proxy":null,"direct":{"host":%q,"port":%d,"username":"root","command":"ssh root@%s -p %d"}}}`, host, port, host, port)
	}))
	t.Cleanup(s.Close)
	return s
}

// startTestSSHServer runs an in-process SSH server that accepts session
// channels, PTYs and window changes, and answers exec requests with handler.
func startTestSSHServer(t *testing.T, authorized ssh.PublicKey, handler func(command string, stdin io.Reader) (string, uint32)) (string, int) {
	t.Helper()
	hostKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostKey)
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{
		PublicKeyCallback: func(conn ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if string(key.Marshal()) == string(authorized.Marshal()) {
				return nil, nil
			}
			return nil, errors.New("key rejected")
		},
	}
	config.AddHostKey(hostSigner)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				_, channels, requests, err := ssh.NewServerConn(conn, config)
				if err != nil {
					return
				}
				go ssh.DiscardRequests(requests)
				for newChannel := range channels {
					if newChannel.ChannelType() != "session" {
						_ = newChannel.Reject(ssh.UnknownChannelType, "only session")
						continue
					}
					channel, reqs, err := newChannel.Accept()
					if err != nil {
						continue
					}
					go serveTestSession(channel, reqs, handler)
				}
			}()
		}
	}()
	return hostPort(t, listener.Addr().String())
}

func serveTestSession(channel ssh.Channel, requests <-chan *ssh.Request, handler func(string, io.Reader) (string, uint32)) {
	defer channel.Close()
	for req := range requests {
		switch req.Type {
		case "pty-req", "env":
			req.Reply(true, nil)
		case "window-change":
			// Sent without WantReply.
		case "exec":
			var payload struct{ Value string }
			if err := ssh.Unmarshal(req.Payload, &payload); err != nil {
				req.Reply(false, nil)
				continue
			}
			req.Reply(true, nil)
			out, code := handler(payload.Value, channel)
			_, _ = io.WriteString(channel, out)
			_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{code}))
			return
		default:
			req.Reply(false, nil)
		}
	}
}

func hostPort(t *testing.T, address string) (string, int) {
	t.Helper()
	host, portString, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil {
		t.Fatal(err)
	}
	return host, port
}
