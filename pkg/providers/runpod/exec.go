package runpod

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

var _ core.ProviderExecutor = (*Client)(nil)

// Include metadata lookups and SSH handshakes in the connection limit.
var sshExecConnections = make(chan struct{}, 16)

// execAPITimeoutSeconds is the provider maximum; longer commands need SSH.
const execAPITimeoutSeconds = 25

// Exec runs a command in the pod's container. Interactive sessions (TTY or
// attached stdin) go over SSH because the RunPod exec API is a buffered
// request/response without stdin or a terminal. One-shot commands use the
// RunPod exec API, which needs no SSH setup and works with any image.
func (c *Client) Exec(ctx context.Context, target core.ExecTarget, opts core.ExecOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if target.RemoteID == "" {
		return fmt.Errorf("missing remote resource ID")
	}
	if len(opts.Command) == 0 {
		return fmt.Errorf("missing command")
	}
	if opts.TTY || opts.Stdin != nil {
		return c.sshExec(ctx, target, opts)
	}
	return c.apiExec(ctx, target, opts)
}

type podExecRequest struct {
	Command        []string `json:"command"`
	TimeoutSeconds int      `json:"timeoutSeconds,omitempty"`
}

// podExecResponse follows POST /v2/pods/{id}/exec. A non-zero exitCode is a
// result, not an HTTP error.
type podExecResponse struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  *int   `json:"exitCode"`
	TimedOut  bool   `json:"timedOut"`
	Truncated bool   `json:"truncated"`
}

func (c *Client) apiExec(ctx context.Context, target core.ExecTarget, opts core.ExecOptions) error {
	payload, err := json.Marshal(podExecRequest{Command: opts.Command, TimeoutSeconds: execAPITimeoutSeconds})
	if err != nil {
		return err
	}
	// The remote command may run for the full timeoutSeconds, so the HTTP
	// client needs more headroom than the default provider timeout.
	client := *c.httpClient
	client.Timeout = execAPITimeoutSeconds*time.Second + 15*time.Second

	var req *http.Request
	var status int
	var body []byte
	for attempt := 0; ; attempt++ {
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/pods/"+url.PathEscape(target.RemoteID)+"/exec", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		c.setHeaders(req)
		resp, err := client.Do(req)
		if err != nil {
			return providerTransportError(req, err)
		}
		body, err = io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
		status = resp.StatusCode
		retryAfter := resp.Header.Get("Retry-After")
		resp.Body.Close()
		if err != nil {
			return providerTransportError(req, err)
		}
		// 409: container is still starting. 503: the machine has not been
		// updated for exec yet. Both ask for one retry after Retry-After.
		if attempt == 0 && (status == http.StatusConflict || status == http.StatusServiceUnavailable) {
			if wait, ok := parseRetryAfter(retryAfter); ok && wait <= 15*time.Second {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
				continue
			}
		}
		break
	}
	if status == http.StatusForbidden {
		return fmt.Errorf("RunPod exec was forbidden: the caller's team or organization role lacks the Terminal permission")
	}
	if status != http.StatusOK {
		return providerHTTPError(req, status, body)
	}
	var result podExecResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return providerDecodeError(req, err)
	}
	if opts.Stdout != nil && result.Stdout != "" {
		if _, err := io.WriteString(opts.Stdout, result.Stdout); err != nil {
			return err
		}
	}
	if opts.Stderr != nil && result.Stderr != "" {
		if _, err := io.WriteString(opts.Stderr, result.Stderr); err != nil {
			return err
		}
	}
	if result.TimedOut && result.ExitCode == nil {
		return fmt.Errorf("command timed out after %ds; interactive or long-running commands need SSH exec (kubectl exec -it)", execAPITimeoutSeconds)
	}
	if result.ExitCode != nil && *result.ExitCode != 0 {
		// Return unwrapped: Virtual Kubelet's exec handler type-asserts the
		// exit error to report the code to kubectl.
		return &core.ExecExitError{Code: *result.ExitCode}
	}
	return nil
}

func parseRetryAfter(value string) (time.Duration, bool) {
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.Atoi(strings.TrimSpace(value)); err == nil {
		if seconds < 0 {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	if date, err := http.ParseTime(value); err == nil {
		if wait := time.Until(date); wait > 0 {
			return wait, true
		}
	}
	return 0, false
}

// sshExec runs the command over SSH. The direct endpoint (the pod's published
// 22/tcp mapping) is preferred; the RunPod SSH proxy needs no exposed port but
// only carries an interactive shell.
func (c *Client) sshExec(ctx context.Context, target core.ExecTarget, opts core.ExecOptions) error {
	if c.sshPrivateKeyFile == "" {
		return fmt.Errorf("interactive RunPod exec requires --runpod-ssh-private-key-file; one-shot commands without stdin work without it through the RunPod exec API")
	}
	pod, err := c.getPodResponse(ctx, target.RemoteID)
	if err != nil {
		return err
	}
	if phaseFromStatus(pod.Status) != core.RemoteRunning {
		return fmt.Errorf("RunPod pod is not running (status %s)", pod.Status)
	}
	endpoint := selectSSHEndpoint(pod.SSH, c.sshUser)
	if endpoint == nil {
		return fmt.Errorf("RunPod pod has no SSH access: it was created without startSsh, or the account has no registered SSH public keys; recreate the pod after registering a key")
	}
	config, err := c.sshClientConfig(endpoint.username)
	if err != nil {
		return err
	}
	select {
	case sshExecConnections <- struct{}{}:
		defer func() { <-sshExecConnections }()
	default:
		return fmt.Errorf("concurrent RunPod SSH exec limit reached")
	}
	address := net.JoinHostPort(endpoint.host, strconv.Itoa(endpoint.port))
	client, err := dialExecSSH(ctx, address, config)
	if err != nil {
		return fmt.Errorf("connect RunPod SSH (%s): %w", endpoint.host, err)
	}
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { client.Close() })
	defer stop()

	session, err := client.NewSession()
	if err != nil {
		return fmt.Errorf("open RunPod SSH session: %w", err)
	}
	defer session.Close()

	if opts.TTY {
		done := make(chan struct{})
		defer close(done)
		go forwardResize(opts.Resize, session, done)
		// kubectl sends the real size right after the stream opens; start from
		// the conventional default until the first WindowChange lands.
		if err := session.RequestPty("xterm", 24, 80, ssh.TerminalModes{}); err != nil {
			return fmt.Errorf("request RunPod SSH PTY: %w", err)
		}
	}
	if opts.Stdin != nil {
		stdin, err := session.StdinPipe()
		if err != nil {
			return err
		}
		go func() {
			_, _ = io.Copy(stdin, opts.Stdin)
			_ = stdin.Close()
		}()
	}
	session.Stdout = opts.Stdout
	if !opts.TTY {
		// With a PTY the SSH protocol merges stderr into stdout.
		session.Stderr = opts.Stderr
	}
	if err := session.Run(shellQuoteJoin(opts.Command)); err != nil {
		var exitErr *ssh.ExitError
		if errors.As(err, &exitErr) {
			// Return unwrapped; see apiExec.
			return &core.ExecExitError{Code: exitErr.ExitStatus()}
		}
		return fmt.Errorf("run RunPod SSH command: %w", err)
	}
	return nil
}

// forwardResize relays terminal resizes until the channel closes or the
// session ends. The channel is never closed by Virtual Kubelet, so `done`
// bounds the goroutine's lifetime.
func forwardResize(resize <-chan core.TerminalSize, session *ssh.Session, done <-chan struct{}) {
	for {
		select {
		case size, ok := <-resize:
			if !ok {
				return
			}
			_ = session.WindowChange(int(size.Height), int(size.Width))
		case <-done:
			return
		}
	}
}

type sshEndpoint struct {
	host     string
	port     int
	username string
}

// selectSSHEndpoint prefers the direct connection to the pod's sshd; the
// proxy endpoint's username is a routing token supplied by RunPod.
func selectSSHEndpoint(sshBlock *podSSH, directUser string) *sshEndpoint {
	if sshBlock == nil {
		return nil
	}
	if direct := sshBlock.Direct; direct != nil && direct.Host != "" && direct.Port > 0 && direct.Port <= 65535 {
		return &sshEndpoint{host: direct.Host, port: direct.Port, username: directUser}
	}
	if proxy := sshBlock.Proxy; proxy != nil && proxy.Host != "" && proxy.Port > 0 && proxy.Port <= 65535 && proxy.Username != "" {
		return &sshEndpoint{host: proxy.Host, port: proxy.Port, username: proxy.Username}
	}
	return nil
}

var warnInsecureHostKeyOnce sync.Once

func (c *Client) sshClientConfig(user string) (*ssh.ClientConfig, error) {
	key, err := os.ReadFile(c.sshPrivateKeyFile)
	if err != nil {
		return nil, fmt.Errorf("read RunPod SSH private key: %w", err)
	}
	signer, err := ssh.ParsePrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("parse RunPod SSH private key: %w", err)
	}
	var hostKeyCallback ssh.HostKeyCallback
	if c.sshKnownHostsFile != "" {
		verify, err := knownhosts.New(c.sshKnownHostsFile)
		if err != nil {
			return nil, fmt.Errorf("load RunPod SSH known hosts: %w", err)
		}
		hostKeyCallback = verify
	} else {
		// Pod IPs are reused and in-container host keys are generated per pod,
		// so pre-populating known_hosts is impractical. Pin the proxy host
		// (ssh.runpod.io) via --runpod-ssh-known-hosts-file when required.
		warnInsecureHostKeyOnce.Do(func() {
			log.Printf("neocloud-node: RunPod SSH accepts any host key; set --runpod-ssh-known-hosts-file to pin host keys")
		})
		hostKeyCallback = ssh.InsecureIgnoreHostKey() //nolint:gosec // documented above
	}
	if user == "" {
		user = "root"
	}
	return &ssh.ClientConfig{User: user, Auth: []ssh.AuthMethod{ssh.PublicKeys(signer)}, HostKeyCallback: hostKeyCallback, Timeout: 10 * time.Second}, nil
}

func dialExecSSH(ctx context.Context, address string, config *ssh.ClientConfig) (*ssh.Client, error) {
	conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline := time.Now().Add(10 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := conn.SetDeadline(deadline); err != nil {
		conn.Close()
		return nil, err
	}
	sshConn, channels, requests, err := ssh.NewClientConn(conn, address, config)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		sshConn.Close()
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		sshConn.Close()
		return nil, err
	}
	return ssh.NewClient(sshConn, channels, requests), nil
}

// shellQuoteJoin builds one shell word string from argv. SSH transports a
// single command string, so every argument is single-quoted.
func shellQuoteJoin(args []string) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		if arg == "" {
			quoted = append(quoted, "''")
			continue
		}
		quoted = append(quoted, "'"+strings.ReplaceAll(arg, "'", `'"'"'`)+"'")
	}
	return strings.Join(quoted, " ")
}
