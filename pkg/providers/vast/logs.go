package vast

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aibrix/neocloud-node/pkg/core"
	"github.com/aibrix/neocloud-node/pkg/logstream"
)

var _ core.ProviderLogReader = (*Client)(nil)

const (
	defaultVastLogTailLines = 1000
	maxVastLogBytes         = 8 << 20
	defaultLogPollInterval  = time.Second
	defaultLogPollAttempts  = 12
)

type requestLogsResponse struct {
	Success         *bool  `json:"success"`
	ResultURL       string `json:"result_url"`
	TempDownloadURL string `json:"temp_download_url"`
	Error           any    `json:"error"`
	Message         any    `json:"message"`
	Msg             any    `json:"msg"`
}

func (r requestLogsResponse) downloadURL() string {
	if u := strings.TrimSpace(r.ResultURL); u != "" {
		return u
	}
	return strings.TrimSpace(r.TempDownloadURL)
}

func (r requestLogsResponse) rawMessage() string {
	for _, raw := range []any{r.Message, r.Msg, r.Error} {
		if text := strings.TrimSpace(stringValue(raw)); text != "" {
			return text
		}
	}
	return ""
}

// OpenLogs fetches a container log snapshot from Vast.ai via
// PUT /api/v0/instances/request_logs/{id}/ and downloads the resulting
// pre-signed object URL without forwarding Vast API credentials.
func (c *Client) OpenLogs(ctx context.Context, target core.LogTarget, o core.LogOptions) (io.ReadCloser, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(target.RemoteID) == "" {
		return nil, fmt.Errorf("missing Vast instance ID")
	}
	if o.Follow {
		return nil, fmt.Errorf("Vast.ai log snapshots do not support follow streaming")
	}
	if o.Timestamps || !o.SinceTime.IsZero() {
		return nil, fmt.Errorf("Vast.ai log snapshots do not include line timestamps")
	}
	if o.Tail != nil && *o.Tail == 0 {
		return io.NopCloser(strings.NewReader("")), nil
	}

	tailLines := defaultVastLogTailLines
	if o.Tail != nil && *o.Tail > 0 {
		tailLines = *o.Tail
	}
	var resp requestLogsResponse
	endpoint := c.baseURL + "/instances/request_logs/" + url.PathEscape(target.RemoteID) + "/"
	payload := map[string]any{
		"tail":        strconv.Itoa(tailLines),
		"daemon_logs": "false",
	}
	if err := c.requestJSON(ctx, http.MethodPut, endpoint, "request-logs", payload, http.StatusOK, &resp); err != nil {
		return nil, err
	}
	if resp.Success != nil && !*resp.Success {
		return nil, providerSemanticError("request-logs", []byte(resp.rawMessage()))
	}
	downloadURL := resp.downloadURL()
	if err := validateVastLogURL(downloadURL, c.baseURL); err != nil {
		return nil, err
	}

	pollInterval := defaultLogPollInterval
	if c.logPollInterval > 0 {
		pollInterval = c.logPollInterval
	}
	body, err := c.fetchLogSnapshot(ctx, downloadURL, pollInterval)
	if err != nil {
		return nil, err
	}

	r, err := logstream.Open(ctx, o, func(streamCtx context.Context, emit func(logstream.Event) error) error {
		defer body.Close()
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-streamCtx.Done():
				body.Close()
			case <-done:
			}
		}()
		scanner := bufio.NewScanner(io.LimitReader(body, maxVastLogBytes))
		scanner.Buffer(make([]byte, 4096), logstream.MaxLineBytes+1)
		for scanner.Scan() {
			if err := emit(logstream.Event{Line: scanner.Text()}); err != nil {
				return err
			}
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("read Vast log snapshot: %w", err)
		}
		return nil
	}, logstream.Timing{Finite: true})
	if err != nil {
		_ = body.Close()
		return nil, err
	}
	return r, nil
}

func (c *Client) fetchLogSnapshot(ctx context.Context, downloadURL string, pollInterval time.Duration) (io.ReadCloser, error) {
	downloadClient := *c.httpClient
	downloadClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	var lastStatus int
	for attempt := 0; attempt < defaultLogPollAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
		if err != nil {
			return nil, fmt.Errorf("build Vast log download request")
		}
		// Never attach Vast Authorization headers to pre-signed object storage URLs.
		resp, err := downloadClient.Do(req)
		if err != nil {
			return nil, redactedLogDownloadError(err)
		}
		if resp.StatusCode == http.StatusOK {
			return resp.Body, nil
		}
		lastStatus = resp.StatusCode
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		// Vast uploads the log file asynchronously; S3 may return 403/404 briefly.
		if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusForbidden {
			return nil, providerHTTPError("download-logs", resp.StatusCode, nil)
		}
		if attempt == defaultLogPollAttempts-1 {
			break
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, &core.ProviderError{
		Provider:  providerName,
		Operation: "download-logs",
		Class:     core.ErrorClassTransient,
		Message:   fmt.Sprintf("Vast log snapshot not ready after polling (last status %d)", lastStatus),
	}
}

func redactedLogDownloadError(err error) error {
	var urlErr *url.Error
	if err != nil && errors.As(err, &urlErr) && urlErr.Err != nil {
		return providerTransportError("download-logs", urlErr.Err)
	}
	return providerTransportError("download-logs", err)
}

func validateVastLogURL(raw string, baseURL string) error {
	if raw == "" {
		return &core.ProviderError{
			Provider:  providerName,
			Operation: "request-logs",
			Class:     core.ErrorClassTransient,
			Message:   "Vast request_logs response did not include a download URL",
		}
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("invalid Vast log download URL")
	}
	host := strings.ToLower(parsed.Hostname())
	switch parsed.Scheme {
	case "https":
		if isAllowedVastLogHost(host, baseURL) {
			return nil
		}
		return fmt.Errorf("refusing untrusted Vast log download host %q", host)
	case "http":
		if strings.HasPrefix(baseURL, "http://") && isLoopbackHost(host) {
			return nil
		}
		return fmt.Errorf("refusing non-HTTPS Vast log download URL")
	default:
		return fmt.Errorf("unsupported Vast log download URL scheme %q", parsed.Scheme)
	}
}

func isAllowedVastLogHost(host string, baseURL string) bool {
	if host == "s3.amazonaws.com" || strings.HasSuffix(host, ".amazonaws.com") || host == "vast.ai" || strings.HasSuffix(host, ".vast.ai") {
		return true
	}
	if base, err := url.Parse(baseURL); err == nil && strings.EqualFold(base.Hostname(), host) {
		return true
	}
	return false
}

func isLoopbackHost(host string) bool {
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}
