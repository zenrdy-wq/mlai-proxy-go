package upstream

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
)

// MintError indicates upstream refused to start a run or encountered a transport/parse error.
type MintError struct {
	Message string
	Status  int
	Code    string
}

func (e *MintError) Error() string {
	return e.Message
}

// ErrorInfo classifies upstream HTTP errors from chat completions.
type ErrorInfo struct {
	Status      int
	Code        string
	Msg         string
	ClientError bool
	RetryToken  bool
}

// MintResult holds fields parsed from POST /api/laptop action=start.
type MintResult struct {
	Token     string
	Exp       float64
	WireModel string
	Gateway   string
	RunID     string
	Budget    int64
}

// RunStatusResult holds fields parsed from POST /api/laptop action=status.
type RunStatusResult struct {
	Tokens int64
	Budget int64
}

// AccountInfo holds fields parsed from GET /api/account.
type AccountInfo struct {
	Email     string
	Workspace string
	Raw       map[string]any
}

// Client owns a single persistent HTTP/2 + Keep-Alive transport shared across all goroutines.
// Zero CA bundle reloads, zero wasted TCP/TLS handshakes on warm connections!
type Client struct {
	serverURL    string
	transport    *http.Transport
	streamClient *http.Client
	ctrlClient   *http.Client
}

func NewClient(serverURL string) *Client {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   256,
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 180 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
	}
	return &Client{
		serverURL: strings.TrimRight(serverURL, "/"),
		transport: tr,
		streamClient: &http.Client{
			Transport: tr,
			// No overall Client.Timeout: streams can legitimately last several minutes.
			// Cancellation is driven by per-request r.Context() + ResponseHeaderTimeout.
		},
		ctrlClient: &http.Client{
			Transport: tr,
		},
	}
}

func (c *Client) CloseIdleConnections() {
	c.transport.CloseIdleConnections()
}

func setMLAIHeaders(req *http.Request, token string) {
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-MLAI-Client", "laptop")
	req.Header.Set("X-MLAI-Protocol", "1")
	req.Header.Set("X-MLAI-Version", config.ClientVersion)
}

// AccountCheck calls GET /api/account with a device token (used by doctor).
func (c *Client) AccountCheck(ctx context.Context, deviceToken string) (*AccountInfo, int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.serverURL+"/api/account", nil)
	if err != nil {
		return nil, 0, err
	}
	setMLAIHeaders(req, deviceToken)

	resp, err := c.ctrlClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(string(raw), 240))
	}

	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, resp.StatusCode, err
	}
	info := &AccountInfo{Email: "-", Workspace: "-", Raw: parsed}
	if m, ok := parsed["member"].(map[string]any); ok {
		if email, ok := m["email"].(string); ok && email != "" {
			info.Email = email
		}
	}
	if wsList, ok := parsed["workspaces"].([]any); ok && len(wsList) > 0 {
		if ws, ok := wsList[0].(map[string]any); ok {
			if name, ok := ws["name"].(string); ok && name != "" {
				info.Workspace = name
			}
		}
	}
	return info, resp.StatusCode, nil
}

// MintRun calls POST /api/laptop action=start and always returns *MintError on failure.
func (c *Client) MintRun(ctx context.Context, deviceToken, projectID, folder, model string) (*MintResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	absFolder, err := filepath.Abs(folder)
	if err != nil {
		absFolder = folder
	}
	payload := map[string]any{
		"action":  "start",
		"names":   2,
		"project": projectID,
		"folder":  absFolder,
		"title":   "proxy",
		"run": map[string]any{
			"model": model,
			"task":  "proxy session",
		},
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, &MintError{Message: fmt.Sprintf("failed to marshal mint payload: %v", err)}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.serverURL+"/api/laptop", bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, &MintError{Message: fmt.Sprintf("failed to create mint request: %v", err)}
	}
	req.Header.Set("Content-Type", "application/json")
	setMLAIHeaders(req, deviceToken)

	resp, err := c.ctrlClient.Do(req)
	if err != nil {
		return nil, &MintError{Message: fmt.Sprintf("failed to start run (%T: %v)", err, err)}
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return nil, &MintError{Message: fmt.Sprintf("failed to read mint response (%T: %v)", err, err)}
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, code := extractErrorMsgCode(raw)
		codeSuffix := ""
		if code != "" {
			codeSuffix = ", " + code
		}
		return nil, &MintError{
			Status:  resp.StatusCode,
			Code:    code,
			Message: fmt.Sprintf("failed to start run (HTTP %d%s): %s", resp.StatusCode, codeSuffix, msg),
		}
	}

	var data struct {
		Token   string `json:"token"`
		RunID   string `json:"runId"`
		Gateway string `json:"gateway"`
		Budget  int64  `json:"budget"`
		Model   *struct {
			ID string `json:"id"`
		} `json:"model"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, &MintError{Message: fmt.Sprintf("failed to parse mint response JSON: %v", err)}
	}
	if data.Token == "" {
		return nil, &MintError{Message: fmt.Sprintf("server did not return a token: %s", truncate(string(raw), 300))}
	}

	exp := config.TokenExp(data.Token)
	if exp <= 0 {
		exp = float64(time.Now().Unix()) + 12*3600
	}
	budget := data.Budget
	if budget <= 0 {
		budget = config.TokenBudget(data.Token)
	}
	wireModel := config.WireModel
	if data.Model != nil && data.Model.ID != "" {
		wireModel = data.Model.ID
	}
	gateway := strings.TrimRight(data.Gateway, "/")
	if gateway == "" {
		gateway = c.serverURL + "/api/model/v1"
	}

	return &MintResult{
		Token:     data.Token,
		Exp:       exp,
		WireModel: wireModel,
		Gateway:   gateway,
		RunID:     data.RunID,
		Budget:    budget,
	}, nil
}

// FetchRunStatus calls POST /api/laptop action=status to obtain authoritative usage.
func (c *Client) FetchRunStatus(ctx context.Context, runToken string) (*RunStatusResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.serverURL+"/api/laptop", strings.NewReader(`{"action":"status"}`))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	setMLAIHeaders(req, runToken)

	resp, err := c.ctrlClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("status HTTP %d: %s", resp.StatusCode, truncate(string(raw), 200))
	}

	var data struct {
		Tokens int64 `json:"tokens"`
		Budget int64 `json:"budget"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, err
	}
	return &RunStatusResult{Tokens: data.Tokens, Budget: data.Budget}, nil
}

// ChatCompletion sends the forwarded request using the caller's context so client
// disconnects immediately cancel the upstream request/stream.
func (c *Client) ChatCompletion(ctx context.Context, gateway, runToken string, body []byte, stream bool) (*http.Response, error) {
	base := strings.TrimRight(gateway, "/")
	if base == "" {
		base = c.serverURL + "/api/model/v1"
	}
	endpoint := base + "/chat/completions"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+runToken)
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
		// Prevent gzip buffering on SSE chunks.
		req.Header.Set("Accept-Encoding", "identity")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	return c.streamClient.Do(req)
}

// ParseUpstreamError matches the exact battle-tested error classification from POOL.md.
func ParseUpstreamError(status int, raw []byte) ErrorInfo {
	msg, code := extractErrorMsgCode(raw)
	clientError := false
	switch status {
	case 400, 404, 411, 413, 415, 422, 431:
		clientError = true
	case 402:
		if code != "billing_limit" {
			clientError = true
		}
	}
	retryToken := (status == 401 && code != "device_revoked" && code != "device_auth_invalid") ||
		(status == 402 && code == "billing_limit")

	return ErrorInfo{
		Status:      status,
		Code:        code,
		Msg:         msg,
		ClientError: clientError,
		RetryToken:  retryToken,
	}
}

func extractErrorMsgCode(raw []byte) (string, string) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return truncate(string(raw), 300), ""
	}
	var msg, code string
	if errField, ok := obj["error"]; ok {
		switch e := errField.(type) {
		case map[string]any:
			if m, ok := e["message"].(string); ok && m != "" {
				msg = m
			} else if t, ok := e["type"].(string); ok && t != "" {
				msg = t
			} else if b, err := json.Marshal(e); err == nil {
				msg = string(b)
			}
			if c, ok := e["code"].(string); ok {
				code = c
			} else if c, ok := obj["code"].(string); ok {
				code = c
			}
		case string:
			msg = e
			if c, ok := obj["code"].(string); ok {
				code = c
			}
		}
	} else if m, ok := obj["message"].(string); ok && m != "" {
		msg = m
		if c, ok := obj["code"].(string); ok {
			code = c
		}
	}
	if msg == "" {
		msg = truncate(string(raw), 300)
	}
	return msg, code
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
