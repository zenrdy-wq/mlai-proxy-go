package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/pool"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/upstream"
)

func makeFakeToken(prefix string, exp time.Time, budget int64, extra string) string {
	payload := map[string]any{
		"exp":    exp.UnixMilli(),
		"budget": budget,
		"extra":  extra,
	}
	b, _ := json.Marshal(payload)
	return prefix + "_" + base64.RawURLEncoding.EncodeToString(b) + ".fakesig"
}

type testEnv struct {
	t        *testing.T
	dir      string
	cfg      *config.Config
	store    *store.Store
	upstream *upstream.Client
	pool     *pool.Manager
	srv      *Server
	proxyURL string
	proxyTS  *httptest.Server
	mockTS   *httptest.Server
	tokFiles map[string]string
}

func setupTestEnv(t *testing.T, accounts []string, strategy string, mockHandler http.HandlerFunc) *testEnv {
	t.Helper()
	dir := t.TempDir()
	mockTS := httptest.NewServer(mockHandler)

	tokFiles := make(map[string]string)
	poolAccs := make([]config.PoolAccount, 0, len(accounts))
	for _, id := range accounts {
		p := filepath.Join(dir, "pool_"+id+".device-token")
		tok := makeFakeToken("mlaid", time.Now().Add(30*24*time.Hour), 0, "dev-"+id)
		if err := os.WriteFile(p, []byte(tok+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		tokFiles[id] = p
		enabled := true
		poolAccs = append(poolAccs, config.PoolAccount{ID: id, TokenFile: p, Enabled: &enabled})
	}

	t.Setenv("MLAI_HOME", filepath.Join(dir, "mlai"))
	t.Setenv("MLAI_PROXY_HOME", filepath.Join(dir, "proxy"))
	t.Setenv("MLAI_SERVER", mockTS.URL)
	t.Setenv("MLAI_BUDGET_REFRESH_RATIO", "0.9")
	t.Setenv("MLAI_USAGE_SYNC_INTERVAL", "0")

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Folder = filepath.Join(dir, "work")
	cfg.Pool = poolAccs
	cfg.PoolStrategy = strategy
	if err := cfg.Save(); err != nil {
		t.Fatal(err)
	}

	st, err := store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	up := upstream.NewClient(mockTS.URL)
	mgr := pool.NewManager(cfg, st, up)
	srv := NewServer(cfg, mgr, up)
	proxyTS := httptest.NewServer(srv)

	te := &testEnv{
		t:        t,
		dir:      dir,
		cfg:      cfg,
		store:    st,
		upstream: up,
		pool:     mgr,
		srv:      srv,
		proxyURL: proxyTS.URL,
		proxyTS:  proxyTS,
		mockTS:   mockTS,
		tokFiles: tokFiles,
	}
	t.Cleanup(func() {
		proxyTS.Close()
		mgr.Close()
		st.Close()
		up.CloseIdleConnections()
		mockTS.Close()
	})
	return te
}

func (te *testEnv) postChat(ctx context.Context, body map[string]any) (*http.Response, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, te.proxyURL+"/v1/chat/completions", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+te.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")
	return http.DefaultClient.Do(req)
}

func TestErrorClassificationParity(t *testing.T) {
	cases := []struct {
		status      int
		body        string
		clientError bool
		retryToken  bool
		code        string
	}{
		{400, `{"error":{"message":"bad req","code":"bad_param"}}`, true, false, "bad_param"},
		{404, `{"error":{"message":"not found"}}`, true, false, ""},
		{411, `length required`, true, false, ""},
		{413, `{"error":{"message":"Payload Too Large"}}`, true, false, ""},
		{415, `unsupported media`, true, false, ""},
		{422, `unprocessable`, true, false, ""},
		{431, `headers too large`, true, false, ""},
		{402, `{"error":{"code":"frontier_credits_required","message":"credits"}}`, true, false, "frontier_credits_required"},
		{402, `{"error":{"code":"billing_limit","message":"plan allowance used up"}}`, false, true, "billing_limit"},
		{401, `{"error":{"code":"run_token_invalid","message":"expired"}}`, false, true, "run_token_invalid"},
		{401, `{"error":{"code":"device_revoked","message":"revoked"}}`, false, false, "device_revoked"},
		{401, `{"error":{"code":"device_auth_invalid","message":"bad auth"}}`, false, false, "device_auth_invalid"},
		{429, `{"error":{"code":"rate_limit","message":"slow down"}}`, false, false, "rate_limit"},
		{500, `{"error":{"message":"internal"}}`, false, false, ""},
	}
	for _, tc := range cases {
		info := upstream.ParseUpstreamError(tc.status, []byte(tc.body))
		if info.ClientError != tc.clientError || info.RetryToken != tc.retryToken || info.Code != tc.code {
			t.Errorf("status=%d body=%s => got %+v, want clientErr=%v retryTok=%v code=%q",
				tc.status, tc.body, info, tc.clientError, tc.retryToken, tc.code)
		}
	}
}

func TestCooldownNeverShortened(t *testing.T) {
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	})

	te.store.MarkDailyLimitHit("A", 100, "daily limit reached")
	st1 := te.store.GetAccountState("A")
	if st1.CooldownKind == nil || *st1.CooldownKind != "daily" {
		t.Fatalf("expected daily cooldown, got %+v", st1)
	}
	origUntil := st1.CooldownUntil

	// Attempting to set a 30s short cooldown must NOT shorten daily cooldown!
	kept, eff := te.store.SetCooldown("A", float64(time.Now().Unix())+30, "short", "transient 429")
	if !kept || eff != origUntil {
		t.Fatalf("expected longer cooldown to be kept: kept=%v eff=%v orig=%v", kept, eff, origUntil)
	}
	st2 := te.store.GetAccountState("A")
	if st2.CooldownUntil != origUntil || st2.CooldownKind == nil || *st2.CooldownKind != "daily" {
		t.Fatalf("daily cooldown was corrupted: %+v", st2)
	}
}

func TestAntiMintStormSingleflight(t *testing.T) {
	var mintCalls atomic.Int32
	var runCounter atomic.Int32

	var mockURL string
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			mintCalls.Add(1)
			time.Sleep(60 * time.Millisecond) // simulate real network mint latency
			n := runCounter.Add(1)
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, fmt.Sprintf("run-%d", n))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   fmt.Sprintf("run-%04d", n),
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
				"model":   map[string]any{"id": "mlai-code"},
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":      "chatcmpl-1",
				"model":   "mlai-code",
				"choices": []any{map[string]any{"message": map[string]any{"role": "assistant", "content": "hi"}}},
				"usage":   map[string]any{"total_tokens": 100},
			})
		}
	})
	mockURL = te.mockTS.URL

	// Fire 50 concurrent requests simultaneously with empty token cache.
	const N = 50
	var wg sync.WaitGroup
	errCh := make(chan error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := te.postChat(context.Background(), map[string]any{
				"model":    "mlai-code",
				"messages": []any{map[string]any{"role": "user", "content": "hi"}},
			})
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				b, _ := io.ReadAll(resp.Body)
				errCh <- fmt.Errorf("status=%d body=%s", resp.StatusCode, string(b))
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if got := mintCalls.Load(); got != 1 {
		t.Fatalf("expected EXACTLY 1 mint for %d parallel requests, got %d", N, got)
	}
	st := te.store.GetAccountState("A")
	if st.Starts != 1 {
		t.Fatalf("expected starts=1, got %d", st.Starts)
	}
}

func TestBillingLimit402ExhaustsAndReMints(t *testing.T) {
	var runSeq atomic.Int32
	var firstToken atomic.Value

	var mockURL string
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			n := runSeq.Add(1)
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, fmt.Sprintf("r-%d", n))
			if n == 1 {
				firstToken.Store(tok)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   fmt.Sprintf("run-billing-%d", n),
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
				"model":   map[string]any{"id": "mlai-code"},
			})
		case "/api/model/v1/chat/completions":
			auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if ft, _ := firstToken.Load().(string); auth == ft {
				w.WriteHeader(402)
				_, _ = w.Write([]byte(`{"error":{"code":"billing_limit","message":"Your plan allowance for this run is used up."}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":    "ok-after-remint",
				"model": "mlai-code",
				"usage": map[string]any{"total_tokens": 50},
			})
		}
	})
	mockURL = te.mockTS.URL

	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "pixis-opus",
		"messages": []any{map[string]any{"role": "user", "content": "ping"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 after 402 billing_limit remint, got %d: %s", resp.StatusCode, string(b))
	}
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if out["model"] != "pixis-opus" {
		t.Fatalf("expected model rewritten to pixis-opus, got %v", out["model"])
	}
	if runSeq.Load() != 2 {
		t.Fatalf("expected 2 mints (initial + after 402 billing_limit), got %d", runSeq.Load())
	}
}

func TestClient413DoesNotTouchPool(t *testing.T) {
	var mockURL string
	te := setupTestEnv(t, []string{"A", "B"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "r")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-413",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.WriteHeader(413)
			_, _ = w.Write([]byte(`{"error":{"message":"Payload Too Large"}}`))
		}
	})
	mockURL = te.mockTS.URL

	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "huge"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 413 {
		t.Fatalf("expected 413 passthrough, got %d", resp.StatusCode)
	}

	stA := te.store.GetAccountState("A")
	stB := te.store.GetAccountState("B")
	if stA.CooldownUntil > 0 {
		t.Fatalf("account A should NOT be cooled down by client 413: %+v", stA)
	}
	if stB.Starts != 0 {
		t.Fatalf("account B should NOT have been touched by client 413: %+v", stB)
	}
}

func TestFailoverOnDailyLimitAndRevokedAutoReenable(t *testing.T) {
	var mockURL string
	var revokedA atomic.Bool
	revokedA.Store(true)

	te := setupTestEnv(t, []string{"A", "B"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		switch r.URL.Path {
		case "/api/laptop":
			if strings.Contains(auth, base64.RawURLEncoding.EncodeToString([]byte(`dev-A`))) || strings.Contains(string(decodeRaw(auth)), "dev-A") {
				if revokedA.Load() {
					w.WriteHeader(401)
					_, _ = w.Write([]byte(`{"error":{"code":"device_revoked","message":"token revoked"}}`))
					return
				}
			}
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "ok-run")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-failover",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
		}
	})
	mockURL = te.mockTS.URL

	// First request: A gets 401 device_revoked -> disabled -> fails over to B -> 200!
	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 via failover to B, got %d", resp.StatusCode)
	}
	if !te.store.GetAccountState("A").Disabled {
		t.Fatalf("expected account A to be disabled after device_revoked")
	}

	// Replace A's device token file -> should auto re-enable!
	revokedA.Store(false)
	time.Sleep(10 * time.Millisecond)
	newTok := makeFakeToken("mlaid", time.Now().Add(30*24*time.Hour), 0, "dev-A-fresh")
	if err := os.WriteFile(te.tokFiles["A"], []byte(newTok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Bump mtime past cache check
	future := time.Now().Add(5 * time.Second)
	_ = os.Chtimes(te.tokFiles["A"], future, future)

	// Force re-check by waiting past 2s token cache or checking via fresh manager with same store.
	stA := te.pool.EnsureAccountReady(te.cfg.Pool[0])
	// Note: DeviceToken caches mtime for 2s; let's verify after cache expires if still disabled.
	if stA.Disabled {
		time.Sleep(2100 * time.Millisecond)
		stA = te.pool.EnsureAccountReady(te.cfg.Pool[0])
	}
	if stA.Disabled {
		t.Fatalf("expected account A to auto re-enable when device token file changed")
	}
}

func decodeRaw(tok string) []byte {
	p := config.DecodeTokenPayload(tok)
	b, _ := json.Marshal(p)
	return b
}

func TestStreamingSSEAndProactivePreMint(t *testing.T) {
	var runSeq atomic.Int32
	var mockURL string
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			n := runSeq.Add(1)
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 1000, fmt.Sprintf("r-%d", n))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   fmt.Sprintf("stream-run-%d", n),
				"budget":  1000,
				"gateway": mockURL + "/api/model/v1",
				"model":   map[string]any{"id": "mlai-code"},
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			chunks := []string{
				`data: {"id":"1","model":"mlai-code","choices":[{"delta":{"content":"hello "}}]}`,
				`data: {"id":"1","model":"mlai-code","choices":[{"delta":{"content":"world"}}]}`,
				`data: {"id":"1","model":"mlai-code","choices":[],"usage":{"prompt_tokens":400,"completion_tokens":460,"total_tokens":860}}`,
				`data: [DONE]`,
			}
			for _, c := range chunks {
				_, _ = fmt.Fprintf(w, "%s\n\n", c)
				fl.Flush()
			}
		}
	})
	mockURL = te.mockTS.URL

	// Request 1 uses 860 / 1000 tokens (86% -> crosses soft pre-mint threshold ~84.6% for ratio 0.9!).
	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "pixis-sol",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	sc := bufio.NewScanner(resp.Body)
	var lines []string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data:") {
			lines = append(lines, line)
		}
	}
	if len(lines) != 4 {
		t.Fatalf("expected 4 SSE data lines, got %d: %v", len(lines), lines)
	}
	if !strings.Contains(lines[0], `"model":"pixis-sol"`) {
		t.Fatalf("expected model rewritten to pixis-sol in SSE chunk, got: %s", lines[0])
	}

	// Wait briefly for proactive background pre-mint goroutine to finish!
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runSeq.Load() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if runSeq.Load() != 2 {
		t.Fatalf("expected proactive background pre-mint at 86%% budget (runSeq=2), got %d", runSeq.Load())
	}
	entry, ok := te.store.GetTokenEntry("A", te.cfg.Folder, "pixis-sol")
	if !ok || entry.RunID != "stream-run-2" || entry.Used != 0 {
		t.Fatalf("expected token atomically rotated to fresh stream-run-2 (used=0), got %+v", entry)
	}
}

func TestLastResortFallback(t *testing.T) {
	var mockURL string
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/model/v1/chat/completions" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "last-resort-ok", "model": "mlai-code"})
			return
		}
		w.WriteHeader(500)
	})
	mockURL = te.mockTS.URL

	// Account A has exhausted daily starts (100/100), AND its cached token is at 95% (>= 90%).
	te.store.MarkDailyLimitHit("A", 100, "daily limit")
	te.store.PutTokenEntry(store.TokenEntry{
		Token:     makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 40000000, "lr"),
		Exp:       float64(time.Now().Add(6 * time.Hour).Unix()),
		Folder:    te.cfg.Folder,
		Model:     "pixis-opus",
		Account:   "A",
		WireModel: "mlai-code",
		Gateway:   mockURL + "/api/model/v1",
		RunID:     "run-lr",
		Budget:    40000000,
		Used:      38000000, // 95%
	})

	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "please work"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 via last-resort token, got %d: %s", resp.StatusCode, string(b))
	}
}

func TestClientDisconnectCancelsUpstreamNoCooldown(t *testing.T) {
	upstreamCancelled := make(chan struct{}, 1)
	var mockURL string

	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "r")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-cancel",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			// Real upstream always reads the request body before generating tokens;
			// in Go HTTP/1.1 servers, reading r.Body enables immediate close-notification.
			_, _ = io.Copy(io.Discard, r.Body)
			// Stall waiting for headers/TTFB until context cancels!
			select {
			case <-r.Context().Done():
				upstreamCancelled <- struct{}{}
			case <-time.After(5 * time.Second):
			}
		}
	})
	mockURL = te.mockTS.URL

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	resp, err := te.postChat(ctx, map[string]any{
		"model":    "mlai-code",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": "slow"}},
	})
	if err == nil {
		resp.Body.Close()
	}

	select {
	case <-upstreamCancelled:
		// Success: upstream got cancelled immediately!
	case <-time.After(2 * time.Second):
		t.Fatal("upstream request was NOT cancelled when client disconnected!")
	}

	stA := te.store.GetAccountState("A")
	if stA.CooldownUntil > 0 {
		t.Fatalf("healthy account A must NOT be put into cooldown on client disconnect: %+v", stA)
	}
}

func TestChunkedTransferEncodingRequestBody(t *testing.T) {
	var mockURL string
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "r")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-chunked",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
		}
	})
	mockURL = te.mockTS.URL

	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte(`{"model":"mlai-code","messages":[{"role":"user","content":"chunked"}]}`))
		_ = pw.Close()
	}()
	req, _ := http.NewRequest(http.MethodPost, te.proxyURL+"/v1/chat/completions", pr)
	req.ContentLength = -1 // forces Transfer-Encoding: chunked
	req.Header.Set("Authorization", "Bearer "+te.cfg.APIKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 for chunked body, got %d: %s", resp.StatusCode, string(b))
	}
}

func TestConcurrentLoadStress150Streams(t *testing.T) {
	var mockURL string
	te := setupTestEnv(t, []string{"A", "B"}, "spread", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "stress")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-stress",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			for i := 0; i < 15; i++ {
				_, _ = fmt.Fprintf(w, "data: {\"id\":\"s\",\"model\":\"mlai-code\",\"choices\":[{\"delta\":{\"content\":\"tok%d \"}}]}\n\n", i)
				fl.Flush()
			}
			_, _ = fmt.Fprint(w, "data: {\"id\":\"s\",\"model\":\"mlai-code\",\"choices\":[],\"usage\":{\"total_tokens\":150}}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			fl.Flush()
		}
	})
	mockURL = te.mockTS.URL

	// Build a realistic 100KB coding context payload.
	bigPrompt := strings.Repeat("func example(x int) int { return x + 1 }\n", 2500)
	payload, _ := json.Marshal(map[string]any{
		"model":    "mlai-code",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": bigPrompt}},
	})

	const totalReqs = 150
	client := &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 200},
	}
	var wg sync.WaitGroup
	var okCount atomic.Int32
	errCh := make(chan error, totalReqs)

	start := time.Now()
	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, te.proxyURL+"/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer "+te.cfg.APIKey)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				b, _ := io.ReadAll(resp.Body)
				errCh <- fmt.Errorf("status=%d body=%s", resp.StatusCode, string(b))
				return
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Contains(body, []byte("[DONE]")) {
				errCh <- fmt.Errorf("missing [DONE] in stream")
				return
			}
			okCount.Add(1)
		}()
	}
	wg.Wait()
	close(errCh)
	elapsed := time.Since(start)

	for err := range errCh {
		t.Fatal(err)
	}
	if okCount.Load() != totalReqs {
		t.Fatalf("expected %d successes, got %d", totalReqs, okCount.Load())
	}

	// Verify /v1/pool/status works cleanly under auth.
	req, _ := http.NewRequest(http.MethodGet, te.proxyURL+"/v1/pool/status", nil)
	req.Header.Set("Authorization", "Bearer "+te.cfg.APIKey)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 from /v1/pool/status, got %d", resp.StatusCode)
	}
	t.Logf("150 concurrent 100KB streaming requests completed in %v (%.0f req/s)",
		elapsed, float64(totalReqs)/elapsed.Seconds())
}

func BenchmarkParseChatRequestLargeBody(b *testing.B) {
	bigPrompt := strings.Repeat("const line = 'some realistic code context';\n", 4000) // ~180KB
	raw, _ := json.Marshal(map[string]any{
		"model":    "mlai-code",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": bigPrompt}},
	})
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		p, err := ParseChatRequest(raw, "pixis-opus")
		if err != nil {
			b.Fatal(err)
		}
		_, err = p.BodyWithModel("mlai-code")
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkProcessSSEPayloadFastPath(b *testing.B) {
	chunk := []byte(`{"id":"chatcmpl-123","object":"chat.completion.chunk","created":1796416000,"model":"mlai-code","choices":[{"index":0,"delta":{"content":"hello world"},"finish_reason":null}]}`)
	compact, spaced := makeModelFastPatterns("mlai-code")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		out, u := ProcessSSEPayload(chunk, "mlai-code", compact, spaced)
		if len(out) == 0 || u != 0 {
			b.Fatal("unexpected")
		}
	}
}

func BenchmarkProcessSSEPayloadRewriteAndUsage(b *testing.B) {
	chunk := []byte(`{"id":"chatcmpl-123","object":"chat.completion.chunk","created":1796416000,"model":"mlai-code","choices":[],"usage":{"prompt_tokens":1200,"completion_tokens":345,"total_tokens":1545}}`)
	compact, spaced := makeModelFastPatterns("pixis-opus")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		out, u := ProcessSSEPayload(chunk, "pixis-opus", compact, spaced)
		if len(out) == 0 || u != 1545 {
			b.Fatal("unexpected")
		}
	}
}
