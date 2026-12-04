package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
)

func TestHardThreshold90PercentSyncAndMint(t *testing.T) {
	var statusCalls atomic.Int32
	var mintCalls atomic.Int32
	var upstreamUsed atomic.Int64
	var mockURL string

	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req["action"] == "status" {
				statusCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"tokens": upstreamUsed.Load(),
					"budget": 1000,
				})
				return
			}
			n := mintCalls.Add(1)
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 1000, fmt.Sprintf("fresh-%d", n))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   fmt.Sprintf("fresh-run-%d", n),
				"budget":  1000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
		}
	})
	mockURL = te.mockTS.URL

	// Seed a cached token with local used = 950/1000 (95% >= 90%) checked 20s ago.
	te.store.PutTokenEntry(store.TokenEntry{
		Token:        makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 1000, "old"),
		Exp:          float64(time.Now().Add(6 * time.Hour).Unix()),
		Folder:       te.cfg.Folder,
		Model:        "pixis-opus",
		Account:      "A",
		WireModel:    "mlai-code",
		Gateway:      mockURL + "/api/model/v1",
		RunID:        "old-run",
		Budget:       1000,
		Used:         950,
		UsageChecked: float64(time.Now().Add(-20 * time.Second).Unix()),
	})

	// Case 1: upstream authoritative status says only 500/1000 used -> should reuse WITHOUT minting!
	upstreamUsed.Store(500)
	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if statusCalls.Load() != 1 || mintCalls.Load() != 0 {
		t.Fatalf("expected 1 status check & 0 mints when upstream <90%%, got status=%d mint=%d",
			statusCalls.Load(), mintCalls.Load())
	}

	// Case 2: now local used = 950 AND upstream confirms 920/1000 (>=90%) -> MUST mint new run!
	te.store.PutTokenEntry(store.TokenEntry{
		Token:        makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 1000, "old"),
		Exp:          float64(time.Now().Add(6 * time.Hour).Unix()),
		Folder:       te.cfg.Folder,
		Model:        "pixis-opus",
		Account:      "A",
		WireModel:    "mlai-code",
		Gateway:      mockURL + "/api/model/v1",
		RunID:        "old-run",
		Budget:       1000,
		Used:         950,
		UsageChecked: float64(time.Now().Add(-20 * time.Second).Unix()),
	})
	upstreamUsed.Store(920)
	resp2, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "hi2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp2.StatusCode)
	}
	if mintCalls.Load() != 1 {
		t.Fatalf("expected 1 mint when upstream confirmed >=90%%, got %d", mintCalls.Load())
	}
}

func TestStreamFirstChunkFailover(t *testing.T) {
	var mockURL string
	tokA := makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 40000000, "accA")
	tokB := makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 40000000, "accB")

	te := setupTestEnv(t, []string{"A", "B"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if r.URL.Path == "/api/model/v1/chat/completions" {
			if auth == tokA {
				// Return HTTP 200 with empty stream -> triggers first-chunk failover to B!
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(200)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"id\":\"fromB\",\"model\":\"mlai-code\",\"choices\":[{\"delta\":{\"content\":\"from B\"}}]}\n\ndata: [DONE]\n\n")
		}
	})
	mockURL = te.mockTS.URL

	for _, pair := range []struct{ id, tok string }{{"A", tokA}, {"B", tokB}} {
		te.store.PutTokenEntry(store.TokenEntry{
			Token:     pair.tok,
			Exp:       float64(time.Now().Add(6 * time.Hour).Unix()),
			Folder:    te.cfg.Folder,
			Model:     "pixis-opus",
			Account:   pair.id,
			WireModel: "mlai-code",
			Gateway:   mockURL + "/api/model/v1",
			RunID:     "run-" + pair.id,
			Budget:    40000000,
		})
	}

	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !strings.Contains(string(body), "from B") {
		t.Fatalf("expected transparent failover to B stream, got status=%d body=%s", resp.StatusCode, string(body))
	}
}

func TestWorkspaceOtherOwnerAutoHeal(t *testing.T) {
	var seenProjects sync.Map
	var attempts atomic.Int32
	var mockURL string

	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			pid, _ := req["project"].(string)
			seenProjects.Store(pid, true)
			if attempts.Add(1) == 1 {
				w.WriteHeader(403)
				_, _ = w.Write([]byte(`{"error":{"code":"workspace_other_owner","message":"project owned by other account"}}`))
				return
			}
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, "healed")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   "run-healed",
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
		}
	})
	mockURL = te.mockTS.URL

	resp, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected auto-healed 200 after workspace_other_owner, got %d", resp.StatusCode)
	}
	distinct := 0
	seenProjects.Range(func(_, _ any) bool {
		distinct++
		return true
	})
	if distinct != 2 {
		t.Fatalf("expected 2 distinct project UUIDs (stale cleared + new generated), got %d", distinct)
	}
}

func TestHotReloadAPIKey(t *testing.T) {
	te := setupTestEnv(t, []string{"A"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	})

	// Update config.json on disk with a brand-new key.
	newKey := "mlp_hotreloaded_0123456789abcdef0123456789abcdef"
	raw, err := os.ReadFile(te.cfg.ConfigFile)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	m["api_key"] = newKey
	updated, _ := json.MarshalIndent(m, "", " ")
	if err := os.WriteFile(te.cfg.ConfigFile, updated, 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(5 * time.Second)
	_ = os.Chtimes(te.cfg.ConfigFile, future, future)

	// Wait >1s for hot-reload mtime poll window.
	time.Sleep(1100 * time.Millisecond)

	req, _ := http.NewRequest(http.MethodGet, te.proxyURL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+newKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 with hot-reloaded API key, got %d", resp.StatusCode)
	}
}

func TestSpreadStrategyBalancesInFlight(t *testing.T) {
	var hitsA, hitsB atomic.Int32
	var mockURL string
	tokA := makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 40000000, "spA")
	tokB := makeFakeToken("mlrun", time.Now().Add(6*time.Hour), 40000000, "spB")

	te := setupTestEnv(t, []string{"A", "B"}, "spread", func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if auth == tokA {
			hitsA.Add(1)
		} else if auth == tokB {
			hitsB.Add(1)
		}
		time.Sleep(80 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
	})
	mockURL = te.mockTS.URL

	for _, pair := range []struct{ id, tok string }{{"A", tokA}, {"B", tokB}} {
		te.store.PutTokenEntry(store.TokenEntry{
			Token:     pair.tok,
			Exp:       float64(time.Now().Add(6 * time.Hour).Unix()),
			Folder:    te.cfg.Folder,
			Model:     "pixis-opus",
			Account:   pair.id,
			WireModel: "mlai-code",
			Gateway:   mockURL + "/api/model/v1",
			RunID:     "run-" + pair.id,
			Budget:    40000000,
		})
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := te.postChat(context.Background(), map[string]any{
				"model":    "mlai-code",
				"messages": []any{map[string]any{"role": "user", "content": "spread"}},
			})
			if err == nil {
				resp.Body.Close()
			}
		}()
	}
	wg.Wait()

	if hitsA.Load() == 0 || hitsB.Load() == 0 {
		t.Fatalf("expected spread strategy to use both A and B, got A=%d B=%d", hitsA.Load(), hitsB.Load())
	}
}

func TestTransientChat500DoesNotBlockMintingOn402(t *testing.T) {
	var runSeq atomic.Int32
	var chatSeq atomic.Int32
	var mockURL string

	te := setupTestEnv(t, []string{"A", "C"}, "sticky", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/laptop":
			n := runSeq.Add(1)
			tok := makeFakeToken("mlrun", time.Now().Add(12*time.Hour), 40000000, fmt.Sprintf("c-%d", n))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":   tok,
				"runId":   fmt.Sprintf("run-c-%d", n),
				"budget":  40000000,
				"gateway": mockURL + "/api/model/v1",
			})
		case "/api/model/v1/chat/completions":
			c := chatSeq.Add(1)
			switch c {
			case 1:
				// Transient upstream 500 on chat -> sets short "chat" cooldown on C
				w.WriteHeader(500)
			case 2:
				// Immediately next request hits 402 billing_limit on old run token
				w.WriteHeader(402)
				_, _ = w.Write([]byte(`{"error":{"code":"billing_limit","message":"plan allowance used up"}}`))
			default:
				// Retry with freshly minted token succeeds!
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "ok", "model": "mlai-code"})
			}
		}
	})
	mockURL = te.mockTS.URL

	// A is exhausted at 100/100 starts (just like live incident).
	te.store.MarkDailyLimitHit("A", 100, "daily limit")

	// Req 1: C mints run-c-1, gets transient 500 -> short "chat" cooldown.
	r1, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "req1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r1.Body.Close()

	// Req 2 (immediately while C is in "chat" cooldown): hits 402 billing_limit ->
	// C MUST STILL be allowed to mint run-c-2 and serve 200 OK instead of 429 pool_exhausted!
	r2, err := te.postChat(context.Background(), map[string]any{
		"model":    "mlai-code",
		"messages": []any{map[string]any{"role": "user", "content": "req2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Body.Close()
	if r2.StatusCode != 200 {
		b, _ := io.ReadAll(r2.Body)
		t.Fatalf("expected 200 after minting past transient chat-500 cooldown, got %d: %s", r2.StatusCode, string(b))
	}
	if runSeq.Load() != 2 {
		t.Fatalf("expected 2 mints on C, got %d", runSeq.Load())
	}
}
