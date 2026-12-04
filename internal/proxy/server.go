package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/pool"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/upstream"
)

const sseReaderBufSize = 64 * 1024

var sseReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, sseReaderBufSize)
	},
}

// Server is the OpenAI-compatible HTTP proxy server.
type Server struct {
	cfg      *config.Config
	pool     *pool.Manager
	upstream *upstream.Client
	metrics  *Metrics
	sem      chan struct{}
	httpSrv  *http.Server
	listeners []net.Listener
}

func NewServer(cfg *config.Config, poolMgr *pool.Manager, up *upstream.Client) *Server {
	maxConc := cfg.EffectiveConcurrency()
	s := &Server{
		cfg:      cfg,
		pool:     poolMgr,
		upstream: up,
		metrics:  NewMetrics(),
		sem:      make(chan struct{}, maxConc),
	}
	s.httpSrv = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: SSE streams can legitimately run for several minutes.
	}
	return s
}

func (s *Server) Metrics() *Metrics {
	return s.metrics
}

// ListenAndServe binds all configured addresses (e.g. 127.0.0.1 + 172.18.0.1) and blocks until Shutdown.
func (s *Server) ListenAndServe(bindHosts []string, port int) error {
	lc := net.ListenConfig{
		KeepAlive: 30 * time.Second,
	}
	for _, bh := range bindHosts {
		addr := net.JoinHostPort(bh, strconv.Itoa(port))
		ln, err := lc.Listen(context.Background(), "tcp", addr)
		if err != nil {
			log.Printf("WARNING: cannot listen on %s: %v", addr, err)
			continue
		}
		s.listeners = append(s.listeners, ln)
		log.Printf("listening on %s", addr)
	}
	if len(s.listeners) == 0 {
		return fmt.Errorf("cannot listen on any address: %s:%d", strings.Join(bindHosts, ", "), port)
	}

	errCh := make(chan error, len(s.listeners))
	for _, ln := range s.listeners {
		ln := ln
		go func() {
			if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			} else {
				errCh <- nil
			}
		}()
	}

	var firstErr error
	for range s.listeners {
		if err := <-errCh; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Shutdown drains active requests cleanly up to ctx deadline.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpSrv.Shutdown(ctx)
}

// --- HTTP helpers ---

func writeCORS(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", "*")
	h.Set("Access-Control-Allow-Headers", "Authorization, Content-Type, x-api-key")
	h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
}

func writeJSON(w http.ResponseWriter, status int, obj any) {
	raw, err := json.Marshal(obj)
	if err != nil {
		raw = []byte(`{"error":{"message":"json encode error","type":"api_error"}}`)
		status = http.StatusInternalServerError
	}
	writeCORS(w)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", fmt.Sprintf("%d", len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeError(w http.ResponseWriter, status int, message, code, typ string) {
	if typ == "" {
		typ = "invalid_request_error"
	}
	errObj := map[string]any{
		"message": message,
		"type":    typ,
	}
	if code != "" {
		errObj["code"] = code
	}
	writeJSON(w, status, map[string]any{"error": errObj})
}

func (s *Server) authorized(r *http.Request) bool {
	key := s.cfg.CurrentAPIKey()
	keyBytes := []byte(key)

	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	got := auth
	if len(auth) >= 7 && strings.EqualFold(auth[:7], "bearer ") {
		got = strings.TrimSpace(auth[7:])
	}
	if len(got) == len(keyBytes) && subtle.ConstantTimeCompare([]byte(got), keyBytes) == 1 {
		return true
	}
	alt := strings.TrimSpace(r.Header.Get("x-api-key"))
	if len(alt) == len(keyBytes) && subtle.ConstantTimeCompare([]byte(alt), keyBytes) == 1 {
		return true
	}
	return false
}

// ServeHTTP dispatches all proxy routes.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		writeCORS(w)
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusNoContent)
		return
	}

	path := strings.TrimRight(r.URL.Path, "/")
	if path == "" {
		path = "/"
	}

	switch r.Method {
	case http.MethodGet:
		switch path {
		case "/health":
			s.handleHealth(w)
		case "/v1/models", "/models":
			s.handleModels(w, r)
		case "/v1/usage", "/usage":
			s.handleUsage(w, r)
		case "/v1/pool/status", "/pool/status":
			s.handlePoolStatus(w, r)
		default:
			writeError(w, http.StatusNotFound, "Not found: "+path, "not_found", "invalid_request_error")
		}
	case http.MethodPost:
		switch path {
		case "/v1/chat/completions", "/chat/completions":
			s.handleChat(w, r)
		default:
			writeError(w, http.StatusNotFound,
				"Not found: "+path+" (only /v1/chat/completions and /v1/models are available)",
				"not_found", "invalid_request_error")
		}
	default:
		writeError(w, http.StatusMethodNotAllowed, "Method not allowed", "method_not_allowed", "invalid_request_error")
	}
}

func (s *Server) handleHealth(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"service":       "mlai-proxy",
		"version":       config.Version,
		"default_model": s.cfg.DefaultModel,
		"models":        config.FreeModels,
	})
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "Invalid API key", "invalid_api_key", "authentication_error")
		return
	}
	data := make([]map[string]any, 0, len(config.FreeModels)+1)
	for _, m := range config.FreeModels {
		data = append(data, map[string]any{"id": m, "object": "model", "owned_by": "mlai"})
	}
	if !config.IsFreeModel(config.WireModel) {
		data = append(data, map[string]any{"id": config.WireModel, "object": "model", "owned_by": "mlai"})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

func (s *Server) handlePoolStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "Invalid API key", "invalid_api_key", "authentication_error")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":         "mlai-proxy",
		"version":         config.Version,
		"pool_strategy":   s.cfg.PoolStrategy,
		"max_concurrency": s.cfg.EffectiveConcurrency(),
		"budget_ratio":    s.cfg.BudgetRefreshRatio,
		"metrics":         s.metrics.Snapshot(),
		"accounts":        s.pool.StatusSnapshots(),
		"checkedAt":       time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "Invalid API key", "invalid_api_key", "authentication_error")
		return
	}
	requested := strings.TrimSpace(r.URL.Query().Get("model"))
	if requested == "" {
		requested = s.cfg.DefaultModel
	}
	if _, ok := config.IsFrontierModel(requested); ok {
		writeError(w, http.StatusPaymentRequired,
			fmt.Sprintf("Model '%s' requires frontier credits.", requested),
			"frontier_credits_required", "insufficient_quota")
		return
	}
	if !config.IsValidModel(requested) {
		valid := append(append([]string{}, config.FreeModels...), config.WireModel)
		writeError(w, http.StatusBadRequest,
			fmt.Sprintf("Unknown model '%s'. Choose one of: %s", requested, strings.Join(valid, ", ")),
			"unknown_model", "invalid_request_error")
		return
	}

	model := requested
	if requested == config.WireModel {
		model = s.cfg.DefaultModel
	}
	candidates := s.pool.OrderedAccounts(s.cfg.Folder, model)
	if len(candidates) == 0 {
		writeError(w, http.StatusTooManyRequests, "No enabled pool accounts", "pool_exhausted", "insufficient_quota")
		return
	}

	entry, err := s.pool.GetToken(r.Context(), candidates[0], s.cfg.Folder, model, false, "")
	if err != nil {
		writeError(w, http.StatusTooManyRequests, err.Error(), "pool_exhausted", "insufficient_quota")
		return
	}
	if synced, err := s.pool.SyncUsage(r.Context(), entry); err == nil {
		entry = synced
	}

	var budgetVal any
	var remainingVal any
	var percentVal any
	if entry.Budget > 0 {
		budgetVal = entry.Budget
		rem := entry.Budget - entry.Used
		if rem < 0 {
			rem = 0
		}
		remainingVal = rem
		percentVal = math.Round(float64(entry.Used)*1000000.0/float64(entry.Budget)) / 10000.0
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"model":     requested,
		"account":   entry.Account,
		"runId":     entry.RunID,
		"budget":    budgetVal,
		"used":      entry.Used,
		"remaining": remainingVal,
		"percent":   percentVal,
		"expires":   entry.Exp,
		"checkedAt": time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeError(w, http.StatusUnauthorized, "Invalid API key", "invalid_api_key", "authentication_error")
		return
	}

	// Supports BOTH Content-Length AND Transfer-Encoding: chunked bodies safely!
	raw, err := io.ReadAll(io.LimitReader(r.Body, config.DefaultMaxBody+1))
	if err != nil {
		if r.Context().Err() != nil {
			s.metrics.ClientDisconnects.Add(1)
			return
		}
		writeError(w, http.StatusBadRequest, "Failed to read request body", "invalid_body", "invalid_request_error")
		return
	}
	if len(raw) == 0 {
		writeError(w, http.StatusBadRequest, "Request body is empty or too large", "invalid_body", "invalid_request_error")
		return
	}
	if len(raw) > config.DefaultMaxBody {
		writeError(w, http.StatusRequestEntityTooLarge, "Request body is too large", "payload_too_large", "invalid_request_error")
		return
	}

	parsed, err := ParseChatRequest(raw, s.cfg.DefaultModel)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Request body is not valid JSON", "invalid_json", "invalid_request_error")
		return
	}

	requested := parsed.RequestedModel
	if label, ok := config.IsFrontierModel(requested); ok {
		writeError(w, http.StatusPaymentRequired,
			fmt.Sprintf("Model '%s' (%s) requires frontier credits. Available without credits: %s",
				requested, label, strings.Join(config.FreeModels, ", ")),
			"frontier_credits_required", "insufficient_quota")
		return
	}
	if !config.IsValidModel(requested) {
		valid := append(append([]string{}, config.FreeModels...), config.WireModel)
		writeError(w, http.StatusBadRequest,
			fmt.Sprintf("Unknown model '%s'. Choose one of: %s", requested, strings.Join(valid, ", ")),
			"unknown_model", "invalid_request_error")
		return
	}

	// Acquire concurrency slot with bounded backpressure (5s) so queues never explode.
	waitTimer := time.NewTimer(5 * time.Second)
	select {
	case s.sem <- struct{}{}:
		waitTimer.Stop()
		defer func() { <-s.sem }()
	case <-r.Context().Done():
		waitTimer.Stop()
		s.metrics.ClientDisconnects.Add(1)
		return
	case <-waitTimer.C:
		s.metrics.ConcurrencyRejected.Add(1)
		w.Header().Set("Retry-After", "2")
		writeError(w, http.StatusTooManyRequests,
			fmt.Sprintf("Proxy concurrency limit (%d) reached; retry shortly", s.cfg.EffectiveConcurrency()),
			"server_busy", "rate_limit_error")
		return
	}

	s.metrics.TotalRequests.Add(1)
	s.metrics.ActiveRequests.Add(1)
	defer s.metrics.ActiveRequests.Add(-1)

	folder := s.cfg.Folder
	model := requested
	if requested == config.WireModel {
		model = s.cfg.DefaultModel
	}

	s.forward(w, r, folder, model, requested, parsed)
}

func (s *Server) forward(w http.ResponseWriter, r *http.Request, folder, model, requested string, parsed *ParsedChatRequest) {
	started := time.Now()
	ctx := r.Context()

	accounts := s.pool.OrderedAccounts(folder, model)
	if len(accounts) == 0 {
		s.metrics.PoolExhausted.Add(1)
		writeError(w, http.StatusTooManyRequests, "No enabled pool accounts", "pool_exhausted", "insufficient_quota")
		return
	}

	var errs []string
	tried := make(map[string]struct{}, len(accounts)*2)

	// Primary pass: valid cached token (<90%) or mint a new run.
	for _, acc := range accounts {
		if ctx.Err() != nil {
			s.metrics.ClientDisconnects.Add(1)
			log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
			return
		}
		aid := acc.Label()
		entry, ok := s.pool.CachedToken(acc, folder, model, false)
		if !ok {
			var err error
			entry, err = s.pool.GetToken(ctx, acc, folder, model, false, "")
			if err != nil {
				if ctx.Err() != nil {
					s.metrics.ClientDisconnects.Add(1)
					log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
					return
				}
				var me *upstream.MintError
				if errors.As(err, &me) {
					s.pool.HandleMintError(acc, me)
				}
				errs = append(errs, fmt.Sprintf("%s: %v", aid, err))
				continue
			}
		}

		tried[entry.Token] = struct{}{}
		outcome := s.tryAccount(w, r, acc, entry, parsed, folder, model, requested, started)
		if outcome == "served" || outcome == "client_error" || outcome == "client_disconnected" {
			return
		}
		errs = append(errs, fmt.Sprintf("%s: %s", aid, outcome))
	}

	// Last resort pass: no account could mint, try any untried cached token even if >=90% budget.
	for _, acc := range accounts {
		if ctx.Err() != nil {
			s.metrics.ClientDisconnects.Add(1)
			log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
			return
		}
		aid := acc.Label()
		entry, ok := s.pool.CachedToken(acc, folder, model, true)
		if !ok {
			continue
		}
		if _, already := tried[entry.Token]; already {
			continue
		}
		tried[entry.Token] = struct{}{}
		outcome := s.tryAccount(w, r, acc, entry, parsed, folder, model, requested, started)
		if outcome == "served" || outcome == "client_error" || outcome == "client_disconnected" {
			return
		}
		errs = append(errs, fmt.Sprintf("%s: %s (last-resort token)", aid, outcome))
	}

	s.metrics.PoolExhausted.Add(1)
	if len(errs) == 0 {
		errs = []string{"no accounts configured"}
	}
	msg := "No pool account could serve this request: " + strings.Join(errs, "; ")
	log.Printf("POOL EXHAUSTED: %s", msg)
	writeError(w, http.StatusTooManyRequests, msg, "pool_exhausted", "insufficient_quota")
}

func (s *Server) tryAccount(
	w http.ResponseWriter,
	r *http.Request,
	acc config.PoolAccount,
	entry store.TokenEntry,
	parsed *ParsedChatRequest,
	folder, model, requested string,
	started time.Time,
) string {
	aid := acc.Label()
	ctx := r.Context()

	s.pool.InFlightInc(aid)
	defer s.pool.InFlightDec(aid)

	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			s.metrics.ClientDisconnects.Add(1)
			log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
			return "client_disconnected"
		}

		wireModel := entry.WireModel
		if wireModel == "" {
			wireModel = config.WireModel
		}
		bodyBytes, err := parsed.BodyWithModel(wireModel)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "Failed to encode upstream request", "proxy_error", "api_error")
			return "client_error"
		}

		resp, err := s.upstream.ChatCompletion(ctx, entry.Gateway, entry.Token, bodyBytes, parsed.Stream)
		if err != nil {
			// CRITICAL: never penalize a healthy account when the client cancelled/disconnected!
			if ctx.Err() != nil {
				s.metrics.ClientDisconnects.Add(1)
				log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
				return "client_disconnected"
			}
			s.metrics.UpstreamErrors.Add(1)
			s.pool.SetShortCooldown(aid, config.RateCooldownSec, fmt.Sprintf("connection error: %v", err))
			return fmt.Sprintf("connection error (%v)", err)
		}

		if resp.StatusCode == http.StatusOK {
			s.pool.MarkTokenActivity(aid, folder, model)
			if parsed.Stream {
				outcome := s.handleStreamResponse(w, r, resp, entry, requested, folder, model, aid, started)
				resp.Body.Close()
				if outcome == "served" {
					s.pool.TouchLastOK(aid)
				}
				return outcome
			}

			rawBody, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				if ctx.Err() != nil {
					s.metrics.ClientDisconnects.Add(1)
					log.Printf("%s json -> client disconnected", requested)
					return "client_disconnected"
				}
				s.metrics.UpstreamErrors.Add(1)
				s.pool.SetShortCooldown(aid, config.RateCooldownSec, fmt.Sprintf("response read failed: %v", readErr))
				return fmt.Sprintf("response read failed (%v)", readErr)
			}
			s.serveJSON(w, rawBody, entry, requested, folder, model, aid, started)
			s.pool.TouchLastOK(aid)
			return "served"
		}

		rawErr, _ := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
		resp.Body.Close()

		info := upstream.ParseUpstreamError(resp.StatusCode, rawErr)
		codePart := ""
		if info.Code != "" {
			codePart = " " + info.Code
		}
		shortMsg := info.Msg
		if len(shortMsg) > 160 {
			shortMsg = shortMsg[:160]
		}
		log.Printf("%s [%s] -> upstream %d%s: %s", requested, aid, info.Status, codePart, shortMsg)

		if info.ClientError {
			s.metrics.ClientErrors.Add(1)
			code := info.Code
			if code == "" {
				code = "upstream_error"
			}
			writeError(w, info.Status, info.Msg, code, "api_error")
			return "client_error"
		}

		s.metrics.UpstreamErrors.Add(1)

		if attempt == 0 && info.RetryToken {
			if info.Code == "billing_limit" {
				s.pool.MarkTokenExhausted(entry)
			}
			newEntry, err := s.pool.GetToken(ctx, acc, folder, model, true, entry.Token)
			if err != nil {
				if ctx.Err() != nil {
					s.metrics.ClientDisconnects.Add(1)
					log.Printf("%s %s -> client disconnected", requested, modeStr(parsed.Stream))
					return "client_disconnected"
				}
				var me *upstream.MintError
				if errors.As(err, &me) {
					s.pool.HandleMintError(acc, me)
					return fmt.Sprintf("token refresh failed: %v", err)
				}
				return fmt.Sprintf("token refresh blocked: %v", err)
			}
			entry = newEntry
			continue
		}

		s.pool.HandleHTTPError(acc, info)
		return fmt.Sprintf("upstream %d%s", info.Status, codePart)
	}
	return "attempts exhausted"
}

func (s *Server) serveJSON(
	w http.ResponseWriter,
	raw []byte,
	entry store.TokenEntry,
	requested, folder, model, aid string,
	started time.Time,
) {
	s.metrics.RecordTTFT(time.Since(started))
	out, usage := ProcessJSONResponse(raw, requested)
	writeCORS(w)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", fmt.Sprintf("%d", len(out)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)

	s.pool.RecordUsage(aid, folder, model, entry.RunID, usage)
	s.metrics.SuccessJSON.Add(1)
	log.Printf("%s [%s] -> 200 json %.2fs", requested, aid, time.Since(started).Seconds())
}

func (s *Server) handleStreamResponse(
	w http.ResponseWriter,
	r *http.Request,
	resp *http.Response,
	entry store.TokenEntry,
	requested, folder, model, aid string,
	started time.Time,
) string {
	ctx := r.Context()
	br := sseReaderPool.Get().(*bufio.Reader)
	br.Reset(resp.Body)
	defer func() {
		br.Reset(nil)
		sseReaderPool.Put(br)
	}()

	// Commit headers ONLY after the first upstream line arrives, so early failures
	// can transparently fail over to another pool account!
	firstLine, err := br.ReadBytes('\n')
	if err != nil && len(firstLine) == 0 {
		if ctx.Err() != nil {
			s.metrics.ClientDisconnects.Add(1)
			log.Printf("%s stream -> client disconnected", requested)
			return "client_disconnected"
		}
		if errors.Is(err, io.EOF) {
			s.metrics.UpstreamErrors.Add(1)
			s.pool.SetShortCooldown(aid, config.RateCooldownSec, "upstream closed an empty stream")
			return "empty stream"
		}
		s.metrics.UpstreamErrors.Add(1)
		s.pool.SetShortCooldown(aid, config.RateCooldownSec, fmt.Sprintf("first chunk failed: %v", err))
		return fmt.Sprintf("first chunk failed (%v)", err)
	}

	s.metrics.RecordTTFT(time.Since(started))
	s.metrics.ActiveStreams.Add(1)
	defer s.metrics.ActiveStreams.Add(-1)

	writeCORS(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)
	exactCompact, exactSpaced := makeModelFastPatterns(requested)

	var totalUsage int64
	var seenDone bool
	var lineBuf bytes.Buffer
	lineBuf.Grow(4096)

	emit := func(line []byte) error {
		if bytes.HasPrefix(line, []byte("data:")) {
			payload := bytes.TrimSpace(line[5:])
			if bytes.Equal(payload, []byte("[DONE]")) {
				seenDone = true
				_, werr := w.Write([]byte("data: [DONE]\n\n"))
				if canFlush {
					flusher.Flush()
				}
				return werr
			}
			if len(payload) > 0 {
				rewritten, u := ProcessSSEPayload(payload, requested, exactCompact, exactSpaced)
				if u > 0 {
					totalUsage = u
				}
				lineBuf.Reset()
				lineBuf.WriteString("data: ")
				lineBuf.Write(rewritten)
				lineBuf.WriteByte('\n')
				if _, werr := w.Write(lineBuf.Bytes()); werr != nil {
					return werr
				}
			} else {
				if _, werr := w.Write(line); werr != nil {
					return werr
				}
			}
		} else {
			if _, werr := w.Write(line); werr != nil {
				return werr
			}
		}
		// Flush immediately whenever no more bytes are already queued in bufio.Reader;
		// coalesces `data: ...\n` + `\n` into 1 syscall with 0ms added latency!
		if canFlush && br.Buffered() == 0 {
			flusher.Flush()
		}
		return nil
	}

	if werr := emit(firstLine); werr != nil && !seenDone {
		if totalUsage > 0 {
			s.pool.RecordUsage(aid, folder, model, entry.RunID, totalUsage)
		}
		s.metrics.ClientDisconnects.Add(1)
		log.Printf("%s stream -> client disconnected", requested)
		return "client_disconnected"
	}

	// If firstLine did not finish the stream yet, continue reading until [DONE] or EOF.
	if err == nil && !seenDone {
		for {
			line, rerr := br.ReadBytes('\n')
			if len(line) > 0 {
				if werr := emit(line); werr != nil {
					if seenDone {
						break
					}
					if totalUsage > 0 {
						s.pool.RecordUsage(aid, folder, model, entry.RunID, totalUsage)
					}
					s.metrics.ClientDisconnects.Add(1)
					log.Printf("%s stream -> client disconnected", requested)
					return "client_disconnected"
				}
				if seenDone {
					break
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break
				}
				if ctx.Err() != nil {
					if totalUsage > 0 {
						s.pool.RecordUsage(aid, folder, model, entry.RunID, totalUsage)
					}
					s.metrics.ClientDisconnects.Add(1)
					log.Printf("%s stream -> client disconnected", requested)
					return "client_disconnected"
				}
				log.Printf("%s [%s] -> mid-stream read error: %v", requested, aid, rerr)
				break
			}
		}
	}

	if canFlush {
		flusher.Flush()
	}
	s.pool.RecordUsage(aid, folder, model, entry.RunID, totalUsage)
	s.metrics.SuccessStream.Add(1)
	log.Printf("%s [%s] -> 200 stream %.2fs", requested, aid, time.Since(started).Seconds())
	return "served"
}

func modeStr(stream bool) string {
	if stream {
		return "stream"
	}
	return "json"
}
