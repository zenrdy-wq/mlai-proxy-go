package pool

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/upstream"
)

var dailyLimitRe = regexp.MustCompile(`daily limit of (\d+) task starts`)

// PoolBlocked indicates an account cannot mint right now (disabled, cooldown, or daily starts exhausted).
type PoolBlocked struct {
	Message string
	Until   float64
}

func (e *PoolBlocked) Error() string {
	return e.Message
}

// AccountStatusSnapshot exposes live per-account operational status.
type AccountStatusSnapshot struct {
	ID            string               `json:"id"`
	Disabled      bool                 `json:"disabled"`
	Starts        int                  `json:"starts"`
	DailyLimit    int                  `json:"daily_limit"`
	CanMint       bool                 `json:"can_mint"`
	MintReason    string               `json:"mint_reason,omitempty"`
	CooldownUntil float64              `json:"cooldown_until,omitempty"`
	CooldownKind  string               `json:"cooldown_kind,omitempty"`
	InFlight      int64                `json:"in_flight"`
	LastError     string               `json:"last_error,omitempty"`
	LastOK        float64              `json:"last_ok,omitempty"`
	Tokens        []TokenStatusSummary `json:"tokens,omitempty"`
}

type TokenStatusSummary struct {
	Model     string  `json:"model"`
	RunID     string  `json:"runId"`
	Used      int64   `json:"used"`
	Budget    int64   `json:"budget"`
	Percent   float64 `json:"percent"`
	ExpiresIn int64   `json:"expires_in_sec"`
}

// Manager coordinates multi-account selection, token caching, anti-mint-storm singleflight,
// proactive background pre-minting, and periodic usage synchronization.
type Manager struct {
	cfg      *config.Config
	store    *store.Store
	upstream *upstream.Client
	accounts []config.PoolAccount

	mintSF    *singleflight[store.TokenEntry]
	syncSF    *singleflight[store.TokenEntry]
	inflight  map[string]*atomic.Int64
	tokenMu   sync.RWMutex
	tokenHash map[string]tokenCacheEntry // cached device token reads by account id

	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

type tokenCacheEntry struct {
	token   string
	hash    string
	modTime time.Time
	checked time.Time
}

func NewManager(cfg *config.Config, st *store.Store, up *upstream.Client) *Manager {
	accounts := cfg.EnabledPool()
	if len(accounts) == 0 {
		accounts = []config.PoolAccount{{ID: "default"}}
	}
	inflight := make(map[string]*atomic.Int64, len(accounts))
	for _, a := range accounts {
		inflight[a.Label()] = &atomic.Int64{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:        cfg,
		store:      st,
		upstream:   up,
		accounts:   accounts,
		mintSF:     newSingleflight[store.TokenEntry](),
		syncSF:     newSingleflight[store.TokenEntry](),
		inflight:   inflight,
		tokenHash:  make(map[string]tokenCacheEntry),
		baseCtx:    ctx,
		baseCancel: cancel,
	}

	if cfg.UsageSyncInterval > 0 {
		m.wg.Add(1)
		go m.backgroundSyncLoop(cfg.UsageSyncInterval)
	}
	return m
}

func (m *Manager) Close() {
	m.baseCancel()
	m.wg.Wait()
}

func (m *Manager) Accounts() []config.PoolAccount {
	out := make([]config.PoolAccount, len(m.accounts))
	copy(out, m.accounts)
	return out
}

func (m *Manager) InFlightInc(aid string) {
	if c := m.inflight[aid]; c != nil {
		c.Add(1)
	}
}

func (m *Manager) InFlightDec(aid string) {
	if c := m.inflight[aid]; c != nil {
		c.Add(-1)
	}
}

func (m *Manager) InFlightCount(aid string) int64 {
	if c := m.inflight[aid]; c != nil {
		return c.Load()
	}
	return 0
}

// DeviceToken reads an account's device token, caching by file mtime (rechecked at most every 2s).
func (m *Manager) DeviceToken(acc config.PoolAccount) (string, error) {
	aid := acc.Label()
	if aid == "default" {
		tok, src := m.cfg.EnvDeviceToken()
		if tok == "" {
			return "", &upstream.MintError{Message: fmt.Sprintf("device token not found at %s. Run: mlai login", src)}
		}
		return tok, nil
	}

	path := config.ExpandHome(acc.TokenFile)
	now := time.Now()

	m.tokenMu.RLock()
	cached, ok := m.tokenHash[aid]
	m.tokenMu.RUnlock()
	if ok && cached.token != "" && now.Sub(cached.checked) < 2*time.Second {
		return cached.token, nil
	}

	info, err := os.Stat(path)
	if err != nil {
		return "", &upstream.MintError{Message: fmt.Sprintf("device token for account %s not found at %s", aid, path)}
	}
	if ok && cached.token != "" && info.ModTime().Equal(cached.modTime) {
		m.tokenMu.Lock()
		cached.checked = now
		m.tokenHash[aid] = cached
		m.tokenMu.Unlock()
		return cached.token, nil
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		return "", &upstream.MintError{Message: fmt.Sprintf("device token for account %s not found at %s", aid, path)}
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", &upstream.MintError{Message: fmt.Sprintf("device token for account %s is empty (%s)", aid, path)}
	}
	m.tokenMu.Lock()
	m.tokenHash[aid] = tokenCacheEntry{
		token:   tok,
		hash:    config.HashToken(tok),
		modTime: info.ModTime(),
		checked: now,
	}
	m.tokenMu.Unlock()
	return tok, nil
}

func (m *Manager) DeviceTokenHash(acc config.PoolAccount) string {
	tok, err := m.DeviceToken(acc)
	if err != nil || tok == "" {
		return ""
	}
	return config.HashToken(tok)
}

// EnsureAccountReady automatically re-enables a disabled account if its device token file changed.
func (m *Manager) EnsureAccountReady(acc config.PoolAccount) store.AccountState {
	aid := acc.Label()
	st := m.store.GetAccountState(aid)
	if !st.Disabled {
		return st
	}
	curHash := m.DeviceTokenHash(acc)
	if curHash != "" && curHash != st.TokenHash {
		m.store.ReenableAccount(aid, curHash)
		log.Printf("pool: %s re-enabled (device token changed)", aid)
		return m.store.GetAccountState(aid)
	}
	return st
}

// AccountCanMint checks disabled status, mint/daily cooldown, and daily start limit.
// Note: transient "chat" cooldowns (e.g. a single upstream 500 or chat 429) deprioritize
// an account during routing when healthier accounts exist, but MUST NOT block minting a
// fresh run token when the active run reaches 90% or hits 402 billing_limit.
func (m *Manager) AccountCanMint(acc config.PoolAccount) (bool, string, float64) {
	st := m.EnsureAccountReady(acc)
	if st.Disabled {
		reason := "needs login"
		if st.LastError != nil && *st.LastError != "" {
			reason = *st.LastError
		}
		return false, fmt.Sprintf("disabled (%s)", reason), 0
	}
	now := float64(time.Now().UnixNano()) / 1e9
	kind := ""
	if st.CooldownKind != nil {
		kind = *st.CooldownKind
	}
	if st.CooldownUntil > now && kind != "chat" {
		t := time.Unix(int64(st.CooldownUntil), 0).UTC()
		return false, fmt.Sprintf("cooldown until %s UTC", t.Format("15:04")), st.CooldownUntil
	}
	limit := st.DailyLimit
	if limit <= 0 {
		limit = config.DailyStartLimit
	}
	if st.Starts >= limit {
		return false, fmt.Sprintf("daily limit %d/%d reached", st.Starts, limit), 0
	}
	return true, "", 0
}

func (m *Manager) effectiveBudget(e store.TokenEntry) int64 {
	if e.Budget > 0 {
		return e.Budget
	}
	return config.TokenBudget(e.Token)
}

func (m *Manager) effectiveExp(e store.TokenEntry) float64 {
	if e.Exp > 0 {
		return e.Exp
	}
	return config.TokenExp(e.Token)
}

// CachedToken returns a valid cached token ready for immediate use without minting.
// Also kicks off non-blocking background pre-minting when approaching the threshold.
func (m *Manager) CachedToken(acc config.PoolAccount, folder, model string, ignoreBudget bool) (store.TokenEntry, bool) {
	aid := acc.Label()
	if m.EnsureAccountReady(acc).Disabled {
		return store.TokenEntry{}, false
	}
	entry, ok := m.store.GetTokenEntry(aid, folder, model)
	if !ok {
		return store.TokenEntry{}, false
	}
	now := float64(time.Now().UnixNano()) / 1e9
	exp := m.effectiveExp(entry)
	if exp-now <= config.TokenMarginSeconds {
		return store.TokenEntry{}, false
	}
	budget := m.effectiveBudget(entry)
	ratio := m.cfg.BudgetRefreshRatio
	if !ignoreBudget && budget > 0 && float64(entry.Used) >= float64(budget)*ratio {
		return store.TokenEntry{}, false
	}

	// Proactive background pre-minting (soft threshold):
	// When approaching budget threshold (~94% of hard ratio, e.g. ~84.6% for 0.9) OR <15m TTL,
	// asynchronously mint a fresh run in the background while current traffic flows with 0ms stall!
	if !ignoreBudget && ratio < 1.0 {
		softBudgetHit := budget > 0 && float64(entry.Used) >= float64(budget)*ratio*0.94
		softTTLHit := exp-now <= config.SoftTTLSeconds
		if softBudgetHit || softTTLHit {
			m.triggerBackgroundPreMint(acc, folder, model, entry.Token)
		}
	}
	return entry, true
}

func (m *Manager) triggerBackgroundPreMint(acc config.PoolAccount, folder, model, currentToken string) {
	can, _, _ := m.AccountCanMint(acc)
	if !can {
		return
	}
	aid := acc.Label()
	sfKey := fmt.Sprintf("mint|%s|%s", aid, config.TokenKey(folder, model))
	m.mintSF.TryStart(sfKey, func() (store.TokenEntry, error) {
		// Re-check inside singleflight in case token was already rotated.
		if latest, ok := m.store.GetTokenEntry(aid, folder, model); ok && latest.Token != currentToken {
			return latest, nil
		}
		if ok, _, _ := m.AccountCanMint(acc); !ok {
			return store.TokenEntry{}, nil
		}
		log.Printf("pool: proactive pre-mint account=%s model=%s (zero-stall rotation)", aid, model)
		entry, err := m.mintToken(m.baseCtx, acc, folder, model)
		if err != nil {
			var me *upstream.MintError
			if errors.As(err, &me) {
				m.HandleMintError(acc, me)
			}
			log.Printf("pool: proactive pre-mint failed account=%s model=%s: %v", aid, model, err)
			return store.TokenEntry{}, err
		}
		return entry, nil
	})
}

// OrderedAccounts returns enabled, non-disabled accounts ordered according to pool strategy:
// - "sticky" (default): valid cached token first, then fewest daily starts, then config order.
// - "spread": among accounts with valid cached token (and not in cooldown), prefer lowest in-flight count
//   to spread concurrency and minimize upstream 429 rate limits; accounts without cached tokens follow by fewest starts.
func (m *Manager) OrderedAccounts(folder, model string) []config.PoolAccount {
	type candidate struct {
		acc      config.PoolAccount
		idx      int
		hasToken bool
		inCool   bool
		starts   int
		inflight int64
	}

	now := float64(time.Now().UnixNano()) / 1e9
	cands := make([]candidate, 0, len(m.accounts))
	for idx, acc := range m.accounts {
		st := m.EnsureAccountReady(acc)
		if st.Disabled {
			continue
		}
		_, hasTok := m.CachedToken(acc, folder, model, false)
		inCool := st.CooldownUntil > now
		cands = append(cands, candidate{
			acc:      acc,
			idx:      idx,
			hasToken: hasTok,
			inCool:   inCool,
			starts:   st.Starts,
			inflight: m.InFlightCount(acc.Label()),
		})
	}

	spread := strings.EqualFold(m.cfg.PoolStrategy, "spread")
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		// Always deprioritize accounts currently in cooldown (even if they hold a cached token).
		if a.inCool != b.inCool {
			return !a.inCool
		}
		if a.hasToken != b.hasToken {
			return a.hasToken
		}
		if spread && a.hasToken && b.hasToken && a.inflight != b.inflight {
			return a.inflight < b.inflight
		}
		if a.starts != b.starts {
			return a.starts < b.starts
		}
		return a.idx < b.idx
	})

	out := make([]config.PoolAccount, len(cands))
	for i, c := range cands {
		out[i] = c.acc
	}
	return out
}

// GetToken returns a valid token for acc+folder+model, refreshing via per-account-model
// singleflight (NEVER blocking unrelated accounts, models, or RecordUsage!).
func (m *Manager) GetToken(ctx context.Context, acc config.PoolAccount, folder, model string, force bool, failedToken string) (store.TokenEntry, error) {
	aid := acc.Label()
	key := config.TokenKey(folder, model)

	// Fast lock-free check when not forced.
	if !force {
		if entry, ok := m.CachedToken(acc, folder, model, false); ok {
			return entry, nil
		}
	} else if failedToken != "" {
		// Dedupe check BEFORE entering singleflight: if another goroutine already rotated past failedToken, reuse it!
		if entry, ok := m.CachedToken(acc, folder, model, false); ok && entry.Token != failedToken {
			return entry, nil
		}
	}

	sfKey := fmt.Sprintf("mint|%s|%s", aid, key)
	entry, err, _ := m.mintSF.Do(ctx, sfKey, func() (store.TokenEntry, error) {
		// Re-check cache inside singleflight to prevent duplicate mints.
		if entry, ok := m.store.GetTokenEntry(aid, folder, model); ok {
			now := float64(time.Now().UnixNano()) / 1e9
			exp := m.effectiveExp(entry)
			if exp-now > config.TokenMarginSeconds {
				budget := m.effectiveBudget(entry)
				ratio := m.cfg.BudgetRefreshRatio
				underBudget := budget <= 0 || float64(entry.Used) < float64(budget)*ratio
				if underBudget {
					if !force || failedToken == "" || entry.Token != failedToken {
						return entry, nil
					}
				} else if !force {
					// Fast-fail BEFORE sync_usage / logging if account cannot mint anyway (e.g. 100/100 starts).
					if can, why, until := m.AccountCanMint(acc); !can {
						return store.TokenEntry{}, &PoolBlocked{
							Message: fmt.Sprintf("account %s: %s", aid, why),
							Until:   until,
						}
					}
					// Near budget: verify against upstream status before minting (unless just synced <5s ago).
					if now-entry.UsageChecked > 5.0 {
						if synced, err := m.SyncUsage(m.baseCtx, entry); err == nil {
							sb := m.effectiveBudget(synced)
							if sb <= 0 || float64(synced.Used) < float64(sb)*ratio {
								return synced, nil
							}
							entry = synced
						}
					}
					log.Printf("budget threshold reached account=%s model=%s used=%d/%d; starting a new run",
						aid, model, entry.Used, m.effectiveBudget(entry))
				}
			}
		}

		can, why, until := m.AccountCanMint(acc)
		if !can {
			return store.TokenEntry{}, &PoolBlocked{
				Message: fmt.Sprintf("account %s: %s", aid, why),
				Until:   until,
			}
		}

		// Use m.baseCtx (not single caller ctx) so caller disconnect doesn't abort shared mint for waiters!
		return m.mintToken(m.baseCtx, acc, folder, model)
	})
	return entry, err
}

func (m *Manager) mintToken(ctx context.Context, acc config.PoolAccount, folder, model string) (store.TokenEntry, error) {
	aid := acc.Label()
	devTok, err := m.DeviceToken(acc)
	if err != nil {
		return store.TokenEntry{}, err
	}
	absFolder, err := filepath.Abs(folder)
	if err != nil {
		absFolder = folder
	}
	pid := m.store.ProjectIDForAccount(aid, absFolder)

	res, err := m.upstream.MintRun(ctx, devTok, pid, absFolder, model)
	if err != nil {
		var me *upstream.MintError
		if errors.As(err, &me) && me.Code == "workspace_other_owner" {
			// Auto-heal stale project UUID once immediately before failing over!
			if m.store.ClearProject(aid, absFolder) {
				log.Printf("pool: cleared stale project for %s (%s); retrying mint once", aid, absFolder)
				newPID := m.store.ProjectIDForAccount(aid, absFolder)
				res, err = m.upstream.MintRun(ctx, devTok, newPID, absFolder, model)
			}
		}
		if err != nil {
			return store.TokenEntry{}, err
		}
	}

	now := float64(time.Now().UnixNano()) / 1e9
	entry := store.TokenEntry{
		Token:        res.Token,
		Exp:          res.Exp,
		Folder:       absFolder,
		Model:        model,
		Account:      aid,
		WireModel:    res.WireModel,
		Gateway:      res.Gateway,
		RunID:        res.RunID,
		Budget:       res.Budget,
		Used:         0,
		UsageChecked: now,
		Created:      now,
	}
	m.store.PutTokenEntry(entry)
	starts := m.store.IncrementStarts(aid)

	validMin := int64((entry.Exp - now) / 60.0)
	if validMin < 0 {
		validMin = 0
	}
	log.Printf("minted token account=%s model=%s run=%s starts=%d valid for %d min",
		aid, model, entry.RunID, starts, validMin)
	return entry, nil
}

// SyncUsage refreshes authoritative token usage from upstream run status (deduplicated via singleflight).
func (m *Manager) SyncUsage(ctx context.Context, entry store.TokenEntry) (store.TokenEntry, error) {
	sfKey := fmt.Sprintf("sync|%s|%s", entry.Account, entry.RunID)
	updated, err, _ := m.syncSF.Do(ctx, sfKey, func() (store.TokenEntry, error) {
		res, err := m.upstream.FetchRunStatus(m.baseCtx, entry.Token)
		if err != nil {
			return store.TokenEntry{}, err
		}
		if item, ok := m.store.UpdateSyncedUsage(entry, res.Tokens, res.Budget); ok {
			return item, nil
		}
		return entry, nil
	})
	return updated, err
}

func (m *Manager) backgroundSyncLoop(interval time.Duration) {
	defer m.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-m.baseCtx.Done():
			return
		case <-ticker.C:
			entries := m.store.ActiveTokenEntries(3 * time.Minute)
			for _, entry := range entries {
				if m.baseCtx.Err() != nil {
					return
				}
				synced, err := m.SyncUsage(m.baseCtx, entry)
				if err != nil {
					continue
				}
				// If authoritative upstream usage shows we crossed soft/hard threshold,
				// proactively pre-mint in the background BEFORE requests hit 402 billing_limit!
				budget := m.effectiveBudget(synced)
				ratio := m.cfg.BudgetRefreshRatio
				if ratio < 1.0 && budget > 0 && float64(synced.Used) >= float64(budget)*ratio*0.94 {
					for _, acc := range m.accounts {
						if acc.Label() == synced.Account {
							m.triggerBackgroundPreMint(acc, synced.Folder, synced.Model, synced.Token)
							break
						}
					}
				}
			}
		}
	}
}

func (m *Manager) RecordUsage(aid, folder, model, runID string, totalTokens int64) {
	m.store.MarkTokenActivity(aid, folder, model)
	if totalTokens <= 0 {
		return
	}
	updated, ok := m.store.RecordUsage(aid, folder, model, runID, totalTokens)
	if !ok {
		return
	}
	budget := m.effectiveBudget(updated)
	ratio := m.cfg.BudgetRefreshRatio
	if ratio < 1.0 && budget > 0 && float64(updated.Used) >= float64(budget)*ratio*0.94 {
		for _, acc := range m.accounts {
			if acc.Label() == aid {
				m.triggerBackgroundPreMint(acc, folder, model, updated.Token)
				break
			}
		}
	}
}

func (m *Manager) MarkTokenActivity(aid, folder, model string) {
	m.store.MarkTokenActivity(aid, folder, model)
}

func (m *Manager) MarkTokenExhausted(entry store.TokenEntry) {
	if m.store.MarkTokenExhausted(entry) {
		shortID := entry.RunID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}
		log.Printf("pool: marked %s token %s exhausted", entry.Account, shortID)
	}
}

func (m *Manager) TouchLastOK(aid string) {
	m.store.TouchLastOK(aid)
}

func (m *Manager) SetShortCooldown(aid string, seconds int, errMsg string) {
	m.setKindCooldown(aid, seconds, "chat", errMsg)
}

func (m *Manager) setKindCooldown(aid string, seconds int, kind, errMsg string) {
	until := float64(time.Now().UnixNano())/1e9 + float64(seconds)
	kept, eff := m.store.SetCooldown(aid, until, kind, errMsg)
	ts := time.Unix(int64(eff), 0).Format("2006-01-02 15:04")
	if kept {
		log.Printf("pool: %s keeps longer cooldown until %s (%s)", aid, ts, errMsg)
	} else {
		log.Printf("pool: %s %s-cooldown %ds until %s (%s)", aid, kind, seconds, ts, errMsg)
	}
}

func parseDailyLimitFromMsg(msg string) int {
	if m := dailyLimitRe.FindStringSubmatch(msg); len(m) == 2 {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func (m *Manager) HandleMintError(acc config.PoolAccount, exc *upstream.MintError) {
	aid := acc.Label()
	switch exc.Code {
	case "daily_run_limit":
		m.store.MarkDailyLimitHit(aid, parseDailyLimitFromMsg(exc.Message), exc.Message)
		ts := time.Unix(int64(store.NextMidnightUTC()), 0).Format("2006-01-02 15:04")
		log.Printf("pool: %s daily_run_limit -> cooldown until %s (%s)", aid, ts, exc.Message)
	case "device_revoked", "device_auth_invalid":
		m.store.DisableAccount(aid, m.DeviceTokenHash(acc), exc.Message)
		log.Printf("pool: account %s disabled (%s)", aid, exc.Code)
	case "workspace_other_owner":
		m.store.ClearProject(aid, m.cfg.Folder)
		m.setKindCooldown(aid, 0, "mint", exc.Message)
	default:
		// Short 20s mint backoff on transient /api/laptop failures (prevents mint spam without 60s blackout).
		m.setKindCooldown(aid, 20, "mint", exc.Message)
	}
}

func (m *Manager) HandleHTTPError(acc config.PoolAccount, info upstream.ErrorInfo) {
	aid := acc.Label()
	switch {
	case info.Code == "daily_run_limit":
		m.store.MarkDailyLimitHit(aid, parseDailyLimitFromMsg(info.Msg), info.Msg)
		ts := time.Unix(int64(store.NextMidnightUTC()), 0).Format("2006-01-02 15:04")
		log.Printf("pool: %s daily_run_limit -> cooldown until %s (%s)", aid, ts, info.Msg)
	case info.Code == "device_revoked" || info.Code == "device_auth_invalid":
		m.store.DisableAccount(aid, m.DeviceTokenHash(acc), info.Msg)
		log.Printf("pool: account %s disabled (%s)", aid, info.Code)
	case info.Status == 429:
		// Chat rate limit: deprioritize for 30s (failover if other accounts exist), but do NOT block minting.
		m.setKindCooldown(aid, config.RateCooldownSec, "chat", info.Msg)
	default:
		// Single transient 5xx on chat: brief 15s routing deprioritization, never blocks minting!
		msg := info.Msg
		if msg == "" {
			msg = fmt.Sprintf("upstream HTTP %d", info.Status)
		}
		m.setKindCooldown(aid, 15, "chat", msg)
	}
}

// StatusSnapshots builds a full observability snapshot for GET /v1/pool/status.
func (m *Manager) StatusSnapshots() []AccountStatusSnapshot {
	now := float64(time.Now().UnixNano()) / 1e9
	allTokens := m.store.AllTokenEntries()
	out := make([]AccountStatusSnapshot, 0, len(m.accounts))

	for _, acc := range m.accounts {
		aid := acc.Label()
		st := m.EnsureAccountReady(acc)
		can, why, _ := m.AccountCanMint(acc)
		limit := st.DailyLimit
		if limit <= 0 {
			limit = config.DailyStartLimit
		}
		snap := AccountStatusSnapshot{
			ID:         aid,
			Disabled:   st.Disabled,
			Starts:     st.Starts,
			DailyLimit: limit,
			CanMint:    can,
			MintReason: why,
			InFlight:   m.InFlightCount(aid),
		}
		if st.CooldownUntil > now {
			snap.CooldownUntil = st.CooldownUntil
			if st.CooldownKind != nil {
				snap.CooldownKind = *st.CooldownKind
			}
		}
		if st.LastError != nil {
			snap.LastError = *st.LastError
		}
		if st.LastOK != nil {
			snap.LastOK = *st.LastOK
		}
		for _, tok := range allTokens[aid] {
			budget := m.effectiveBudget(tok)
			pct := 0.0
			if budget > 0 {
				pct = float64(tok.Used) * 100.0 / float64(budget)
			}
			expIn := int64(m.effectiveExp(tok) - now)
			if expIn < 0 {
				expIn = 0
			}
			shortRun := tok.RunID
			if len(shortRun) > 8 {
				shortRun = shortRun[:8]
			}
			snap.Tokens = append(snap.Tokens, TokenStatusSummary{
				Model:     tok.Model,
				RunID:     shortRun,
				Used:      tok.Used,
				Budget:    budget,
				Percent:   pct,
				ExpiresIn: expIn,
			})
		}
		out = append(out, snap)
	}
	return out
}
