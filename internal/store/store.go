package store

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
)

// AccountState matches ~/.mlai-proxy/pool_state.json accounts[id].
type AccountState struct {
	Day           string   `json:"day,omitempty"`
	Starts        int      `json:"starts"`
	DailyLimit    int      `json:"daily_limit,omitempty"`
	CooldownUntil float64  `json:"cooldown_until,omitempty"`
	CooldownKind  *string  `json:"cooldown_kind,omitempty"`
	LastError     *string  `json:"last_error"`
	LastErrorAt   *float64 `json:"last_error_at"`
	LastOK        *float64 `json:"last_ok,omitempty"`
	Disabled      bool     `json:"disabled,omitempty"`
	TokenHash     string   `json:"token_hash,omitempty"`
}

type poolStateFile struct {
	Accounts map[string]*AccountState `json:"accounts"`
}

// TokenEntry matches ~/.mlai-proxy/pool_tokens.json [account][key].
type TokenEntry struct {
	Token        string  `json:"token"`
	Exp          float64 `json:"exp"`
	Folder       string  `json:"folder"`
	Model        string  `json:"model"`
	Account      string  `json:"account"`
	WireModel    string  `json:"wire_model"`
	Gateway      string  `json:"gateway"`
	RunID        string  `json:"runId"`
	Budget       int64   `json:"budget"`
	Used         int64   `json:"used"`
	UsageChecked float64 `json:"usage_checked"`
	Created      float64 `json:"created"`
}

type ProjectEntry struct {
	ID      string `json:"id"`
	Created string `json:"created"`
}

// Store keeps pool state, token cache, and project UUIDs in memory with
// thread-safe RWMutex access and debounced + explicit atomic disk persistence.
type Store struct {
	cfg      *config.Config
	hasPool  bool
	readOnly bool

	mu       sync.RWMutex
	state    map[string]*AccountState
	tokens   map[string]map[string]*TokenEntry
	projects map[string]map[string]*ProjectEntry

	// Dirty flags for debounced disk persistence + active-usage tracking.
	stateDirty   bool
	tokensDirty  bool
	projDirty    bool
	activeTokens map[string]time.Time // "account|key" -> last activity time (for periodic sync_usage)

	flushCh chan struct{}
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func New(cfg *config.Config) (*Store, error) {
	return newStore(cfg, false)
}

// NewReadOnly loads existing state into memory without migrating or writing to disk.
// Safe to call (e.g. from `doctor`) while another proxy instance is live!
func NewReadOnly(cfg *config.Config) (*Store, error) {
	return newStore(cfg, true)
}

func newStore(cfg *config.Config, readOnly bool) (*Store, error) {
	s := &Store{
		cfg:          cfg,
		hasPool:      cfg.HasPool(),
		readOnly:     readOnly,
		state:        make(map[string]*AccountState),
		tokens:       make(map[string]map[string]*TokenEntry),
		projects:     make(map[string]map[string]*ProjectEntry),
		activeTokens: make(map[string]time.Time),
		flushCh:      make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
	}

	if s.hasPool && !readOnly {
		s.migrateLegacyIfNeeded()
	}
	s.loadFromDisk()

	if !readOnly {
		s.wg.Add(1)
		go s.flushLoop()
	}
	return s, nil
}

func (s *Store) Close() {
	if s.readOnly {
		return
	}
	close(s.stopCh)
	s.wg.Wait()
	s.FlushNow()
}

func (s *Store) migrateLegacyIfNeeded() {
	pool := s.cfg.EnabledPool()
	first := "default"
	if len(pool) > 0 {
		first = pool[0].Label()
	}

	if _, err := os.Stat(s.cfg.PoolTokensFile); os.IsNotExist(err) {
		if raw, err := os.ReadFile(s.cfg.TokensFile); err == nil {
			var old map[string]*TokenEntry
			if json.Unmarshal(raw, &old) == nil && len(old) > 0 {
				for _, entry := range old {
					if entry.Account == "" {
						entry.Account = first
					}
				}
				migrated := map[string]map[string]*TokenEntry{first: old}
				if b, err := json.MarshalIndent(migrated, "", " "); err == nil {
					_ = config.WriteFileAtomic(s.cfg.PoolTokensFile, append(b, '\n'), 0o600)
					log.Printf("pool: migrated %d cached token(s) to account %s", len(old), first)
				}
			}
		}
	}

	if _, err := os.Stat(s.cfg.PoolProjectsFile); os.IsNotExist(err) {
		if raw, err := os.ReadFile(s.cfg.ProjectsFile); err == nil {
			var old map[string]*ProjectEntry
			if json.Unmarshal(raw, &old) == nil && len(old) > 0 {
				migrated := map[string]map[string]*ProjectEntry{first: old}
				if b, err := json.MarshalIndent(migrated, "", " "); err == nil {
					_ = config.WriteFileAtomic(s.cfg.PoolProjectsFile, append(b, '\n'), 0o600)
					log.Printf("pool: migrated %d project(s) to account %s", len(old), first)
				}
			}
		}
	}
}

func (s *Store) loadFromDisk() {
	if raw, err := os.ReadFile(s.cfg.PoolStateFile); err == nil {
		var ps poolStateFile
		if json.Unmarshal(raw, &ps) == nil && ps.Accounts != nil {
			s.state = ps.Accounts
		}
	}

	if s.hasPool {
		if raw, err := os.ReadFile(s.cfg.PoolTokensFile); err == nil {
			var tm map[string]map[string]*TokenEntry
			if json.Unmarshal(raw, &tm) == nil && tm != nil {
				s.tokens = tm
			}
		}
		if raw, err := os.ReadFile(s.cfg.PoolProjectsFile); err == nil {
			var pm map[string]map[string]*ProjectEntry
			if json.Unmarshal(raw, &pm) == nil && pm != nil {
				s.projects = pm
			}
		}
	} else {
		if raw, err := os.ReadFile(s.cfg.TokensFile); err == nil {
			var tm map[string]*TokenEntry
			if json.Unmarshal(raw, &tm) == nil && tm != nil {
				s.tokens["default"] = tm
			}
		}
		if raw, err := os.ReadFile(s.cfg.ProjectsFile); err == nil {
			var pm map[string]*ProjectEntry
			if json.Unmarshal(raw, &pm) == nil && pm != nil {
				s.projects["default"] = pm
			}
		}
	}
}

func (s *Store) flushLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.FlushNow()
		case <-s.flushCh:
			s.FlushNow()
		}
	}
}

func (s *Store) scheduleFlush() {
	select {
	case s.flushCh <- struct{}{}:
	default:
	}
}

// FlushNow writes any dirty state files to disk atomically (mode 0600).
func (s *Store) FlushNow() {
	if s.readOnly {
		return
	}
	s.mu.Lock()
	var stateBytes, tokensBytes, projBytes []byte
	var err error

	if s.stateDirty {
		stateBytes, err = json.MarshalIndent(poolStateFile{Accounts: s.state}, "", " ")
		if err == nil {
			stateBytes = append(stateBytes, '\n')
			s.stateDirty = false
		}
	}
	if s.tokensDirty {
		if s.hasPool {
			tokensBytes, err = json.MarshalIndent(s.tokens, "", " ")
		} else {
			def := s.tokens["default"]
			if def == nil {
				def = map[string]*TokenEntry{}
			}
			tokensBytes, err = json.MarshalIndent(def, "", " ")
		}
		if err == nil {
			tokensBytes = append(tokensBytes, '\n')
			s.tokensDirty = false
		}
	}
	if s.projDirty {
		if s.hasPool {
			projBytes, err = json.MarshalIndent(s.projects, "", " ")
		} else {
			def := s.projects["default"]
			if def == nil {
				def = map[string]*ProjectEntry{}
			}
			projBytes, err = json.MarshalIndent(def, "", " ")
		}
		if err == nil {
			projBytes = append(projBytes, '\n')
			s.projDirty = false
		}
	}
	s.mu.Unlock()

	if len(stateBytes) > 0 {
		_ = config.WriteFileAtomic(s.cfg.PoolStateFile, stateBytes, 0o600)
	}
	if len(tokensBytes) > 0 {
		target := s.cfg.TokensFile
		if s.hasPool {
			target = s.cfg.PoolTokensFile
		}
		_ = config.WriteFileAtomic(target, tokensBytes, 0o600)
	}
	if len(projBytes) > 0 {
		target := s.cfg.ProjectsFile
		if s.hasPool {
			target = s.cfg.PoolProjectsFile
		}
		_ = config.WriteFileAtomic(target, projBytes, 0o600)
	}
}

func TodayUTC() string {
	return time.Now().UTC().Format("2006-01-02")
}

func NextMidnightUTC() float64 {
	now := time.Now().UTC()
	next := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	return float64(next.Unix())
}

func nowFloat() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

func strPtr(v string) *string { return &v }
func f64Ptr(v float64) *float64 { return &v }

func cloneAccountState(st *AccountState) AccountState {
	if st == nil {
		return AccountState{Day: TodayUTC()}
	}
	cp := *st
	if st.CooldownKind != nil {
		cp.CooldownKind = strPtr(*st.CooldownKind)
	}
	if st.LastError != nil {
		cp.LastError = strPtr(*st.LastError)
	}
	if st.LastErrorAt != nil {
		cp.LastErrorAt = f64Ptr(*st.LastErrorAt)
	}
	if st.LastOK != nil {
		cp.LastOK = f64Ptr(*st.LastOK)
	}
	return cp
}

// ensureAccountStateLocked returns the live pointer and handles lazy daily UTC reset.
func (s *Store) ensureAccountStateLocked(aid string) *AccountState {
	st, ok := s.state[aid]
	if !ok || st == nil {
		st = &AccountState{Day: TodayUTC()}
		s.state[aid] = st
		s.stateDirty = true
	}
	today := TodayUTC()
	if st.Day != today {
		st.Day = today
		st.Starts = 0
		if st.CooldownKind != nil && *st.CooldownKind == "daily" {
			st.CooldownUntil = 0
			st.CooldownKind = nil
		}
		s.stateDirty = true
	}
	return st
}

// GetAccountState returns a thread-safe copy of account state (applying lazy daily reset).
func (s *Store) GetAccountState(aid string) AccountState {
	today := TodayUTC()
	s.mu.RLock()
	st, ok := s.state[aid]
	if ok && st != nil && st.Day == today {
		cp := cloneAccountState(st)
		s.mu.RUnlock()
		return cp
	}
	s.mu.RUnlock()

	s.mu.Lock()
	st = s.ensureAccountStateLocked(aid)
	cp := cloneAccountState(st)
	s.mu.Unlock()
	return cp
}

// SetCooldown atomically applies a cooldown without ever shortening an existing longer cooldown.
// Returns (keptLonger, effectiveUntil).
func (s *Store) SetCooldown(aid string, until float64, kind string, errMsg string) (bool, float64) {
	s.mu.Lock()
	st := s.ensureAccountStateLocked(aid)
	now := nowFloat()
	var errP *string
	if errMsg != "" {
		errP = strPtr(errMsg)
	}
	if st.CooldownUntil > until {
		st.LastError = errP
		st.LastErrorAt = f64Ptr(now)
		s.stateDirty = true
		kept := st.CooldownUntil
		s.mu.Unlock()
		s.scheduleFlush()
		return true, kept
	}
	st.CooldownUntil = until
	if kind != "" {
		st.CooldownKind = strPtr(kind)
	} else {
		st.CooldownKind = nil
	}
	st.LastError = errP
	st.LastErrorAt = f64Ptr(now)
	s.stateDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
	return false, until
}

// MarkDailyLimitHit sets starts=limit, daily_limit=limit, and cooldown until next 00:00 UTC.
func (s *Store) MarkDailyLimitHit(aid string, parsedLimit int, errMsg string) {
	s.mu.Lock()
	st := s.ensureAccountStateLocked(aid)
	limit := st.DailyLimit
	if limit <= 0 {
		limit = config.DailyStartLimit
	}
	if parsedLimit > 0 {
		limit = parsedLimit
	}
	st.Starts = limit
	st.DailyLimit = limit
	until := NextMidnightUTC()
	if until > st.CooldownUntil {
		st.CooldownUntil = until
		st.CooldownKind = strPtr("daily")
	}
	now := nowFloat()
	if errMsg != "" {
		st.LastError = strPtr(errMsg)
	}
	st.LastErrorAt = f64Ptr(now)
	s.stateDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
}

func (s *Store) DisableAccount(aid, tokenHash, errMsg string) {
	s.mu.Lock()
	st := s.ensureAccountStateLocked(aid)
	st.Disabled = true
	if tokenHash != "" {
		st.TokenHash = tokenHash
	}
	if errMsg != "" {
		st.LastError = strPtr(errMsg)
	}
	st.LastErrorAt = f64Ptr(nowFloat())
	s.stateDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
}

func (s *Store) ReenableAccount(aid, newTokenHash string) {
	s.mu.Lock()
	st := s.ensureAccountStateLocked(aid)
	st.Disabled = false
	st.LastError = nil
	st.LastErrorAt = nil
	st.TokenHash = newTokenHash
	s.stateDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
}

func (s *Store) IncrementStarts(aid string) int {
	s.mu.Lock()
	st := s.ensureAccountStateLocked(aid)
	st.Starts++
	starts := st.Starts
	s.stateDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
	return starts
}

// TouchLastOK updates last_ok throttled to at most once every 30s per account,
// and immediately clears transient "chat" cooldowns once the account proves healthy again.
func (s *Store) TouchLastOK(aid string) {
	now := nowFloat()
	s.mu.RLock()
	st, ok := s.state[aid]
	hasChatCool := ok && st != nil && st.CooldownUntil > now && st.CooldownKind != nil && *st.CooldownKind == "chat"
	if ok && st != nil && !hasChatCool && st.LastOK != nil && now-*st.LastOK <= 30.0 && st.LastError == nil {
		s.mu.RUnlock()
		return
	}
	s.mu.RUnlock()

	s.mu.Lock()
	st = s.ensureAccountStateLocked(aid)
	if st.CooldownKind != nil && *st.CooldownKind == "chat" {
		st.CooldownUntil = 0
		st.CooldownKind = nil
		s.stateDirty = true
	}
	if st.LastOK == nil || now-*st.LastOK > 30.0 || st.LastError != nil {
		st.LastOK = f64Ptr(now)
		st.LastError = nil
		st.LastErrorAt = nil
		s.stateDirty = true
	}
	s.mu.Unlock()
}

// --- Token cache operations ---

func (s *Store) GetTokenEntry(aid, folder, model string) (TokenEntry, bool) {
	key := config.TokenKey(folder, model)
	s.mu.RLock()
	defer s.mu.RUnlock()
	accMap := s.tokens[aid]
	if accMap == nil {
		return TokenEntry{}, false
	}
	e := accMap[key]
	if e == nil || e.Token == "" {
		return TokenEntry{}, false
	}
	return *e, true
}

func (s *Store) PutTokenEntry(entry TokenEntry) {
	key := config.TokenKey(entry.Folder, entry.Model)
	cp := entry
	s.mu.Lock()
	if s.tokens[entry.Account] == nil {
		s.tokens[entry.Account] = make(map[string]*TokenEntry)
	}
	s.tokens[entry.Account][key] = &cp
	s.activeTokens[entry.Account+"|"+key] = time.Now()
	s.tokensDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
}

// MarkTokenUsed marks a token as actively used (even if stream disconnected without usage chunk)
// so periodic background sync_usage knows to poll upstream for authoritative count.
func (s *Store) MarkTokenActivity(aid, folder, model string) {
	key := config.TokenKey(folder, model)
	s.mu.Lock()
	s.activeTokens[aid+"|"+key] = time.Now()
	s.mu.Unlock()
}

// RecordUsage accumulates token usage in memory (debounced flush to disk).
func (s *Store) RecordUsage(aid, folder, model, runID string, totalTokens int64) (TokenEntry, bool) {
	if totalTokens <= 0 {
		return TokenEntry{}, false
	}
	key := config.TokenKey(folder, model)
	s.mu.Lock()
	defer s.mu.Unlock()
	accMap := s.tokens[aid]
	if accMap == nil {
		return TokenEntry{}, false
	}
	item := accMap[key]
	if item == nil {
		return TokenEntry{}, false
	}
	if runID != "" && item.RunID != runID {
		return TokenEntry{}, false
	}
	item.Used += totalTokens
	item.UsageChecked = nowFloat()
	s.activeTokens[aid+"|"+key] = time.Now()
	s.tokensDirty = true
	return *item, true
}

// UpdateSyncedUsage updates authoritative usage from upstream run status only if runId still matches.
func (s *Store) UpdateSyncedUsage(entry TokenEntry, used, budget int64) (TokenEntry, bool) {
	key := config.TokenKey(entry.Folder, entry.Model)
	s.mu.Lock()
	defer s.mu.Unlock()
	accMap := s.tokens[entry.Account]
	if accMap == nil {
		return TokenEntry{}, false
	}
	item := accMap[key]
	if item == nil {
		return TokenEntry{}, false
	}
	if entry.RunID != "" && item.RunID != entry.RunID {
		// Newer run already replaced this entry; don't clobber it.
		return *item, false
	}
	item.Used = used
	if budget > 0 {
		item.Budget = budget
	}
	item.UsageChecked = nowFloat()
	s.tokensDirty = true
	return *item, true
}

// MarkTokenExhausted sets used = budget so the exhausted token is never reused on primary pass.
func (s *Store) MarkTokenExhausted(entry TokenEntry) bool {
	key := config.TokenKey(entry.Folder, entry.Model)
	s.mu.Lock()
	accMap := s.tokens[entry.Account]
	if accMap == nil {
		s.mu.Unlock()
		return false
	}
	item := accMap[key]
	if item == nil || item.Token != entry.Token {
		s.mu.Unlock()
		return false
	}
	budget := item.Budget
	if budget <= 0 {
		budget = 40000000
	}
	if item.Used >= budget {
		s.mu.Unlock()
		return false
	}
	item.Used = budget
	item.UsageChecked = nowFloat()
	s.tokensDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
	return true
}

// ActiveTokenEntries returns cached tokens that saw traffic within window (for background sync_usage).
func (s *Store) ActiveTokenEntries(window time.Duration) []TokenEntry {
	cutoff := time.Now().Add(-window)
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []TokenEntry
	for aid, accMap := range s.tokens {
		for key, item := range accMap {
			if item == nil || item.Token == "" {
				continue
			}
			if last, ok := s.activeTokens[aid+"|"+key]; ok && last.After(cutoff) {
				out = append(out, *item)
			}
		}
	}
	return out
}

// AllTokenEntries returns a snapshot of all cached tokens across accounts.
func (s *Store) AllTokenEntries() map[string][]TokenEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string][]TokenEntry, len(s.tokens))
	for aid, accMap := range s.tokens {
		list := make([]TokenEntry, 0, len(accMap))
		for _, item := range accMap {
			if item != nil && item.Token != "" {
				list = append(list, *item)
			}
		}
		out[aid] = list
	}
	return out
}

// --- Project UUID store ---

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (s *Store) ProjectIDForAccount(aid, folder string) string {
	abs, err := filepath.Abs(folder)
	if err != nil {
		abs = folder
	}
	s.mu.RLock()
	if accMap := s.projects[aid]; accMap != nil {
		if p := accMap[abs]; p != nil && p.ID != "" {
			id := p.ID
			s.mu.RUnlock()
			return id
		}
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.projects[aid] == nil {
		s.projects[aid] = make(map[string]*ProjectEntry)
	}
	if p := s.projects[aid][abs]; p != nil && p.ID != "" {
		id := p.ID
		s.mu.Unlock()
		return id
	}
	pid := newUUIDv4()
	s.projects[aid][abs] = &ProjectEntry{
		ID:      pid,
		Created: time.Now().UTC().Format("2006-01-02T15:04:05Z"),
	}
	s.projDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
	return pid
}

func (s *Store) ClearProject(aid, folder string) bool {
	abs, err := filepath.Abs(folder)
	if err != nil {
		abs = folder
	}
	s.mu.Lock()
	accMap := s.projects[aid]
	if accMap == nil {
		s.mu.Unlock()
		return false
	}
	if _, exists := accMap[abs]; !exists {
		s.mu.Unlock()
		return false
	}
	delete(accMap, abs)
	s.projDirty = true
	s.mu.Unlock()
	s.scheduleFlush()
	return true
}
