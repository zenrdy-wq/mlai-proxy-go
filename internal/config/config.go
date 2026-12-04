package config

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	Version            = "2.0-go"
	DefaultServer      = "https://code.ml.ai"
	WireModel          = "mlai-code"
	UpstreamGateway    = "https://code.ml.ai/api/model/v1"
	TokenMarginSeconds = 600.0 // refresh when < 10 minutes remain
	SoftTTLSeconds     = 900.0 // background pre-mint when < 15 minutes remain
	DailyStartLimit    = 100
	ShortCooldownSec   = 60
	RateCooldownSec    = 30
	DefaultMaxBody     = 32 * 1024 * 1024 // 32 MiB
	DefaultConcurrency = 256
	ClientVersion      = "0.3.46"
)

var FreeModels = []string{"pixis", "pixis-opus", "pixis-sol", "ml-ai-forge"}

var FrontierModels = map[string]string{
	"gpt-6-astra":       "GPT 6 Astra",
	"grok-4.7":          "Grok 4.7",
	"kimi-k3":           "ML.ai Coder",
	"mlai-coder":        "ML.ai Coder",
	"glm-5.3":           "GLM 5.3",
	"claude-sonnet-5.5": "Claude Sonnet 5.5",
	"claude-fable-5.2":  "Claude Fable 5.2",
}

// PoolAccount matches entries inside config.json "pool".
type PoolAccount struct {
	ID        string `json:"id"`
	TokenFile string `json:"token_file,omitempty"`
	Enabled   *bool  `json:"enabled,omitempty"`
}

func (a PoolAccount) IsEnabled() bool {
	if a.Enabled == nil {
		return true
	}
	return *a.Enabled
}

func (a PoolAccount) Label() string {
	if strings.TrimSpace(a.ID) == "" {
		return "default"
	}
	return a.ID
}

// Config mirrors ~/.mlai-proxy/config.json while preserving any unknown keys.
type Config struct {
	APIKey               string        `json:"api_key"`
	Host                 string        `json:"host"`
	Port                 int           `json:"port"`
	DefaultModel         string        `json:"default_model"`
	Folder               string        `json:"folder"`
	BindHosts            []string      `json:"bind_hosts,omitempty"`
	Pool                 []PoolAccount `json:"pool,omitempty"`
	PoolStrategy         string        `json:"pool_strategy,omitempty"`          // "sticky" (default) or "spread"
	MaxConcurrentStreams int           `json:"max_concurrent_streams,omitempty"` // 0 -> default (256)

	// Runtime-resolved paths & env settings (not serialized to config.json).
	MLAIHome           string        `json:"-"`
	ProxyHome          string        `json:"-"`
	ConfigFile         string        `json:"-"`
	ProjectsFile       string        `json:"-"`
	TokensFile         string        `json:"-"`
	DeviceTokenFile    string        `json:"-"`
	PoolStateFile      string        `json:"-"`
	PoolProjectsFile   string        `json:"-"`
	PoolTokensFile     string        `json:"-"`
	ServerURL          string        `json:"-"`
	BudgetRefreshRatio float64       `json:"-"`
	UsageSyncInterval  time.Duration `json:"-"`

	// Preserve unknown fields from disk so saving never drops user keys.
	extra map[string]json.RawMessage

	// Hot-reload tracking for api_key (avoids reading disk on every request).
	keyMu          sync.RWMutex
	cfgMtime       time.Time
	lastKeyCheck   time.Time
}

// Paths computes runtime file paths from environment variables.
type Paths struct {
	MLAIHome         string
	ProxyHome        string
	ConfigFile       string
	ProjectsFile     string
	TokensFile       string
	DeviceTokenFile  string
	PoolStateFile    string
	PoolProjectsFile string
	PoolTokensFile   string
}

func ResolvePaths() Paths {
	mlaiHome := ExpandHome(envOr("MLAI_HOME", "~/.mlai"))
	proxyHome := ExpandHome(envOr("MLAI_PROXY_HOME", "~/.mlai-proxy"))
	return Paths{
		MLAIHome:         mlaiHome,
		ProxyHome:        proxyHome,
		ConfigFile:       filepath.Join(proxyHome, "config.json"),
		ProjectsFile:     filepath.Join(proxyHome, "projects.json"),
		TokensFile:       filepath.Join(proxyHome, "tokens.json"),
		DeviceTokenFile:  filepath.Join(mlaiHome, ".device-token"),
		PoolStateFile:    filepath.Join(proxyHome, "pool_state.json"),
		PoolProjectsFile: filepath.Join(proxyHome, "pool_projects.json"),
		PoolTokensFile:   filepath.Join(proxyHome, "pool_tokens.json"),
	}
}

func ExpandHome(p string) string {
	if p == "" {
		return p
	}
	if p == "~" || strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err == nil {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func envOr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func parseBudgetRatio() float64 {
	raw := strings.TrimSpace(os.Getenv("MLAI_BUDGET_REFRESH_RATIO"))
	if raw == "" {
		return 0.9
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v <= 0 {
		return 0.9
	}
	if v < 0.0001 {
		return 0.0001
	}
	if v > 1.0 {
		return 1.0
	}
	return v
}

func parseUsageSyncInterval() time.Duration {
	raw := strings.TrimSpace(os.Getenv("MLAI_USAGE_SYNC_INTERVAL"))
	if raw == "" {
		return 45 * time.Second
	}
	if raw == "0" || raw == "0s" || strings.EqualFold(raw, "off") {
		return 0
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d < 0 {
			return 0
		}
		return d
	}
	if sec, err := strconv.Atoi(raw); err == nil {
		if sec <= 0 {
			return 0
		}
		return time.Duration(sec) * time.Second
	}
	return 45 * time.Second
}

func GenerateAPIKey() string {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		panic(fmt.Sprintf("crypto/rand failed: %v", err))
	}
	return "mlp_" + hex.EncodeToString(buf)
}

func MaskAPIKey(key string) string {
	if len(key) <= 12 {
		return "***"
	}
	return key[:8] + "..." + key[len(key)-4:]
}

func Load() (*Config, error) {
	paths := ResolvePaths()
	if err := os.MkdirAll(paths.ProxyHome, 0o700); err != nil {
		return nil, fmt.Errorf("create proxy home: %w", err)
	}

	cfg := &Config{
		MLAIHome:           paths.MLAIHome,
		ProxyHome:          paths.ProxyHome,
		ConfigFile:         paths.ConfigFile,
		ProjectsFile:       paths.ProjectsFile,
		TokensFile:         paths.TokensFile,
		DeviceTokenFile:    paths.DeviceTokenFile,
		PoolStateFile:      paths.PoolStateFile,
		PoolProjectsFile:   paths.PoolProjectsFile,
		PoolTokensFile:     paths.PoolTokensFile,
		ServerURL:          strings.TrimRight(envOr("MLAI_SERVER", DefaultServer), "/"),
		BudgetRefreshRatio: parseBudgetRatio(),
		UsageSyncInterval:  parseUsageSyncInterval(),
		extra:              make(map[string]json.RawMessage),
	}

	existed := false
	if raw, err := os.ReadFile(paths.ConfigFile); err == nil {
		existed = true
		var rawMap map[string]json.RawMessage
		if err := json.Unmarshal(raw, &rawMap); err == nil {
			cfg.extra = rawMap
		}
		_ = json.Unmarshal(raw, cfg)
		if info, err := os.Stat(paths.ConfigFile); err == nil {
			cfg.cfgMtime = info.ModTime()
		}
	}

	changed := false
	if cfg.APIKey == "" {
		cfg.APIKey = GenerateAPIKey()
		changed = true
	}
	if cfg.Host == "" {
		cfg.Host = "127.0.0.1"
		changed = true
	}
	if cfg.Port == 0 {
		cfg.Port = 8899
		changed = true
	}
	if cfg.DefaultModel == "" {
		cfg.DefaultModel = "pixis-opus"
		changed = true
	}
	if cfg.Folder == "" {
		home, _ := os.UserHomeDir()
		if home == "" {
			home = "."
		}
		cfg.Folder = home
		changed = true
	}
	if cfg.PoolStrategy == "" {
		cfg.PoolStrategy = envOr("MLAI_POOL_STRATEGY", "sticky")
	}
	if cfg.MaxConcurrentStreams <= 0 {
		if raw := strings.TrimSpace(os.Getenv("MLAI_MAX_CONCURRENCY")); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				cfg.MaxConcurrentStreams = n
			}
		}
	}

	if changed || !existed {
		if err := cfg.Save(); err != nil {
			return nil, err
		}
	}
	return cfg, nil
}

// Save writes config.json atomically with mode 0600, preserving unknown fields.
func (c *Config) Save() error {
	c.keyMu.Lock()
	defer c.keyMu.Unlock()

	if err := os.MkdirAll(c.ProxyHome, 0o700); err != nil {
		return err
	}
	out := make(map[string]any, len(c.extra)+8)
	for k, v := range c.extra {
		out[k] = v
	}
	out["api_key"] = c.APIKey
	out["host"] = c.Host
	out["port"] = c.Port
	out["default_model"] = c.DefaultModel
	out["folder"] = c.Folder
	if len(c.BindHosts) > 0 {
		out["bind_hosts"] = c.BindHosts
	}
	if len(c.Pool) > 0 {
		out["pool"] = c.Pool
	}
	if _, had := c.extra["pool_strategy"]; had || (c.PoolStrategy != "" && c.PoolStrategy != "sticky") {
		out["pool_strategy"] = c.PoolStrategy
	}
	if _, had := c.extra["max_concurrent_streams"]; had || c.MaxConcurrentStreams > 0 {
		out["max_concurrent_streams"] = c.MaxConcurrentStreams
	}

	data, err := json.MarshalIndent(out, "", " ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := WriteFileAtomic(c.ConfigFile, data, 0o600); err != nil {
		return err
	}
	if info, err := os.Stat(c.ConfigFile); err == nil {
		c.cfgMtime = info.ModTime()
	}
	return nil
}

// CurrentAPIKey returns the active proxy API key, hot-reloading from disk at most
// once per second (and only reading JSON if file mtime changed) so `mlai-proxy newkey`
// takes effect immediately without hammering disk on every request.
func (c *Config) CurrentAPIKey() string {
	now := time.Now()
	c.keyMu.RLock()
	key := c.APIKey
	needCheck := now.Sub(c.lastKeyCheck) >= time.Second
	c.keyMu.RUnlock()

	if !needCheck {
		return key
	}

	c.keyMu.Lock()
	defer c.keyMu.Unlock()
	if now.Sub(c.lastKeyCheck) < time.Second {
		return c.APIKey
	}
	c.lastKeyCheck = now

	info, err := os.Stat(c.ConfigFile)
	if err != nil {
		return c.APIKey
	}
	if info.ModTime().Equal(c.cfgMtime) {
		return c.APIKey
	}

	raw, err := os.ReadFile(c.ConfigFile)
	if err != nil {
		return c.APIKey
	}
	var partial struct {
		APIKey string `json:"api_key"`
	}
	if err := json.Unmarshal(raw, &partial); err == nil && partial.APIKey != "" {
		c.APIKey = partial.APIKey
		c.cfgMtime = info.ModTime()
	}
	return c.APIKey
}

func (c *Config) EnabledPool() []PoolAccount {
	out := make([]PoolAccount, 0, len(c.Pool))
	for _, a := range c.Pool {
		if a.IsEnabled() {
			out = append(out, a)
		}
	}
	return out
}

func (c *Config) HasPool() bool {
	return len(c.EnabledPool()) > 0
}

func (c *Config) EffectiveConcurrency() int {
	if c.MaxConcurrentStreams > 0 {
		return c.MaxConcurrentStreams
	}
	return DefaultConcurrency
}

func IsFreeModel(model string) bool {
	for _, m := range FreeModels {
		if m == model {
			return true
		}
	}
	return false
}

func IsValidModel(model string) bool {
	return IsFreeModel(model) || model == WireModel
}

func IsFrontierModel(model string) (string, bool) {
	label, ok := FrontierModels[model]
	return label, ok
}

// TokenKey matches Python's sha256(abspath(folder) + "|" + model)[:16].
func TokenKey(folder, model string) string {
	abs, err := filepath.Abs(folder)
	if err != nil {
		abs = folder
	}
	sum := sha256.Sum256([]byte(abs + "|" + model))
	return hex.EncodeToString(sum[:])[:16]
}

// HashToken matches Python's sha256(token)[:16].
func HashToken(tok string) string {
	sum := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(sum[:])[:16]
}

// DecodeTokenPayload extracts JSON payload from mlaid_<b64>.<sig> or mlrun_<b64>.<sig>.
func DecodeTokenPayload(tok string) map[string]any {
	out := make(map[string]any)
	body := tok
	if idx := strings.IndexByte(body, '.'); idx >= 0 {
		body = body[:idx]
	}
	if idx := strings.IndexByte(body, '_'); idx >= 0 {
		body = body[idx+1:]
	}
	body = strings.TrimRight(body, "=")
	if body == "" {
		return out
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

func TokenExp(tok string) float64 {
	payload := DecodeTokenPayload(tok)
	if v, ok := payload["exp"]; ok {
		switch n := v.(type) {
		case float64:
			return n / 1000.0
		case int64:
			return float64(n) / 1000.0
		}
	}
	return 0
}

func TokenBudget(tok string) int64 {
	payload := DecodeTokenPayload(tok)
	if v, ok := payload["budget"]; ok {
		switch n := v.(type) {
		case float64:
			return int64(n)
		case int64:
			return n
		}
	}
	return 0
}

// EnvDeviceToken reads single-account device token from MLAI_DEVICE_TOKEN or ~/.mlai/.device-token.
func (c *Config) EnvDeviceToken() (string, string) {
	if tok := strings.TrimSpace(os.Getenv("MLAI_DEVICE_TOKEN")); tok != "" {
		return tok, "env MLAI_DEVICE_TOKEN"
	}
	raw, err := os.ReadFile(c.DeviceTokenFile)
	if err != nil {
		return "", c.DeviceTokenFile
	}
	tok := strings.TrimSpace(string(raw))
	return tok, c.DeviceTokenFile
}

// WriteFileAtomic creates a unique temp file directly with target perm (e.g. 0600),
// writes data, syncs, and atomically replaces path — eliminating both temp collision
// and the brief 0644->0600 permission window.
func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmp := fmt.Sprintf("%s.tmp.%d.%s", path, os.Getpid(), hex.EncodeToString(rnd[:]))

	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	defer func() {
		if f != nil {
			_ = f.Close()
		}
		_ = os.Remove(tmp)
	}()

	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Chmod(perm); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		f = nil
		return err
	}
	f = nil

	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return nil
}
