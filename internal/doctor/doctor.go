package doctor

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/pool"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/upstream"
)

func CLIPath(mlaiHome string) string {
	if p, err := exec.LookPath("mlai"); err == nil {
		return p
	}
	cand := filepath.Join(mlaiHome, "bin", "mlai")
	if _, err := os.Stat(cand); err == nil {
		return cand
	}
	return ""
}

func Run(cfg *config.Config) int {
	ok := true
	fmt.Println("mlai-proxy doctor")
	fmt.Println(strings.Repeat("-", 64))

	fmt.Printf("  [ok] Runtime: mlai-proxy %s (%s %s/%s, %d CPUs)\n",
		config.Version, runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	if p := CLIPath(cfg.MLAIHome); p != "" {
		fmt.Printf("  [ok] mlai CLI: %s\n", p)
	} else {
		fmt.Println("  [!]  mlai CLI not found (optional; required only for login/update).")
		fmt.Println("       Install: curl -fsSL https://code.ml.ai/cli/install.sh | sh")
	}

	up := upstream.NewClient(cfg.ServerURL)
	defer up.CloseIdleConnections()

	st, err := store.NewReadOnly(cfg)
	if err != nil {
		fmt.Printf("  [!!] Failed to open state store: %v\n", err)
		return 1
	}
	defer st.Close()

	ctx := context.Background()

	if cfg.HasPool() {
		// Disable background ticker during doctor run without copying cfg mutex.
		origInterval := cfg.UsageSyncInterval
		cfg.UsageSyncInterval = 0
		mgr := pool.NewManager(cfg, st, up)
		cfg.UsageSyncInterval = origInterval
		defer mgr.Close()

		accounts := cfg.EnabledPool()
		fmt.Printf("  [ok] Pool mode: %d enabled account(s) (strategy=%s)\n", len(accounts), cfg.PoolStrategy)

		healthyAccounts := 0
		for _, acc := range accounts {
			aid := acc.Label()
			tok, err := mgr.DeviceToken(acc)
			if err != nil {
				fmt.Printf("  [!!] Account %s: %v\n", aid, err)
				continue
			}
			label, dev, expS, daysLeft, expired := formatDeviceTokenMeta(tok)
			if expired {
				fmt.Printf("  [!!] Account %s: token EXPIRED (%s)\n", aid, expS)
				continue
			}

			info, status, checkErr := up.AccountCheck(ctx, tok)
			if checkErr != nil {
				fmt.Printf("  [!!] Account %s: server rejected/unreachable (HTTP %d): %v\n", aid, status, checkErr)
				continue
			}

			can, why, _ := mgr.AccountCanMint(acc)
			accState := st.GetAccountState(aid)
			limit := accState.DailyLimit
			if limit <= 0 {
				limit = config.DailyStartLimit
			}
			mintStr := "yes"
			if !can {
				mintStr = why
			}

			healthyAccounts++
			fmt.Printf("  [ok] Account %-4s: %s (ws=%s) label=%s dev=%s exp=%s (%dd left)\n",
				aid, info.Email, info.Workspace, label, dev, expS, daysLeft)
			fmt.Printf("       starts=%d/%d mint=%s\n", accState.Starts, limit, mintStr)
		}
		if healthyAccounts == 0 {
			ok = false
			fmt.Println("  [!!] No healthy pool accounts available.")
		}
	} else {
		tok, src := cfg.EnvDeviceToken()
		if tok == "" {
			ok = false
			fmt.Printf("  [!!] Device token not found (%s).\n", src)
			fmt.Println("       Run: mlai login")
			fmt.Println("       Or set: export MLAI_DEVICE_TOKEN=mlaid_...")
		} else {
			label, dev, expS, daysLeft, expired := formatDeviceTokenMeta(tok)
			if expired {
				ok = false
				fmt.Printf("  [!!] Device token EXPIRED: %s (exp=%s)\n", src, expS)
			} else {
				fmt.Printf("  [ok] Device token: %s\n", src)
				fmt.Printf("       label=%s device=%s exp=%s (%d days left)\n", label, dev, expS, daysLeft)
			}

			info, status, checkErr := up.AccountCheck(ctx, tok)
			if checkErr != nil {
				ok = false
				fmt.Printf("  [!!] Server %s error (HTTP %d): %v\n", cfg.ServerURL, status, checkErr)
			} else {
				fmt.Printf("  [ok] Server %s — signed in as %s\n", cfg.ServerURL, info.Email)
				fmt.Printf("       workspace: %s\n", info.Workspace)
			}
		}
	}

	// Config summary
	fmt.Printf("  [ok] Proxy config: %s\n", cfg.ConfigFile)
	fmt.Printf("       base url : http://%s:%d/v1\n", cfg.Host, cfg.Port)
	if len(cfg.BindHosts) > 0 {
		fmt.Printf("       binds    : %s (port %d)\n", strings.Join(cfg.BindHosts, ", "), cfg.Port)
	}
	fmt.Printf("       api key  : %s (run 'mlai-proxy key' to print full key)\n", config.MaskAPIKey(cfg.APIKey))
	fmt.Printf("       default  : %s | max_concurrency=%d | budget_ratio=%.2f\n",
		cfg.DefaultModel, cfg.EffectiveConcurrency(), cfg.BudgetRefreshRatio)

	// Token cache summary
	allTokens := st.AllTokenEntries()
	now := float64(time.Now().Unix())
	valid := 0
	for _, list := range allTokens {
		for _, e := range list {
			if e.Exp-now > config.TokenMarginSeconds {
				valid++
			}
		}
	}
	tokFile := cfg.TokensFile
	if cfg.HasPool() {
		tokFile = cfg.PoolTokensFile
	}
	fmt.Printf("  [ok] Token cache: %d valid entries in %s\n", valid, tokFile)

	// Port check
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	conn, dialErr := net.DialTimeout("tcp", addr, time.Second)
	if dialErr != nil {
		fmt.Printf("  [ok] Port %d on %s is free (proxy not running)\n", cfg.Port, cfg.Host)
	} else {
		_ = conn.Close()
		fmt.Printf("  [ok] Port %d on %s is already listening (proxy running?)\n", cfg.Port, cfg.Host)
	}

	fmt.Println(strings.Repeat("-", 64))
	if ok {
		fmt.Println("READY.")
		return 0
	}
	fmt.Println("NOT READY — resolve the [!!] items above.")
	return 1
}

func formatDeviceTokenMeta(tok string) (label, dev, expStr string, daysLeft int, expired bool) {
	info := config.DecodeTokenPayload(tok)
	label = "-"
	if v, ok := info["label"].(string); ok && v != "" {
		label = v
	}
	dev = "-"
	if v, ok := info["deviceId"].(string); ok && v != "" {
		dev = v
	} else if v, ok := info["key"].(string); ok && v != "" {
		dev = v
	}
	if len(dev) > 8 {
		dev = dev[:8] + "…"
	}

	expStr = "?"
	if expSec := config.TokenExp(tok); expSec > 0 {
		t := time.Unix(int64(expSec), 0)
		expStr = t.Format("2006-01-02 15:04")
		d := (expSec - float64(time.Now().Unix())) / 86400.0
		daysLeft = int(d)
		if d <= 0 {
			expired = true
		}
	}
	return label, dev, expStr, daysLeft, expired
}
