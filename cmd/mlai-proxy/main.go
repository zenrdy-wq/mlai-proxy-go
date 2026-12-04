package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zenrdy-wq/mlai-proxy-go/internal/config"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/doctor"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/pool"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/proxy"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/store"
	"github.com/zenrdy-wq/mlai-proxy-go/internal/upstream"
)

type cliArgs struct {
	command        string
	host           string
	port           int
	model          string
	folder         string
	strategy       string
	maxConcurrency int
}

type timeLogWriter struct{}

func (timeLogWriter) Write(p []byte) (int, error) {
	msg := strings.TrimRight(string(p), "\r\n")
	line := fmt.Sprintf("[%s] %s\n", time.Now().Format("15:04:05"), msg)
	_, err := io.WriteString(os.Stderr, line)
	return len(p), err
}

func printHelp() {
	fmt.Printf(`mlai-proxy %s — High-performance Go OpenAI-compatible proxy for ML AI Code.

Usage:
  mlai-proxy [command] [options]

Commands:
  run        Start the proxy server (default)
  doctor     Check prerequisites, pool accounts, and connectivity
  status     Show live pool & metrics status (queries running proxy)
  config     Print a ready-to-use JSON client configuration
  key        Print the full proxy API key
  newkey     Generate and save a new proxy API key (applied within 1s, no restart)
  models     List available and frontier models
  url        Print the proxy base URL
  version    Print version info

Options:
  --host <address>          Listen address (default from config: 127.0.0.1)
  --port <port>             Listen port (default from config: 8899)
  --model <id>              Default model (default: pixis-opus)
  --folder <path>           Project folder for run binding (default: ~)
  --strategy <mode>         Pool strategy: sticky | spread (default: sticky)
  --max-concurrency <N>     Max concurrent chat requests (default: 256)
  -h, --help                Show this help message
`, config.Version)
}

// parseArgs supports flags before OR after the subcommand (matching Python argparse),
// e.g. both `mlai-proxy run --host 127.0.0.1 --port 8899` and `mlai-proxy --port 9000`.
func parseArgs(argv []string) (*cliArgs, error) {
	out := &cliArgs{command: "run"}
	cmdSet := false

	for i := 0; i < len(argv); i++ {
		arg := argv[i]
		if arg == "-h" || arg == "--help" {
			printHelp()
			os.Exit(0)
		}

		if strings.HasPrefix(arg, "--") {
			name := arg
			val := ""
			hasEq := false
			if idx := strings.IndexByte(arg, '='); idx >= 0 {
				name = arg[:idx]
				val = arg[idx+1:]
				hasEq = true
			}
			needVal := func() (string, error) {
				if hasEq {
					return val, nil
				}
				if i+1 >= len(argv) {
					return "", fmt.Errorf("option %s requires a value", name)
				}
				i++
				return argv[i], nil
			}

			switch name {
			case "--host":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				out.host = v
			case "--port":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				n, err := strconv.Atoi(v)
				if err != nil || n <= 0 || n > 65535 {
					return nil, fmt.Errorf("invalid --port value: %q", v)
				}
				out.port = n
			case "--model":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				out.model = v
			case "--folder":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				out.folder = v
			case "--strategy":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				if v != "sticky" && v != "spread" {
					return nil, fmt.Errorf("invalid --strategy %q (expected sticky or spread)", v)
				}
				out.strategy = v
			case "--max-concurrency":
				v, err := needVal()
				if err != nil {
					return nil, err
				}
				n, err := strconv.Atoi(v)
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("invalid --max-concurrency value: %q", v)
				}
				out.maxConcurrency = n
			default:
				return nil, fmt.Errorf("unknown option: %s", name)
			}
			continue
		}

		if !cmdSet {
			switch arg {
			case "run", "config", "key", "newkey", "models", "url", "doctor", "status", "version":
				out.command = arg
				cmdSet = true
			default:
				return nil, fmt.Errorf("unknown command: %s (run --help for usage)", arg)
			}
		} else {
			return nil, fmt.Errorf("unexpected argument: %s", arg)
		}
	}
	return out, nil
}

func runStatus(cfg *config.Config, args *cliArgs) int {
	host := cfg.Host
	if args.host != "" {
		host = args.host
	}
	port := cfg.Port
	if args.port > 0 {
		port = args.port
	}

	url := fmt.Sprintf("http://%s:%d/v1/pool/status", host, port)
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Cannot reach running Go proxy at %s: %v\n", url, err)
		return 1
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		fmt.Fprintf(os.Stderr, "HTTP %d: %s\n", resp.StatusCode, string(body))
		return 1
	}

	var pretty any
	if json.Unmarshal(body, &pretty) == nil {
		b, _ := json.MarshalIndent(pretty, "", "  ")
		fmt.Println(string(b))
	} else {
		fmt.Println(string(body))
	}
	return 0
}

func runServer(cfg *config.Config, args *cliArgs) int {
	log.SetFlags(0)
	log.SetOutput(timeLogWriter{})

	host := cfg.Host
	if args.host != "" {
		host = args.host
	}
	port := cfg.Port
	if args.port > 0 {
		port = args.port
	}

	configChanged := false
	if args.model != "" {
		cfg.DefaultModel = args.model
		configChanged = true
	}
	if args.folder != "" {
		if abs, err := filepath.Abs(args.folder); err == nil {
			cfg.Folder = abs
		} else {
			cfg.Folder = args.folder
		}
		configChanged = true
	}
	if configChanged {
		if err := cfg.Save(); err != nil {
			log.Printf("WARNING: failed to save config: %v", err)
		}
	}
	if args.strategy != "" {
		cfg.PoolStrategy = args.strategy
	}
	if args.maxConcurrency > 0 {
		cfg.MaxConcurrentStreams = args.maxConcurrency
	}

	if !config.IsFreeModel(cfg.DefaultModel) {
		log.Printf("WARNING: default model '%s' is not a free model. Use --model to change it.", cfg.DefaultModel)
	}

	st, err := store.New(cfg)
	if err != nil {
		log.Printf("FATAL: failed to initialize state store: %v", err)
		return 1
	}
	defer st.Close()

	up := upstream.NewClient(cfg.ServerURL)
	defer up.CloseIdleConnections()

	poolMgr := pool.NewManager(cfg, st, up)
	defer poolMgr.Close()

	srv := proxy.NewServer(cfg, poolMgr, up)

	// Determine bind hosts: matches Python behavior (cfg.BindHosts if set, else [host]).
	bindHosts := make([]string, 0, len(cfg.BindHosts)+1)
	seen := make(map[string]struct{})
	sourceBinds := cfg.BindHosts
	if len(sourceBinds) == 0 {
		sourceBinds = []string{host}
	}
	for _, bh := range sourceBinds {
		if _, ok := seen[bh]; !ok {
			seen[bh] = struct{}{}
			bindHosts = append(bindHosts, bh)
		}
	}

	// Startup diagnostics (API key masked for log safety!).
	cli := doctor.CLIPath(cfg.MLAIHome)
	if cli == "" {
		cli = "not found (optional)"
	}
	log.Printf("mlai CLI : %s", cli)
	log.Printf("Runtime  : mlai-proxy %s (%s, GOMAXPROCS=%d)", config.Version, runtime.Version(), runtime.GOMAXPROCS(0))

	if cfg.HasPool() {
		accounts := cfg.EnabledPool()
		log.Printf("Pool     : %d account(s) | strategy=%s | max_concurrency=%d | sync_interval=%s",
			len(accounts), cfg.PoolStrategy, cfg.EffectiveConcurrency(), cfg.UsageSyncInterval)
		for _, acc := range accounts {
			aid := acc.Label()
			tok, err := poolMgr.DeviceToken(acc)
			if err != nil {
				log.Printf("  %-8s token=ERROR (%v)", aid, err)
				continue
			}
			expS := "?"
			if expSec := config.TokenExp(tok); expSec > 0 {
				expS = time.Unix(int64(expSec), 0).Format("2006-01-02 15:04")
			}
			can, why, _ := poolMgr.AccountCanMint(acc)
			accSt := st.GetAccountState(aid)
			limit := accSt.DailyLimit
			if limit <= 0 {
				limit = config.DailyStartLimit
			}
			mintStatus := "yes"
			if !can {
				mintStatus = why
			}
			log.Printf("  %-8s token=ok exp=%s starts=%d/%d mint=%s", aid, expS, accSt.Starts, limit, mintStatus)
		}
	} else {
		tok, src := cfg.EnvDeviceToken()
		if tok == "" {
			log.Printf("DEVICE TOKEN : missing (%s). Run: mlai login", src)
		} else {
			expS := "?"
			if expSec := config.TokenExp(tok); expSec > 0 {
				expS = time.Unix(int64(expSec), 0).Format("2006-01-02 15:04")
			}
			log.Printf("Device token : ok (%s, exp %s)", src, expS)
		}
	}

	log.Printf("mlai-proxy %s listening on http://%s:%d (binds: %s)",
		config.Version, host, port, strings.Join(bindHosts, ", "))
	log.Printf("Base URL : http://%s:%d/v1", host, port)
	log.Printf("API key  : %s (use 'mlai-proxy key' to print full key)", config.MaskAPIKey(cfg.APIKey))
	log.Printf("Model    : %s (default) | %s", cfg.DefaultModel, strings.Join(config.FreeModels, ", "))
	log.Printf("Folder   : %s", cfg.Folder)
	log.Printf("Budget   : hard refresh=%.0f%% | proactive pre-mint=~%.0f%%",
		cfg.BudgetRefreshRatio*100, cfg.BudgetRefreshRatio*94)

	// Signal handler for zero-drop graceful shutdown (pm2 restart / SIGTERM / Ctrl+C).
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.ListenAndServe(bindHosts, port)
	}()

	select {
	case err := <-serveErrCh:
		if err != nil {
			log.Printf("FATAL: %v", err)
			return 1
		}
		return 0
	case sig := <-sigCh:
		log.Printf("received %s — draining active streams (up to 20s)...", sig)
		shutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			log.Printf("shutdown drain warning: %v", err)
		}
		<-serveErrCh
		log.Printf("stopped cleanly")
		return 0
	}
}

func main() {
	args, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	if args.command == "version" {
		fmt.Printf("mlai-proxy %s (%s %s/%s)\n", config.Version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	switch args.command {
	case "key":
		fmt.Println(cfg.APIKey)
	case "url":
		fmt.Printf("http://%s:%d/v1\n", cfg.Host, cfg.Port)
	case "newkey":
		cfg.APIKey = config.GenerateAPIKey()
		if err := cfg.Save(); err != nil {
			fmt.Fprintf(os.Stderr, "failed to save new key: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(cfg.APIKey)
	case "models":
		fmt.Println("free:")
		for _, m := range config.FreeModels {
			suffix := ""
			if m == cfg.DefaultModel {
				suffix = "  (default)"
			}
			fmt.Printf("  %s%s\n", m, suffix)
		}
		fmt.Println("frontier (requires credits):")
		for m, label := range config.FrontierModels {
			fmt.Printf("  %-20s %s\n", m, label)
		}
	case "config":
		out := map[string]any{
			"provider": "openai-compatible",
			"base_url": fmt.Sprintf("http://%s:%d/v1", cfg.Host, cfg.Port),
			"api_key":  cfg.APIKey,
			"model":    cfg.DefaultModel,
			"models":   config.FreeModels,
		}
		b, _ := json.MarshalIndent(out, "", " ")
		fmt.Println(string(b))
	case "doctor":
		os.Exit(doctor.Run(cfg))
	case "status":
		os.Exit(runStatus(cfg, args))
	case "run":
		os.Exit(runServer(cfg, args))
	}
}
