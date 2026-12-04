# mlai-proxy-go

A high-performance, zero-dependency OpenAI-compatible API gateway written in Go for the ML AI Code platform.

`mlai-proxy-go` is a production-grade rewrite and architectural upgrade of the original Python `mlai-proxy`. It provides automatic short-lived run token management, multi-account pooling with transparent failover, proactive zero-stall token rotation, HTTP/2 connection multiplexing, and full drop-in state compatibility with existing deployments.

> **Disclaimer:** This is an unofficial, community-built gateway. It is not affiliated with, endorsed by, or supported by ML AI. It operates exclusively with your own account credentials and is provided as-is without warranty. You are solely responsible for complying with the platform's Terms of Service.

---

## Architecture Overview

```text
Clients (IDE / OpenAI SDK / NewApi / 9Router)
        │  Authorization: Bearer mlp_...  (static proxy API key)
        ▼
mlai-proxy (Go static binary — 127.0.0.1:8899 + optional Docker bridge bind)
        │  Persistent HTTP/2 pool + automatic run token rotation (mlrun_...)
        │  Multi-account pool (A, B, C, ...) with singleflight & failover
        ▼
https://code.ml.ai/api/model/v1/chat/completions
```

### Why Rewrite in Go?

Under sustained high-concurrency coding workloads (1,000–2,000+ requests/minute with large 50–250 KB prompts), the single-process Python implementation encounters severe latency degradation (20–30s TTFT), high memory growth, and lock contention.

| Dimension | Legacy Python Implementation | `mlai-proxy-go` (v2.0-go) |
|---|---|---|
| Concurrency Model | Single-core GIL, hundreds of OS threads | Native multi-core goroutines (~8–16 OS threads) |
| Upstream Transport | New `HTTPSConnection` + CA bundle reload per request | Shared `http.Transport` with HTTP/2 multiplexing & persistent TLS |
| Downstream Keep-Alive | Forces `Connection: close` on every SSE stream | Standard HTTP/1.1 Keep-Alive chunked streaming |
| Request Body Handling | Full JSON parse and re-dump on every request | Zero-copy fast path (`89 B/op`, 2 allocs on 180 KB prompts) |
| SSE Stream Processing | 2× JSON parse + 1× JSON dump per token chunk | Fast-path pass-through (`0 B/op`, ~173 ns/chunk) + coalesced flushes |
| State & Disk I/O | ~10 disk reads + global lock per request | In-memory cache (`sync.RWMutex`) + debounced atomic `0600` persistence |
| Token Refresh Locking | Global lock held during 30–90s network mint calls | Per-account/model `singleflight` (unrelated traffic never stalls) |
| Token Budget Rotation | Blocking refresh at 90% or reactive `402` retry | Background `sync_usage` (45s) + proactive pre-mint at ~85% (zero stall) |
| Client Disconnects | Upstream keeps generating and burning run budget | Immediate `context.Context` cancellation (`RST_STREAM`), no false cooldown |
| Shutdown Behavior | Abrupt termination of active streams | Graceful drain on `SIGTERM`/`SIGINT` (up to 20s) + state flush |

---

## Key Features

- **OpenAI-Compatible Endpoints**: Full streaming (SSE) and non-streaming `POST /v1/chat/completions`, `GET /v1/models`, `GET /v1/usage`, `GET /health`, and `GET /v1/pool/status`.
- **Multi-Account Pool & Failover**:
  - Supports arbitrary pools of accounts (`A`, `B`, `C`, ...) with isolated per-account project UUIDs (`pool_projects.json`).
  - Automatic daily `00:00 UTC` quota/start counter reset without restarting the process.
  - Configurable routing strategy: `sticky` (default, minimizes daily starts) or `spread` (balances concurrent in-flight streams across active accounts).
  - Atomic cooldown tracking that never shortens a longer (e.g., daily) cooldown with a shorter transient cooldown.
  - Automatic account re-enablement when a revoked `.device-token` file is replaced.
  - First-chunk commit for SSE streams: upstream errors before the first chunk fail over transparently without exposing errors to clients.
  - Last-resort fallback: if all accounts are blocked from minting, remaining unexpired cached tokens are still used on a best-effort basis before returning `429 pool_exhausted`.
- **Anti-Mint-Storm & Zero-Stall Rotation**:
  - Per-account/model `singleflight` guarantees concurrent misses or `402 billing_limit` events trigger exactly one upstream mint.
  - Periodic background usage synchronization (`MLAI_USAGE_SYNC_INTERVAL`, default `45s`) prevents counter drift.
  - Proactive background pre-minting (~85% of budget or <15 min TTL) swaps in a fresh run token atomically with zero request latency spike.
- **Operational Reliability**:
  - Constant-time API key validation with 1-second mtime-based hot reload (`mlai-proxy newkey` applies immediately without restart).
  - Bounded concurrency semaphore with graceful backpressure (`max_concurrent_streams`).
  - Supports both `Content-Length` and `Transfer-Encoding: chunked` request bodies.
  - Multi-interface binding (`bind_hosts`) for direct Docker bridge communication without `socat`.
  - Built-in diagnostics (`mlai-proxy doctor`) and live telemetry (`mlai-proxy status`).

---

## Requirements

- **Build**: Go 1.22 or newer (zero external dependencies; standard library only).
- **Runtime**: Linux (`amd64` / `arm64`) — single static binary, no runtime dependencies.
- **Credentials**: One or more ML AI Code `.device-token` files obtained via `mlai login`.

---

## Installation (Build from Source)

```bash
git clone https://github.com/zenrdy-wq/mlai-proxy-go.git
cd mlai-proxy-go
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/mlai-proxy ./cmd/mlai-proxy
install -m 0755 bin/mlai-proxy /usr/local/bin/mlai-proxy
```

Verify the binary:

```bash
mlai-proxy version
mlai-proxy doctor
```

---

## Fresh VPS Setup & Disaster Recovery Guide

This section outlines the fastest end-to-end procedure to provision a new VPS or recover from a host failure.

### 1. Install Go (if not present)

```bash
curl -fsSL https://go.dev/dl/go1.27.4.linux-amd64.tar.gz -o /tmp/go.tar.gz
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf /tmp/go.tar.gz
rm -f /tmp/go.tar.gz
sudo ln -sf /usr/local/go/bin/go /usr/local/bin/go
go version
```

### 2. Clone and Build `mlai-proxy`

```bash
git clone https://github.com/zenrdy-wq/mlai-proxy-go.git /opt/mlai-proxy-go
cd /opt/mlai-proxy-go
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/mlai-proxy ./cmd/mlai-proxy
install -m 0755 bin/mlai-proxy /usr/local/bin/mlai-proxy
```

### 3. Restore or Provision Account Credentials

#### Option A — Migrate from an Existing VPS (Fastest Recovery)

Copy the proxy state directory and pool device tokens with strict permissions preserved:

```bash
# On the new VPS
mkdir -p ~/.mlai-proxy ~/mlai-pool && chmod 700 ~/.mlai-proxy ~/mlai-pool

# Copy from backup or old host
scp old-vps:~/.mlai-proxy/config.json ~/.mlai-proxy/config.json
scp -r old-vps:~/mlai-pool/* ~/mlai-pool/

# Enforce strict permissions
chmod 600 ~/.mlai-proxy/config.json
find ~/mlai-pool -type d -exec chmod 700 {} +
find ~/mlai-pool -type f -exec chmod 600 {} +
```

> **Note:** Check `bind_hosts` inside `~/.mlai-proxy/config.json` if the Docker bridge gateway IP changed on the new host (`docker network inspect <network> | grep Gateway`).

#### Option B — Fresh Multi-Account Login on a New VPS

Install the `mlai` CLI (only required for logging in to obtain `.device-token` files):

```bash
curl -fsSL https://code.ml.ai/cli/install.sh | sh
```

Create isolated directories per pool account and authenticate each account:

```bash
for ACC in A B C; do
  mkdir -p "$HOME/mlai-pool/$ACC" && chmod 700 "$HOME/mlai-pool/$ACC"
  MLAI_HOME="$HOME/mlai-pool/$ACC" MLAI_NO_BROWSER=1 "$HOME/.mlai/bin/mlai" login
done
```

> **Warning:** Never run `mlai logout` on an account currently registered in the pool — logging out revokes both the device token and active run tokens on the server.

Copy the example configuration and adjust paths/bind addresses as needed:

```bash
mkdir -p ~/.mlai-proxy && chmod 700 ~/.mlai-proxy
cp /opt/mlai-proxy-go/config.example.json ~/.mlai-proxy/config.json
chmod 600 ~/.mlai-proxy/config.json
```

On first execution (`mlai-proxy doctor` or `mlai-proxy run`), an `api_key` (`mlp_...`) is automatically generated and persisted to `~/.mlai-proxy/config.json`.

### 4. Validate Prerequisites

```bash
mlai-proxy doctor
```

Confirm all pool accounts report `[ok]` and the final status is `READY.`.

### 5. Start as a Managed Service

#### Option A — Using `pm2`

```bash
pm2 start /usr/local/bin/mlai-proxy \
  --name mlai-proxy \
  --interpreter none \
  -- run --host 127.0.0.1 --port 8899
pm2 save
pm2 startup
```

#### Option B — Using `systemd`

```bash
sudo cp /opt/mlai-proxy-go/deploy/mlai-proxy.service /etc/systemd/system/mlai-proxy.service
sudo systemctl daemon-reload
sudo systemctl enable --now mlai-proxy
sudo systemctl status mlai-proxy
```

### 6. Verify Health & Live Telemetry

```bash
curl -fsS http://127.0.0.1:8899/health && echo ""
mlai-proxy status
mlai-proxy key   # Retrieve static API key for client configuration
```

---

## Configuration Reference

Configuration is stored at `~/.mlai-proxy/config.json` (mode `0600`). See [`config.example.json`](config.example.json) for a complete template.

| Key | Default | Description |
|---|---|---|
| `api_key` | auto-generated | Static Bearer / `x-api-key` token required from clients (`mlp_...`) |
| `host` | `127.0.0.1` | Primary listen host |
| `port` | `8899` | Listen port |
| `bind_hosts` | `[host]` | Explicit list of listen interfaces (e.g., `["127.0.0.1", "172.18.0.1"]`) |
| `default_model` | `pixis-opus` | Plan model used when `model` is omitted or set to `mlai-code` |
| `folder` | `~` | Project path bound to upstream run sessions |
| `pool` | `[]` | Array of `{id, token_file, enabled}` account entries; empty uses legacy single-account mode |
| `pool_strategy` | `sticky` | Account selection mode: `sticky` (minimize starts) or `spread` (least in-flight across active cached accounts) |
| `max_concurrent_streams` | `256` | Maximum concurrent upstream requests before bounded backpressure (`429 server_busy`) |

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `MLAI_HOME` | `~/.mlai` | Directory containing `.device-token` (legacy single-account mode) |
| `MLAI_PROXY_HOME` | `~/.mlai-proxy` | Directory for config and persisted state JSON files |
| `MLAI_DEVICE_TOKEN` | — | Inline device token override (legacy single-account mode only) |
| `MLAI_BUDGET_REFRESH_RATIO` | `0.9` | Hard run-budget threshold (`0.0001`–`1.0`). Proactive pre-mint runs at ~94% of this ratio; set `1.0` to disable proactive refreshes |
| `MLAI_USAGE_SYNC_INTERVAL` | `45s` | Background interval for syncing active run usage (`0` to disable) |
| `MLAI_POOL_STRATEGY` | `sticky` | Fallback pool strategy when not set in `config.json` (`sticky` or `spread`) |
| `MLAI_MAX_CONCURRENCY` | `256` | Fallback concurrency cap when not set in `config.json` |

### State Files (`~/.mlai-proxy/`, mode `0600`)

| File | Purpose |
|---|---|
| `config.json` | Proxy configuration, API key, bind addresses, and pool registry |
| `pool_state.json` | Per-account daily starts, cooldowns, disabled flags, and last status timestamps |
| `pool_tokens.json` | Cached upstream run tokens keyed by account and `sha256(folder\|model)[:16]` |
| `pool_projects.json` | Per-account project UUIDs keyed by folder (prevents `403 workspace_other_owner`) |

All JSON schemas are 100% compatible with the legacy Python proxy, enabling seamless migration or rollback without losing cached tokens or daily state.

---

## Docker / NewApi / 9Router Integration

When upstream clients run inside Docker containers (such as `new-api` or `9router`):

1. Identify the Docker bridge gateway IP:
   ```bash
   docker network inspect <your-docker-network> --format '{{range .IPAM.Config}}{{.Gateway}}{{end}}'
   ```
2. Add that gateway IP to `bind_hosts` in `~/.mlai-proxy/config.json`:
   ```json
   "bind_hosts": ["127.0.0.1", "172.18.0.1"]
   ```
3. Configure the OpenAI-Compatible channel in your client:
   - **Base URL**: `http://172.18.0.1:8899/v1`
   - **API Key**: output of `mlai-proxy key`
   - **Model**: `mlai-code` (or `pixis-opus`, `pixis`, `pixis-sol`, `ml-ai-forge`)

> **Important:** Do not set `default_model` to `mlai-code` in `config.json`. `mlai-code` is a wire alias resolved to `default_model` (e.g., `pixis-opus`) during run minting.

---

## API Reference

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health` | No | Service liveness, version, default model, available models |
| `GET` | `/v1/models` | Yes | OpenAI-compatible model listing |
| `GET` | `/v1/usage?model=<id>` | Yes | Live upstream run budget, usage, remaining tokens, and expiry |
| `GET` | `/v1/pool/status` | Yes | Real-time pool telemetry: per-account starts/cooldown/in-flight/tokens, active streams, TTFT p50/p95 |
| `POST` | `/v1/chat/completions` | Yes | Chat completions (streaming SSE & non-streaming JSON, tools, reasoning) |

Authentication headers accepted: `Authorization: Bearer mlp_...` or `x-api-key: mlp_...`.

---

## CLI Reference

```text
mlai-proxy [command] [options]

Commands:
  run        Start the proxy server (default)
  doctor     Verify all pool accounts, tokens, connectivity, and config (read-only)
  status     Fetch formatted JSON telemetry from the running proxy (/v1/pool/status)
  config     Print a ready-to-use OpenAI-compatible JSON configuration
  key        Print the full proxy API key
  newkey     Generate and save a new proxy API key (applied within 1s, no restart)
  models     List available free and frontier models
  url        Print the proxy base URL
  version    Print build and Go runtime information

Options (accepted before or after the command):
  --host <address>          Listen address override
  --port <port>             Listen port override
  --model <id>              Update and persist default model
  --folder <path>           Update and persist project folder
  --strategy <mode>         Override pool strategy (sticky | spread)
  --max-concurrency <N>     Override max concurrent upstream requests
```

---

## Error Classification & Failover Policy

| Upstream Status / Code | Proxy Behavior |
|---|---|
| `400`, `404`, `411`, `413`, `415`, `422`, `431` | Definitive client error — forwarded immediately without modifying pool state |
| `402 frontier_credits_required` | Client error — forwarded immediately |
| `402 billing_limit` | Marks active run token exhausted, mints fresh run (singleflight), retries once |
| `401 run_token_invalid` | Deduplicated force mint (`failed_token`), retries once |
| `401 device_revoked` / `device_auth_invalid` | Disables account and fails over (auto re-enables when `.device-token` file changes) |
| `429 daily_run_limit` | Marks daily starts exhausted, sets atomic daily cooldown until `00:00 UTC`, fails over |
| `429` (non-daily rate limit) | Applies 30s short cooldown and fails over (does not mint) |
| `403 workspace_other_owner` | Clears stale account project UUID and retries mint once automatically |
| `5xx` / timeout / TLS / network error / empty first chunk | Short cooldown (30–60s) and fails over transparently |
| Client disconnect / timeout | Cancels upstream request immediately; healthy account is **never** penalized |
| All accounts unavailable | Returns `429 pool_exhausted` with per-account diagnostic reasons |

---

## Security Notes

- Bind only to loopback (`127.0.0.1`) and private container bridge interfaces (`172.18.0.1`). Avoid exposing port `8899` directly on `0.0.0.0` without a firewall or TLS reverse proxy.
- All configuration and state files are written atomically using unique temporary files created directly with mode `0600` (no `0644 -> 0600` permission race window).
- Startup logs and `mlai-proxy doctor` mask the proxy API key by default.
- Rotate the proxy API key anytime without downtime via `mlai-proxy newkey`.

---

## Development, Testing & Benchmarks

Run the full test suite and microbenchmarks:

```bash
go vet ./...
go test -v -count=1 ./...
go test -bench=. -benchmem ./internal/proxy/...
```

Measured microbenchmarks on a 4-vCPU AMD EPYC host:

```text
BenchmarkParseChatRequestLargeBody-4          253094 ns/op      89 B/op    2 allocs/op  (~180 KB JSON payload)
BenchmarkProcessSSEPayloadFastPath-4           173.0 ns/op       0 B/op    0 allocs/op  (~5.7M chunks/sec)
BenchmarkProcessSSEPayloadRewriteAndUsage-4     5667 ns/op    1082 B/op   26 allocs/op
```

---

## License

Released under the [MIT License](LICENSE).
