# Surveil - Global Multi-Market Anomaly Monitoring Architecture and Implementation Specification

This document records the original design specification. See `README.md` and `configs/config.example.yaml` for the implemented runtime contract and approved scope adjustments.

## 1. Project Overview

`surveil` (`module surveil`, Go `1.27`) is a single-process, event-driven global anomaly monitor that is **fully runnable on free services**. It covers cryptocurrencies, US stocks, China A-shares, and Solana meme tokens. After a rule matches and on-demand risk checks and metrics complete, it sends low-noise Telegram Bot alerts.

---

## 2. Mandatory Engineering Constraints

1. **Free services only**:
   - All market data, on-chain parsing, risk APIs, and deployment options must use official free tiers or public unauthenticated endpoints. Do not depend on paid market-data packages, paid middleware, or prepaid metered APIs. In particular, disable PumpPortal's funded-wallet `subscribeTokenTrade` and `subscribeAccountTrade` methods.
2. **Prefer outbound persistent connections, with practical alternatives**:
   - Use outbound WebSockets wherever free access exists: Binance, Finnhub/Alpaca, PumpPortal, and standard Helius Solana WS. Local and container deployments must not require a public IP or tunnel. Helius webhooks are optional when a public domain or tunnel is available.
   - For A-shares, where personal free streaming is unavailable, use **batched snapshots with jitter**, strictly within trading sessions, including auctions and exchange holiday handling. Sleep until the next session while closed.
3. **Upfront deduplication, asynchronous enrichment, and partial degradation**:
   - Keep the rule-engine hot path **in memory, with zero network I/O**.
   - Expensive or rate-limited REST calls, including Binance OI/funding, Helius Enhanced Transaction parsing, DexScreener, and RugCheck, were originally specified to run only after cooldown and singleflight, in independent per-symbol workers, never through scheduled full-market scans. The implemented Helius ingestion/parsing boundary is described in the README.
   - **Partial degradation**: on timeout, HTTP 429, or an unindexed new token (404 or an empty result), **preserve the original alert and omit only unavailable derived fields**. Enrichment failure must not discard the entire event. Block an alert only when a response explicitly establishes a configured high-risk condition, such as retained mint/freeze authority.
4. **Low noise and self-healing**:
   - Provide upfront cooldowns, startup/reconnect warmup, exponential WebSocket reconnect backoff, transport watchdogs, Telegram token buckets, and alert-storm summaries.
5. **Go engineering**:
   - Use Go `1.27`, prefer the standard library (`net/http`, `log/slog`, `context`, `sync`, `sync/atomic`, `testing`), and minimize third-party dependencies.
   - Bind every long-running goroutine to `context.Context` and join it deterministically with `sync.WaitGroup` or `errgroup`; do not leak goroutines.
   - Implement the current contract directly. Avoid redundant defensive wrappers and placeholder compatibility layers for systems that are not integrated, such as future brokerage gateways. `Adapter` is the extension boundary.
   - Support standard proxy environment variables and **per-source `proxy_url` overrides**, so overseas sources can use a proxy while A-share sources use `direct` in the same process.

---

## 3. Technology Stack and Minimal Dependencies

Use a modular, asynchronous, single-process architecture without Gin, GORM, Redis, Kafka, or similar infrastructure:

| Area | Choice | Purpose |
| :--- | :--- | :--- |
| Language/runtime | Go `1.27` | Concurrency, low memory usage, and a single statically compiled binary |
| WebSocket client | `github.com/coder/websocket` | Context-aware connections, concurrent writes, and Ping/Pong support |
| Configuration | `gopkg.in/yaml.v3` | Watchlists, rule thresholds, and holiday tables in `config.yaml` |
| Concurrency helpers | `golang.org/x/sync` | `errgroup` lifecycle management and per-symbol `singleflight` |
| Character decoding | `golang.org/x/text` | GBK decoding for Tencent A-share snapshots |
| HTTP/logging/testing | Standard `net/http`, `log/slog`, `testing`, `net/http/httptest` | Webhooks, health endpoints, structured logs, and deterministic replay tests |

---

## 4. One-Way Asynchronous Pipeline

Keep data and control flow unidirectional to prevent synchronous HTTP from blocking rule evaluation and to avoid watchdog/reconnect ownership races:

```text
[Adapters]
   |-- quoteCh: bounded high-frequency quotes; overflow accounting --|
   |-- criticalCh: bounded discrete events; no silent drops ---------|
                                                                   v
                                                     [In-memory Rule Engine]
                                                                   | RawSignal
                                                                   v
                                                     [Cooldown and Dedup]
                                                                   v
                                         [Enricher: singleflight, TTL, REST]
                                                                   | Alert
                                                                   v
                                         [Notifier: limits, summaries, retries]
                                                                   v
                                                           Telegram Bot API

[Read-only Watchdog] -> AdapterHealth + TradingCalendar -> connCancel / system alerts
```

### 4.1 Domain Models (`internal/model`)

Use `float64` for monitoring calculations rather than a heavyweight arbitrary-precision library. Avoid `map[string]any` in high-frequency events to reduce GC pressure:

```go
type Market string // "crypto" | "us_stock" | "a_share" | "solana"

// VolumeKind distinguishes source accounting semantics.
type VolumeKind uint8
const (
    VolumeDeltaQuote      VolumeKind = iota // Incremental quote turnover, summed directly
    VolumeCumDayQuote                       // Daily cumulative turnover, differenced and reset daily
    VolumeRolling24hQuote                   // Rolling 24h turnover, not an exact short-window increment
)

type EventType uint8
const (
    EventQuote EventType = iota
    EventSmartMoneyBuy
    EventLaunchpadMigration
)

type MarketEvent struct {
    Market      Market
    Symbol      string       // BTCUSDT, NVDA, sh600519, or a Solana mint
    Price       float64
    QuoteVolume float64      // Turnover in the quote currency: USDT, USD, or CNY
    VolumeKind  VolumeKind
    EventTime   time.Time
    RecvTime    time.Time
    Type        EventType
    OnChain     *OnChainMeta // Nil for ordinary quotes; allocated only for on-chain events
}

type OnChainMeta struct {
    TxSignature string
    Wallet      string // Matched smart-money wallet
    AmountUSD   float64
    Launchpad   string // For example, "pumpfun"
}
```

### 4.2 Source Adapters (`internal/adapter`)

The original adapter boundary:

```go
type EventSink struct {
    Quotes   chan<- model.MarketEvent
    Critical chan<- model.MarketEvent
}

type AdapterHealth struct {
    Connected       bool
    LastTransportAt time.Time // WS Pong, heartbeat, or liquid anchor-symbol activity
    LastEventAt     time.Time // Most recent business event
    ReconnectCount  uint64
}

type Adapter interface {
    Name() string
    Market() model.Market
    Run(ctx context.Context, sink EventSink, resetCh <-chan struct{}) error
    Health() AdapterHealth
}
```

Constraints:
- **One-way reconnect control**: each adapter owns its connection context. Read/write failures, Ping timeout, protocol lifetime limits, planned Binance rotation at 23h50m, or a watchdog `resetCh` signal cancel that connection and enter capped exponential backoff with jitter.
- **Nonblocking receive loops**: WebSocket readers only decode and perform nonblocking or short-timeout delivery. Do not perform HTTP requests or wait on heavy locks in a receive loop.

### 4.3 Two Event Channels Instead of an Event Bus

Use two bounded Go channels rather than multilevel queues or custom linked-list abstractions:
- **`quoteCh`**: high-frequency quotes, with a buffer such as `4096`. On overflow, drop without blocking and atomically increment `dropped_quotes`. Later snapshots repair current prices; lost incremental volume requires invalidation rather than reconstruction.
- **`criticalCh`**: smart-money buys, launchpad migrations, and critical health events, with a separate buffer such as `512`. Quote bursts cannot consume this capacity. Overflow must produce explicit error accounting and a backpressure alert, never a silent drop.

### 4.4 In-Memory Bucketed Rule Engine (`internal/engine`)

- **Fixed time-bucket ring**: maintain fixed-granularity OHLC and incremental-turnover buckets per `(Market, Symbol)`, such as five-second buckets covering fifteen minutes. Memory is `O(symbols * fixed bucket count)`, rather than retaining unbounded tick slices.
- **Warmup**: after startup or reconnection, accumulate a valid continuous baseline spanning the rule's minimum history before evaluating price-change or volume rules. Do not stitch old pre-disconnect prices onto new quotes.
- **Three rule families**:
  1. **General instruments**: upper/lower threshold crossings, `1m`/`5m`/`15m` price changes, and absolute/relative turnover spikes.
  2. **Exchange-listed meme activity**: lightweight market-wide price screening, liquidity filtering, and watchlist turnover confirmation, followed by OI/funding enrichment.
  3. **On-chain meme funnel**: count distinct buying wallets per mint within a window, or detect migration; then perform on-demand safety and liquidity checks.
- **Lock-free configuration reload**: compile immutable `RulesSnapshot` values and publish them through `atomic.Pointer[RulesSnapshot]` on `SIGHUP`, with lock-free reads during evaluation.

### 4.5 Cooldown and Read-Only Watchdog (`internal/guard`)

1. **Upfront cooldown**:
   - Apply it after `RawSignal` generation and **before** enrichment.
   - Track expiration per `(Market, Symbol, RuleID)`. Reject repeated matches during a configurable period such as `600s`, preventing both notification spam and redundant external calls.
   - Periodically remove expired keys to bound long-running memory usage.
2. **Session-aware watchdog**:
   - Use `calendar` to skip outage checks during closures, lunch breaks, and exchange holidays.
   - Distinguish stale transport from an illiquid symbol with no trades. Prefer `LastTransportAt`, based on WS Pong/heartbeats or liquid anchors such as `BTCUSDT` and `SPY`.
   - On confirmed transport timeout, send one nonblocking reset signal and a cooldown-controlled system alert. The watchdog does not manipulate connection handles.

### 4.6 On-Demand Enrichment (`internal/enrich`)

- Use a fixed pool, such as `4-8` workers, and `context.WithTimeout` of `3-5s` per external request.
- Merge concurrent requests for the same instrument with `singleflight.Group` and a short `15-30s` TTL cache, while retaining separate rule alerts.
- **Futures**: query Binance `/fapi/v1/openInterest` and `/fapi/v1/premiumIndex`. Preserve the price/volume alert and omit unavailable OI or funding fields.
- **Solana**: query DexScreener for market capitalization/liquidity and RugCheck summary for explicit risk flags. Query standard RPC separately for mint/freeze authority. Block only established configured risk or known liquidity below the hard minimum; otherwise preserve the base wallet/migration alert and mark the snapshot as pending indexing or unavailable.

### 4.7 Telegram Notifications (`internal/notify`)

- Enforce both per-chat limits: at most one message per second, and at most twenty messages per minute for a group.
- **Storm summaries**: when a pending queue exceeds a watermark such as ten alerts, combine similar alerts over a short window such as `3s`, avoiding minutes of stale backlog.
- **Retries**: honor `parameters.retry_after` on HTTP 429, retry transient failures a bounded number of times such as three, and allow a shutdown drain deadline such as `5s`.
- **Content**: market/symbol, rule/direction, price/change/turnover, available enrichment, local and market timestamps, and appropriate TradingView/Binance/DexScreener/GMGN links.

---

## 5. Free Data Sources and Protocol Constraints

Free-tier limits and protocol details must be checked against current provider documentation during integration.

| Market | Primary / Alternative | Free-Tier and Protocol Constraints | Implementation Requirements |
| :--- | :--- | :--- | :--- |
| **Crypto and exchange-listed memes** | Binance USDⓈ-M Futures / Spot public WS; Binance OI and premium-index REST | No API key; connections have a 24h lifetime; heartbeat and inbound-control limits differ between Spot/Futures | Use `!miniTicker@arr`, not the heavier `!ticker@arr`; add fixed-symbol `@aggTrade`; rotate at 23h50m without an outage alert; current Futures combined streams use `wss://fstream.binance.com/market/stream` |
| **US stocks** | Finnhub Free WS; Alpaca Basic IEX WS | Finnhub: one connection and up to 50 symbols, REST 60 requests/minute; Alpaca: 30 symbols and IEX-only trades, not consolidated US turnover | Validate subscription counts including `SPY`; do not use IEX as consolidated-volume evidence; use `America/New_York` and adjust monitoring for extended sessions |
| **China A-shares** | Tencent batch snapshots at `https://qt.gtimg.cn/q=...`; Eastmoney at `push2.eastmoney.com` | Unofficial public unauthenticated HTTP snapshots; Tencent batches dozens to hundreds of symbols as GBK `~`-separated records; aggressive fixed-rate Eastmoney polling can reset connections | Poll only in `Asia/Shanghai` exchange sessions `09:15-09:25`, `09:30-11:30`, `13:00-15:00`; sleep until next open; use `3s + [0,1s)` jitter and optional `direct`; difference daily cumulative quote turnover |
| **Solana smart money** | Standard Helius Solana WS plus Enhanced Transactions; optional Enhanced Webhook | Free tier: 1,000,000 monthly credits, RPC 10 requests/second, Enhanced API 2 requests/second; one free webhook instance; webhook events consume credits | Deduplicate signatures from per-wallet `logsSubscribe` subscriptions before rate-limited parsing; combine all wallets into one optional `SWAP` webhook and verify its `Authorization` header |
| **Solana launchpads and enrichment** | PumpPortal WS at `wss://pumpportal.fun/api/data`; DexScreener and RugCheck | PumpPortal migration/new-token subscriptions are free; token/account trade streams require prepaid SOL and are disabled; no replay; DexScreener token/pair queries allow 300 requests/minute; RugCheck single-token queries are public/free | Reuse one PumpPortal connection and allow only free methods; use `GET /tokens/v1/solana/{ca}` and `GET /v1/tokens/{ca}/report/summary`, not large full insider reports |

---

## 6. Repository Layout

Keep packages flat and follow the standard Go layout:

```text
surveil/
|-- cmd/surveil/main.go             # Entry point, wiring, reload, shutdown
|-- configs/
|   |-- config.example.yaml         # Markets, watchlists, rules, calendars
|   `-- .env.example                # Credential and proxy variable template
|-- internal/
|   |-- config/                     # YAML, environment, validation, atomic snapshots
|   |-- model/                      # Events, volume semantics, signals, alerts
|   |-- calendar/                   # Sessions, holidays, timezones, next open
|   |-- adapter/                    # Adapter boundary, backoff, per-source HTTP/WS clients
|   |   |-- binance/                # Spot/Futures miniTicker and symbol streams
|   |   |-- usstock/                # Finnhub or Alpaca IEX
|   |   |-- ashare/                 # Tencent GBK or Eastmoney JSON
|   |   `-- solana/                 # PumpPortal and Helius WS / optional webhook
|   |-- engine/                     # Ring windows, warmup, price/volume/quorum rules
|   |-- guard/                      # Cooldown and session-aware watchdog
|   |-- enrich/                     # Workers, singleflight, TTL, REST clients
|   `-- notify/                     # Telegram pacing, summaries, retries, formatting
|-- testdata/replay/                 # Declarative JSONL pipeline fixtures
|-- Dockerfile
|-- docker-compose.yml
|-- go.mod
`-- plan.md
```

---

## 7. Configuration and Environment Contract

### 7.1 Credentials and Runtime Environment

Inject secrets through environment variables; never commit them:

```dotenv
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
FINNHUB_API_KEY=
ALPACA_API_KEY=
ALPACA_API_SECRET=
HELIUS_API_KEY=
HELIUS_WEBHOOK_SECRET=
HTTPS_PROXY=
```

### 7.2 Example YAML Structure

- `server`: `listen_addr`, defaulting to `127.0.0.1:8080`, serving `/healthz` and optional `/webhooks/helius`.
- `notify.telegram`: chat type (`private`/`group`), storm threshold/window, and timeouts.
- `markets`:
  - `crypto`: enablement, `proxy_url`, market-wide screening, minimum 24h turnover, and fixed watchlist.
  - `us_stock`: provider (`finnhub`/`alpaca`), symbols, free subscription-limit validation, and extended-hours selection.
  - `a_share`: provider (`tencent`/`eastmoney`), `proxy_url: direct`, polling interval, symbols, and exchange holidays.
  - `solana`: mode (`ws`/`webhook`), PumpPortal enablement, wallets, quorum window/count, and liquidity/risk thresholds.
- `rules`: unique IDs, markets/symbols, `1m`/`5m`/`15m` windows, price thresholds, percentage changes, volume ratios, and independent cooldowns.

---

## 8. Phased Implementation Roadmap

Each milestone must pass `go vet ./...` and `go test -race ./...` before advancing.

### Phase 1: Asynchronous Core, Binance Alerts, and Replay Tests

- **Goal**: complete the live-stream-to-Telegram pipeline and deterministic offline validation.
- **Deliverables**:
  1. `internal/model` and `internal/config`, including atomic snapshots and `SIGHUP`.
  2. Two event channels, bucketed windows, warmup, price thresholds/changes, and volume rules.
  3. Upfront cooldown, watchdog, and `/healthz`.
  4. Enrichment workers, singleflight, TTL caching, Binance OI/funding, and partial degradation.
  5. Telegram pacing, storm summaries, 429 backoff, and graceful draining.
  6. Binance miniTicker plus fixed-symbol trades, Ping/Pong, capped backoff, rotation, and proxies.
  7. JSONL replay tests for concurrency, backpressure, cooldown, enrichment failures, and summaries.

### Phase 2: Trading Calendars and Stock Markets

- **Goal**: integrate US/A-share markets with DST, auction/lunch/holiday handling, accurate sleeping, and no closure-related false alarms.
- **Deliverables**:
  1. New York regular/extended sessions and Shanghai auction/regular sessions with holiday tables and next-open calculation.
  2. Finnhub with the 50-symbol cap and `SPY` anchor; explicit Alpaca IEX alternative.
  3. Tencent GBK batch snapshots with cumulative-turnover differencing, daily reset, jitter, and direct routing; explicit Eastmoney alternative.
  4. Focused DST, lunch/weekend/holiday, watchdog, and turnover-reset tests.

### Phase 3: Two-Stage Solana Meme Funnel

- **Goal**: wallet-quorum and launchpad-migration monitoring with on-demand safety filtering, without paid RPC or mandatory public ingress.
- **Deliverables**:
  1. One free PumpPortal migration connection; Helius per-wallet log subscriptions, signature deduplication, rate-limited transaction parsing, and optional authenticated SWAP webhooks.
  2. In-memory distinct-wallet windows per mint and direct migration triggers.
  3. Post-cooldown DexScreener/RugCheck enrichment, explicit safety checks, and partial degradation for new or unavailable tokens.

### Phase 4: Containers, Observability, and Operational Hardening

- **Goal**: package the service for long-running unattended operation.
- **Deliverables**:
  1. A minimal multistage image with CA/timezone data and a non-root user; Compose with read-only configuration and environment injection.
  2. Health snapshots with source connections, receive times, trading states, queue watermarks, dropped quotes, and active cooldowns.
  3. An optional Cloudflare Tunnel Compose profile for Helius webhooks.
  4. Static checks, race tests, and process-signal/shutdown acceptance.
