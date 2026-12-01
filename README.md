# Surveil

[English](#english) | [中文参考](#中文参考)

## English

A single-process Go monitor for Binance Spot/Futures, US stocks, Solana smart-money activity, and Pump.fun migrations. In-memory rules, upfront cooldowns, and on-demand enrichment produce low-noise Telegram alerts. Quotes arrive through WebSockets or Webhooks, never periodic market-data polling.

### Run locally

Requires Go 1.27.4. Copy `configs/config.example.yaml` to `configs/config.yaml`, enable the markets you need, and supply credentials through the environment variables listed in `configs/.env.example`. The example binds all interfaces for container use; set `server.listen_addr: 127.0.0.1:8080` for loopback-only native access. The application does not load `.env` automatically.

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
curl http://127.0.0.1:8080/healthz
```

Telegram requires `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` when enabled. Set `notify.telegram.enabled: false` to log alerts without Telegram credentials. Binance public streams require no API key.

`-check` validates endpoint and proxy URLs without connecting. Enabled US stocks with an empty holiday list produce a warning, not a startup failure. Enabled smart-money rules require watched wallets; a migration-only Solana configuration may omit wallets when PumpPortal is enabled and smart-money rules are removed. It does not start an idle Helius connection.

`SIGHUP` reloads rules and watchlists; affected subscriptions reconnect and warm up again. Invalid configuration leaves the active snapshot unchanged. Provider, market enablement, endpoint, proxy, credential, and server changes require a restart, as does switching between an empty and nonempty Solana wallet list. `SIGINT`/`SIGTERM` stop ingestion and allow up to five seconds to drain the pipeline.

Sources inherit standard `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` settings. Each source can override them with an HTTP(S) `proxy_url`; `direct` disables proxying.

### Rule semantics

- `threshold_up`/`threshold_down`: an actual crossing of `threshold`, not an initial observation already beyond it.
- `change_up`/`change_down`: a percentage move over `window`; `threshold: 3` means 3%. The baseline is the latest retained bucket open/close at or before the window boundary, no more than five seconds old. Missing baselines suppress evaluation instead of bridging gaps or using future prices.
- `volume`: `min_volume` is turnover in the quote currency, and `volume_ratio` compares the previous non-overlapping window. An optional signed `threshold` also requires a price move. Windows use five-second buckets and must warm up before evaluation.
- `smart_money`: at least `min_wallets` distinct wallets net-buying the same mint within the window; repeated buys by one wallet count once.
- `migration`: a free PumpPortal migration event.

Binance monitoring covers USDT/USDC pairs. The all-market miniTicker's rolling 24-hour volume is used only for `min_liquidity_24h`, never differenced into minute volume. Exact short-window turnover comes only from fixed watchlist `aggTrade` streams. Spot and Futures symbols have separate state, and quote currencies are not added across markets. Disconnects or lost incremental quotes invalidate the affected windows and require another warmup.

`markets.crypto.spot_url` defaults to `wss://stream.binance.com:9443/stream`; `futures_url` defaults to `wss://fstream.binance.com/market/stream`. Official Spot alternatives include `wss://stream.binance.com:443/stream` and the market-data-only `wss://data-stream.binance.vision/stream`. Select an endpoint explicitly for your provider/network/region; there is no automatic failover or bypass of HTTP 451 or other access restrictions. Use combined-stream endpoints: subscriptions are sent after connection in paced `SUBSCRIBE` batches, not encoded into a growing URL. The 1024-stream limit still applies.

US stocks default to Finnhub; subscription limits include the deduplicated `SPY` anchor. Alpaca is an explicitly selected free IEX alternative and cannot support consolidated-market volume rules. Maintain actual US exchange holiday lists and early closes: empty calendars exclude weekends only, not exchange holidays.

Solana defaults to standard Helius WebSockets. Signatures are deduplicated and parsed under rate limits before wallet-quorum evaluation. DexScreener, RugCheck, and mint-permission queries run only after a rule passes cooldown. Unreliable USD amounts are omitted. Only explicit risk or known insufficient liquidity blocks an alert; timeouts, 404s, and unknown permissions preserve the base alert.

Use free accounts and endpoints only; the application never tops up an account. Helius monthly credits and request-rate limits are separate constraints. Exhaustion pauses parsing and reports the problem while other markets and migration ingestion continue. Non-replayable stream gaps, queue overflow, and exhausted notification retries can lose events; logs and `/healthz` expose the failures. Delivery is neither lossless nor exactly-once.

Malformed data frames increment the source's `bad_frames` counter and are skipped without reconnecting or resetting every instrument. Explicit subscription/authentication rejection stops the application with the provider's reason; transport failures reconnect with backoff. Error logs retain causes while redacting URL credentials and Telegram bot tokens.

`/healthz` returns 503 during startup/shutdown or when any required source is disconnected or its transport heartbeat is over 90 seconds old. Crypto and Solana streams are always required; US stocks are required only during configured sessions. Idle Webhook ingestion does not require periodic events. Successful log-only notifications also update `sent` and `last_sent_unix_nano`. `storm_threshold` counts the total pending batch, including the first dequeued alert.

### Containers

Copy the example configuration; its `server.listen_addr: 0.0.0.0:8080` works inside the container. Compose publishes the port only on the host loopback interface. Set `TZ` for notification-local timestamps; Compose defaults to `Asia/Shanghai`. Compose reads the root `.env` file and passes the explicitly listed variables:

```sh
docker compose up --build -d surveil
docker compose kill -s HUP surveil
docker compose down
```

For optional webhooks, set `markets.solana.mode: webhook` and `HELIUS_WEBHOOK_SECRET`. Create only one Helius `SWAP` webhook containing every watched wallet. `configs/helius-webhook.example.json` is a request template: substitute its placeholders outside the repository and never commit real credentials into the template.

For an existing free Cloudflare Tunnel, set `CLOUDFLARE_TUNNEL_TOKEN`, route only the public `/webhooks/helius` path to `http://surveil:8080` in the tunnel dashboard, and run:

```sh
docker compose --profile webhook up -d
```

Never commit local `.env` files, runtime configuration, or credentials. The Docker build context allows only source code, module manifests, and the Dockerfile.

### Checks

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
go build ./cmd/surveil
```

Tests use minimal protocol fixtures, `httptest`, and `testdata/replay`; no credentials or open market are required. Live feeds and Telegram smoke tests require appropriate network access and accounts and are not part of offline testing.

### License

No open-source license has been selected. Publication alone does not grant reuse or redistribution rights; the repository owner must choose a license.

## 中文参考

单进程 Go 异动监控：Binance Spot/Futures、美股、Solana 聪明钱与 Pump.fun 迁移，经内存规则、前置冷却和按需补全后发送 Telegram。行情仅通过 WebSocket 或 Webhook 推送，不进行定时轮询取行情。

### 本地运行

需要 Go 1.27.4。复制 `configs/config.example.yaml` 为 `configs/config.yaml`，按需开启市场，并通过环境变量注入 `configs/.env.example` 中对应的凭证。示例为容器监听所有接口；本机仅回环访问时设置 `server.listen_addr: 127.0.0.1:8080`。程序不自动读取 `.env`。

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
curl http://127.0.0.1:8080/healthz
```

Telegram 启用时必须提供 `TELEGRAM_BOT_TOKEN` 和 `TELEGRAM_CHAT_ID`。将 `notify.telegram.enabled` 设为 `false` 可仅输出告警日志，不需要 Telegram 凭证。Binance 公开流不需要 API Key。

`-check` 会校验端点和代理 URL，不发起连接。美股启用但休市日列表为空时输出警告，不阻止启动。启用的聪明钱规则必须配置监控钱包；仅监控迁移时可启用 PumpPortal、移除聪明钱规则并留空钱包列表，此时不会启动空闲 Helius 连接。

`SIGHUP` 重新加载规则和监控清单；受影响订阅会重连并重新预热。错误配置不会替换当前快照。供应商、市场开关、端点、代理、凭证和服务参数变更需要重启；Solana 钱包列表从空变非空或反向切换也需要重启。`SIGINT`/`SIGTERM` 停止接入，并最多用 5 秒排空流水线。

来源默认使用标准 `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` 环境变量；各来源 `proxy_url` 可指定 HTTP(S) 代理，`direct` 强制直连。

### 规则口径

- `threshold_up`/`threshold_down`：实际跨越 `threshold`，不把初见价格在阈值外当作突破。
- `change_up`/`change_down`：`window` 内涨跌幅，`threshold` 使用百分数，例如 `3` 表示 3%。基线取窗口边界之前最近的已保留桶开盘价或收盘价，且不得早于边界超过 5 秒；缺少有效基线时跳过，不跨空洞或使用未来价格。
- `volume`：`min_volume` 是计价币成交额，`volume_ratio` 比较前一个不重叠窗口；可用带符号的 `threshold` 同时要求涨跌幅。窗口按 5 秒分桶，完整预热后才评估。
- `smart_money`：同一 Mint 在窗口内至少 `min_wallets` 个独立钱包净买入；同一钱包重复买入只计一次。
- `migration`：PumpPortal 免费迁移事件。

Binance 监控 USDT/USDC 计价交易对。全市场 miniTicker 的 24h 滚动量只用于 `min_liquidity_24h`，不差分为分钟量。精确短窗成交额仅来自固定重点标的的 `aggTrade`。Spot/Futures 的同名标的不共用状态，计价币不跨市场相加。断流或增量行情丢失会使相关窗口重新预热。

`markets.crypto.spot_url` 默认为 `wss://stream.binance.com:9443/stream`，`futures_url` 默认为 `wss://fstream.binance.com/market/stream`。现货官方备选包括 `wss://stream.binance.com:443/stream` 和仅行情的 `wss://data-stream.binance.vision/stream`。按供应商、网络和地区明确选择端点；不自动切换，也不绕过 HTTP 451 等访问限制。使用组合流端点，连接后分批限速发送 `SUBSCRIBE`，不把订阅堆入 URL；仍受单连接 1024 路限制。

美股默认 Finnhub，订阅名额包含去重后的 `SPY`。Alpaca 是显式选择的免费 IEX 备选，不支持全市场成交额放量规则。必须维护美股实际交易所休市日期及提前收盘表；空表只排除周末，不代表完整节假日日历。

Solana 默认使用 Helius 标准 WS。签名先去重、限速解析，再进入钱包共振规则；只有命中后才请求 DexScreener、RugCheck 和 Mint 权限。金额无法可靠折算时省略金额。明确危险或已知流动性不足才拦截；超时、404、权限未知等仍保留基础告警。

只使用免费账户和接口，不自动充值。Helius 月额度与请求速率不同，额度耗尽会暂停解析并报告；其他市场和迁移接入继续工作。不可回放的 WS 断线、队列过载和通知重试耗尽可能丢失事件，计数与错误可从日志和 `/healthz` 诊断，不承诺无损或 exactly-once。

坏帧会增加来源的 `bad_frames` 并跳过，不触发重连或让全部标的重新预热。明确的订阅或认证拒绝会携带供应商原因终止程序；传输失败按退避策略重连。日志保留错误根因，但会隐藏 URL 中的凭证和 Telegram Bot Token。

启动、退出、任一必要来源断开或传输心跳超过 90 秒时，`/healthz` 返回 503。加密货币和 Solana 流始终需要连接，美股仅在配置的交易时段需要连接；Webhook 空闲不要求定时收到事件。仅日志告警成功也会更新 `sent` 和 `last_sent_unix_nano`。`storm_threshold` 按本批待处理总数计算，包含已取出的第一条告警。

### 容器

复制示例配置，其 `server.listen_addr: 0.0.0.0:8080` 可直接用于容器；Compose 仅向宿主回环地址发布端口。`TZ` 控制通知的本地时间，Compose 默认为 `Asia/Shanghai`。Compose 会读取根目录 `.env` 并显式传入列出的变量：

```sh
docker compose up --build -d surveil
docker compose kill -s HUP surveil
docker compose down
```

可选 Webhook：设 `markets.solana.mode: webhook` 与 `HELIUS_WEBHOOK_SECRET`，在 Helius 中只创建一个 `SWAP` Webhook，合并全部监控钱包。`configs/helius-webhook.example.json` 是请求模板，替换占位符后的含密钥请求应在仓库外使用，不修改或提交模板中的真实凭证。

已有免费 Cloudflare Tunnel 时设置 `CLOUDFLARE_TUNNEL_TOKEN`，在其控制台将公网 `/webhooks/helius` 路径路由到 `http://surveil:8080`，其他路径不公开，然后运行：

```sh
docker compose --profile webhook up -d
```

不要提交本地 `.env`、真实配置或凭证。Docker 构建上下文仅允许代码、模块清单和 Dockerfile。

### 检查

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
go build ./cmd/surveil
```

测试使用最小协议样本、`httptest` 和 `testdata/replay`，无需真实凭证或开盘。实盘数据与 Telegram 冒烟需要对应网络/账户，不包含在离线测试中。

### 许可证

尚未选择开源许可证。公开仓库本身不授予复用或再分发权利，需由仓库所有者选择许可证。
