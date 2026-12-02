# Surveil

English | [简体中文](README.zh-CN.md)

Real-time alerts for Binance Spot/Futures, US stocks, Solana activity, and Robinhood Chain pool prices.

- One Go process.
- Push-based market data.
- Telegram or log notifications.

## Quick start

- Requires Docker with Compose.
- The example enables **Binance Futures**.
- Public streams need no Binance API key.

### 1. Configure

For a new installation:

```sh
cp configs/config.example.yaml configs/config.yaml
```

- Keep your existing configuration if the file already exists.
- Edit `configs/config.yaml` to choose symbols and alert thresholds.

Set your Telegram credentials in the same terminal:

```sh
export TELEGRAM_BOT_TOKEN='your-bot-token'
export TELEGRAM_CHAT_ID='your-chat-id'
```

For log-only alerts, set `notify.telegram.enabled: false` instead.

### 2. Start

```sh
docker compose up --build -d surveil
```

### 3. Check

```sh
curl -f http://127.0.0.1:8080/healthz
docker compose logs -f --tail=50 surveil
```

- The container listens on `0.0.0.0:8080`.
- Compose exposes the port on host loopback only.
- Local timestamps use `TZ`.
- Compose defaults to `Asia/Shanghai`.

## Configuration

- [Configuration example](configs/config.example.yaml)
- [Environment variable template](configs/.env.example)
- [Account setup](docs/signup.md) for Finnhub, Helius, Alpaca, and Alchemy

| Market | Configuration | Credentials |
| --- | --- | --- |
| Binance Spot/Futures | `markets.crypto` | None for public streams |
| US stocks: Finnhub | `markets.us_stock` | `FINNHUB_API_KEY` |
| US stocks: Alpaca IEX | `markets.us_stock`, `provider: alpaca` | `ALPACA_API_KEY`, `ALPACA_API_SECRET` |
| Solana | `markets.solana` | `HELIUS_API_KEY` |
| Robinhood Chain | `markets.robinhood` | `ALCHEMY_API_KEY` |

- US stocks, Solana, and Robinhood Chain are disabled in the example.
- Compose can read a root `.env` file.
- The Go binary reads environment variables only.

Proxy settings:

- Sources inherit `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY`.
- Set `proxy_url` to an HTTP(S) URL to override the proxy.
- Set `proxy_url: direct` to connect without a proxy.

### Alert rules

| Type | Markets | Trigger |
| --- | --- | --- |
| `threshold_up` / `threshold_down` | Crypto, US stocks, Robinhood Chain | Price crosses `threshold` |
| `change_up` / `change_down` | Crypto, US stocks, Robinhood Chain | Price changes by `threshold` percent over `window` |
| `volume` | Crypto, Finnhub, Robinhood Chain | Turnover meets `min_volume` and/or `volume_ratio` |
| `smart_money` | Solana | At least `min_wallets` distinct wallets buy the same mint within `window` |
| `migration` | Solana | PumpPortal reports a migration |

Example alerts:

- **3% rise in one minute**, filtered by 24-hour turnover.
- **BTC/ETH volume spikes**.
- **Robinhood Chain pool up 3% in one minute**.

`volume` is rejected for Alpaca because IEX is not the consolidated tape. `min_liquidity_24h` applies to Binance's 24-hour turnover and is rejected on Robinhood Chain. An empty `symbols` list means every symbol in that market.

Rule behavior:

- Each rule has its own cooldown.
- Threshold rules require an actual crossing after the first observation.
- Windows use five-second buckets.
- Startup and stream gaps require warmup.
- Change baselines must be at or before the window boundary, no more than five seconds older.
- Volume ratios compare consecutive, non-overlapping windows.
- A signed volume-rule `threshold` can also require a price move.

### Binance

- USDT/USDC pairs only.
- All-market miniTicker data supports price and 24-hour liquidity filters.
- Exact short-window turnover requires watchlist `aggTrade` streams.
- Spot and Futures keep separate state.

| Setting | Default |
| --- | --- |
| `markets.crypto.spot_url` | `wss://stream.binance.com:9443/stream` |
| `markets.crypto.futures_url` | `wss://fstream.binance.com/market/stream` |

Official Spot alternatives:

- `wss://stream.binance.com:443/stream`
- `wss://data-stream.binance.vision/stream`

Select a combined-stream endpoint explicitly.

- No automatic failover.
- No bypass of regional restrictions.
- Subscriptions use paced batches.
- Each connection supports up to 1024 streams.

### US stocks

- Finnhub is the default.
- Alpaca's free IEX feed is an explicit alternative.
- IEX cannot provide consolidated-market volume.
- Subscription limits include the `SPY` anchor.
- Maintain exchange holidays and early closes.
- An empty holiday list warns and excludes weekends only.

### Solana

Wallet monitoring:

- Uses Helius WebSockets by default.
- Smart-money rules require `wallets`.
- Repeated buys by one wallet count once.

Migration-only setup:

- Enable `pumpportal`.
- Remove smart-money rules.
- Leave `wallets` empty if wallet monitoring is not needed.
- No idle Helius connection is started.

Enrichment:

- DexScreener, RugCheck, and mint-permission checks run after cooldown.
- Unknown fields are omitted.
- Only explicit configured risk or known insufficient liquidity blocks an alert.

### Robinhood Chain

Price and volume for specific Uniswap v4 pools. Alerts use the pool's execution price in USDG. A thin pool can move away from the stock's reference price.

| Setting | Default |
| --- | --- |
| `markets.robinhood.ws_url` | `wss://robinhood-mainnet.g.alchemy.com/v2` |
| `markets.robinhood.manager` | `0x8366a39cc670b4001a1121b8f6a443a643e40951` |
| `markets.robinhood.quote` | `0x5fc5360d0400a0fd4f2af552add042d716f1d168` (USDG) |

- Requires `ALCHEMY_API_KEY`. The key is appended to `ws_url` and is not written in the configuration file.
- Each pool needs `symbol`, `pool_id`, and `token0` / `token1` in the pool's currency order. Exactly one side must be `quote`.
- Swapping `token0` and `token1` inverts the price. Startup reads `decimals()` for both tokens and stops if that call fails.
- Price is the post-swap pool price. Volume is that swap's USDG notional.
- The watchlist cannot be empty while the market is enabled.
- Changing the pool list reloads. Changing `manager`, `quote`, or `ws_url` requires a restart.
- Account setup is in [Account setup](docs/signup.md).

## Operations

| Action | Command |
| --- | --- |
| View logs | `docker compose logs -f --tail=50 surveil` |
| Reload rules and watchlists | `docker compose kill -s HUP surveil` |
| Stop | `docker compose stop surveil` |
| Remove containers | `docker compose down` |

- Reloads reconnect affected subscriptions and warm up their windows.
- Invalid configuration leaves the active snapshot unchanged.
- Shutdown allows up to five seconds to drain queued work.

Restart required for:

- Provider, endpoint, proxy, or credential changes.
- Market enablement, Solana mode, PumpPortal, or the listen address.
- Pipeline capacities, worker count, and Telegram delivery settings.
- US holiday calendars, early closes, and extended hours.
- Solana liquidity floor, mint and freeze blocks, and blocked risk levels.
- Switching between an empty and nonempty Solana wallet list.
- Robinhood Chain manager, quote token, or websocket URL.

### Health and delivery

`/healthz` returns **503** when:

- The application is starting or stopping.
- A required source is disconnected.
- A required source's transport heartbeat is over 90 seconds old.
- A required source's transaction parser is paused for more than a minute.

Connection requirements:

- Crypto, Solana, and Robinhood Chain streams must stay connected.
- US stocks require a connection only during configured sessions.
- Idle Webhooks do not require periodic events.

Failure handling:

- Malformed frames are counted and skipped.
- Transport failures reconnect with backoff.
- Explicit authentication or subscription rejection stops the application.
- Logs preserve error causes and redact URL credentials.

Delivery limits:

- Stream gaps, queue overflow, or exhausted retries can lose alerts.
- Delivery is not lossless or exactly-once.
- Helius credit exhaustion pauses parsing without stopping other feeds.
- The application never tops up an account.

## Optional webhooks

1. Set `markets.solana.mode: webhook`, watched wallets, and `HELIUS_WEBHOOK_SECRET`.
2. Create one Helius `SWAP` webhook using the [request template](configs/helius-webhook.example.json).
3. Expose only `/webhooks/helius`, keeping health and other paths private.

Include all watched wallets in the single webhook.

For an existing Cloudflare Tunnel:

- Set `CLOUDFLARE_TUNNEL_TOKEN`.
- Route the webhook path to `http://surveil:8080`.
- Start the optional tunnel:

```sh
docker compose --profile webhook up -d
```

## Run without Docker

- Requires Go 1.27.4 and the same environment variables.
- Use `server.listen_addr: 127.0.0.1:8080` for loopback-only native access.

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
```

`-check` validates configuration without connecting.

## Development

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
go build ./cmd/surveil
```

- Tests use local fixtures and replay data.
- Live feed and Telegram checks require network access and credentials.

Never commit local `.env` files, runtime configuration, or credentials.

## License

- Licensed under the [MIT License](LICENSE).
