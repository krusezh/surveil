# Surveil Implementation Plan

## Scope and Constraints

Run one Go process monitoring Binance Spot/Futures, US equities, Solana wallet activity, and Pump.fun migrations. All quote ingestion is push-based over WebSocket or Webhook. REST is limited to transaction normalization and post-signal enrichment, not periodic quote polling.

Use free provider endpoints, bounded in-memory queues, direct current-contract implementations, and focused regression tests. Do not retain obsolete configuration, adapters, or volume accounting for removed markets. Keep the rule hot path free of network I/O; preserve base alerts when individual enrichment fields are unavailable.

## Issue #1 Assessment

The issue combines a scope change, confirmed implementation defects, operational risks, and owner decisions. Removing polling is a scope decision; reconnect, health, baseline, and notification behavior need corrections. Configurable endpoints and bounded subscription messages address deployment risks without assuming a universal network failure. Some recommendations need narrower behavior than a blanket rejection or reconnect policy:

| Item | Decision and implementation |
| :--- | :--- |
| 1. Remove snapshot polling | Delete the polling adapter, market configuration/model, cumulative-day volume handling, calendar branches, formatting, and GBK dependency. Keep only the three push-based markets. |
| 2. Preserve failure causes; isolate bad frames | Keep transport/request causes with credential-safe diagnostics. Count malformed data frames and skip them without restarting the socket or advancing its epoch. Explicit subscription/authentication rejection is not a malformed quote: stop with the provider reason rather than silently staying healthy or retrying forever. Planned rotations and reloads still reconnect normally. |
| 3. Configurable Binance endpoints | Add `spot_url` and `futures_url`, retaining official defaults. Document official Spot 443 and market-data-only alternatives. Selection is explicit: no automatic fallback, regional-access workaround, or legacy Futures route. Endpoint changes require restart. |
| 4. Meaningful health status | Return 503 when the application is not running or any required source is disconnected/stale. Require Crypto/Solana streams continuously and US equities only during configured sessions. Passive Webhooks do not need periodic traffic. Reuse the watchdog's 90-second transport threshold. |
| 5. Configuration pitfalls | Validate explicit proxy/WS URLs during load and `-check`. Warn about enabled US equities with no holiday table rather than inventing calendar data or forbidding deliberate weekend-only use. Reject empty wallet monitoring, but allow PumpPortal-only migrations without starting Helius ingestion. Crossing the empty/nonempty wallet boundary changes source topology and requires restart. |
| 6. Missing focused tests | Cover change-rule warmup, baseline cutoff/freshness, reconnect gaps, provider trade/session boundaries, and deterministic watchdog decisions. Also cover the changed network, health, configuration, and notification behavior. |
| 7. Missing ignore file | Blocked by the organization's content exclusion policy. Do not access, create, reconstruct, or create renamed substitutes for the restricted file. Stage only explicitly reviewed source/templates. |
| 8. Missing license | Deferred to the repository owner. License selection grants legal permissions and is not inferred from a public repository or a contributor suggestion. Document the unresolved status rather than silently choosing a license. |
| 9. Container networking and local time | Make the example bind `0.0.0.0:8080`, keep Compose's published port on host loopback, and pass configurable `TZ` with `Asia/Shanghai` as the Compose default. Document loopback-only native configuration. |
| 10. Storm threshold | Include the first dequeued alert in the pending-batch count. A threshold of ten means ten total pending alerts. |
| 11. Log-only delivery metrics | Count successful log notifications in `Sent` and `LastSent`, matching Telegram delivery accounting. |
| 12. Oversized Binance URLs | Connect to the configured combined-stream URL first, then send `SUBSCRIBE` messages with at most 200 streams each and 250ms pacing between messages. Keep the 1024-stream limit and handle acknowledgments separately from quote frames. |

## Architecture

```text
WebSocket / optional authenticated Webhook
    -> bounded quote and critical channels
    -> in-memory rules and upfront cooldown
    -> bounded enrichment workers (singleflight + short TTL)
    -> notification pacing / storm summaries
    -> Telegram or structured logs

Source health + US trading calendar
    -> watchdog reset requests and /healthz readiness
```

### Ingestion and Failure Ownership

Each adapter owns its connection lifecycle. Dial, subscription-write, read, and Ping failures retain their causes; reconnects use capped exponential backoff and jitter. Malformed quote payloads increment `bad_frames`; logs are sampled on the first failure and every hundredth failure so malformed streams do not flood logging. Do not log full request payloads. Redact URL userinfo, query credentials, and Telegram bot-token paths while preserving error unwrapping.

Explicit subscription errors are typed and terminate the application visibly. This avoids an open socket with no valid subscription being reported healthy. Helius parsing remains rate-limited, signature-deduplicated ingestion: transactions must be normalized before wallet-quorum rules. DexScreener, RugCheck, mint permissions, and Binance OI/funding remain post-cooldown enrichment.

### Rules and Baselines

Maintain five-second OHLC/turnover buckets, retaining enough history for two consecutive fifteen-minute volume windows. Source epochs separate connections and invalidate stale queued events; Spot and Futures retain independent state. Lost incremental quote delivery invalidates the affected source's windows.

Threshold rules require an actual crossing. Change rules require warmup and the most recent retained bucket endpoint at or before the window boundary; never use a future bucket close. Suppress evaluation if that baseline is over five seconds older than the boundary. This is a bucketed approximation, not an exact tick-history calculation. It avoids fabricating changes across missing data.

Rolling 24-hour turnover is a liquidity filter only. Exact short-window turnover comes from configured Binance `aggTrade` streams or supported US trade streams, not subtraction of rolling statistics. Alpaca IEX does not represent consolidated-market turnover.

### Health and Lifecycle

`/healthz` uses connection state and transport heartbeat, not the presence of trades in an illiquid symbol. It returns 503 at startup/shutdown and for a required disconnected or stale source. Closed US sessions are exempt. A started passive Webhook source is healthy without recent events; this does not prove upstream webhook delivery.

`SIGHUP` publishes only validated immutable snapshots and reconnects changed subscriptions. Rules and nonempty wallet/watchlist contents can reload; static settings and changes to source topology require restart. Reconnects and session changes force fresh rule baselines. Shutdown stops producers first and drains workers/notifications within five seconds.

## Implementation Sequence

1. Remove the polling market and dependent configuration, models, documentation, tests, and dependency.
2. Revise shared transport diagnostics, payload-error isolation, provider rejection handling, URL validation, and Binance subscription setup.
3. Share health/watchdog readiness rules; fix notification thresholds/accounting and container defaults.
4. Add only focused regression coverage, update the English and Chinese READMEs, validate the example/container, and commit reviewed changes referencing #1 without claiming the two owner/policy-blocked items are resolved.

## Acceptance

- `gofmt -l cmd internal` produces no output.
- `go vet ./...` and `go test -race ./...` pass.
- The example passes `-check` with test credentials and without network access.
- Local WebSocket fixtures prove a malformed frame does not reconnect or reset valid subsequent quotes, subscription rejection stops visibly, and a large Binance watchlist does not enlarge the handshake URL.
- HTTP diagnostics retain the underlying cause without fixture credentials.
- Health tests distinguish disconnected/stale streams, passive Webhooks, and closed US sessions.
- A container smoke test verifies host-loopback access with the unmodified example listen address, configured local timezone, and 503 for disconnected required streams.
- `README.md` is the English default; `README.zh-CN.md` provides the Chinese translation, with reciprocal language links. Source, tests, configuration, and this plan remain English.
