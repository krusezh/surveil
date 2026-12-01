# Account setup

English | [简体中文](signup.zh-CN.md)

Binance public streams need no account. US stock trades, Solana wallet parsing, and Robinhood Chain pool prices do. This page is how to create the free accounts this program accepts.

Do not put keys in `configs/config.yaml`. Do not commit `.env`.

## Already free of accounts

The example enables Binance Futures only. Spot and Futures public streams, and Futures open-interest and funding reads, need no API key.

PumpPortal's migration socket needs no key. DexScreener and RugCheck need no key. For log-only alerts, set `notify.telegram.enabled: false`.

Leave `markets.us_stock`, `markets.solana`, and `markets.robinhood` disabled and no market account is required.

There is no supported no-account replacement for the sources below. US equity tapes are licensed. Yahoo's undocumented socket is not a fit: it is protobuf, unpublished, and outside Yahoo's terms for automated use. Solana's public RPC can subscribe to logs, but it does not return the enhanced swap object this program parses, and the shared endpoint is rate-limited. Robinhood Chain's public sequencer feed does not carry decoded swaps.

## Finnhub

Default US stock source. The free plan includes a trade WebSocket for 50 symbols. That matches this program's cap, and the cap includes the `SPY` anchor. Personal use. No card.

1. Register at <https://finnhub.io/register> with email or Google.
2. Open the verification link in the Finnhub email.
3. Sign in at <https://finnhub.io/dashboard> and copy the API key shown there.

```sh
export FINNHUB_API_KEY='paste-the-dashboard-key'
```

```yaml
markets:
  us_stock:
    enabled: true
    provider: finnhub
    symbols: [NVDA, AAPL]
```

`symbols` plus the automatic `SPY` subscription must stay within 50 names. Volume rules are allowed on this provider.

## Helius

Required for wallet monitoring, mint-authority checks, and migration-only mode. The current binary still reads `HELIUS_API_KEY` when Solana is enabled and `wallets` is empty, because mint checks use the Helius RPC.

The free plan includes 1 million credits a month and about 10 requests per second. That is enough for a small personal wallet list. When the allowance is exhausted, parsing pauses and the other markets keep running.

1. Register at <https://dashboard.helius.dev> and choose the free plan. No card.
2. Open API Keys, create a key, and copy it immediately. The full secret is not shown again after you leave the page.

```sh
export HELIUS_API_KEY='paste-the-dashboard-key'
```

WebSocket mode, at most 500 wallets:

```yaml
markets:
  solana:
    enabled: true
    mode: ws
    pumpportal: true
    wallets:
      - YOUR_WALLET_ADDRESS
```

Migration-only: delete `smart_money` rules, leave `wallets` empty, and keep the API key.

Webhook mode needs a second secret. Create one Helius `SWAP` webhook from [configs/helius-webhook.example.json](../configs/helius-webhook.example.json). Set its `authHeader` to a string you choose, and export that same string:

```sh
export HELIUS_WEBHOOK_SECRET='a-string-you-choose'
```

The value must equal the `Authorization` header byte for byte. Do not add a `Bearer ` prefix.

```yaml
markets:
  solana:
    enabled: true
    mode: webhook
    wallets:
      - YOUR_WALLET_ADDRESS
```

## Alchemy

Required only for Robinhood Chain pool prices. The free plan covers a small watchlist because Surveil subscribes to those Uniswap v4 pools, not the whole chain. Create the key at <https://dashboard.alchemy.com> for the Robinhood Chain mainnet app, then:

```sh
export ALCHEMY_API_KEY='the key from the dashboard'
```

Do not put the key in `ws_url`. The program appends it.

```yaml
markets:
  robinhood:
    enabled: true
    pools:
      - symbol: AAPL
        pool_id: "0xYOUR_POOL_ID"
        token0: "0xTOKEN0"
        token1: "0xTOKEN1"
```

`token0` and `token1` follow the pool's currency order. One of them must be USDG (`quote`). Swapping the two inverts every price. `min_liquidity_24h` is not accepted on this market.

## Alpaca

Use this only when you want the IEX feed instead of Finnhub. Free IEX data is one exchange, not the consolidated tape. This program rejects US stock `volume` rules on Alpaca. The subscription cap is 30 names, including `SPY`.

1. Register at <https://alpaca.markets>.
2. Confirm the email and turn on multi-factor authentication.
3. Open the paper account. Anyone can create a paper-only account.
4. In the paper dashboard, generate an API key ID and secret. Copy the secret immediately.

```sh
export ALPACA_API_KEY='key-id'
export ALPACA_API_SECRET='secret'
```

```yaml
markets:
  us_stock:
    enabled: true
    provider: alpaca
    symbols: [NVDA, AAPL]
```

## Use the keys

Compose reads a root `.env`. Start from the template:

```sh
cp configs/.env.example .env
```

Fill in the variables you registered, then:

```sh
docker compose up --build -d surveil
curl -f http://127.0.0.1:8080/healthz
```

Without Docker, export the same variables in the shell you use to start the process:

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
```

`-check` confirms the configuration and that required variables are non-empty. It does not contact the providers.
