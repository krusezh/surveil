# 注册教程

[English](signup.md) | 简体中文

币安公开行情不用账号。美股成交、Solana 钱包解析和 Robinhood Chain 池子价格需要。这篇说明怎么注册本程序接受的免费账号。

不要把钥匙写进 `configs/config.yaml`。不要提交 `.env`。

## 已经不用账号的部分

示例只开启 Binance 合约。现货和合约的公开流，以及合约持仓量、资金费率，都不需要 API key。

PumpPortal 的迁移推送不需要 key。DexScreener 和 RugCheck 也不需要。只要日志告警时，设置 `notify.telegram.enabled: false`。

保持 `markets.us_stock`、`markets.solana` 和 `markets.robinhood` 关闭，就不需要任何市场账号。

下面这些来源没有可替换的免注册源。美股成交带交易所授权。Yahoo 那个不带 key 的 WebSocket 不适合接进来：协议是 protobuf，没有公开文档，自动化访问也不在 Yahoo 的使用条款里。Solana 公共节点可以做 `logsSubscribe`，但返回的不是本程序要解析的增强兑换结构，而且公共节点按 IP 限流。Robinhood Chain 的公共 sequencer feed 里没有解码好的成交。

## Finnhub

默认美股来源。免费档包含最多 50 个标的的成交 WebSocket，和程序上限一致，名额里包含 `SPY` 锚点。个人使用，不用绑卡。

1. 打开 <https://finnhub.io/register>，用邮箱或 Google 注册。
2. 点开 Finnhub 邮件里的验证链接。
3. 登录 <https://finnhub.io/dashboard>，复制页面上的 API key。

```sh
export FINNHUB_API_KEY='从仪表盘复制的 key'
```

```yaml
markets:
  us_stock:
    enabled: true
    provider: finnhub
    symbols: [NVDA, AAPL]
```

`symbols` 加上自动订阅的 `SPY` 不能超过 50 个。这个供应商可以做成交量规则。

## Helius

钱包监控、铸币权限检查，以及只盯迁移，都要读 `HELIUS_API_KEY`。Solana 已启用且 `wallets` 为空时，当前程序仍然要求这把钥匙，因为铸币权限检查走 Helius RPC。

免费档是每月 100 万 credits，大约每秒 10 次请求，够个人盯少数钱包。额度用完后解析会暂停，其他市场继续跑。

1. 打开 <https://dashboard.helius.dev> 注册，选择免费档。不用绑卡。
2. 进入 API Keys，新建一把 key，立刻复制。离开页面后看不到完整内容。

```sh
export HELIUS_API_KEY='从仪表盘复制的 key'
```

WebSocket 模式，钱包不超过 500 个：

```yaml
markets:
  solana:
    enabled: true
    mode: ws
    pumpportal: true
    wallets:
      - 你的钱包地址
```

只盯迁移：删掉 `smart_money` 规则，`wallets` 留空，钥匙仍然保留。

Webhook 模式需要第二段秘密。按 [configs/helius-webhook.example.json](../configs/helius-webhook.example.json) 建一个 Helius `SWAP` webhook。`authHeader` 填你自己定的一串，并导出同一串：

```sh
export HELIUS_WEBHOOK_SECRET='你自己定的一串'
```

这个值必须和程序收到的 `Authorization` 头逐字节相同。不要加 `Bearer ` 前缀。

```yaml
markets:
  solana:
    enabled: true
    mode: webhook
    wallets:
      - 你的钱包地址
```

## Alchemy

只在看 Robinhood Chain 池子价格时需要。免费档够盯少量池子，因为程序只订阅这些 Uniswap v4 池，不扫整条链。在 <https://dashboard.alchemy.com> 给 Robinhood Chain 主网建一把 key：

```sh
export ALCHEMY_API_KEY='从仪表盘复制的 key'
```

不要把钥匙写进 `ws_url`。程序会自己拼上去。

```yaml
markets:
  robinhood:
    enabled: true
    pools:
      - symbol: AAPL
        pool_id: "0x你的 pool id"
        token0: "0xTOKEN0"
        token1: "0xTOKEN1"
```

`token0` 和 `token1` 按池子的币种顺序填，其中一边必须是 USDG（`quote`）。两边写反会把价格倒过来。这个市场不接受 `min_liquidity_24h`。

## Alpaca

只在想改用 IEX 时注册。免费数据只来自 IEX 一家交易所，不是全市场成交。程序会拒绝 Alpaca 上的美股 `volume` 规则。订阅上限是 30 个标的，含 `SPY`。

1. 打开 <https://alpaca.markets> 注册。
2. 确认邮箱，并打开多因素认证。
3. 使用 Paper 账户。任何人都可以建一个只做模拟的账户。
4. 在 Paper 仪表盘生成 API key ID 和 secret。secret 立刻复制。

```sh
export ALPACA_API_KEY='key id'
export ALPACA_API_SECRET='secret'
```

```yaml
markets:
  us_stock:
    enabled: true
    provider: alpaca
    symbols: [NVDA, AAPL]
```

## 接到程序

Compose 读取根目录 `.env`。从模板开始：

```sh
cp configs/.env.example .env
```

填入注册得到的变量，然后：

```sh
docker compose up --build -d surveil
curl -f http://127.0.0.1:8080/healthz
```

不用 Docker 时，在启动程序的同一个终端导出这些变量：

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
```

`-check` 只确认配置合法、必填变量非空。它不会连接供应商。
