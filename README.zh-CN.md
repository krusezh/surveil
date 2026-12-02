# Surveil

[English](README.md) | 简体中文

实时监控 Binance 现货/合约、美股、Solana 活动，以及 Robinhood Chain 池子价格。

- 单个 Go 进程运行。
- 行情采用推送，不定时轮询。
- 通过 Telegram 或日志发送告警。

## 快速开始

- 需要 Docker 和 Compose。
- 示例默认开启 **Binance 合约**。
- 公开行情不需要 Binance API Key。

### 1. 配置

首次安装时复制配置：

```sh
cp configs/config.example.yaml configs/config.yaml
```

- 已有配置时保留原文件，不要覆盖。
- 编辑 `configs/config.yaml`，调整监控标的和告警阈值。

在同一终端设置 Telegram 凭证：

```sh
export TELEGRAM_BOT_TOKEN='你的机器人Token'
export TELEGRAM_CHAT_ID='你的ChatID'
```

只需日志告警时，设置 `notify.telegram.enabled: false`。

### 2. 启动

```sh
docker compose up --build -d surveil
```

### 3. 检查

```sh
curl -f http://127.0.0.1:8080/healthz
docker compose logs -f --tail=50 surveil
```

- 容器监听 `0.0.0.0:8080`。
- Compose 仅向宿主回环地址发布端口。
- 通知的本地时间由 `TZ` 控制。
- Compose 默认使用 `Asia/Shanghai`。

## 配置说明

- [配置示例](configs/config.example.yaml)
- [环境变量模板](configs/.env.example)
- [注册教程](docs/signup.zh-CN.md)：Finnhub、Helius、Alpaca 和 Alchemy

| 市场 | 配置项 | 凭证 |
| --- | --- | --- |
| Binance 现货/合约 | `markets.crypto` | 公开行情无需凭证 |
| 美股：Finnhub | `markets.us_stock` | `FINNHUB_API_KEY` |
| 美股：Alpaca IEX | `markets.us_stock`，`provider: alpaca` | `ALPACA_API_KEY`、`ALPACA_API_SECRET` |
| Solana | `markets.solana` | `HELIUS_API_KEY` |
| Robinhood Chain | `markets.robinhood` | `ALCHEMY_API_KEY` |

- 示例默认关闭美股、Solana 和 Robinhood Chain。
- Compose 可读取根目录 `.env`。
- Go 程序本身只读取环境变量。

代理设置：

- 默认继承 `HTTP_PROXY`、`HTTPS_PROXY` 和 `NO_PROXY`。
- 用 `proxy_url` 指定 HTTP(S) 代理。
- 设置 `proxy_url: direct` 强制直连。

### 告警规则

| 类型 | 市场 | 触发条件 |
| --- | --- | --- |
| `threshold_up` / `threshold_down` | 加密货币、美股、Robinhood Chain | 价格实际跨越 `threshold` |
| `change_up` / `change_down` | 加密货币、美股、Robinhood Chain | `window` 内涨跌幅达到 `threshold`，单位为百分数 |
| `volume` | 加密货币、Finnhub、Robinhood Chain | 成交额达到 `min_volume` 和/或 `volume_ratio` |
| `smart_money` | Solana | `window` 内至少 `min_wallets` 个独立钱包买入同一 Mint |
| `migration` | Solana | PumpPortal 推送迁移事件 |

示例告警：

- **1 分钟上涨 3%**，按 24 小时成交额过滤。
- **BTC/ETH 放量**。
- **Robinhood Chain 池子 1 分钟上涨 3%**。

Alpaca 上的 `volume` 会被拒绝，因为 IEX 不是全市场成交。`min_liquidity_24h` 用的是 Binance 的 24 小时成交额，Robinhood Chain 上会被拒绝。`symbols` 留空表示该市场的全部标的。

规则行为：

- 每条规则有独立冷却时间。
- 阈值规则要求实际跨越，不把初见价格当作突破。
- 窗口按 5 秒分桶。
- 启动或断流后需要预热。
- 涨跌幅基线不晚于窗口边界，且最多早 5 秒。
- 放量倍数比较相邻、不重叠的窗口。
- 放量规则的 `threshold` 可带符号，同时要求上涨或下跌。

### Binance

- 仅监控 USDT/USDC 交易对。
- 全市场 miniTicker 用于价格和 24 小时流动性过滤。
- 精确短窗成交额来自监控清单的 `aggTrade`。
- 现货与合约状态独立。

| 配置项 | 默认值 |
| --- | --- |
| `markets.crypto.spot_url` | `wss://stream.binance.com:9443/stream` |
| `markets.crypto.futures_url` | `wss://fstream.binance.com/market/stream` |

现货官方备选：

- `wss://stream.binance.com:443/stream`
- `wss://data-stream.binance.vision/stream`

请明确选择组合流端点。

- 不自动切换。
- 不绕过地区限制。
- 订阅分批限速发送。
- 单连接最多 1024 路。

### 美股

- 默认使用 Finnhub。
- 可显式选择免费 Alpaca IEX。
- IEX 不能作为全市场成交额来源。
- 订阅名额包含 `SPY` 锚点。
- 需维护交易所休市日和提前收盘表。
- 休市日为空时会警告，且仅排除周末。

### Solana

钱包监控：

- 默认使用 Helius WebSocket。
- 聪明钱规则需配置 `wallets`。
- 同一钱包重复买入只计一次。

仅监控迁移：

- 开启 `pumpportal`。
- 移除聪明钱规则。
- 不需要钱包监控时，`wallets` 可留空。
- 不会启动空闲 Helius 连接。

数据补全：

- 信号通过冷却后，才查询 DexScreener、RugCheck 和 Mint 权限。
- 未知字段省略。
- 仅明确命中配置的风险或已知流动性不足时拦截告警。

### Robinhood Chain

指定 Uniswap v4 池子的价格和成交额。告警用的是池子成交价，单位是 USDG。流动性薄时会偏离正股参考价。

| 配置项 | 默认值 |
| --- | --- |
| `markets.robinhood.ws_url` | `wss://robinhood-mainnet.g.alchemy.com/v2` |
| `markets.robinhood.manager` | `0x8366a39cc670b4001a1121b8f6a443a643e40951` |
| `markets.robinhood.quote` | `0x5fc5360d0400a0fd4f2af552add042d716f1d168`（USDG） |

- 需要 `ALCHEMY_API_KEY`。钥匙拼在 `ws_url` 后面，不要写进配置文件。
- 每个池子要填 `symbol`、`pool_id`，以及池子币种顺序下的 `token0` / `token1`。其中一边必须是 `quote`。
- `token0` 和 `token1` 写反会把价格倒过来。启动时会读取两边的 `decimals()`，读不到就退出。
- 价格是这笔交换之后的池子价格。成交额是这笔交换的 USDG 数量。
- 市场开启时，池子清单不能为空。
- 改池子清单可以重载。改 `manager`、`quote` 或 `ws_url` 需要重启。
- 注册步骤见[注册教程](docs/signup.zh-CN.md)。

## 日常操作

| 操作 | 命令 |
| --- | --- |
| 查看日志 | `docker compose logs -f --tail=50 surveil` |
| 重载规则和监控清单 | `docker compose kill -s HUP surveil` |
| 停止 | `docker compose stop surveil` |
| 移除容器 | `docker compose down` |

- 重载会让受影响订阅重连并重新预热。
- 配置无效时，继续使用原快照。
- 退出时最多用 5 秒排空队列。

以下变更需要重启：

- 供应商、端点、代理或凭证。
- 市场开关、Solana 模式、PumpPortal 或监听地址。
- 流水线容量、worker 数量和 Telegram 投递参数。
- 美股节假日、提前收市和盘前盘后。
- Solana 流动性阈值、铸币/冻结权限拦截和风险等级。
- Solana 钱包列表从空变非空，或反向切换。
- Robinhood Chain 的 manager、计价代币或 WebSocket 地址。

### 健康检查与投递

以下情况中，`/healthz` 返回 **503**：

- 程序正在启动或退出。
- 必要来源断开。
- 必要来源的传输心跳超过 90 秒。
- 必要来源的交易解析暂停超过一分钟。

连接要求：

- 加密货币、Solana 和 Robinhood Chain 流始终需要连接。
- 美股仅在配置的交易时段需要连接。
- Webhook 空闲时不要求定时收到事件。

故障处理：

- 坏帧计数后跳过。
- 传输失败按退避策略重连。
- 明确的认证或订阅拒绝会终止程序。
- 日志保留错误根因，隐藏 URL 凭证。

投递限制：

- 断流、队列过载和重试耗尽可能丢失告警。
- 不承诺无损或 exactly-once。
- Helius 免费额度耗尽时暂停解析，其他来源继续运行。
- 程序不会自动充值。

## 可选 Webhook

1. 设置 `markets.solana.mode: webhook`、监控钱包和 `HELIUS_WEBHOOK_SECRET`。
2. 参考[请求模板](configs/helius-webhook.example.json)，创建一个 Helius `SWAP` Webhook。
3. 仅公开 `/webhooks/helius`，不要公开健康检查和其他路径。

全部监控钱包放在同一个 Webhook 中。

已有 Cloudflare Tunnel 时：

- 设置 `CLOUDFLARE_TUNNEL_TOKEN`。
- 将 Webhook 路径路由到 `http://surveil:8080`。
- 启动可选隧道：

```sh
docker compose --profile webhook up -d
```

## 不使用 Docker

- 需要 Go 1.27.4 和相同的环境变量。
- 仅限本机访问时，设置 `server.listen_addr: 127.0.0.1:8080`。

```sh
go run ./cmd/surveil -config configs/config.yaml -check
go run ./cmd/surveil -config configs/config.yaml
```

`-check` 只校验配置，不发起连接。

## 开发检查

```sh
gofmt -l cmd internal
go vet ./...
go test -race ./...
go build ./cmd/surveil
```

- 测试使用本地样本和回放数据。
- 实盘行情及 Telegram 验证需要网络和凭证。

不要提交本地 `.env`、真实运行配置或凭证。

## 许可证

- 采用 [MIT 许可证](LICENSE)。
