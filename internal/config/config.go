package config

import (
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/krusezh/surveil/internal/model"
	"gopkg.in/yaml.v3"
)

const (
	SolanaSubscribePace = 110 * time.Millisecond
	SolanaWalletLimit   = int((time.Minute - 5*time.Second) / SolanaSubscribePace)
	RobinhoodUSDG       = "0x5fc5360d0400a0fd4f2af552add042d716f1d168"
	RobinhoodManager    = "0x8366a39cc670b4001a1121b8f6a443a643e40951"
	RobinhoodWS         = "wss://robinhood-mainnet.g.alchemy.com/v2"
)

type Config struct {
	Server   Server   `yaml:"server"`
	Pipeline Pipeline `yaml:"pipeline"`
	Notify   struct {
		Telegram Telegram `yaml:"telegram"`
	} `yaml:"notify"`
	Markets Markets `yaml:"markets"`
	Rules   []Rule  `yaml:"rules"`
	Secrets Secrets `yaml:"-"`
}

type Server struct {
	ListenAddr string `yaml:"listen_addr"`
}

type Pipeline struct {
	Quotes   int `yaml:"quotes"`
	Critical int `yaml:"critical"`
	Signals  int `yaml:"signals"`
	Alerts   int `yaml:"alerts"`
	Workers  int `yaml:"workers"`
}

type Telegram struct {
	Enabled        bool          `yaml:"enabled"`
	ChatType       string        `yaml:"chat_type"`
	ProxyURL       string        `yaml:"proxy_url"`
	StormThreshold int           `yaml:"storm_threshold"`
	StormWindow    time.Duration `yaml:"storm_window"`
}

type Markets struct {
	Crypto    CryptoConfig    `yaml:"crypto"`
	USStock   StockConfig     `yaml:"us_stock"`
	Solana    SolanaConfig    `yaml:"solana"`
	Robinhood RobinhoodConfig `yaml:"robinhood"`
}

type CryptoConfig struct {
	Enabled    bool     `yaml:"enabled"`
	Spot       bool     `yaml:"spot"`
	Futures    bool     `yaml:"futures"`
	AllMarket  bool     `yaml:"all_market"`
	ProxyURL   string   `yaml:"proxy_url"`
	SpotURL    string   `yaml:"spot_url"`
	FuturesURL string   `yaml:"futures_url"`
	Symbols    []string `yaml:"symbols"`
}

type StockConfig struct {
	Enabled       bool              `yaml:"enabled"`
	Provider      string            `yaml:"provider"`
	ProxyURL      string            `yaml:"proxy_url"`
	Symbols       []string          `yaml:"symbols"`
	ExtendedHours bool              `yaml:"extended_hours"`
	Holidays      []string          `yaml:"holidays"`
	EarlyCloses   map[string]string `yaml:"early_closes"`
}

type SolanaConfig struct {
	Enabled           bool     `yaml:"enabled"`
	Mode              string   `yaml:"mode"`
	ProxyURL          string   `yaml:"proxy_url"`
	PumpPortal        bool     `yaml:"pumpportal"`
	Wallets           []string `yaml:"wallets"`
	MinLiquidityUSD   float64  `yaml:"min_liquidity_usd"`
	BlockMint         bool     `yaml:"block_mint_authority"`
	BlockFreeze       bool     `yaml:"block_freeze_authority"`
	BlockedRiskLevels []string `yaml:"blocked_risk_levels"`
}

type RobinhoodConfig struct {
	Enabled  bool            `yaml:"enabled"`
	ProxyURL string          `yaml:"proxy_url"`
	WSURL    string          `yaml:"ws_url"`
	Manager  string          `yaml:"manager"`
	Quote    string          `yaml:"quote"`
	Pools    []RobinhoodPool `yaml:"pools"`
}

type RobinhoodPool struct {
	Symbol string `yaml:"symbol"`
	PoolID string `yaml:"pool_id"`
	Token0 string `yaml:"token0"`
	Token1 string `yaml:"token1"`
}

type Secrets struct {
	TelegramToken string
	TelegramChat  string
	Finnhub       string
	AlpacaKey     string
	AlpacaSecret  string
	Helius        string
	Webhook       string
	Alchemy       string
}

type Rule struct {
	ID             string        `yaml:"id"`
	Market         model.Market  `yaml:"market"`
	Source         string        `yaml:"source"`
	Symbols        []string      `yaml:"symbols"`
	Type           string        `yaml:"type"`
	Window         time.Duration `yaml:"window"`
	Threshold      float64       `yaml:"threshold"`
	MinVolume      float64       `yaml:"min_volume"`
	VolumeRatio    float64       `yaml:"volume_ratio"`
	MinLiquidity24 float64       `yaml:"min_liquidity_24h"`
	MinWallets     int           `yaml:"min_wallets"`
	Cooldown       time.Duration `yaml:"cooldown"`
}

func Defaults() Config {
	var c Config
	c.Server.ListenAddr = "127.0.0.1:8080"
	c.Pipeline = Pipeline{Quotes: 4096, Critical: 512, Signals: 256, Alerts: 256, Workers: 4}
	c.Notify.Telegram = Telegram{Enabled: true, ChatType: "private", StormThreshold: 10, StormWindow: 3 * time.Second}
	c.Markets.Crypto.SpotURL = "wss://stream.binance.com:9443/stream"
	c.Markets.Crypto.FuturesURL = "wss://fstream.binance.com/market/stream"
	c.Markets.USStock.Provider = "finnhub"
	c.Markets.Solana = SolanaConfig{Mode: "ws", BlockMint: true, BlockFreeze: true, BlockedRiskLevels: []string{"danger"}}
	c.Markets.Robinhood = RobinhoodConfig{WSURL: RobinhoodWS, Manager: RobinhoodManager, Quote: RobinhoodUSDG}
	return c
}

func Load(path string) (Config, error) {
	c := Defaults()
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer f.Close()
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if err := d.Decode(&c); err != nil {
		return c, err
	}
	for _, symbols := range []*[]string{&c.Markets.Crypto.Symbols, &c.Markets.USStock.Symbols, &c.Markets.Solana.Wallets} {
		slices.Sort(*symbols)
		*symbols = slices.Compact(*symbols)
	}
	c.Secrets = Secrets{
		TelegramToken: os.Getenv("TELEGRAM_BOT_TOKEN"), TelegramChat: os.Getenv("TELEGRAM_CHAT_ID"),
		Finnhub: os.Getenv("FINNHUB_API_KEY"), AlpacaKey: os.Getenv("ALPACA_API_KEY"),
		AlpacaSecret: os.Getenv("ALPACA_API_SECRET"), Helius: os.Getenv("HELIUS_API_KEY"),
		Webhook: os.Getenv("HELIUS_WEBHOOK_SECRET"),
		Alchemy: os.Getenv("ALCHEMY_API_KEY"),
	}
	normalizeRobinhood(&c)
	return c, c.Validate()
}

func (c Config) Validate() error {
	for _, field := range []struct{ name, value string }{
		{"notify.telegram.proxy_url", c.Notify.Telegram.ProxyURL},
		{"markets.crypto.proxy_url", c.Markets.Crypto.ProxyURL},
		{"markets.us_stock.proxy_url", c.Markets.USStock.ProxyURL},
		{"markets.solana.proxy_url", c.Markets.Solana.ProxyURL},
		{"markets.robinhood.proxy_url", c.Markets.Robinhood.ProxyURL},
	} {
		if field.value == "" || field.value == "direct" {
			continue
		}
		u, err := url.Parse(field.value)
		if err != nil || u.Hostname() == "" || u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("%s must be direct or an HTTP(S) URL", field.name)
		}
	}
	for _, field := range []struct{ name, value string }{
		{"spot_url", c.Markets.Crypto.SpotURL},
		{"futures_url", c.Markets.Crypto.FuturesURL},
	} {
		u, err := url.Parse(field.value)
		if err != nil || u.Hostname() == "" || u.Fragment != "" || u.Scheme != "ws" && u.Scheme != "wss" {
			return fmt.Errorf("markets.crypto.%s must be a WS(S) URL without a fragment", field.name)
		}
	}
	p := c.Pipeline
	if p.Quotes < 1 || p.Critical < 1 || p.Signals < 1 || p.Alerts < 1 || p.Workers < 1 {
		return fmt.Errorf("pipeline capacities and workers must be positive")
	}
	t := c.Notify.Telegram
	if t.ChatType != "private" && t.ChatType != "group" {
		return fmt.Errorf("telegram chat_type must be private or group")
	}
	if t.StormThreshold < 1 || t.StormWindow <= 0 {
		return fmt.Errorf("telegram storm limits must be positive")
	}
	if t.Enabled && (c.Secrets.TelegramToken == "" || c.Secrets.TelegramChat == "") {
		return fmt.Errorf("TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are required")
	}
	crypto := c.Markets.Crypto
	if crypto.Enabled && (!crypto.Spot && !crypto.Futures || !crypto.AllMarket && len(crypto.Symbols) == 0) {
		return fmt.Errorf("crypto requires spot/futures and all_market or symbols")
	}
	streams := len(crypto.Symbols) * 2
	if crypto.AllMarket {
		streams = len(crypto.Symbols) + 1
	}
	if streams > 1024 {
		return fmt.Errorf("crypto exceeds 1024 streams per connection")
	}
	for _, symbol := range crypto.Symbols {
		if symbol != strings.ToUpper(symbol) || !strings.HasSuffix(symbol, "USDT") && !strings.HasSuffix(symbol, "USDC") {
			return fmt.Errorf("crypto symbol %q must use uppercase USDT/USDC notation", symbol)
		}
	}
	u := c.Markets.USStock
	if u.Enabled {
		if len(u.Symbols) == 0 {
			return fmt.Errorf("us_stock requires monitored symbols")
		}
		limit := 50
		switch u.Provider {
		case "finnhub":
			if c.Secrets.Finnhub == "" {
				return fmt.Errorf("FINNHUB_API_KEY is required")
			}
		case "alpaca":
			limit = 30
			if c.Secrets.AlpacaKey == "" || c.Secrets.AlpacaSecret == "" {
				return fmt.Errorf("ALPACA_API_KEY and ALPACA_API_SECRET are required")
			}
		default:
			return fmt.Errorf("unknown US stock provider %q", u.Provider)
		}
		if len(StockSymbols(u.Symbols)) > limit {
			return fmt.Errorf("%s subscriptions including SPY exceed %d", u.Provider, limit)
		}
	}
	s := c.Markets.Solana
	if s.Enabled && (s.Mode != "ws" && s.Mode != "webhook") {
		return fmt.Errorf("solana mode must be ws or webhook")
	}
	if s.Enabled && c.Secrets.Helius == "" {
		return fmt.Errorf("HELIUS_API_KEY is required for parsing and mint checks")
	}
	if s.Enabled && s.Mode == "webhook" && c.Secrets.Webhook == "" {
		return fmt.Errorf("HELIUS_WEBHOOK_SECRET is required")
	}
	if s.Enabled && len(s.Wallets) == 0 && !s.PumpPortal {
		return fmt.Errorf("solana requires watched wallets or pumpportal")
	}
	if s.Enabled && s.Mode == "ws" && len(s.Wallets) > SolanaWalletLimit {
		return fmt.Errorf("solana wallets exceed %d, the subscribe pacing budget", SolanaWalletLimit)
	}
	rh := c.Markets.Robinhood
	if err := validateRobinhood(rh, c.Secrets.Alchemy); err != nil {
		return err
	}
	ids := make(map[string]bool)
	for _, r := range c.Rules {
		if r.ID == "" || ids[r.ID] {
			return fmt.Errorf("rule IDs must be nonempty and unique: %q", r.ID)
		}
		ids[r.ID] = true
		if !slices.Contains([]model.Market{model.Crypto, model.USStock, model.Solana, model.Robinhood}, r.Market) {
			return fmt.Errorf("rule %s: unknown market", r.ID)
		}
		if r.Market == model.Robinhood && r.MinLiquidity24 != 0 {
			return fmt.Errorf("rule %s: robinhood has no 24h liquidity", r.ID)
		}
		for _, symbol := range r.Symbols {
			switch r.Market {
			case model.Crypto:
				if symbol != strings.ToUpper(symbol) || !strings.HasSuffix(symbol, "USDT") && !strings.HasSuffix(symbol, "USDC") {
					return fmt.Errorf("rule %s: symbol %q must use uppercase USDT/USDC notation", r.ID, symbol)
				}
			case model.USStock:
				if u.Enabled && !slices.Contains(u.Symbols, symbol) {
					return fmt.Errorf("rule %s: symbol %q is not in the US stock watchlist", r.ID, symbol)
				}
			case model.Robinhood:
				if rh.Enabled && !robinhoodSymbol(rh, symbol) {
					return fmt.Errorf("rule %s: symbol %q is not in the Robinhood pool list", r.ID, symbol)
				}
			}
		}
		if r.Cooldown < 0 {
			return fmt.Errorf("rule %s: negative cooldown", r.ID)
		}
		switch r.Type {
		case "threshold_up", "threshold_down":
			if r.Threshold <= 0 {
				return fmt.Errorf("rule %s: threshold must be positive", r.ID)
			}
		case "change_up", "change_down", "volume", "smart_money":
			if r.Window <= 0 || r.Window > 15*time.Minute || r.Window%(5*time.Second) != 0 {
				return fmt.Errorf("rule %s: window must be a positive multiple of 5s, at most 15m", r.ID)
			}
			if r.Type == "smart_money" && (r.Market != model.Solana || r.MinWallets < 1) {
				return fmt.Errorf("rule %s: smart_money needs Solana and min_wallets >= 1", r.ID)
			}
			if r.Type == "smart_money" && s.Enabled && len(s.Wallets) == 0 {
				return fmt.Errorf("rule %s: smart_money requires watched wallets", r.ID)
			}
			if (r.Type == "change_up" || r.Type == "change_down") && r.Threshold <= 0 {
				return fmt.Errorf("rule %s: change threshold must be positive", r.ID)
			}
			if r.Type == "volume" && (r.MinVolume < 0 || r.VolumeRatio < 0 || r.MinVolume == 0 && r.VolumeRatio == 0) {
				return fmt.Errorf("rule %s: volume requires a positive amount or ratio", r.ID)
			}
			if r.Type == "volume" && u.Enabled && u.Provider == "alpaca" && r.Market == model.USStock {
				return fmt.Errorf("rule %s: IEX is not a consolidated volume source", r.ID)
			}
		case "migration":
			if r.Market != model.Solana {
				return fmt.Errorf("rule %s: migration needs Solana", r.ID)
			}
		default:
			return fmt.Errorf("rule %s: unknown type %q", r.ID, r.Type)
		}
	}
	for _, date := range u.Holidays {
		if _, err := time.Parse(time.DateOnly, date); err != nil {
			return fmt.Errorf("invalid holiday %q", date)
		}
	}
	for date, closeAt := range u.EarlyCloses {
		if _, err := time.Parse(time.DateOnly, date); err != nil {
			return fmt.Errorf("invalid early close date %q", date)
		}
		if _, err := time.Parse("15:04", closeAt); err != nil {
			return fmt.Errorf("invalid early close time %q", closeAt)
		}
	}
	return nil
}

func (c Config) Warnings() []string {
	if c.Markets.USStock.Enabled && len(c.Markets.USStock.Holidays) == 0 {
		return []string{"us_stock holidays is empty; exchange holidays will be treated as trading days"}
	}
	return nil
}

func StockSymbols(symbols []string) []string {
	out := append(slices.Clone(symbols), "SPY")
	slices.Sort(out)
	return slices.Compact(out)
}

type Snapshot struct {
	Config   Config
	Revision uint64
}

type Store struct {
	value atomic.Pointer[Snapshot]
}

func NewStore(c Config) *Store {
	s := &Store{}
	s.value.Store(&Snapshot{Config: c, Revision: 1})
	return s
}

func (s *Store) Load() *Snapshot { return s.value.Load() }

func static(c Config) Config {
	c.Rules = nil
	c.Markets.Crypto.Symbols = nil
	c.Markets.USStock.Symbols = nil
	c.Markets.Robinhood.Pools = nil
	if c.Markets.Solana.Enabled && len(c.Markets.Solana.Wallets) > 0 {
		c.Markets.Solana.Wallets = []string{""}
	} else {
		c.Markets.Solana.Wallets = nil
	}
	return c
}

func (s *Store) Reload(path string) error {
	next, err := Load(path)
	if err != nil {
		return err
	}
	old := s.Load()
	if !reflect.DeepEqual(static(old.Config), static(next)) {
		return fmt.Errorf("static configuration changed; restart required")
	}
	s.value.Store(&Snapshot{Config: next, Revision: old.Revision + 1})
	return nil
}

func (r Rule) Matches(e model.MarketEvent) bool {
	return r.Market == e.Market && (r.Source == "" || r.Source == e.SourceID) &&
		(len(r.Symbols) == 0 || slices.Contains(r.Symbols, e.Symbol))
}

func (c Config) SubscriptionKey(source string) string {
	var values []string
	switch source {
	case "binance_spot", "binance_futures":
		values = c.Markets.Crypto.Symbols
	case "finnhub", "alpaca":
		values = c.Markets.USStock.Symbols
	case "helius":
		values = c.Markets.Solana.Wallets
	case "robinhood":
		for _, pool := range c.Markets.Robinhood.Pools {
			values = append(values, pool.PoolID)
		}
	}
	return strings.Join(values, "\x00")
}

func normalizeRobinhood(c *Config) {
	rh := &c.Markets.Robinhood
	if rh.Quote == "" {
		rh.Quote = RobinhoodUSDG
	}
	rh.Manager = strings.ToLower(strings.TrimSpace(rh.Manager))
	rh.Quote = strings.ToLower(strings.TrimSpace(rh.Quote))
	for i := range rh.Pools {
		rh.Pools[i].PoolID = strings.ToLower(strings.TrimSpace(rh.Pools[i].PoolID))
		rh.Pools[i].Token0 = strings.ToLower(strings.TrimSpace(rh.Pools[i].Token0))
		rh.Pools[i].Token1 = strings.ToLower(strings.TrimSpace(rh.Pools[i].Token1))
	}
	slices.SortFunc(rh.Pools, func(a, b RobinhoodPool) int { return strings.Compare(a.Symbol, b.Symbol) })
}

func validateRobinhood(rh RobinhoodConfig, key string) error {
	if rh.WSURL != "" {
		u, err := url.Parse(rh.WSURL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "ws" && u.Scheme != "wss" {
			return fmt.Errorf("markets.robinhood.ws_url must be a WS(S) URL without a query or fragment")
		}
	}
	if !rh.Enabled && len(rh.Pools) == 0 {
		return nil
	}
	if rh.Enabled && key == "" {
		return fmt.Errorf("ALCHEMY_API_KEY is required")
	}
	if rh.Enabled && len(rh.Pools) == 0 {
		return fmt.Errorf("robinhood requires monitored pools")
	}
	if _, ok := hexAddress(rh.Manager); !ok {
		return fmt.Errorf("robinhood manager must be an address")
	}
	quote, ok := hexAddress(rh.Quote)
	if !ok {
		return fmt.Errorf("robinhood quote must be an address")
	}
	symbols := map[string]bool{}
	pools := map[string]bool{}
	for _, pool := range rh.Pools {
		if pool.Symbol == "" || strings.ContainsAny(pool.Symbol, " \t") {
			return fmt.Errorf("robinhood pool symbol must be nonempty")
		}
		if symbols[pool.Symbol] {
			return fmt.Errorf("robinhood symbol %s is duplicated", pool.Symbol)
		}
		symbols[pool.Symbol] = true
		id, ok := hexWord(pool.PoolID)
		if !ok {
			return fmt.Errorf("robinhood pool %s: pool_id must be 32 bytes", pool.Symbol)
		}
		if pools[id] {
			return fmt.Errorf("robinhood pool %s is duplicated", pool.Symbol)
		}
		pools[id] = true
		token0, ok0 := hexAddress(pool.Token0)
		token1, ok1 := hexAddress(pool.Token1)
		if !ok0 || !ok1 || token0 == token1 {
			return fmt.Errorf("robinhood pool %s: token0 and token1 must be different addresses", pool.Symbol)
		}
		if (token0 == quote) == (token1 == quote) {
			return fmt.Errorf("robinhood pool %s: exactly one token must be the quote", pool.Symbol)
		}
	}
	return nil
}

func robinhoodSymbol(rh RobinhoodConfig, symbol string) bool {
	for _, pool := range rh.Pools {
		if pool.Symbol == symbol {
			return true
		}
	}
	return false
}

func hexAddress(s string) (string, bool) {
	return hexFixed(s, 20)
}

func hexWord(s string) (string, bool) {
	return hexFixed(s, 32)
}

func hexFixed(s string, n int) (string, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	if len(s) != 2+n*2 || !strings.HasPrefix(s, "0x") {
		return "", false
	}
	if _, err := hex.DecodeString(s[2:]); err != nil {
		return "", false
	}
	return s, true
}
