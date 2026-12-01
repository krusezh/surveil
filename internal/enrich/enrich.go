package enrich

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

type cached struct {
	metrics model.Metrics
	until   time.Time
}

type Pool struct {
	BinanceURL string
	DexURL     string
	RugURL     string
	RPCURL     string
	crypto     *http.Client
	solana     *http.Client
	cfg        config.Config
	group      singleflight.Group
	mu         sync.Mutex
	cache      map[string]cached
	next       map[string]time.Time
	Failures   atomic.Uint64
	Blocked    atomic.Uint64
}

func New(c config.Config) (*Pool, error) {
	crypto, err := adapter.HTTPClient(c.Markets.Crypto.ProxyURL)
	if err != nil {
		return nil, err
	}
	solana, err := adapter.HTTPClient(c.Markets.Solana.ProxyURL)
	if err != nil {
		return nil, err
	}
	return &Pool{
		BinanceURL: "https://fapi.binance.com", DexURL: "https://api.dexscreener.com",
		RugURL: "https://api.rugcheck.xyz", RPCURL: "https://mainnet.helius-rpc.com/?api-key=" + url.QueryEscape(c.Secrets.Helius),
		crypto: crypto, solana: solana, cfg: c, cache: make(map[string]cached), next: make(map[string]time.Time),
	}, nil
}

func (p *Pool) request(ctx context.Context, service string, interval time.Duration, client *http.Client, method, endpoint string, body, out any) error {
	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for {
		p.mu.Lock()
		now := time.Now()
		at := p.next[service]
		if !now.Before(at) {
			p.next[service] = now.Add(interval)
			p.mu.Unlock()
			break
		}
		p.mu.Unlock()
		if err := adapter.Wait(reqCtx, time.Until(at)); err != nil {
			p.Failures.Add(1)
			return err
		}
	}
	err := adapter.JSON(reqCtx, client, method, endpoint, body, out)
	if err != nil {
		p.Failures.Add(1)
		slog.Warn("enrichment request failed", "service", service, "error", err)
		var httpErr *adapter.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Status == 429 || httpErr.Status == 418) {
			p.mu.Lock()
			p.next[service] = maxTime(p.next[service], time.Now().Add(max(5*time.Second, httpErr.RetryAfter)))
			p.mu.Unlock()
		}
	}
	return err
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (p *Pool) Apply(ctx context.Context, signal model.RawSignal) model.Alert {
	alert := model.Alert{Signal: signal}
	ev := signal.Event
	if ev.SourceID != "binance_futures" && ev.Market != model.Solana {
		return alert
	}
	key := ev.SourceID + "/" + ev.Symbol
	if ev.Market == model.Solana {
		key = "solana/" + ev.Symbol
	}
	value, _, _ := p.group.Do(key, func() (any, error) {
		p.mu.Lock()
		now := time.Now()
		for k, c := range p.cache {
			if !now.Before(c.until) {
				delete(p.cache, k)
			}
		}
		c, ok := p.cache[key]
		p.mu.Unlock()
		if ok {
			return c.metrics, nil
		}
		metrics := p.fetch(ctx, ev)
		p.mu.Lock()
		p.cache[key] = cached{metrics: metrics, until: time.Now().Add(20 * time.Second)}
		p.mu.Unlock()
		return metrics, nil
	})
	alert.Metrics = value.(model.Metrics)
	if alert.Metrics.Blocked {
		p.Blocked.Add(1)
	}
	return alert
}

func (p *Pool) fetch(ctx context.Context, ev model.MarketEvent) model.Metrics {
	var m model.Metrics
	var mu sync.Mutex
	status := func(s string) {
		mu.Lock()
		m.Statuses = append(m.Statuses, s)
		mu.Unlock()
	}
	block := func() {
		mu.Lock()
		m.Blocked = true
		mu.Unlock()
	}
	var g errgroup.Group
	if ev.SourceID == "binance_futures" {
		g.Go(func() error {
			var data struct {
				Value string `json:"openInterest"`
			}
			err := p.request(ctx, "binance", 100*time.Millisecond, p.crypto, "GET",
				p.BinanceURL+"/fapi/v1/openInterest?symbol="+url.QueryEscape(ev.Symbol), nil, &data)
			if err == nil {
				if value, parseErr := strconv.ParseFloat(data.Value, 64); parseErr == nil {
					m.OpenInterest = &value
					return nil
				}
			}
			status("OI unavailable")
			return nil
		})
		g.Go(func() error {
			var data struct {
				Value string `json:"lastFundingRate"`
			}
			err := p.request(ctx, "binance", 100*time.Millisecond, p.crypto, "GET",
				p.BinanceURL+"/fapi/v1/premiumIndex?symbol="+url.QueryEscape(ev.Symbol), nil, &data)
			if err == nil {
				if value, parseErr := strconv.ParseFloat(data.Value, 64); parseErr == nil {
					m.FundingRate = &value
					return nil
				}
			}
			status("funding unavailable")
			return nil
		})
	} else {
		g.Go(func() error {
			var pairs []struct {
				Base struct {
					Address string `json:"address"`
				} `json:"baseToken"`
				Liquidity struct {
					USD *float64 `json:"usd"`
				} `json:"liquidity"`
				MarketCap *float64 `json:"marketCap"`
			}
			err := p.request(ctx, "dex", 200*time.Millisecond, p.solana, "GET",
				p.DexURL+"/tokens/v1/solana/"+url.PathEscape(ev.Symbol), nil, &pairs)
			if err != nil {
				status("DEX snapshot unavailable")
				return nil
			}
			for _, pair := range pairs {
				if pair.Base.Address == ev.Symbol && pair.Liquidity.USD != nil &&
					(m.LiquidityUSD == nil || *pair.Liquidity.USD > *m.LiquidityUSD) {
					m.LiquidityUSD, m.MarketCap = pair.Liquidity.USD, pair.MarketCap
				}
			}
			if m.LiquidityUSD == nil {
				status("DEX snapshot pending indexing")
			} else if *m.LiquidityUSD < p.cfg.Markets.Solana.MinLiquidityUSD {
				block()
			}
			return nil
		})
		g.Go(func() error {
			var data struct {
				Error string `json:"error"`
				Risks []struct {
					Level string `json:"level"`
				} `json:"risks"`
			}
			err := p.request(ctx, "rug", time.Second, p.solana, "GET",
				p.RugURL+"/v1/tokens/"+url.PathEscape(ev.Symbol)+"/report/summary", nil, &data)
			if err != nil || data.Error != "" {
				status("RugCheck unavailable")
				return nil
			}
			for _, risk := range data.Risks {
				if slices.Contains(p.cfg.Markets.Solana.BlockedRiskLevels, risk.Level) {
					block()
				}
			}
			return nil
		})
		g.Go(func() error {
			var data struct {
				Result struct {
					Value *struct {
						Owner string `json:"owner"`
						Data  struct {
							Parsed struct {
								Type string `json:"type"`
								Info struct {
									Mint   json.RawMessage `json:"mintAuthority"`
									Freeze json.RawMessage `json:"freezeAuthority"`
								} `json:"info"`
							} `json:"parsed"`
						} `json:"data"`
					} `json:"value"`
				} `json:"result"`
			}
			body := struct {
				JSONRPC string `json:"jsonrpc"`
				ID      int    `json:"id"`
				Method  string `json:"method"`
				Params  []any  `json:"params"`
			}{"2.0", 1, "getAccountInfo", []any{ev.Symbol, struct {
				Encoding string `json:"encoding"`
			}{"jsonParsed"}}}
			err := p.request(ctx, "rpc", 100*time.Millisecond, p.solana, "POST", p.RPCURL, body, &data)
			v := data.Result.Value
			if err != nil || v == nil || v.Data.Parsed.Type != "mint" ||
				(v.Owner != "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA" && v.Owner != "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb") {
				status("mint permissions unavailable")
				return nil
			}
			for _, field := range []struct {
				name  string
				raw   json.RawMessage
				check bool
			}{{"mint", v.Data.Parsed.Info.Mint, p.cfg.Markets.Solana.BlockMint}, {"freeze", v.Data.Parsed.Info.Freeze, p.cfg.Markets.Solana.BlockFreeze}} {
				if !field.check {
					continue
				}
				if len(field.raw) == 0 {
					status(field.name + " permission unknown")
				} else if !bytes.Equal(field.raw, []byte("null")) {
					var authority string
					if json.Unmarshal(field.raw, &authority) != nil {
						status(field.name + " permission unknown")
					} else if authority != "" {
						block()
					}
				}
			}
			return nil
		})
	}
	_ = g.Wait()
	return m
}

func (p *Pool) Run(ctx context.Context, in <-chan model.RawSignal, out chan<- model.Alert) {
	defer p.crypto.CloseIdleConnections()
	defer p.solana.CloseIdleConnections()
	var g errgroup.Group
	for range p.cfg.Pipeline.Workers {
		g.Go(func() error {
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case signal, ok := <-in:
					if !ok {
						return nil
					}
					alert := p.Apply(ctx, signal)
					if alert.Metrics.Blocked {
						continue
					}
					select {
					case out <- alert:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
		})
	}
	_ = g.Wait()
}
