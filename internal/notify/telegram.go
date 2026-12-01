package notify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type bucket struct {
	tokens, rate float64
	last         time.Time
}

func (b *bucket) delay(now time.Time) time.Duration {
	b.tokens = min(1, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	return time.Duration(max(0, (1-b.tokens)/b.rate) * float64(time.Second))
}

type Notifier struct {
	URL      string
	client   *http.Client
	cfg      config.Config
	chat     bucket
	group    bucket
	Sent     atomic.Uint64
	Failed   atomic.Uint64
	LastSent atomic.Int64
}

func New(c config.Config) (*Notifier, error) {
	client, err := adapter.HTTPClient(c.Notify.Telegram.ProxyURL)
	now := time.Now()
	return &Notifier{URL: "https://api.telegram.org/bot" + c.Secrets.TelegramToken + "/sendMessage",
		client: client, cfg: c, chat: bucket{1, 1, now}, group: bucket{1, 1.0 / 3, now}}, err
}

func (n *Notifier) wait(ctx context.Context) error {
	for {
		now := time.Now()
		delay := n.chat.delay(now)
		if n.cfg.Notify.Telegram.ChatType == "group" {
			delay = max(delay, n.group.delay(now))
		}
		if delay <= 0 {
			n.chat.tokens--
			if n.cfg.Notify.Telegram.ChatType == "group" {
				n.group.tokens--
			}
			return nil
		}
		if err := adapter.Wait(ctx, delay); err != nil {
			return err
		}
	}
}

func (n *Notifier) send(ctx context.Context, text string) error {
	if !n.cfg.Notify.Telegram.Enabled {
		slog.Info("alert", "text", text)
		n.Sent.Add(1)
		n.LastSent.Store(time.Now().UnixNano())
		return nil
	}
	var last error
	for attempt := 0; attempt < 4; attempt++ {
		if err := n.wait(ctx); err != nil {
			return err
		}
		var result struct {
			OK          bool   `json:"ok"`
			ErrorCode   int    `json:"error_code"`
			Description string `json:"description"`
			Parameters  struct {
				RetryAfter int `json:"retry_after"`
			} `json:"parameters"`
		}
		body := struct {
			ChatID         string `json:"chat_id"`
			Text           string `json:"text"`
			DisablePreview bool   `json:"disable_web_page_preview"`
		}{n.cfg.Secrets.TelegramChat, text, true}
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := adapter.JSON(reqCtx, n.client, "POST", n.URL, body, &result)
		cancel()
		if err == nil && result.OK {
			n.Sent.Add(1)
			n.LastSent.Store(time.Now().UnixNano())
			return nil
		}
		if err != nil {
			last = fmt.Errorf("telegram request failed: %w", err)
			if result.Description != "" {
				last = adapter.Sanitize(fmt.Errorf("%w: %s", last, result.Description), n.URL)
			}
		} else {
			last = adapter.Sanitize(fmt.Errorf("telegram API error %d: %s", result.ErrorCode, result.Description), n.URL)
		}
		var httpErr *adapter.HTTPError
		code := result.ErrorCode
		if errors.As(err, &httpErr) {
			code = httpErr.Status
		}
		if code >= 400 && code < 500 && code != 429 {
			break
		}
		delay := time.Duration(1<<attempt) * time.Second
		if code == 429 {
			delay = time.Duration(max(1, result.Parameters.RetryAfter)) * time.Second
			if httpErr != nil {
				delay = max(delay, httpErr.RetryAfter)
			}
		}
		if attempt < 3 {
			if err := adapter.Wait(ctx, delay); err != nil {
				return err
			}
		}
	}
	n.Failed.Add(1)
	return last
}

func (n *Notifier) Run(ctx context.Context, in <-chan model.Alert) {
	defer n.client.CloseIdleConnections()
	for {
		select {
		case <-ctx.Done():
			return
		case alert, ok := <-in:
			if !ok {
				return
			}
			batch := []model.Alert{alert}
			var systems []model.Alert
			if alert.System == "" && len(in)+1 >= n.cfg.Notify.Telegram.StormThreshold {
				timer := time.NewTimer(n.cfg.Notify.Telegram.StormWindow)
			collect:
				for len(batch) < n.cfg.Pipeline.Alerts {
					select {
					case next, open := <-in:
						if !open {
							break collect
						}
						if next.System != "" {
							systems = append(systems, next)
							continue
						}
						batch = append(batch, next)
					case <-timer.C:
						break collect
					case <-ctx.Done():
						timer.Stop()
						return
					}
				}
				timer.Stop()
			}
			texts := []string{Format(batch[0])}
			if len(batch) > 1 {
				texts = []string{summary(batch)}
			}
			for _, system := range systems {
				texts = append(texts, Format(system))
			}
			for _, text := range texts {
				for _, part := range split(text) {
					if err := n.send(ctx, part); err != nil {
						slog.Error("notification failed", "error", err)
					}
				}
			}
		}
	}
}

func summary(batch []model.Alert) string {
	type group struct {
		key     string
		count   int
		symbols []string
	}
	groups := make([]group, 0)
	index := make(map[string]int)
	var system []string
	for _, alert := range batch {
		if alert.System != "" {
			system = append(system, alert.System)
			continue
		}
		s := alert.Signal
		key := string(s.Event.Market) + " [" + s.Event.SourceID + "] " + s.RuleID
		i, exists := index[key]
		if !exists {
			i = len(groups)
			index[key] = i
			groups = append(groups, group{key: key})
		}
		groups[i].count++
		if len(groups[i].symbols) < 6 {
			groups[i].symbols = append(groups[i].symbols, fmt.Sprintf("%s %+.2f%%", s.Event.Symbol, s.ChangePercent))
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Surveil: %d alerts\n%s\n", len(batch), time.Now().Format(time.RFC3339))
	for _, group := range groups {
		fmt.Fprintf(&b, "%s: %d\n%s", group.key, group.count, strings.Join(group.symbols, ", "))
		if group.count > len(group.symbols) {
			fmt.Fprintf(&b, " +%d more", group.count-len(group.symbols))
		}
		b.WriteByte('\n')
	}
	for _, message := range system {
		fmt.Fprintf(&b, "SYSTEM %s\n", message)
	}
	return b.String()
}

func split(text string) []string {
	runes := []rune(text)
	var out []string
	for len(runes) > 2000 {
		out = append(out, string(runes[:2000]))
		runes = runes[2000:]
	}
	return append(out, string(runes))
}

func Format(a model.Alert) string {
	if a.System != "" {
		return "Surveil SYSTEM\n" + a.System
	}
	s, m := a.Signal, a.Metrics
	ev := s.Event
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s [%s]\n%s (%s)\n", ev.Market, ev.Symbol, ev.SourceID, s.RuleID, s.Direction)
	if ev.Price > 0 {
		fmt.Fprintf(&b, "Price: %.8g %s\n", ev.Price, ev.Currency)
		if s.Direction == "change_up" || s.Direction == "change_down" || s.Direction == "volume" && s.ChangePercent != 0 {
			fmt.Fprintf(&b, "Change: %+.2f%%\n", s.ChangePercent)
		}
	}
	if s.WindowVolume > 0 {
		fmt.Fprintf(&b, "Volume: %.4g %s (%.2fx)\n", s.WindowVolume, ev.Currency, s.VolumeRatio)
	}
	if s.WalletCount > 0 {
		fmt.Fprintf(&b, "Independent wallets: %d\n", s.WalletCount)
	}
	if ev.OnChain != nil && ev.OnChain.AmountUSD != nil {
		fmt.Fprintf(&b, "Buy amount: $%.2f\n", *ev.OnChain.AmountUSD)
	}
	for _, metric := range []struct {
		label string
		value *float64
	}{{"OI", m.OpenInterest}, {"Funding", m.FundingRate}, {"Market cap USD", m.MarketCap}, {"Liquidity USD", m.LiquidityUSD}} {
		if metric.value != nil {
			fmt.Fprintf(&b, "%s: %.6g\n", metric.label, *metric.value)
		}
	}
	if len(m.Statuses) > 0 {
		fmt.Fprintf(&b, "%s\n", strings.Join(m.Statuses, "; "))
	}
	zone := "UTC"
	switch ev.Market {
	case model.USStock:
		zone = "America/New_York"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		loc = time.UTC
	}
	fmt.Fprintf(&b, "Local: %s\nMarket: %s\n", ev.EventTime.Local().Format(time.RFC3339), ev.EventTime.In(loc).Format(time.RFC3339))
	if ev.Market == model.Solana {
		fmt.Fprintf(&b, "https://dexscreener.com/solana/%s\nhttps://gmgn.ai/sol/token/%s", url.PathEscape(ev.Symbol), url.PathEscape(ev.Symbol))
	} else if ev.Market == model.Robinhood && ev.OnChain != nil && ev.OnChain.TxSignature != "" {
		fmt.Fprintf(&b, "https://robinhoodchain.blockscout.com/tx/%s", url.PathEscape(ev.OnChain.TxSignature))
	} else {
		symbol := ev.Symbol
		if ev.Market == model.Crypto {
			symbol = "BINANCE:" + symbol
			if ev.SourceID == "binance_futures" {
				symbol += ".P"
			}
		}
		fmt.Fprintf(&b, "https://www.tradingview.com/chart/?symbol=%s", url.QueryEscape(symbol))
		if ev.SourceID == "binance_futures" {
			fmt.Fprintf(&b, "\nhttps://www.binance.com/en/futures/%s", url.PathEscape(ev.Symbol))
		} else if ev.SourceID == "binance_spot" {
			fmt.Fprintf(&b, "\nhttps://www.binance.com/en/trade/%s_%s", url.PathEscape(strings.TrimSuffix(ev.Symbol, ev.Currency)), url.PathEscape(ev.Currency))
		}
	}
	return b.String()
}
