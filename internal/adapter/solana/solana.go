package solana

import (
	"bytes"
	"container/list"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
	"golang.org/x/sync/errgroup"
)

const (
	usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
	usdt = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
	wsol = "So11111111111111111111111111111111111111112"
)

type Pump struct {
	*adapter.State
	client *http.Client
}

func NewPump(c config.Config) (*Pump, error) {
	client, err := adapter.HTTPClient(c.Markets.Solana.ProxyURL)
	return &Pump{State: &adapter.State{ID: "pumpportal", MarketKind: model.Solana}, client: client}, err
}

func (p *Pump) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer p.client.CloseIdleConnections()
	return adapter.RunWS(ctx, p.State, reset, func() string { return "wss://pumpportal.fun/api/data" }, p.client,
		func(ctx context.Context, conn *websocket.Conn) error {
			return wsjson.Write(ctx, conn, struct {
				Method string `json:"method"`
			}{"subscribeMigration"})
		},
		func(ctx context.Context, data []byte) error {
			var ev struct {
				Mint      string `json:"mint"`
				Type      string `json:"txType"`
				Signature string `json:"signature"`
			}
			if err := json.Unmarshal(data, &ev); err != nil {
				return err
			}
			if ev.Type == "migrate" && ev.Mint != "" {
				sink.Emit(ctx, p.State, model.MarketEvent{Symbol: ev.Mint, EventTime: time.Now(),
					Type: model.EventLaunchpadMigration, OnChain: &model.OnChainMeta{TxSignature: ev.Signature, Launchpad: "pumpfun"}})
			}
			return nil
		})
}

type Transaction struct {
	Signature string          `json:"signature"`
	Type      string          `json:"type"`
	Timestamp int64           `json:"timestamp"`
	Error     json.RawMessage `json:"transactionError"`
	Tokens    []struct {
		From   string  `json:"fromUserAccount"`
		To     string  `json:"toUserAccount"`
		Mint   string  `json:"mint"`
		Amount float64 `json:"tokenAmount"`
	} `json:"tokenTransfers"`
	Native []struct {
		From   string `json:"fromUserAccount"`
		To     string `json:"toUserAccount"`
		Amount int64  `json:"amount"`
	} `json:"nativeTransfers"`
}

type seenEntry struct {
	signature string
	until     time.Time
}

type signatures struct {
	mu    sync.Mutex
	order list.List
	items map[string]*list.Element
}

func (s *signatures) take(signature string, at time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.items[signature]; item != nil {
		if at.Before(item.Value.(seenEntry).until) {
			s.order.MoveToFront(item)
			return false
		}
		s.order.Remove(item)
		delete(s.items, signature)
	}
	item := s.order.PushFront(seenEntry{signature, at.Add(15 * time.Minute)})
	s.items[signature] = item
	for len(s.items) > 4096 {
		last := s.order.Back()
		delete(s.items, last.Value.(seenEntry).signature)
		s.order.Remove(last)
	}
	return true
}

func (s *signatures) remove(signature string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.items[signature]; item != nil {
		s.order.Remove(item)
		delete(s.items, signature)
	}
}

type Helius struct {
	*adapter.State
	ParseURL string
	store    *config.Store
	client   *http.Client
	pending  chan pendingTx
	hooks    chan []Transaction
	seen     signatures
}

type pendingTx struct {
	signature string
	epoch     uint64
}

func NewHelius(store *config.Store) (*Helius, error) {
	c := store.Load().Config
	client, err := adapter.HTTPClient(c.Markets.Solana.ProxyURL)
	return &Helius{
		State:    &adapter.State{ID: "helius", MarketKind: model.Solana, Passive: c.Markets.Solana.Mode == "webhook"},
		ParseURL: "https://mainnet.helius-rpc.com/v0/transactions/?api-key=" + url.QueryEscape(c.Secrets.Helius),
		store:    store, client: client, pending: make(chan pendingTx, 256), hooks: make(chan []Transaction, 16),
		seen: signatures{items: make(map[string]*list.Element)},
	}, err
}

func (h *Helius) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer h.client.CloseIdleConnections()
	c := h.store.Load().Config
	if c.Markets.Solana.Mode == "webhook" {
		h.Begin()
		defer h.End()
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case txs := <-h.hooks:
				h.publish(ctx, sink, txs, true)
			case <-reset:
				h.Generation.Add(1)
			}
		}
	}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return h.parse(ctx, sink) })
	g.Go(func() error {
		endpoint := "wss://mainnet.helius-rpc.com/?api-key=" + url.QueryEscape(c.Secrets.Helius)
		return adapter.RunWS(ctx, h.State, reset, func() string { return endpoint }, h.client,
			func(ctx context.Context, conn *websocket.Conn) error {
				for i, wallet := range h.store.Load().Config.Markets.Solana.Wallets {
					request := struct {
						Version string `json:"jsonrpc"`
						ID      int    `json:"id"`
						Method  string `json:"method"`
						Params  []any  `json:"params"`
					}{"2.0", i + 1, "logsSubscribe", []any{
						struct {
							Mentions []string `json:"mentions"`
						}{[]string{wallet}},
						struct {
							Commitment string `json:"commitment"`
						}{"confirmed"},
					}}
					if err := wsjson.Write(ctx, conn, request); err != nil {
						return err
					}
					if err := adapter.Wait(ctx, config.SolanaSubscribePace); err != nil {
						return err
					}
				}
				return nil
			},
			func(_ context.Context, data []byte) error {
				var msg struct {
					Method string          `json:"method"`
					Error  json.RawMessage `json:"error"`
					Params struct {
						Result struct {
							Value struct {
								Signature string          `json:"signature"`
								Err       json.RawMessage `json:"err"`
							} `json:"value"`
						} `json:"result"`
					} `json:"params"`
				}
				if err := json.Unmarshal(data, &msg); err != nil {
					return err
				}
				if len(msg.Error) > 0 && !bytes.Equal(msg.Error, []byte("null")) {
					return &adapter.SubscriptionError{Message: fmt.Sprintf("Helius subscription rejected: %s", msg.Error)}
				}
				v := msg.Params.Result.Value
				if msg.Method != "logsNotification" || !bytes.Equal(v.Err, []byte("null")) || v.Signature == "" {
					return nil
				}
				if time.Until(time.Unix(h.PausedUntil.Load(), 0)) > time.Minute {
					h.DroppedParses.Add(1)
					return nil
				}
				if h.seen.take(v.Signature, time.Now()) {
					select {
					case h.pending <- pendingTx{v.Signature, h.Generation.Load()}:
					default:
						h.seen.remove(v.Signature)
						h.DroppedParses.Add(1)
						sink.Report(h.ID, "transaction parse queue overflow")
					}
				}
				return nil
			})
	})
	return g.Wait()
}

func (h *Helius) parse(ctx context.Context, sink *adapter.EventSink) error {
	var next time.Time
	for {
		var first pendingTx
		select {
		case <-ctx.Done():
			return ctx.Err()
		case first = <-h.pending:
		}
		if first.epoch != h.Generation.Load() {
			h.DroppedParses.Add(1)
			continue
		}
		if err := adapter.Wait(ctx, time.Until(next)); err != nil {
			return err
		}
		batch := []string{first.signature}
	collect:
		for len(batch) < 100 {
			select {
			case item := <-h.pending:
				if item.epoch == first.epoch {
					batch = append(batch, item.signature)
				} else {
					h.DroppedParses.Add(1)
				}
			default:
				break collect
			}
		}
		var raw json.RawMessage
		reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := adapter.JSON(reqCtx, h.client, "POST", h.ParseURL,
			struct {
				Transactions []string `json:"transactions"`
			}{batch}, &raw)
		cancel()
		next = time.Now().Add(500 * time.Millisecond)
		if err != nil {
			h.ParseFailures.Add(1)
			h.DroppedParses.Add(uint64(len(batch)))
			slog.Warn("transaction parsing failed", "source", h.ID, "error", err)
			sink.Report(h.ID, "transaction parsing unavailable; unparsed events omitted")
			var httpErr *adapter.HTTPError
			if errors.As(err, &httpErr) {
				lower := bytes.ToLower(raw)
				switch {
				case httpErr.Status == 402 || bytes.Contains(lower, []byte("credit")) || bytes.Contains(lower, []byte("quota")):
					pause := time.Hour
					if httpErr.RetryAfter > 0 {
						pause = httpErr.RetryAfter
					}
					next = time.Now().Add(pause)
					h.PausedUntil.Store(next.Unix())
					sink.Report(h.ID, "free credit quota exhausted; parser paused before recovery probe")
				case httpErr.Status == 429:
					next = time.Now().Add(max(time.Second, httpErr.RetryAfter))
				case httpErr.Status == 401 || httpErr.Status == 403:
					next = time.Now().Add(time.Hour)
				}
			}
			h.PausedUntil.Store(next.Unix())
			if time.Until(next) > time.Minute {
			discard:
				for {
					select {
					case <-h.pending:
						h.DroppedParses.Add(1)
					default:
						break discard
					}
				}
			}
			continue
		}
		h.PausedUntil.Store(0)
		if first.epoch != h.Generation.Load() {
			h.DroppedParses.Add(uint64(len(batch)))
			continue
		}
		var txs []Transaction
		if err := json.Unmarshal(raw, &txs); err != nil {
			h.ParseFailures.Add(1)
			h.DroppedParses.Add(uint64(len(batch)))
			slog.Warn("transaction response invalid", "source", h.ID, "error", err)
			sink.Report(h.ID, "unexpected transaction parser response")
			continue
		}
		returned := make(map[string]bool, len(txs))
		for _, tx := range txs {
			returned[tx.Signature] = true
		}
		for _, signature := range batch {
			if !returned[signature] {
				h.DroppedParses.Add(1)
				sink.Report(h.ID, "transaction not indexed by parser")
			}
		}
		h.publish(ctx, sink, txs, false)
	}
}

func (h *Helius) publish(ctx context.Context, sink *adapter.EventSink, txs []Transaction, dedup bool) {
	wallets := h.store.Load().Config.Markets.Solana.Wallets
	for _, tx := range txs {
		if dedup && !h.seen.take(tx.Signature, time.Now()) {
			continue
		}
		for _, ev := range buys(tx, wallets) {
			sink.Emit(ctx, h.State, ev)
		}
	}
}

func (h *Helius) Webhook(sink *adapter.EventSink) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(h.store.Load().Config.Secrets.Webhook)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var txs []Transaction
		body := http.MaxBytesReader(w, r.Body, 1<<20)
		if err := json.NewDecoder(body).Decode(&txs); err != nil {
			http.Error(w, "invalid transaction payload", http.StatusBadRequest)
			return
		}
		select {
		case h.hooks <- txs:
			h.Transport()
			w.WriteHeader(http.StatusAccepted)
		case <-r.Context().Done():
		default:
			h.DroppedParses.Add(uint64(len(txs)))
			sink.Report(h.ID, "webhook queue full; request rejected for retry")
			http.Error(w, "queue full", http.StatusServiceUnavailable)
		}
	}
}

func buys(tx Transaction, wallets []string) []model.MarketEvent {
	if tx.Type != "SWAP" || len(tx.Error) > 0 && !bytes.Equal(tx.Error, []byte("null")) {
		return nil
	}
	var out []model.MarketEvent
	for _, wallet := range wallets {
		net := make(map[string]float64)
		nativeSpent := int64(0)
		for _, transfer := range tx.Tokens {
			if transfer.To == wallet {
				net[transfer.Mint] += transfer.Amount
			}
			if transfer.From == wallet {
				net[transfer.Mint] -= transfer.Amount
			}
		}
		for _, transfer := range tx.Native {
			if transfer.From == wallet {
				nativeSpent += transfer.Amount
			}
			if transfer.To == wallet {
				nativeSpent -= transfer.Amount
			}
		}
		spent := nativeSpent > 0
		var gained []string
		for mint, amount := range net {
			spent = spent || amount < 0
			if amount > 0 && !slices.Contains([]string{usdc, usdt, wsol}, mint) {
				gained = append(gained, mint)
			}
		}
		if !spent {
			continue
		}
		slices.Sort(gained)
		for _, mint := range gained {
			meta := &model.OnChainMeta{TxSignature: tx.Signature, Wallet: wallet}
			if dollars := -net[usdc] - net[usdt]; dollars > 0 && len(gained) == 1 {
				meta.AmountUSD = &dollars
			}
			out = append(out, model.MarketEvent{Market: model.Solana, Symbol: mint, EventTime: time.Unix(tx.Timestamp, 0),
				Type: model.EventSmartMoneyBuy, OnChain: meta})
		}
	}
	return out
}
