package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type Adapter struct {
	*adapter.State
	store  *config.Store
	client *http.Client
}

func New(store *config.Store, futures bool) (*Adapter, error) {
	client, err := adapter.HTTPClient(store.Load().Config.Markets.Crypto.ProxyURL)
	id := "binance_spot"
	if futures {
		id = "binance_futures"
	}
	return &Adapter{State: &adapter.State{ID: id, MarketKind: model.Crypto}, store: store, client: client}, err
}

func (a *Adapter) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer a.client.CloseIdleConnections()
	host := a.store.Load().Config.Markets.Crypto.SpotURL
	if a.ID == "binance_futures" {
		host = a.store.Load().Config.Markets.Crypto.FuturesURL
	}
	subscribe := func(ctx context.Context, conn *websocket.Conn) error {
		c := a.store.Load().Config.Markets.Crypto
		streams := []string{}
		if c.AllMarket {
			streams = append(streams, "!miniTicker@arr")
		}
		for _, symbol := range c.Symbols {
			streams = append(streams, strings.ToLower(symbol)+"@aggTrade")
			if !c.AllMarket {
				streams = append(streams, strings.ToLower(symbol)+"@miniTicker")
			}
		}
		id := 0
		for batch := range slices.Chunk(streams, 200) {
			if id > 0 {
				if err := adapter.Wait(ctx, 250*time.Millisecond); err != nil {
					return err
				}
			}
			id++
			if err := wsjson.Write(ctx, conn, struct {
				Method string   `json:"method"`
				Params []string `json:"params"`
				ID     int      `json:"id"`
			}{"SUBSCRIBE", batch, id}); err != nil {
				return err
			}
		}
		return nil
	}
	return adapter.RunWS(ctx, a.State, reset, func() string { return host }, a.client, subscribe,
		func(ctx context.Context, data []byte) error {
			var frame struct {
				Stream string          `json:"stream"`
				Data   json.RawMessage `json:"data"`
				Code   *int            `json:"code"`
				Msg    string          `json:"msg"`
			}
			if err := json.Unmarshal(data, &frame); err != nil {
				return err
			}
			if frame.Code != nil {
				return &adapter.SubscriptionError{Message: fmt.Sprintf("Binance subscription error %d: %s", *frame.Code, frame.Msg)}
			}
			if len(frame.Data) == 0 {
				return nil
			}
			events, err := decode(frame.Data)
			if err != nil {
				return err
			}
			for _, e := range events {
				sink.Emit(ctx, a.State, e)
			}
			return nil
		})
}

type tick struct {
	Type   string `json:"e"`
	Time   int64  `json:"E"`
	Symbol string `json:"s"`
	Close  string `json:"c"`
	Price  string `json:"p"`
	Volume string `json:"q"`
}

func decode(data []byte) ([]model.MarketEvent, error) {
	var ticks []tick
	if len(data) > 0 && data[0] == '[' {
		if err := json.Unmarshal(data, &ticks); err != nil {
			return nil, err
		}
	} else {
		var t tick
		if err := json.Unmarshal(data, &t); err != nil {
			return nil, err
		}
		ticks = append(ticks, t)
	}
	out := make([]model.MarketEvent, 0, len(ticks))
	for _, t := range ticks {
		if !strings.HasSuffix(t.Symbol, "USDT") && !strings.HasSuffix(t.Symbol, "USDC") {
			continue
		}
		price, err := strconv.ParseFloat(t.Close, 64)
		kind := model.VolumeRolling24hQuote
		if t.Type == "aggTrade" {
			price, err = strconv.ParseFloat(t.Price, 64)
			kind = model.VolumeDeltaQuote
		}
		if err != nil {
			return nil, err
		}
		volume, err := strconv.ParseFloat(t.Volume, 64)
		if err != nil {
			return nil, err
		}
		if kind == model.VolumeDeltaQuote {
			volume *= price
		}
		at := time.UnixMilli(t.Time)
		if at.UnixNano() < 0 {
			return nil, fmt.Errorf("event time before unix epoch")
		}
		currency := "USDT"
		if strings.HasSuffix(t.Symbol, "USDC") {
			currency = "USDC"
		}
		out = append(out, model.MarketEvent{Symbol: t.Symbol, Currency: currency, Price: price,
			QuoteVolume: volume, VolumeKind: kind, EventTime: at})
	}
	return out, nil
}
