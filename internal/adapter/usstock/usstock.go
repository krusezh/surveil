package usstock

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/calendar"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type Adapter struct {
	*adapter.State
	store        *config.Store
	cal          *calendar.Calendar
	client       *http.Client
	sessionStart time.Time
}

func New(store *config.Store, cal *calendar.Calendar) (*Adapter, error) {
	c := store.Load().Config.Markets.USStock
	client, err := adapter.HTTPClient(c.ProxyURL)
	return &Adapter{State: &adapter.State{ID: c.Provider, MarketKind: model.USStock}, store: store, cal: cal, client: client}, err
}

func (a *Adapter) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer a.client.CloseIdleConnections()
	c := a.store.Load().Config
	endpoint := "wss://ws.finnhub.io?token=" + url.QueryEscape(c.Secrets.Finnhub)
	if a.ID == "alpaca" {
		endpoint = "wss://stream.data.alpaca.markets/v2/iex"
	}
	subscribe := func(ctx context.Context, conn *websocket.Conn) error {
		symbols := config.StockSymbols(a.store.Load().Config.Markets.USStock.Symbols)
		if a.ID == "finnhub" {
			for _, symbol := range symbols {
				if err := wsjson.Write(ctx, conn, struct {
					Type   string `json:"type"`
					Symbol string `json:"symbol"`
				}{"subscribe", symbol}); err != nil {
					return err
				}
				if err := adapter.Wait(ctx, 20*time.Millisecond); err != nil {
					return err
				}
			}
			return nil
		}
		var messages []struct {
			Type string `json:"T"`
			Msg  string `json:"msg"`
			Code int    `json:"code"`
		}
		if err := wsjson.Read(ctx, conn, &messages); err != nil {
			return err
		}
		if err := wsjson.Write(ctx, conn, struct {
			Action string `json:"action"`
			Key    string `json:"key"`
			Secret string `json:"secret"`
		}{"auth", c.Secrets.AlpacaKey, c.Secrets.AlpacaSecret}); err != nil {
			return err
		}
		if err := wsjson.Read(ctx, conn, &messages); err != nil {
			return err
		}
		if len(messages) != 1 || messages[0].Type != "success" || messages[0].Msg != "authenticated" {
			return &adapter.SubscriptionError{Message: fmt.Sprintf("Alpaca authentication rejected: %+v", messages)}
		}
		return wsjson.Write(ctx, conn, struct {
			Action string   `json:"action"`
			Trades []string `json:"trades"`
		}{"subscribe", symbols})
	}
	return adapter.RunWS(ctx, a.State, reset, func() string { return endpoint }, a.client, subscribe,
		func(ctx context.Context, data []byte) error {
			return a.consume(ctx, sink, data, time.Now())
		})
}

func (a *Adapter) consume(ctx context.Context, sink *adapter.EventSink, data []byte, now time.Time) error {
	var events []model.MarketEvent
	if a.ID == "finnhub" {
		var frame struct {
			Type  string `json:"type"`
			Error string `json:"error"`
			Data  []struct {
				Price  float64 `json:"p"`
				Volume float64 `json:"v"`
				Symbol string  `json:"s"`
				Time   int64   `json:"t"`
			} `json:"data"`
		}
		if err := json.Unmarshal(data, &frame); err != nil {
			return err
		}
		if frame.Type == "error" {
			return &adapter.SubscriptionError{Message: "Finnhub subscription rejected: " + frame.Error}
		}
		for _, trade := range frame.Data {
			events = append(events, model.MarketEvent{Symbol: trade.Symbol, Price: trade.Price,
				QuoteVolume: trade.Price * trade.Volume, Currency: "USD", EventTime: time.UnixMilli(trade.Time)})
		}
	} else {
		var frames []struct {
			Type   string    `json:"T"`
			Symbol string    `json:"S"`
			Price  float64   `json:"p"`
			Volume float64   `json:"s"`
			Time   time.Time `json:"t"`
			Msg    string    `json:"msg"`
			Code   int       `json:"code"`
		}
		if err := json.Unmarshal(data, &frames); err != nil {
			return err
		}
		for _, trade := range frames {
			if trade.Type == "error" {
				return &adapter.SubscriptionError{Message: fmt.Sprintf("Alpaca subscription error %d: %s", trade.Code, trade.Msg)}
			}
			if trade.Type == "t" {
				events = append(events, model.MarketEvent{Symbol: trade.Symbol, Price: trade.Price,
					QuoteVolume: trade.Price * trade.Volume, Currency: "USD", EventTime: trade.Time})
			}
		}
	}
	for _, ev := range events {
		if ev.EventTime.UnixNano() < 0 {
			return fmt.Errorf("event time before unix epoch")
		}
	}
	session, active := a.cal.Current(model.USStock, now)
	if !active {
		return nil
	}
	if !session.Start.Equal(a.sessionStart) {
		a.Generation.Add(1)
		a.sessionStart = session.Start
	}
	watched := a.store.Load().Config.Markets.USStock.Symbols
	for _, ev := range events {
		if slices.Contains(watched, ev.Symbol) && !ev.EventTime.Before(session.Start) && ev.EventTime.Before(session.End) {
			sink.Emit(ctx, a.State, ev)
		}
	}
	return nil
}
