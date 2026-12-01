package usstock

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/calendar"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestTradesRespectSessionBoundariesAndResetDaily(t *testing.T) {
	for _, provider := range []string{"finnhub", "alpaca"} {
		t.Run(provider, func(t *testing.T) {
			c := config.Defaults()
			c.Markets.USStock.Provider = provider
			c.Markets.USStock.Symbols = []string{"SPY"}
			cal, err := calendar.New(c)
			if err != nil {
				t.Fatal(err)
			}
			a, err := New(config.NewStore(c), cal)
			if err != nil {
				t.Fatal(err)
			}
			a.Begin()
			quotes := make(chan model.MarketEvent, 4)
			sink := &adapter.EventSink{Quotes: quotes}
			open := time.Date(2026, 3, 9, 13, 30, 0, 0, time.UTC)
			frame := func(at time.Time) []byte {
				if provider == "finnhub" {
					return fmt.Appendf(nil, `{"type":"trade","data":[{"s":"SPY","p":100,"v":2,"t":%d}]}`, at.UnixMilli())
				}
				return fmt.Appendf(nil, `[{"T":"t","S":"SPY","p":100,"s":2,"t":%q}]`, at.Format(time.RFC3339))
			}
			for _, tc := range []struct {
				now, event time.Time
				want       bool
			}{
				{open.Add(-time.Millisecond), open.Add(-time.Millisecond), false},
				{open, open.Add(-time.Millisecond), false},
				{open, open, true},
				{open, open.Add(390 * time.Minute), false},
				{open.Add(390 * time.Minute), open.Add(389 * time.Minute), false},
				{open.AddDate(0, 0, 1), open.AddDate(0, 0, 1), true},
			} {
				if err := a.consume(context.Background(), sink, frame(tc.event), tc.now); err != nil {
					t.Fatal(err)
				}
				if (len(quotes) == 1) != tc.want {
					t.Fatalf("now=%s event=%s pending=%d", tc.now, tc.event, len(quotes))
				}
				if tc.want {
					ev := <-quotes
					if ev.QuoteVolume != 200 || ev.Currency != "USD" {
						t.Fatalf("trade accounting: %+v", ev)
					}
				}
			}
			if a.Generation.Load() != 3 {
				t.Fatalf("session changes did not invalidate baselines: %d", a.Generation.Load())
			}
		})
	}
}

func TestUnwatchedAnchorStaysOutOfTheQuoteQueue(t *testing.T) {
	c := config.Defaults()
	c.Markets.USStock.Symbols = []string{"AAPL"}
	cal, err := calendar.New(c)
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(config.NewStore(c), cal)
	if err != nil {
		t.Fatal(err)
	}
	a.Begin()
	quotes := make(chan model.MarketEvent, 4)
	sink := &adapter.EventSink{Quotes: quotes}
	open := time.Date(2026, 3, 9, 13, 30, 0, 0, time.UTC)
	frame := func(symbol string) []byte {
		return fmt.Appendf(nil, `{"type":"trade","data":[{"s":%q,"p":100,"v":2,"t":%d}]}`, symbol, open.UnixMilli())
	}
	if err := a.consume(context.Background(), sink, frame("SPY"), open); err != nil {
		t.Fatal(err)
	}
	if len(quotes) != 0 {
		t.Fatal("unwatched SPY trade entered the quote queue")
	}
	if err := a.consume(context.Background(), sink, frame("AAPL"), open); err != nil {
		t.Fatal(err)
	}
	if len(quotes) != 1 || (<-quotes).Symbol != "AAPL" {
		t.Fatal("watched trade was dropped")
	}
}

func TestSubscriptionErrorsRetainProviderReason(t *testing.T) {
	for _, tc := range []struct{ provider, frame string }{
		{"finnhub", `{"type":"error","error":"subscription limit exceeded"}`},
		{"alpaca", `[{"T":"error","code":405,"msg":"subscription limit exceeded"}]`},
	} {
		c := config.Defaults()
		c.Markets.USStock.Provider = tc.provider
		cal, err := calendar.New(c)
		if err != nil {
			t.Fatal(err)
		}
		a, err := New(config.NewStore(c), cal)
		if err != nil {
			t.Fatal(err)
		}
		err = a.consume(context.Background(), &adapter.EventSink{}, []byte(tc.frame), time.Now())
		var rejected *adapter.SubscriptionError
		if !errors.As(err, &rejected) || !strings.Contains(err.Error(), "subscription limit exceeded") {
			t.Fatalf("provider rejection lost: %v", err)
		}
	}
}
