package enrich

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestSingleflightPreservesPartialMetricsAndEachRule(t *testing.T) {
	var oi, funding atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "openInterest") {
			oi.Add(1)
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		} else {
			funding.Add(1)
			fmt.Fprint(w, `{"lastFundingRate":"0.001"}`)
		}
	}))
	defer server.Close()
	p, _ := New(config.Defaults())
	p.BinanceURL = server.URL
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			rule := fmt.Sprint(i)
			a := p.Apply(context.Background(), model.RawSignal{RuleID: rule,
				Event: model.MarketEvent{SourceID: "binance_futures", Symbol: "BTCUSDT"}})
			if a.Signal.RuleID != rule || a.Metrics.OpenInterest != nil || a.Metrics.FundingRate == nil || *a.Metrics.FundingRate != 0.001 {
				t.Errorf("partial alert: %+v", a)
			}
		})
	}
	wg.Wait()
	if oi.Load() != 1 || funding.Load() != 1 {
		t.Fatalf("requests OI=%d funding=%d", oi.Load(), funding.Load())
	}
}

func TestSolanaUnknownPassesAndExplicitRiskBlocks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/tokens/"):
			fmt.Fprint(w, `[]`)
		case strings.Contains(r.URL.Path, "danger"):
			fmt.Fprint(w, `{"risks":[{"level":"danger"}]}`)
		case strings.Contains(r.URL.Path, "summary"):
			http.NotFound(w, r)
		default:
			fmt.Fprint(w, `{"jsonrpc":"2.0","result":{"value":null}}`)
		}
	}))
	defer server.Close()
	p, _ := New(config.Defaults())
	p.DexURL, p.RugURL, p.RPCURL = server.URL, server.URL, server.URL
	for _, tc := range []struct {
		symbol string
		block  bool
	}{{"unknown", false}, {"danger", true}} {
		a := p.Apply(context.Background(), model.RawSignal{Event: model.MarketEvent{Market: model.Solana, Symbol: tc.symbol}})
		if a.Metrics.Blocked != tc.block || a.Metrics.LiquidityUSD != nil {
			t.Fatalf("%s: %+v", tc.symbol, a)
		}
	}
}
