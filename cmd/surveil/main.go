package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/adapter/binance"
	"github.com/krusezh/surveil/internal/adapter/robinhood"
	"github.com/krusezh/surveil/internal/adapter/solana"
	"github.com/krusezh/surveil/internal/adapter/usstock"
	"github.com/krusezh/surveil/internal/calendar"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/engine"
	"github.com/krusezh/surveil/internal/enrich"
	"github.com/krusezh/surveil/internal/guard"
	"github.com/krusezh/surveil/internal/model"
	"github.com/krusezh/surveil/internal/notify"
)

func main() {
	path := flag.String("config", "configs/config.yaml", "configuration file")
	check := flag.Bool("check", false, "validate configuration and exit")
	flag.Parse()
	c, err := config.Load(*path)
	if err != nil {
		slog.Error("configuration failed", "error", err)
		os.Exit(1)
	}
	for _, warning := range c.Warnings() {
		slog.Warn("configuration warning", "reason", warning)
	}
	if *check {
		fmt.Println("configuration valid")
		return
	}
	a, err := newApplication(*path, c)
	if err == nil {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		err = a.run(ctx)
	}
	if err != nil {
		slog.Error("surveil stopped", "error", err)
		os.Exit(1)
	}
}

type application struct {
	path       string
	store      *config.Store
	cal        *calendar.Calendar
	sources    []adapter.Adapter
	byName     map[string]adapter.Adapter
	resets     map[string]chan struct{}
	sink       *adapter.EventSink
	engine     *engine.Engine
	pool       *enrich.Pool
	notifier   *notify.Notifier
	helius     *solana.Helius
	quotes     chan model.MarketEvent
	critical   chan model.MarketEvent
	signals    chan model.RawSignal
	enriched   chan model.Alert
	alerts     chan model.Alert
	system     chan model.Alert
	reportMu   sync.Mutex
	reportCold guard.Cooldown
	systemLost atomic.Uint64
	up         atomic.Bool
}

func newApplication(path string, c config.Config) (*application, error) {
	cal, err := calendar.New(c)
	if err != nil {
		return nil, err
	}
	pool, err := enrich.New(c)
	if err != nil {
		return nil, err
	}
	notifier, err := notify.New(c)
	if err != nil {
		return nil, err
	}
	a := &application{
		path: path, store: config.NewStore(c), cal: cal, pool: pool, notifier: notifier,
		byName: make(map[string]adapter.Adapter), resets: make(map[string]chan struct{}),
		quotes: make(chan model.MarketEvent, c.Pipeline.Quotes), critical: make(chan model.MarketEvent, c.Pipeline.Critical),
		signals: make(chan model.RawSignal, c.Pipeline.Signals), enriched: make(chan model.Alert, c.Pipeline.Alerts),
		alerts: make(chan model.Alert, c.Pipeline.Alerts), system: make(chan model.Alert, 32),
		reportCold: make(guard.Cooldown),
	}
	a.sink = &adapter.EventSink{Quotes: a.quotes, Critical: a.critical, Report: a.report}
	a.engine = engine.New(a.store, func(source string) uint64 { return a.byName[source].Health().Epoch }, a.report)
	if c.Markets.Crypto.Enabled {
		for _, kind := range []struct{ enabled, futures bool }{{c.Markets.Crypto.Spot, false}, {c.Markets.Crypto.Futures, true}} {
			if !kind.enabled {
				continue
			}
			source, err := binance.New(a.store, kind.futures)
			if err != nil {
				return nil, err
			}
			a.add(source)
		}
	}
	if c.Markets.USStock.Enabled {
		source, err := usstock.New(a.store, cal)
		if err != nil {
			return nil, err
		}
		a.add(source)
	}
	if c.Markets.Solana.Enabled {
		if len(c.Markets.Solana.Wallets) > 0 {
			helius, err := solana.NewHelius(a.store)
			if err != nil {
				return nil, err
			}
			a.helius = helius
			a.add(helius)
		}
		if c.Markets.Solana.PumpPortal {
			pump, err := solana.NewPump(c)
			if err != nil {
				return nil, err
			}
			a.add(pump)
		}
	}
	if c.Markets.Robinhood.Enabled {
		source, err := robinhood.New(a.store)
		if err != nil {
			return nil, err
		}
		a.add(source)
	}
	return a, nil
}

func (a *application) add(source adapter.Adapter) {
	a.sources = append(a.sources, source)
	a.byName[source.Name()] = source
	a.resets[source.Name()] = make(chan struct{}, 1)
}

func (a *application) report(source, message string) {
	now := time.Now()
	a.reportMu.Lock()
	a.reportCold.Clean(now)
	allowed := a.reportCold.Take(source+"\x00"+message, now, 10*time.Minute)
	a.reportMu.Unlock()
	if !allowed {
		return
	}
	slog.Error("source degraded", "source", source, "reason", message)
	select {
	case a.system <- model.Alert{System: source + ": " + message}:
	default:
		a.systemLost.Add(1)
		slog.Error("system notification queue overflow")
	}
}

func (a *application) reload() {
	old := a.store.Load()
	if err := a.store.Reload(a.path); err != nil {
		slog.Error("reload rejected", "error", err)
		return
	}
	next := a.store.Load()
	for _, warning := range next.Config.Warnings() {
		slog.Warn("configuration warning", "reason", warning)
	}
	for _, source := range a.sources {
		if old.Config.SubscriptionKey(source.Name()) != next.Config.SubscriptionKey(source.Name()) {
			select {
			case a.resets[source.Name()] <- struct{}{}:
			default:
			}
		}
	}
	slog.Info("configuration reloaded", "revision", next.Revision)
}

func (a *application) health(w http.ResponseWriter, _ *http.Request) {
	type sourceHealth struct {
		adapter.Health
		Trading bool `json:"trading"`
	}
	sources := make(map[string]sourceHealth, len(a.sources))
	now := time.Now()
	ready := a.up.Load()
	for _, source := range a.sources {
		health := source.Health()
		active := a.cal.Active(source.Market(), now)
		sources[source.Name()] = sourceHealth{health, active}
		ready = ready && guard.Ready(health, active, now)
	}
	w.Header().Set("Content-Type", "application/json")
	if !ready {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(struct {
		OK              bool                    `json:"ok"`
		ConfigRevision  uint64                  `json:"config_revision"`
		Sources         map[string]sourceHealth `json:"sources"`
		Queues          map[string]int          `json:"queues"`
		DroppedQuotes   uint64                  `json:"dropped_quotes"`
		DroppedCritical uint64                  `json:"dropped_critical"`
		DroppedSignals  uint64                  `json:"dropped_signals"`
		DroppedSystem   uint64                  `json:"dropped_system"`
		Cooldowns       int64                   `json:"cooldowns"`
		Cooled          uint64                  `json:"cooled"`
		EnrichFailures  uint64                  `json:"enrich_failures"`
		RiskBlocked     uint64                  `json:"risk_blocked"`
		Sent            uint64                  `json:"sent"`
		SendFailures    uint64                  `json:"send_failures"`
		LastSent        int64                   `json:"last_sent_unix_nano"`
	}{
		ready, a.store.Load().Revision, sources,
		map[string]int{"quotes": len(a.quotes), "critical": len(a.critical), "signals": len(a.signals), "alerts": len(a.alerts)},
		a.sink.DroppedQuotes.Load(), a.sink.DroppedCritical.Load(), a.engine.Dropped.Load(), a.systemLost.Load(),
		a.engine.Active.Load(), a.engine.Cooled.Load(), a.pool.Failures.Load(), a.pool.Blocked.Load(),
		a.notifier.Sent.Load(), a.notifier.Failed.Load(), a.notifier.LastSent.Load(),
	})
}

func (a *application) run(ctx context.Context) error {
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.health)
	if a.helius != nil && a.store.Load().Config.Markets.Solana.Mode == "webhook" {
		mux.HandleFunc("POST /webhooks/helius", a.helius.Webhook(a.sink))
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	listener, err := net.Listen("tcp", a.store.Load().Config.Server.ListenAddr)
	if err != nil {
		return err
	}
	failures := make(chan error, 1)
	fail := func(err error) {
		select {
		case failures <- err:
		default:
		}
		stop()
	}
	var serving sync.WaitGroup
	serving.Go(func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fail(err)
		}
	})
	var producers sync.WaitGroup
	for _, source := range a.sources {
		producers.Go(func() {
			if err := source.Run(runCtx, a.sink, a.resets[source.Name()]); runCtx.Err() == nil {
				fail(fmt.Errorf("source %s stopped: %w", source.Name(), err))
			}
		})
	}
	producers.Go(func() { guard.Watch(runCtx, a.sources, a.resets, a.cal, a.report) })
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	producers.Go(func() {
		for {
			select {
			case <-runCtx.Done():
				return
			case <-hup:
				a.reload()
			}
		}
	})
	engineDone := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() {
		defer close(engineDone)
		defer close(a.signals)
		a.engine.Run(workCtx, a.quotes, a.critical, a.signals)
	})
	workers.Go(func() {
		defer close(a.enriched)
		a.pool.Run(workCtx, a.signals, a.enriched)
	})
	workers.Go(func() {
		defer close(a.alerts)
		enriched, system := (<-chan model.Alert)(a.enriched), (<-chan model.Alert)(a.system)
		for enriched != nil || system != nil {
			var alert model.Alert
			var ok bool
			select {
			case <-workCtx.Done():
				return
			case alert, ok = <-enriched:
				if !ok {
					enriched = nil
					continue
				}
			case alert, ok = <-system:
				if !ok {
					system = nil
					continue
				}
			}
			select {
			case a.alerts <- alert:
			case <-workCtx.Done():
				return
			}
		}
	})
	workers.Go(func() { a.notifier.Run(workCtx, a.alerts) })
	a.up.Store(true)
	slog.Info("surveil running", "listen", listener.Addr().String(), "sources", len(a.sources))
	<-runCtx.Done()
	a.up.Store(false)
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	force := time.AfterFunc(5*time.Second, cancelWork)
	defer force.Stop()
	_ = server.Shutdown(drain)
	_ = server.Close()
	serving.Wait()
	producers.Wait()
	close(a.quotes)
	close(a.critical)
	<-engineDone
	close(a.system)
	workers.Wait()
	select {
	case err := <-failures:
		return err
	default:
		return nil
	}
}
