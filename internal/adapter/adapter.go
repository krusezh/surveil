package adapter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/krusezh/surveil/internal/model"
	"golang.org/x/sync/errgroup"
)

type Health struct {
	Connected       bool      `json:"connected"`
	LastTransportAt time.Time `json:"last_transport_at"`
	LastEventAt     time.Time `json:"last_event_at"`
	ReconnectCount  uint64    `json:"reconnect_count"`
	Epoch           uint64    `json:"epoch"`
	Passive         bool      `json:"passive,omitempty"`
	DroppedParses   uint64    `json:"dropped_parses,omitempty"`
	ParseFailures   uint64    `json:"parse_failures,omitempty"`
	PausedUntil     int64     `json:"parser_paused_until,omitempty"`
	BadFrames       uint64    `json:"bad_frames"`
}

type State struct {
	ID            string
	MarketKind    model.Market
	Generation    atomic.Uint64
	Passive       bool
	DroppedParses atomic.Uint64
	ParseFailures atomic.Uint64
	PausedUntil   atomic.Int64
	BadFrames     atomic.Uint64
	connected     atomic.Bool
	transport     atomic.Int64
	event         atomic.Int64
	reconnects    atomic.Uint64
}

func (s *State) Name() string         { return s.ID }
func (s *State) Market() model.Market { return s.MarketKind }
func (s *State) Health() Health {
	h := Health{Connected: s.connected.Load(), ReconnectCount: s.reconnects.Load(), Epoch: s.Generation.Load(),
		Passive: s.Passive, DroppedParses: s.DroppedParses.Load(), ParseFailures: s.ParseFailures.Load(), PausedUntil: s.PausedUntil.Load(),
		BadFrames: s.BadFrames.Load()}
	if n := s.transport.Load(); n != 0 {
		h.LastTransportAt = time.Unix(0, n)
	}
	if n := s.event.Load(); n != 0 {
		h.LastEventAt = time.Unix(0, n)
	}
	return h
}

func (s *State) Begin() {
	s.Generation.Add(1)
	s.connected.Store(true)
	s.transport.Store(time.Now().UnixNano())
}

func (s *State) End() {
	s.connected.Store(false)
	s.Generation.Add(1)
}

func (s *State) Transport() { s.transport.Store(time.Now().UnixNano()) }

type Adapter interface {
	Name() string
	Market() model.Market
	Run(context.Context, *EventSink, <-chan struct{}) error
	Health() Health
}

type EventSink struct {
	Quotes          chan<- model.MarketEvent
	Critical        chan<- model.MarketEvent
	DroppedQuotes   atomic.Uint64
	DroppedCritical atomic.Uint64
	Report          func(string, string)
}

func (s *EventSink) Emit(ctx context.Context, state *State, e model.MarketEvent) {
	e.SourceID, e.Market = state.ID, state.MarketKind
	e.Epoch = state.Generation.Load()
	if e.RecvTime.IsZero() {
		e.RecvTime = time.Now()
	}
	state.event.Store(e.RecvTime.UnixNano())
	state.Transport()
	if e.Type == model.EventQuote {
		select {
		case s.Quotes <- e:
		default:
			s.DroppedQuotes.Add(1)
			if e.VolumeKind == model.VolumeDeltaQuote {
				state.Generation.Add(1)
			}
			s.Report(state.ID, "quote queue overflow")
		}
		return
	}
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case s.Critical <- e:
	case <-ctx.Done():
	case <-timer.C:
		s.DroppedCritical.Add(1)
		s.Report(state.ID, "critical queue overflow; event lost")
	}
}

func HTTPClient(proxyURL string) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	switch proxyURL {
	case "":
	case "direct":
		tr.Proxy = nil
	default:
		u, err := url.Parse(proxyURL)
		if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
			return nil, errors.New("proxy_url must be direct or an HTTP(S) URL")
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: tr}, nil
}

func Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func RunWS(ctx context.Context, state *State, reset <-chan struct{}, endpoint func() string, client *http.Client,
	subscribe func(context.Context, *websocket.Conn) error, consume func(context.Context, []byte) error,
) error {
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		target := endpoint()
		err := session(ctx, state, reset, target, client, subscribe, consume)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var rejected *SubscriptionError
		if errors.As(err, &rejected) {
			return Sanitize(err, target)
		}
		state.reconnects.Add(1)
		if errors.Is(err, errRotate) {
			delay = time.Second
			continue
		}
		slog.Warn("source reconnecting", "source", state.ID, "error", Sanitize(err, target))
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		if err := Wait(ctx, delay+time.Duration(rand.Int64N(int64(delay/2)))); err != nil {
			return err
		}
		delay = min(60*time.Second, delay*2)
	}
	return ctx.Err()
}

var errRotate = errors.New("planned connection rotation")

type SubscriptionError struct{ Message string }

func (e *SubscriptionError) Error() string { return e.Message }

func session(ctx context.Context, state *State, reset <-chan struct{}, endpoint string, client *http.Client,
	subscribe func(context.Context, *websocket.Conn) error, consume func(context.Context, []byte) error,
) error {
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, _, err := websocket.Dial(dialCtx, endpoint, &websocket.DialOptions{HTTPClient: client})
	cancel()
	if err != nil {
		return fmt.Errorf("websocket dial: %w", err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(4 << 20)
	subCtx, subCancel := context.WithTimeout(ctx, time.Minute)
	err = subscribe(subCtx, conn)
	subCancel()
	if err != nil {
		return fmt.Errorf("websocket subscribe: %w", err)
	}
	state.Begin()
	defer state.End()
	g, connCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		for {
			_, data, err := conn.Read(connCtx)
			if err != nil {
				return err
			}
			state.Transport()
			if err := consume(connCtx, data); err != nil {
				var rejected *SubscriptionError
				if errors.As(err, &rejected) {
					return err
				}
				count := state.BadFrames.Add(1)
				if count == 1 || count%100 == 0 {
					slog.Warn("frame skipped", "source", state.ID, "bad_frames", count, "error", Sanitize(err, endpoint))
				}
			}
		}
	})
	g.Go(func() error {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		rotation := time.NewTimer(23*time.Hour + 50*time.Minute)
		defer rotation.Stop()
		for {
			select {
			case <-connCtx.Done():
				return connCtx.Err()
			case <-reset:
				return errRotate
			case <-rotation.C:
				return errRotate
			case <-t.C:
				pingCtx, cancel := context.WithTimeout(connCtx, 10*time.Second)
				err := conn.Ping(pingCtx)
				cancel()
				if err != nil {
					return err
				}
				state.Transport()
			}
		}
	})
	return g.Wait()
}
