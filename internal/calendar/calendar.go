package calendar

import (
	"slices"
	"time"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type Calendar struct {
	us *time.Location
	c  config.Config
}

type Session struct{ Start, End time.Time }

func New(c config.Config) (*Calendar, error) {
	us, err := time.LoadLocation("America/New_York")
	if err != nil {
		return nil, err
	}
	return &Calendar{us: us, c: c}, nil
}

func (c *Calendar) Location(m model.Market) *time.Location {
	switch m {
	case model.USStock:
		return c.us
	default:
		return time.UTC
	}
}

func (c *Calendar) sessions(m model.Market, at time.Time) []Session {
	at = at.In(c.Location(m))
	if at.Weekday() == time.Saturday || at.Weekday() == time.Sunday {
		return nil
	}
	day := at.Format(time.DateOnly)
	var times [][2]string
	switch m {
	case model.USStock:
		if slices.Contains(c.c.Markets.USStock.Holidays, day) {
			return nil
		}
		end := "16:00"
		if early := c.c.Markets.USStock.EarlyCloses[day]; early != "" {
			end = early
		}
		times = [][2]string{{"09:30", end}}
		if c.c.Markets.USStock.ExtendedHours {
			closeAt, _ := time.Parse("15:04", end)
			times = [][2]string{{"04:00", closeAt.Add(4 * time.Hour).Format("15:04")}}
		}
	}
	out := make([]Session, 0, len(times))
	for _, pair := range times {
		start, _ := time.ParseInLocation("2006-01-02 15:04", day+" "+pair[0], at.Location())
		end, _ := time.ParseInLocation("2006-01-02 15:04", day+" "+pair[1], at.Location())
		out = append(out, Session{start, end})
	}
	return out
}

func (c *Calendar) Active(m model.Market, at time.Time) bool {
	if m == model.Crypto || m == model.Solana || m == model.Robinhood {
		return true
	}
	_, ok := c.Current(m, at)
	return ok
}

func (c *Calendar) Current(m model.Market, at time.Time) (Session, bool) {
	for _, s := range c.sessions(m, at) {
		if !at.Before(s.Start) && at.Before(s.End) {
			return s, true
		}
	}
	return Session{}, false
}
