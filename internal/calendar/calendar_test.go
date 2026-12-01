package calendar

import (
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestCalendarBoundaries(t *testing.T) {
	c := config.Defaults()
	c.Markets.USStock.Holidays = []string{"2026-11-26"}
	c.Markets.USStock.EarlyCloses = map[string]string{"2026-11-27": "13:00"}
	cal, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		market model.Market
		at     string
		active bool
	}{
		{model.USStock, "2026-03-06T14:29:59Z", false},
		{model.USStock, "2026-03-06T14:30:00Z", true},
		{model.USStock, "2026-03-09T13:30:00Z", true},
		{model.USStock, "2026-10-30T13:30:00Z", true},
		{model.USStock, "2026-11-02T14:30:00Z", true},
		{model.USStock, "2026-11-26T15:00:00Z", false},
		{model.USStock, "2026-11-27T17:59:59Z", true},
		{model.USStock, "2026-11-27T18:00:00Z", false},
		{model.USStock, "2026-11-28T15:00:00Z", false},
	} {
		at, _ := time.Parse(time.RFC3339, tc.at)
		if got := cal.Active(tc.market, at); got != tc.active {
			t.Errorf("%s active=%v", tc.at, got)
		}
	}
}
