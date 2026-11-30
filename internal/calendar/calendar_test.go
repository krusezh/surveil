package calendar

import (
	"testing"
	"time"

	"surveil/internal/config"
	"surveil/internal/model"
)

func TestCalendarBoundaries(t *testing.T) {
	c := config.Defaults()
	c.Markets.AShare.Holidays = []string{"2026-10-01"}
	c.Markets.USStock.EarlyCloses = map[string]string{"2026-11-27": "13:00"}
	cal, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		market model.Market
		at     string
		active bool
		next   string
	}{
		{model.AShare, "2026-11-30T09:15:00+08:00", true, ""},
		{model.AShare, "2026-11-30T09:25:00+08:00", false, "2026-11-30T09:30:00+08:00"},
		{model.AShare, "2026-11-30T11:30:00+08:00", false, "2026-11-30T13:00:00+08:00"},
		{model.AShare, "2026-11-28T10:00:00+08:00", false, "2026-11-30T09:15:00+08:00"},
		{model.AShare, "2026-10-01T10:00:00+08:00", false, "2026-10-02T09:15:00+08:00"},
		{model.USStock, "2026-03-06T14:30:00Z", true, ""},
		{model.USStock, "2026-03-09T13:30:00Z", true, ""},
		{model.USStock, "2026-10-30T13:30:00Z", true, ""},
		{model.USStock, "2026-11-02T14:30:00Z", true, ""},
		{model.USStock, "2026-11-27T18:00:00Z", false, "2026-11-30T09:30:00-05:00"},
	} {
		at, _ := time.Parse(time.RFC3339, tc.at)
		if got := cal.Active(tc.market, at); got != tc.active {
			t.Errorf("%s active=%v", tc.at, got)
		}
		if tc.next != "" {
			if got := cal.NextOpen(tc.market, at).Format(time.RFC3339); got != tc.next {
				t.Errorf("%s next=%s want=%s", tc.at, got, tc.next)
			}
		}
	}
}
