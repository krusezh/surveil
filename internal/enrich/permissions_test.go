package enrich

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestMintAuthorityUnknownRenouncedAndRetained(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/tokens/"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/summary"):
			fmt.Fprint(w, `{"risks":[]}`)
		default:
			info := `{}`
			if r.URL.Path == "/renounced" {
				info = `{"mintAuthority":null,"freezeAuthority":null}`
			}
			if r.URL.Path == "/retained" {
				info = `{"mintAuthority":"authority","freezeAuthority":null}`
			}
			fmt.Fprintf(w, `{"result":{"value":{"owner":"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA","data":{"parsed":{"type":"mint","info":%s}}}}}`, info)
		}
	}))
	defer server.Close()
	for _, name := range []string{"unknown", "renounced", "retained"} {
		t.Run(name, func(t *testing.T) {
			p, _ := New(config.Defaults())
			p.DexURL, p.RugURL, p.RPCURL = server.URL, server.URL, server.URL+"/"+name
			alert := p.Apply(context.Background(), model.RawSignal{Event: model.MarketEvent{Market: model.Solana, Symbol: name}})
			if alert.Metrics.Blocked != (name == "retained") {
				t.Fatalf("permissions %s: %+v", name, alert.Metrics)
			}
			hasUnknown := strings.Contains(strings.Join(alert.Metrics.Statuses, ","), "permission unknown")
			if hasUnknown != (name == "unknown") {
				t.Fatalf("permissions status %s: %+v", name, alert.Metrics.Statuses)
			}
		})
	}
}
