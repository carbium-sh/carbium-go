package carbium_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	carbium "github.com/carbium-sh/carbium-go"
	"github.com/carbium-sh/carbium-go/account"
	"github.com/carbium-sh/carbium-go/dca"
	"github.com/carbium-sh/carbium-go/tokens"
	"github.com/carbium-sh/carbium-go/ws"
)

const (
	endpointKey  = "c_serv_" + "Endpoint0Test1"
	endpointAcct = "c_acct_" + "Endpoint0Test1"
)

// counting sends nothing: it counts every request that would have left.
type counting struct{ n atomic.Int64 }

func (c *counting) RoundTrip(*http.Request) (*http.Response, error) {
	c.n.Add(1)
	return nil, errors.New("no request may leave")
}

// Every entry point that sends a key, a token or a secret, built against one endpoint.
func builders(hc *http.Client) map[string]func(endpoint string) error {
	return map[string]func(string) error{
		"NewClient": func(e string) error {
			_, err := carbium.NewClient(endpointKey, &carbium.Options{Endpoint: e, HTTPClient: hc})
			return err
		},
		"ws.New": func(e string) error {
			s, err := ws.New(endpointKey, &ws.Options{URL: strings.Replace(strings.Replace(e, "https://", "wss://", 1), "http://", "ws://", 1), HTTPClient: hc})
			if s != nil {
				_ = s.Close()
			}
			return err
		},
		"account.New": func(e string) error {
			_, err := account.New(endpointAcct, &account.Options{BaseURL: e, HTTPClient: hc})
			return err
		},
		"account.NewSession": func(e string) error {
			_, err := account.NewSession(carbium.Secret("session"), &account.Options{BaseURL: e, HTTPClient: hc})
			return err
		},
		"dca.New": func(e string) error {
			_, err := dca.New(&dca.Options{BaseURL: e, APIKey: "dca-key", HTTPClient: hc})
			return err
		},
		"tokens.New": func(e string) error { _, err := tokens.New(&tokens.Options{BaseURL: e, HTTPClient: hc}); return err },
	}
}

// A key or token in a URL, one shape a row: the same 24 rows run in every Carbium SDK. {s} is the scheme (https, or wss
// for the socket), {S} and {M} its upper and mixed case; opaque is a key-like value with no label.
const opaque = "Opaque0Value1"

func keyShapes(k, a string) []string {
	v := opaque
	return []string{
		"{s}://{h}/?api-key=" + v, "{s}://{h}/?API-KEY=" + v, "{s}://{h}/?apiKey=" + v, "{s}://{h}/?a=1&Api_Key=" + v,
		"{s}://{h}/?token=" + v, "{s}://{h}/?x=" + k, "{s}://{h}/" + k, "{s}://{h}/v1/" + k, "{s}://{h}/a/b/" + k + "/c",
		"{s}://{h}/v1/" + strings.ToUpper(k), "{S}://{h}/v1/" + k, "{M}://{h}/?api-key=" + v, "{s}://" + k + "@{h}/",
		"{s}://u:" + k + "@{h}/", "{s}://{h}/#" + k, "{s}://{h}/#api-key=" + v, "{s}://{h}/?api%2Dkey=" + v,
		"{s}://{h}/?x=" + strings.ReplaceAll(k, "_", "%5F"), "{s}://{h}/v1/" + strings.ReplaceAll(k, "_", "%255F"),
		"{s}://{h}/v1/" + a, "{s}://{h}/?s=whsec_" + v, "{s}://{h}/v1/" + strings.Replace(k, "_s", "_\ts", 1),
		"{s}://{h}/?api-ke\ny=" + v, "{s}://{h}/v1/api-key." + v,
	}
}

func shape(template, scheme string) string {
	return strings.NewReplacer("{s}", scheme, "{S}", strings.ToUpper(scheme), "{M}", strings.ToUpper(scheme[:1])+scheme[1:], "{h}", "example.test").Replace(template)
}

func TestAKeyOrTokenInAURLIsRefusedInEverySpellingAndPositionBeforeAnyRequestLeaves(t *testing.T) {
	sent := &counting{}
	hc := &http.Client{Transport: sent}
	for _, tmpl := range keyShapes(endpointKey, endpointAcct) {
		e := shape(tmpl, "https")
		builds := builders(hc)
		builds["ws.New wss"] = func(string) error {
			_, err := ws.New(endpointKey, &ws.Options{URL: shape(tmpl, "wss"), HTTPClient: hc})
			return err
		}
		for name, build := range builds {
			err := build(e)
			var ce *carbium.Error
			if !errors.As(err, &ce) || ce.Kind != carbium.KindRequest || !strings.Contains(err.Error(), "not in the URL") {
				t.Errorf("%s(%q): %v", name, e, err)
			} else if msg := err.Error(); strings.Contains(msg, "example") || strings.Contains(msg, opaque) || strings.Contains(msg, "Endpoint0") {
				t.Errorf("%s(%q): the refusal quotes the URL: %v", name, e, err)
			}
		}
	}
	if n := sent.n.Load(); n != 0 {
		t.Fatalf("%d requests left for refused endpoints", n)
	}
}

func TestEveryServedEndpointAndLocalAddressStillPassesAndTheSocketMapsHTTPSInAnyCase(t *testing.T) {
	for name, build := range builders(nil) {
		for _, e := range []string{"https://services.carbium.sh", "https://carbium.sh", "https://dex.carbium.io/api/dca", "https://tokens.carbium.io",
			"HTTPS://services.carbium.sh", "https://example.test/v1/tokens?cluster=mainnet-beta", "http://127.0.0.1:8899", "http://localhost:8899"} {
			if err := build(e); err != nil {
				t.Errorf("%s(%q): %v", name, e, err)
			}
		}
	}
	for e, want := range map[string]string{"wss://services.carbium.sh": "wss://services.carbium.sh", "Wss://services.carbium.sh": "Wss://services.carbium.sh",
		"HTTPS://services.carbium.sh": "wss://services.carbium.sh", "Http://127.0.0.1:8900/": "ws://127.0.0.1:8900"} {
		s, err := ws.New(endpointKey, &ws.Options{URL: e})
		if err != nil {
			t.Errorf("ws.New(%q): %v", e, err)
			continue
		}
		if got := fmt.Sprint(s); !strings.Contains(got, "url: "+want+",") {
			t.Errorf("ws.New(%q) dials %s, want %s", e, got, want)
		}
		_ = s.Close()
	}
}

func TestACleartextEndpointIsRefusedUnlessItsHostIsLoopbackBeforeAnyRequestLeaves(t *testing.T) {
	sent := &counting{}
	hc := &http.Client{Transport: sent}
	refused := []string{
		"http://example.com", "ws://example.com", "http://203.0.113.10:8899",
		"http://localhost.example.com", "http://127.0.0.1.example.com", "http://user@127.0.0.1@example.com",
		"http://127.0.0.1@example.com", "http://user@127.0.0.1", "http://localhost.", "http://foo.localhost",
		"http://0.0.0.0", "http://[::]", "http://[::ffff:127.0.0.1]", "http://[::1%25lo]", "http://127.1", "http://2130706433",
		"services.carbium.sh", "localhost:8899", "ftp://127.0.0.1",
	}
	for name, build := range builders(hc) {
		for _, e := range refused {
			err := build(e)
			var ce *carbium.Error
			if !errors.As(err, &ce) || ce.Kind != carbium.KindRequest || strings.Contains(err.Error(), e) {
				t.Errorf("%s(%q): %v", name, e, err)
			}
		}
	}
	if n := sent.n.Load(); n != 0 {
		t.Fatalf("%d requests left for refused endpoints", n)
	}
	err := builders(hc)["NewClient"]("http://example.com")
	if !strings.Contains(err.Error(), "use https or wss") || !strings.Contains(err.Error(), "loopback host") {
		t.Fatalf("the refusal says what to do: %v", err)
	}
}

func TestALoopbackCleartextEndpointIsAcceptedAndAnswers(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var req struct {
			ID json.RawMessage `json:"id"`
		}
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &req)
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":42}`, req.ID)
	}))
	t.Cleanup(srv.Close)
	port := srv.URL[strings.LastIndex(srv.URL, ":")+1:]
	for name, build := range builders(nil) {
		for _, host := range []string{"127.0.0.1", "127.9.9.9", "localhost", "LOCALHOST", "[::1]"} {
			if err := build("http://" + host + ":" + port); err != nil {
				t.Errorf("%s(http://%s): %v", name, host, err)
			}
		}
		if err := build("https://example.com"); err != nil {
			t.Errorf("%s(https://example.com): %v", name, err)
		}
	}
	for _, host := range []string{"127.0.0.1", "127.9.9.9", "localhost", "LOCALHOST", "[::1]"} {
		s, err := ws.New(endpointKey, &ws.Options{URL: "ws://" + host + ":" + port})
		if err != nil {
			t.Errorf("ws.New(ws://%s): %v", host, err)
			continue
		}
		_ = s.Close()
	}
	for _, host := range []string{"127.0.0.1", "localhost"} {
		c, err := carbium.NewClient(endpointKey, &carbium.Options{Endpoint: "http://" + host + ":" + port})
		if err != nil {
			t.Fatal(err)
		}
		if slot, err := c.GetSlot(context.Background(), nil); err != nil || slot != 42 {
			t.Fatalf("%s: %d %v", host, slot, err)
		}
	}
	if hits.Load() != 2 {
		t.Fatalf("%d requests reached the loopback stand-in, want 2", hits.Load())
	}
}

// HTTP clients take https (or http on loopback); the socket takes wss (or ws on loopback) and still maps an http or
// https URL to ws or wss, as before.
func TestEachClientTakesOnlyItsOwnSchemeFamily(t *testing.T) {
	sent := &counting{}
	for name, build := range builders(&http.Client{Transport: sent}) {
		if name == "ws.New" {
			continue
		}
		for _, e := range []string{"wss://example.com", "ws://127.0.0.1:1"} {
			var ce *carbium.Error
			if err := build(e); !errors.As(err, &ce) || ce.Kind != carbium.KindRequest {
				t.Errorf("%s(%q): %v", name, e, err)
			}
		}
	}
	for _, e := range []string{"https://example.com", "http://127.0.0.1:1", "wss://example.com"} {
		s, err := ws.New(endpointKey, &ws.Options{URL: e})
		if err != nil {
			t.Errorf("ws.New(%q): %v", e, err)
			continue
		}
		_ = s.Close()
	}
	if n := sent.n.Load(); n != 0 {
		t.Fatalf("%d requests left", n)
	}
}
