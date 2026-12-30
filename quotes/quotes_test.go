package quotes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	carbium "github.com/carbium-sh/carbium-go"
	"github.com/carbium-sh/carbium-go/internal/planted"
	"golang.org/x/net/dns/dnsmessage"
	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/carbium-sh/carbium-go/quotes/internal/quotespb"
)

// A made-up key, joined here so no file holds one whole.
var testKey = "c_serv_" + "quotes000000000000000"

// cases are the shared cases of every Carbium SDK, a copy of the spec repository's file.
var cases struct {
	Requests []struct {
		Name, Method, Call string
		Params             json.RawMessage
		MessageB64         []byte `json:"message_b64"`
		HTTP, Batch        bool
	}
	Answers []struct {
		Name, Method   string
		Params, Result json.RawMessage
		MessageB64     []byte `json:"message_b64"`
	}
	Refusals []struct {
		Name, Method string
		GRPCStatus   codes.Code `json:"grpc_status"`
		GRPCMessage  string     `json:"grpc_message"`
		DetailsB64   []byte     `json:"details_b64"`
		Metadata     map[string]string
		HTTPStatus   int `json:"http_status"`
		Headers      map[string]string
		Error        json.RawMessage
	}
	NoDetails []struct {
		GRPCStatus codes.Code `json:"grpc_status"`
		HTTPStatus *int       `json:"http_status"`
	} `json:"no_details"`
}

func TestMain(m *testing.M) {
	b, err := os.ReadFile("../spec/quotes-cases.json")
	if os.IsNotExist(err) {
		fmt.Println("skipped: the shared cases are not beside this module, as in a module zip")
		os.Exit(0)
	}
	if err == nil {
		err = json.Unmarshal(b, &cases)
	}
	if err == nil && (len(cases.Requests) == 0 || len(cases.Answers) == 0 || len(cases.Refusals) == 0 || len(cases.NoDetails) == 0) {
		err = errors.New("an empty group")
	}
	if err != nil {
		fmt.Println("spec/quotes-cases.json:", err)
		os.Exit(1)
	}
	alive = keepalive.ClientParameters{Time: 10 * time.Second, Timeout: time.Second} // the library takes no shorter Time
	os.Exit(m.Run())
}

// raw hands message bytes through as they are.
type raw struct{}

func (raw) Marshal(v any) ([]byte, error)   { return *v.(*[]byte), nil }
func (raw) Unmarshal(b []byte, v any) error { *v.(*[]byte) = bytes.Clone(b); return nil }
func (raw) Name() string                    { return "proto" }

// door is a gRPC server on loopback that records every call and answers with reply.
type door struct {
	url   string
	conns atomic.Int32
	mu    sync.Mutex
	got   []doorCall
}

type doorCall struct {
	name     string
	md       metadata.MD
	body     []byte
	deadline time.Duration
}

type counted struct {
	net.Listener
	n *atomic.Int32
}

func (l counted) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.n.Add(1)
	}
	return c, err
}

func openDoor(t *testing.T, addr string, reply func(s grpc.ServerStream) ([]byte, error)) *door {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	d := &door{url: "http://" + l.Addr().String()}
	srv := grpc.NewServer(grpc.ForceServerCodec(raw{}), grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
		var in []byte
		if err := s.RecvMsg(&in); err != nil {
			return err
		}
		c := doorCall{body: in}
		c.name, _ = grpc.MethodFromServerStream(s)
		c.md, _ = metadata.FromIncomingContext(s.Context())
		if at, ok := s.Context().Deadline(); ok {
			c.deadline = time.Until(at)
		}
		d.mu.Lock()
		d.got = append(d.got, c)
		d.mu.Unlock()
		out, err := reply(s)
		if err != nil {
			return err
		}
		return s.SendMsg(&out)
	}))
	go func() { _ = srv.Serve(counted{l, &d.conns}) }()
	t.Cleanup(srv.Stop)
	return d
}

func (d *door) seen() []doorCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]doorCall(nil), d.got...)
}

func gives(message []byte) func(grpc.ServerStream) ([]byte, error) {
	return func(grpc.ServerStream) ([]byte, error) { return message, nil }
}

func fails(err error) func(grpc.ServerStream) ([]byte, error) {
	return func(grpc.ServerStream) ([]byte, error) { return nil, err }
}

// over is a Transport on a gRPC address, counting what it is asked.
type over struct {
	*Transport
	asked atomic.Int32
}

func (o *over) RoundTrip(r *http.Request) (*http.Response, error) {
	o.asked.Add(1)
	return o.Transport.RoundTrip(r)
}

func transport(t *testing.T, endpoint string) *over {
	o := &over{Transport: &Transport{Endpoint: endpoint}}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

func client(t *testing.T, key, endpoint string, rt http.RoundTripper, opts carbium.Options) *carbium.Client {
	t.Helper()
	opts.Endpoint = endpoint
	if rt != nil {
		opts.HTTPClient = &http.Client{Transport: rt}
	}
	c, err := carbium.NewClient(key, &opts)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// fits are params of each method that go over gRPC.
var fits = map[string]any{
	"quote":  carbium.QuoteParams{SrcMint: "A", DstMint: "B", AmountIn: "1", SlippageBps: 50},
	"swap":   carbium.SwapParams{QuoteID: "q", UserPubkey: "u"},
	"prices": carbium.PricesParams{Mints: []string{"A"}},
	"health": nil,
}

func asError(t *testing.T, err error) *carbium.Error {
	t.Helper()
	var e *carbium.Error
	if !errors.As(err, &e) {
		t.Fatalf("want *carbium.Error, got %T: %v", err, err)
	}
	return e
}

func same(t *testing.T, got, want json.RawMessage) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%v: %s", err, got)
	}
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func TestEveryRequestGoesTheWayItsParamsSay(t *testing.T) {
	message := map[string]func() proto.Message{
		"Quote":  func() proto.Message { return new(quotespb.QuoteRequest) },
		"Swap":   func() proto.Message { return new(quotespb.SwapRequest) },
		"Prices": func() proto.Message { return new(quotespb.PricesRequest) },
		"Health": func() proto.Message { return new(quotespb.HealthRequest) },
	}
	for _, row := range cases.Requests {
		t.Run(row.Name, func(t *testing.T) {
			web := planted.Start(t, planted.Answer{Body: `{"jsonrpc":"2.0","id":7,"result":null}`})
			d := openDoor(t, "127.0.0.1:0", gives(nil))
			body := map[string]any{"jsonrpc": "2.0", "id": 7, "method": row.Method}
			if row.Params != nil {
				body["params"] = row.Params
			}
			sent, err := json.Marshal(body)
			if row.Batch {
				sent, err = json.Marshal([]any{body})
			}
			if err != nil {
				t.Fatal(err)
			}
			resp, err := (&http.Client{Transport: transport(t, d.url)}).Post(web.URL, "application/json", bytes.NewReader(sent))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if row.HTTP {
				if n := len(d.seen()); n != 0 || len(web.Seen()) != 1 {
					t.Fatalf("%d calls over HTTP and %d over gRPC, want 1 and 0", len(web.Seen()), n)
				}
				if got := web.Seen()[0].Body; !bytes.Equal(got, sent) {
					t.Fatalf("the body changed on its way: %s", got)
				}
				return
			}
			if n := len(d.seen()); n != 1 || len(web.Seen()) != 0 {
				t.Fatalf("%d calls over HTTP and %d over gRPC, want 0 and 1", len(web.Seen()), n)
			}
			got := d.seen()[0]
			if got.name != service+row.Call {
				t.Fatalf("called %s, want %s", got.name, row.Call)
			}
			g, w := message[row.Call](), message[row.Call]()
			if err := errors.Join(proto.Unmarshal(got.body, g), proto.Unmarshal(row.MessageB64, w)); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(g, w) {
				t.Fatalf("got  %v\nwant %v", g, w)
			}
		})
	}
}

func TestEveryAnswerIsTheJSONOne(t *testing.T) {
	typed := map[string]func() any{
		"quote":  func() any { return new(carbium.Quote) },
		"swap":   func() any { return new(carbium.Swap) },
		"prices": func() any { return new(carbium.Prices) },
		"health": func() any { return new(carbium.QuoteHealth) },
	}
	for _, row := range cases.Answers {
		t.Run(row.Name, func(t *testing.T) {
			d := openDoor(t, "127.0.0.1:0", gives(row.MessageB64))
			c := client(t, "", "http://127.0.0.1:1", transport(t, d.url), carbium.Options{MaxAttempts: 1})
			var params any
			if row.Params != nil {
				params = row.Params
			}
			var got json.RawMessage
			if err := c.Call(context.Background(), row.Method, params, &got); err != nil {
				t.Fatal(err)
			}
			same(t, got, row.Result)
			g, w := typed[row.Method](), typed[row.Method]()
			if err := errors.Join(c.Call(context.Background(), row.Method, params, g), json.Unmarshal(row.Result, w)); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(g, w) {
				t.Fatalf("got  %+v\nwant %+v", g, w)
			}
		})
	}
}

// shown is all a caller sees of an error.
func shown(e *carbium.Error) string {
	return fmt.Sprintf("%s http=%d code=%d reason=%q retryable=%v after=%s id=%q data=%s message=%q", e.Kind, e.HTTPStatus, e.Code, e.Reason,
		e.Retryable, e.RetryAfter, e.RequestID, e.Data, e.Message)
}

func TestEveryRefusalIsTheJSONOne(t *testing.T) {
	for i, row := range cases.Refusals {
		t.Run(row.Name, func(t *testing.T) {
			t.Parallel() // some wait between their attempts
			header := map[string]string{"X-Request-Id": ""}
			for k, v := range row.Headers {
				header[http.CanonicalHeaderKey(k)] = v
			}
			web := planted.Start(t, planted.Answer{Status: row.HTTPStatus, Header: header, Body: fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"error":%s}`, row.Error)})
			d := openDoor(t, "127.0.0.1:0", func(s grpc.ServerStream) ([]byte, error) {
				if md := metadata.New(row.Metadata); i%2 == 0 { // the request id is read from either place
					_ = s.SendHeader(md)
				} else {
					s.SetTrailer(md)
				}
				p := status.New(row.GRPCStatus, row.GRPCMessage).Proto()
				if err := proto.Unmarshal(row.DetailsB64, p); err != nil {
					t.Error(err)
				}
				return nil, status.FromProto(p).Err()
			})
			opts := carbium.Options{MaxHint: 3 * time.Second}
			want := asError(t, client(t, "", web.URL, nil, opts).Call(context.Background(), row.Method, fits[row.Method], nil))
			got := asError(t, client(t, "", web.URL, transport(t, d.url), opts).Call(context.Background(), row.Method, fits[row.Method], nil))
			if shown(got) != shown(want) {
				t.Fatalf("got  %s\nwant %s", shown(got), shown(want))
			}
			if g, w := len(d.seen()), len(web.Seen()); g != w || g == 0 {
				t.Fatalf("%d attempts over gRPC, %d over HTTP", g, w)
			}
		})
	}
}

func TestARefusalWithoutDetailsIsReadByItsStatus(t *testing.T) {
	for _, row := range cases.NoDetails {
		t.Run(row.GRPCStatus.String(), func(t *testing.T) {
			t.Parallel()
			d := openDoor(t, "127.0.0.1:0", fails(status.Error(row.GRPCStatus, "said so")))
			_, err := client(t, "", "http://127.0.0.1:1", transport(t, d.url), carbium.Options{}).Health(context.Background())
			e := asError(t, err)
			if row.HTTPStatus == nil {
				if e.Kind != carbium.KindTransport || len(d.seen()) != 4 {
					t.Fatalf("%s after %d calls, want transport after 4", shown(e), len(d.seen()))
				}
				return
			}
			if e.HTTPStatus != *row.HTTPStatus || e.Message != "said so" || len(d.seen()) != 1 {
				t.Fatalf("%s after %d calls, want HTTP %d after 1", shown(e), len(d.seen()), *row.HTTPStatus)
			}
		})
	}
}

// broken is an HTTP/2 server that does end to each request it gets. It counts them.
func broken(t *testing.T, end func(c net.Conn, f *http2.Framer, stream uint32)) (string, *atomic.Int32) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	n := new(atomic.Int32)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if _, err := io.ReadFull(c, make([]byte, len(http2.ClientPreface))); err != nil {
					return
				}
				f := http2.NewFramer(c, c)
				_ = f.WriteSettings()
				for {
					frame, err := f.ReadFrame()
					if err != nil {
						return
					}
					switch frame := frame.(type) {
					case *http2.SettingsFrame:
						if !frame.IsAck() {
							_ = f.WriteSettingsAck()
						}
					case *http2.HeadersFrame:
						n.Add(1)
						end(c, f, frame.StreamID)
					}
				}
			}()
		}
	}()
	return "http://" + l.Addr().String(), n
}

func TestNoAnswerIsATransportErrorAfterFourAttempts(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refused := "http://" + l.Addr().String()
	_ = l.Close()
	cut, cuts := broken(t, func(c net.Conn, _ *http2.Framer, _ uint32) { _ = c.Close() })
	calm, calms := broken(t, func(_ net.Conn, f *http2.Framer, stream uint32) {
		_ = f.WriteRSTStream(stream, http2.ErrCodeEnhanceYourCalm)
	})
	slow := openDoor(t, "127.0.0.1:0", func(s grpc.ServerStream) ([]byte, error) { <-s.Context().Done(); return nil, s.Context().Err() })
	for name, c := range map[string]struct {
		endpoint string
		timeout  time.Duration
		calls    func() int
	}{
		"cut mid-call":      {cut, 0, func() int { return int(cuts.Load()) }},
		"enhance your calm": {calm, 0, func() int { return int(calms.Load()) }},
		"past its deadline": {slow.url, 200 * time.Millisecond, func() int { return len(slow.seen()) }},
		"a refused port":    {refused, 0, func() int { return 4 }}, // nobody counts there: the transport does
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rt := transport(t, c.endpoint)
			_, err := client(t, "", "http://127.0.0.1:1", rt, carbium.Options{Timeout: c.timeout}).Swap(context.Background(), fits["swap"].(carbium.SwapParams))
			if e := asError(t, err); e.Kind != carbium.KindTransport || e.HTTPStatus != 0 || !e.Retryable {
				t.Fatalf("got %s", shown(e))
			}
			if n := c.calls(); n != 4 || rt.asked.Load() != 4 {
				t.Fatalf("%d calls at the server, %d attempts, want 4", n, rt.asked.Load())
			}
		})
	}
}

func TestACallersOwnEndStaysItsOwn(t *testing.T) {
	d := openDoor(t, "127.0.0.1:0", func(s grpc.ServerStream) ([]byte, error) { <-s.Context().Done(); return nil, s.Context().Err() })
	c := client(t, "", "http://127.0.0.1:1", transport(t, d.url), carbium.Options{MaxAttempts: 1})
	why := errors.New("the caller left")
	ctx, cancel := context.WithCancelCause(context.Background())
	time.AfterFunc(100*time.Millisecond, func() { cancel(why) })
	if _, err := c.Health(ctx); err != why || len(d.seen()) != 1 {
		t.Fatalf("got %v after %d calls", err, len(d.seen()))
	}
	for range 5 { // the server's clock and ours race here
		ctx, stop := context.WithTimeout(context.Background(), 50*time.Millisecond)
		if _, err := c.Health(ctx); err != context.DeadlineExceeded {
			t.Fatalf("got %v", err)
		}
		stop()
	}
}

func TestEverythingElseGoesOverHTTP(t *testing.T) {
	ctx := context.Background()
	d := openDoor(t, "127.0.0.1:0", gives(nil))
	web := planted.Start(t, planted.Answer{Body: `{"jsonrpc":"2.0","id":1,"result":5}`}, planted.Answer{Body: `[{"jsonrpc":"2.0","id":2,"result":5}]`})
	c := client(t, testKey, web.URL, transport(t, d.url), carbium.Options{})
	if slot, err := c.GetSlot(ctx, nil); err != nil || slot != 5 {
		t.Fatal(slot, err)
	}
	if res, err := c.Batch(ctx, []carbium.BatchCall{{Method: "getSlot"}}); err != nil || res[0].Err != nil {
		t.Fatal(res, err)
	}
	if len(d.seen()) != 0 || len(web.Seen()) != 2 {
		t.Fatalf("%d over gRPC, %d over HTTP", len(d.seen()), len(web.Seen()))
	}

	// With no Endpoint of its own the transport reroutes only the calls of services.carbium.sh: another host's key stays there.
	other := planted.Start(t, planted.Answer{Body: `{"jsonrpc":"2.0","id":1,"result":{}}`})
	bare := &Transport{}
	if _, err := client(t, testKey, other.URL, bare, carbium.Options{}).Health(ctx); err != nil {
		t.Fatal(err)
	}
	if len(other.Seen()) != 1 || bare.conn != nil {
		t.Fatal("a custom endpoint's call left for the default one")
	}
	for target, want := range map[string]bool{
		"https://services.carbium.sh": true, "https://services.carbium.sh/": true, "https://SERVICES.carbium.sh:443": true,
		"https://services.carbium.sh:8443": false, "http://services.carbium.sh": false, "https://services.carbium.sh.example.com": false,
		"https://example.com/services.carbium.sh": false,
	} {
		req, err := http.NewRequest(http.MethodPost, target, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"health"}`))
		if err != nil {
			t.Fatal(err)
		}
		if got := bare.read(req) != nil; got != want {
			t.Errorf("%s over gRPC: %v, want %v", target, got, want)
		}
	}
}

func TestWhatACallCarries(t *testing.T) {
	d := openDoor(t, "127.0.0.1:0", gives(nil))
	rt := transport(t, d.url)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "the app's own")
	for _, key := range []string{testKey, ""} {
		if _, err := client(t, key, "http://127.0.0.1:1", rt, carbium.Options{Timeout: 40 * time.Second}).Health(ctx); err != nil {
			t.Fatal(err)
		}
	}
	keyed, keyless := d.seen()[0], d.seen()[1]
	if got := keyed.md.Get("x-api-key"); len(got) != 1 || got[0] != testKey {
		t.Error("the key did not arrive once as x-api-key")
	}
	if len(keyless.md.Get("x-api-key")) != 0 {
		t.Error("a keyless client sent a key")
	}
	if got := keyed.md.Get("solana-client"); len(got) != 1 || got[0] != "go/carbium-go@"+carbium.Version {
		t.Errorf("solana-client: %v", got)
	}
	if len(keyed.md.Get("authorization")) != 0 {
		t.Error("metadata of the caller's context went along")
	}
	if keyed.deadline < 30*time.Second || keyed.deadline > 40*time.Second {
		t.Errorf("deadline %s, want the client's 40 s", keyed.deadline)
	}
}

func TestOneConnectionServesEveryCall(t *testing.T) {
	big, err := proto.Marshal(&quotespb.PricesResponse{Rows: []*quotespb.PriceRow{{Mint: strings.Repeat("m", 5<<20)}}})
	if err != nil {
		t.Fatal(err)
	}
	d := openDoor(t, "127.0.0.1:0", gives(big)) // over the library's own 4 MB limit
	rt := transport(t, d.url)
	c := client(t, "", "http://127.0.0.1:1", rt, carbium.Options{})
	var all sync.WaitGroup
	for range 16 {
		all.Go(func() {
			if p, err := c.Prices(context.Background(), carbium.PricesParams{}); err != nil || len(p.Rows[0].Mint) != 5<<20 {
				t.Error(err)
			}
		})
	}
	all.Wait()
	if n := d.conns.Load(); n != 1 {
		t.Errorf("%d connections, want 1", n)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Health(context.Background()); err != nil || d.conns.Load() != 2 {
		t.Fatalf("a call after Close: %v, %d connections", err, d.conns.Load())
	}
}

func TestAServiceThatIsBackIsFoundAgain(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	c := client(t, "", "http://127.0.0.1:1", transport(t, "http://"+addr), carbium.Options{})
	for range 3 { // the library's own wait would be past two seconds by now
		if _, err := c.Health(context.Background()); err == nil {
			t.Fatal("answered by nobody")
		}
	}
	openDoor(t, addr, gives(nil))
	if _, err := c.Health(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A connection can die without a word, as when a router forgets it: bytes go nowhere and nothing closes.
func TestADeadConnectionEndsTheCall(t *testing.T) {
	t.Parallel()
	d := openDoor(t, "127.0.0.1:0", gives(nil))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	var dead atomic.Bool // the first connection's bytes are taken and passed on no more
	go func() {
		for first := true; ; first = false {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", strings.TrimPrefix(d.url, "http://"))
			if err != nil {
				_ = in.Close()
				return
			}
			pass := func(to, from net.Conn) {
				defer to.Close()
				buf := make([]byte, 4096)
				for {
					n, err := from.Read(buf)
					if err != nil {
						return
					}
					if !first || !dead.Load() {
						_, _ = to.Write(buf[:n])
					}
				}
			}
			go pass(out, in)
			go pass(in, out)
		}
	}()
	c := client(t, "", "http://127.0.0.1:1", transport(t, "http://"+l.Addr().String()), carbium.Options{MaxAttempts: 1, Timeout: 40 * time.Second})
	if _, err := c.Health(context.Background()); err != nil {
		t.Fatal(err)
	}
	dead.Store(true)
	start := time.Now()
	_, err = c.Health(context.Background())
	took := time.Since(start)
	if e := asError(t, err); e.Kind != carbium.KindTransport || took > 20*time.Second {
		t.Fatalf("%s after %s, want transport well before the 40 s timeout", shown(e), took)
	}
	t.Logf("ended after %s: %v", took.Round(100*time.Millisecond), err)
	if _, err := c.Health(context.Background()); err != nil || d.conns.Load() != 2 || len(d.seen()) != 2 {
		t.Fatalf("the next call: %v, %d connections, %d calls at the server", err, d.conns.Load(), len(d.seen()))
	}
}

// The name is looked up again for every dial, so a service is found as soon as its name is.
func TestANameThatIsBackIsFoundAgain(t *testing.T) {
	names, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = names.Close() })
	go func() { // every name is 127.0.0.1
		buf := make([]byte, 1500)
		for {
			n, from, err := names.ReadFrom(buf)
			if err != nil {
				return
			}
			var m dnsmessage.Message
			if m.Unpack(buf[:n]) != nil {
				continue
			}
			m.Response, m.Additionals = true, nil
			if ask := m.Questions[0]; ask.Type == dnsmessage.TypeA {
				m.Answers = []dnsmessage.Resource{{Header: dnsmessage.ResourceHeader{Name: ask.Name, Class: ask.Class}, Body: &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}}}
			}
			if out, err := m.Pack(); err == nil {
				_, _ = names.WriteTo(out, from)
			}
		}
	}()
	var back atomic.Bool
	var asked atomic.Int64 // when a name was last looked up
	was := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = was })
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		asked.Store(time.Now().UnixNano())
		if !back.Load() {
			return nil, errors.New("no name server")
		}
		return new(net.Dialer).DialContext(ctx, "udp", names.LocalAddr().String())
	}}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	var dials atomic.Int32
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			dials.Add(1)
			_ = c.Close() // no TLS here: that it was reached is enough
		}
	}()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	c := client(t, "", "http://127.0.0.1:1", transport(t, "https://quotes.test:"+port), carbium.Options{})
	start := time.Now()
	if _, err := c.Health(context.Background()); err == nil || dials.Load() != 0 {
		t.Fatalf("reached without a name: %v", err)
	}
	// The name comes back right after a lookup four seconds in: the library's resolver would now wait three more or longer.
	for asked.Load() < start.Add(4*time.Second).UnixNano() {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	back.Store(true)
	_, _ = c.Health(context.Background())
	if dials.Load() == 0 {
		t.Fatal("the name is back, and the next call did not dial")
	}
}

func TestABadEndpointIsRefusedBeforeACall(t *testing.T) {
	const shape = "the endpoint must be https://host:port, or http://host:port for a local server"
	for endpoint, want := range map[string]string{
		"localhost:50051":                     "the endpoint must be an absolute https or http URL",
		"http://example.com":                  "use https or wss for the endpoint",
		"https://127.0.0.1:1/?api" + "-key=x": "put the key in the key argument",
		"https://127.0.0.1:1/a/path":          shape,
		"https://127.0.0.1:1/?x=1":            shape,
		"https://127.0.0.1:1#x":               shape,
	} {
		rt := transport(t, endpoint)
		_, err := client(t, "", "http://127.0.0.1:1", rt, carbium.Options{}).Health(context.Background())
		if e := asError(t, err); e.Kind != carbium.KindRequest || e.Retryable || !strings.HasPrefix(e.Message, want) || rt.asked.Load() != 1 {
			t.Errorf("%s: %s after %d attempts", endpoint, shown(e), rt.asked.Load())
		}
	}
	for endpoint, want := range map[string]string{"https://127.0.0.1": "127.0.0.1:443", "http://[::1]/": "[::1]:80", "https://example.com:2053/": "example.com:2053"} {
		conn, err := transport(t, endpoint).dial()
		if err != nil || conn.Target() != "passthrough:///"+want {
			t.Errorf("%s: %v", endpoint, err)
		}
	}
	if u, err := url.Parse(DefaultEndpoint); err != nil || carbium.CheckEndpoint(DefaultEndpoint, "https") != nil || u.Host != "services.carbium.sh" {
		t.Error("the default endpoint")
	}
}

// A user's own copy, generated from the contract as the guide says, must fit in one binary with this one.
func TestTheContractsOwnNamesStayFree(t *testing.T) {
	if _, err := protoregistry.GlobalFiles.FindDescriptorByName("carbium.quotes.v1.QuoteRequest"); err != protoregistry.NotFound {
		t.Error("carbium.quotes.v1 is taken")
	}
	if _, err := protoregistry.GlobalFiles.FindFileByPath("carbium/quotes/v1/quotes.proto"); err != protoregistry.NotFound {
		t.Error("carbium/quotes/v1/quotes.proto is taken")
	}
}
