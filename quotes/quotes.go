// Package quotes sends a carbium.Client's quote, swap, prices and health calls over Carbon Quotes, the gRPC form of the
// quote plane on services.carbium.sh:2053. It sits under the client as its HTTP transport:
//
//	c, err := carbium.NewClient(key, &carbium.Options{HTTPClient: quotes.HTTPClient()})
//
// Method names, params, answers, errors, timeouts and retries stay the client's. A call the contract cannot carry
// exactly, and every other method, goes over HTTP as before. It is a module of its own, so gRPC stays out of
// github.com/carbium-sh/carbium-go.
package quotes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	carbium "github.com/carbium-sh/carbium-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/carbium-sh/carbium-go/quotes/internal/quotespb"
)

// DefaultEndpoint is where a Transport dials unless its Endpoint says otherwise.
const DefaultEndpoint = "https://services.carbium.sh:2053"

const (
	service      = "/carbium.quotes.v1.CarbonQuotes/"
	errorType    = "carbium.quotes.v1.QuoteError"
	maxRecvBytes = 64 << 20
)

// alive finds a connection that died without a word: a ping when nothing arrived for this long while a call runs, and
// the connection is dropped when that gets no answer. The tests shorten it.
var alive = keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}

// HTTPClient returns an HTTP client over a new Transport, for carbium.Options. It holds one gRPC connection, made at
// the first call: make it once and share it, also between carbium.Clients with different keys, since the key goes with
// each call. A program that must release the connection makes a &Transport{} itself and calls its Close.
func HTTPClient() *http.Client { return &http.Client{Transport: &Transport{}} }

// Transport is an http.RoundTripper that answers a carbium.Client's quote, swap, prices and health calls over gRPC, with
// the same status, headers and body as the JSON-RPC answer. The zero value is ready; it is safe for concurrent use.
// Set the fields before the first call.
type Transport struct {
	// Base carries every other request. Default http.DefaultTransport.
	Base http.RoundTripper
	// Endpoint defaults to https://services.carbium.sh:2053, used only for a client of services.carbium.sh. When it is
	// set, the quote calls of any client go to it, with that client's key.
	Endpoint string

	mu   sync.Mutex
	conn *grpc.ClientConn
}

// RoundTrip sends one request, over gRPC when it is a call the contract carries.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	c := t.read(req)
	if c == nil {
		if t.Base != nil {
			return t.Base.RoundTrip(req)
		}
		return http.DefaultTransport.RoundTrip(req)
	}
	_ = req.Body.Close() // read took a copy; a RoundTripper closes the one it was handed
	return t.call(req, c)
}

// Close closes the gRPC connection. A later call makes a new one.
func (t *Transport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn == nil {
		return nil
	}
	conn := t.conn
	t.conn = nil
	return conn.Close()
}

// read returns the gRPC form of a request, or nil when it goes over HTTP.
func (t *Transport) read(req *http.Request) *call {
	if req.Method != http.MethodPost || req.GetBody == nil || (t.Endpoint == "" && !ours(req.URL)) {
		return nil
	}
	rd, err := req.GetBody()
	if err != nil {
		return nil
	}
	defer rd.Close()
	body, err := io.ReadAll(rd)
	if err != nil {
		return nil
	}
	return readCall(body)
}

// ours reports whether u is the service the default endpoint belongs to: a key never goes to another host than its own.
func ours(u *url.URL) bool {
	return u.Scheme == "https" && strings.EqualFold(u.Hostname(), "services.carbium.sh") && (u.Port() == "" || u.Port() == "443")
}

func (t *Transport) dial() (*grpc.ClientConn, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn != nil {
		return t.conn, nil
	}
	endpoint := t.Endpoint
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	if err := carbium.CheckEndpoint(endpoint, "https", "http"); err != nil {
		return nil, err
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	if u.Hostname() == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" { // it would be dropped in silence
		return nil, errors.New("the endpoint must be https://host:port, or http://host:port for a local server")
	}
	port, creds := "443", credentials.NewClientTLSFromCert(nil, "")
	if u.Scheme == "http" { // loopback only: CheckEndpoint refuses any other
		port, creds = "80", insecure.NewCredentials()
	}
	if u.Port() != "" {
		port = u.Port()
	}
	t.conn, err = grpc.NewClient("passthrough:///"+net.JoinHostPort(u.Hostname(), port),
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRecvBytes)),
		// The client's own retries are the only ones, and nothing but this code configures a call.
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		grpc.WithKeepaliveParams(alive),
		// The library's default waits up to two minutes to dial again, and every call until then fails at once: a second
		// at most, so that the client's next attempts reach a service that is back. The name is looked up with each dial
		// (passthrough), since the library's own resolver has such a wait too, which nothing here can shorten.
		grpc.WithConnectParams(grpc.ConnectParams{MinConnectTimeout: 20 * time.Second,
			Backoff: backoff.Config{BaseDelay: 250 * time.Millisecond, Multiplier: 2, Jitter: 0.2, MaxDelay: time.Second}}),
	)
	return t.conn, err
}

// statuses are the HTTP statuses of a refusal without a QuoteError. Any other code without one is no answer at all: a
// cut connection, a deadline, a reset.
var statuses = map[codes.Code]int{codes.Unauthenticated: 401, codes.PermissionDenied: 403, codes.InvalidArgument: 400,
	codes.Unimplemented: 501, codes.OutOfRange: 413}

func (t *Transport) call(req *http.Request, c *call) (*http.Response, error) {
	conn, err := t.dial()
	if err != nil {
		// The endpoint is wrong, and an error here would be tried again: said as the service refuses a request.
		text := err.Error()
		if own := (*carbium.Error)(nil); errors.As(err, &own) {
			text = own.Message
		}
		return answer(req, 400, http.Header{"Content-Type": {"application/json"}}, c.id, "error", map[string]any{"message": text})
	}
	sent := metadata.MD{}
	for _, name := range []string{"x-api-key", "solana-client"} {
		if v := req.Header.Get(name); v != "" {
			sent.Set(name, v)
		}
	}
	ctx := req.Context()
	var header, trailer metadata.MD
	err = conn.Invoke(metadata.NewOutgoingContext(ctx, sent), service+c.name, c.in, c.out, grpc.Header(&header), grpc.Trailer(&trailer))
	h := http.Header{"Content-Type": {"application/json"}}
	for _, id := range append(header.Get("x-request-id"), trailer.Get("x-request-id")...) {
		h.Set("X-Request-Id", id)
	}
	if err == nil {
		return answer(req, 200, h, c.id, "result", c.result())
	}
	st := status.Convert(err)
	if q := quoteError(st); q != nil {
		if q.RetryAfterMs != nil {
			h.Set("Retry-After-Ms", dec(*q.RetryAfterMs))
		}
		return answer(req, int(q.HttpStatus), h, c.id, "error", errorJSON(q))
	}
	if code, ok := statuses[st.Code()]; ok {
		return answer(req, code, h, c.id, "error", map[string]any{"message": st.Message()})
	}
	// The server ends a call at the deadline it was sent, which can be a moment before the caller's own clock does.
	if at, ok := ctx.Deadline(); ok && st.Code() == codes.DeadlineExceeded && time.Until(at) < time.Second {
		<-ctx.Done()
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return nil, err
}

// quoteError is the QuoteError in the details of a refusal, or nil. It is matched by its type URL: the generated copy
// has another proto name.
func quoteError(st *status.Status) *quotespb.QuoteError {
	for _, d := range st.Proto().GetDetails() {
		q := new(quotespb.QuoteError)
		if strings.HasSuffix(d.GetTypeUrl(), "/"+errorType) && proto.Unmarshal(d.GetValue(), q) == nil && q.HttpStatus >= 200 && q.HttpStatus <= 599 {
			return q
		}
	}
	return nil
}

// answer is the HTTP answer the JSON-RPC door gives for the same call.
func answer(req *http.Request, code int, h http.Header, id json.RawMessage, key string, value any) (*http.Response, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, key: value}); err != nil {
		return nil, err
	}
	return &http.Response{Status: strconv.Itoa(code) + " " + http.StatusText(code), StatusCode: code, Proto: "HTTP/2.0", ProtoMajor: 2,
		Header: h, Body: io.NopCloser(&buf), ContentLength: int64(buf.Len()), Request: req}, nil
}
