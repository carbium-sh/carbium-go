package carbium

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// The numbered cases of the retry and request rules, each against a planted server through the client's own path.
// Waits are recorded instead of slept (jitter 0), so the suite stays fast; TestWallClockRetryAfter proves the real
// sleep once.

func TestCase01RetryAfterIsWaitedThenOneRetry(t *testing.T) {
	p := plant(t, reply{status: 429, body: rpcErr(-32005, "rate limit exceeded", "RATE_LIMITED", nil), header: map[string]string{"Retry-After": "2"}}, reply{body: ok("7")})
	c, w := testClient(t, p, nil)
	slot, err := c.GetSlot(context.Background(), nil)
	if err != nil || slot != 7 {
		t.Fatalf("GetSlot = %d, %v", slot, err)
	}
	if n := len(p.seen()); n != 2 {
		t.Fatalf("%d requests, want 2", n)
	}
	if got := w.list(); !sameWaits(got, 2*time.Second) {
		t.Fatalf("waits %v, want [2s]: the Retry-After hint must be waited in full", got)
	}
}

func TestWallClockRetryAfter(t *testing.T) {
	p := plant(t, reply{status: 429, body: rpcErr(-32005, "rate limit exceeded", "RATE_LIMITED", nil), header: map[string]string{"Retry-After": "2"}}, reply{body: ok("7")})
	c, err := NewClient(testKey, &Options{Endpoint: p.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetSlot(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	gaps := p.gaps()
	if len(gaps) != 1 || gaps[0] < 2000*time.Millisecond || gaps[0] >= 2600*time.Millisecond {
		t.Fatalf("gaps %v, want one in [2000 ms, 2600 ms)", gaps)
	}
}

func TestCase02RetryAfterMsWinsOverRetryAfter(t *testing.T) {
	p := plant(t, reply{status: 429, body: rpcErr(-32005, "rate limit exceeded", "RATE_LIMITED", nil), header: map[string]string{"Retry-After": "2", "Retry-After-Ms": "1200"}}, reply{body: ok("1")})
	c, w := testClient(t, p, nil)
	if _, err := c.GetSlot(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if got := w.list(); !sameWaits(got, ms(1200)) {
		t.Fatalf("waits %v, want [1.2s]", got)
	}
}

func TestCase03CreditsExhaustedIsSentOnce(t *testing.T) {
	p := plant(t, reply{status: 402, body: rpcErr(-32002, "credits exhausted", "CREDITS_EXHAUSTED", nil), header: map[string]string{"Retry-After": "1"}})
	c, w := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if n := len(p.seen()); n != 1 {
		t.Fatalf("%d requests, want 1: a 402 is never sent again", n)
	}
	if len(w.list()) != 0 {
		t.Fatalf("waited %v before giving up", w.list())
	}
	if e.Kind != KindCredits || e.Retryable || e.RetryAfter != time.Second || e.RequestID != "rid-1" || e.Code != -32002 || e.Reason != "CREDITS_EXHAUSTED" {
		t.Fatalf("%+v", e)
	}
	if !strings.HasSuffix(e.Message, "credits exhausted (x-request-id: rid-1)") {
		t.Fatalf("message %q", e.Message)
	}
}

// The free quote plan's month is used up: a 402 with a reason of its own, sent once. A paid plan's is a 429, waited for.
func TestTheMonthsQuotesUsedUpStopsTheFreePlanAndSlowsAPaidOne(t *testing.T) {
	ask := QuoteParams{SrcMint: "a", DstMint: "b", AmountIn: "1", SlippageBps: 50}
	p := plant(t, reply{status: 402, body: rpcErr(-32002, "this month's quotes of the free plan are used up", "FREE_QUOTES_SPENT", nil)})
	c, w := testClient(t, p, nil)
	_, err := c.Quote(context.Background(), ask)
	e := asError(t, err)
	if len(p.seen()) != 1 || len(w.list()) != 0 || e.Kind != KindCredits || e.Reason != "FREE_QUOTES_SPENT" || e.Retryable {
		t.Fatalf("%d requests, waits %v, %+v", len(p.seen()), w.list(), e)
	}
	p = plant(t, reply{status: 429, body: rpcErr(-32005, "this month's quotes of your plan are used up", "QUOTES_SPENT", nil), header: map[string]string{"Retry-After-Ms": "600"}}, reply{body: ok(`{"quoteId":"q1"}`)})
	c, w = testClient(t, p, nil)
	q, err := c.Quote(context.Background(), ask)
	if err != nil || q.QuoteID != "q1" || len(p.seen()) != 2 || !sameWaits(w.list(), ms(600)) {
		t.Fatalf("%+v %v, %d requests, waits %v", q, err, len(p.seen()), w.list())
	}
}

func TestCase04PreflightAt200IsANodeError(t *testing.T) {
	p := plant(t, reply{body: rpcErr(-32002, "Transaction simulation failed", "", nil)})
	c, _ := testClient(t, p, nil)
	_, err := c.SimulateTransaction(context.Background(), "AA==", nil)
	e := asError(t, err)
	if len(p.seen()) != 1 || e.Kind != KindNode || e.Reason != "" || e.Code != -32002 {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
}

func TestCase05CreditsPendingWaitsTheHint(t *testing.T) {
	p := plant(t, reply{status: 429, body: rpcErr(-32005, "credits pending", "CREDITS_PENDING", nil), header: map[string]string{"Retry-After-Ms": "300"}}, reply{body: ok("1")})
	c, w := testClient(t, p, nil)
	if _, err := c.GetSlot(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if len(p.seen()) != 2 || !sameWaits(w.list(), ms(300)) {
		t.Fatalf("%d requests, waits %v", len(p.seen()), w.list())
	}
}

func TestCase06A503IsTriedFourTimes(t *testing.T) {
	p := plant(t, reply{status: 503, body: rpcErr(-32005, "load shed", "LOAD_SHED", nil)})
	c, w := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if len(p.seen()) != 4 || e.Kind != KindUpstream || !e.Retryable {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
	if !sameWaits(w.list(), ms(250), ms(500), ms(1000)) {
		t.Fatalf("waits %v, want 250 ms doubling", w.list())
	}
}

func TestCase07SendTransactionIsNeverSentTwice(t *testing.T) {
	p := plant(t, reply{status: 503, body: rpcErr(-32011, "upstream down", "", nil)})
	c, _ := testClient(t, p, nil)
	_, err := c.SendTransaction(context.Background(), "AA==", nil)
	e := asError(t, err)
	if len(p.seen()) != 1 || e.Kind != KindUpstream || e.Method != "sendTransaction" {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
	// A batch holding a send is never sent twice either.
	p2 := plant(t, reply{status: 503, body: rpcErr(-32011, "upstream down", "", nil)})
	c2, _ := testClient(t, p2, nil)
	if _, err := c2.Batch(context.Background(), []BatchCall{{Method: "getSlot"}, {Method: "sendTransaction", Params: []any{"AA=="}}}); err == nil || len(p2.seen()) != 1 {
		t.Fatalf("batch with a send: %d requests, %v", len(p2.seen()), err)
	}
}

func TestCase08RetriesOffSendsOnceAndReportsTheHint(t *testing.T) {
	p := plant(t, reply{status: 429, body: rpcErr(-32005, "rate limit exceeded", "RATE_LIMITED", nil), header: map[string]string{"Retry-After-Ms": "50"}})
	c, _ := testClient(t, p, &Options{MaxAttempts: 1})
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if len(p.seen()) != 1 || e.Kind != KindRateLimit || e.RetryAfter != ms(50) {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
}

func TestCase09AHintLongerThanTheCapIsHandedToTheCaller(t *testing.T) {
	p := plant(t, reply{status: 503, body: rpcErr(-32011, "upstream down", "", nil), header: map[string]string{"Retry-After": "60"}})
	c, w := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if len(p.seen()) != 1 || e.RetryAfter != time.Minute || !e.Retryable || len(w.list()) != 0 {
		t.Fatalf("%d requests, waits %v, %+v", len(p.seen()), w.list(), e)
	}
}

// MaxHint is 30 s by default: a hint of 30 s is still waited, and TestCase09's 60 s is not.
func TestA30SecondHintIsWaitedByDefault(t *testing.T) {
	p := plant(t, reply{status: 503, body: rpcErr(-32011, "upstream down", "", nil), header: map[string]string{"Retry-After": "30"}}, reply{body: ok("7")})
	c, w := testClient(t, p, nil)
	if slot, err := c.GetSlot(context.Background(), nil); err != nil || slot != 7 || !sameWaits(w.list(), 30*time.Second) {
		t.Fatalf("GetSlot = %d, %v; waits %v, want [30s]", slot, err, w.list())
	}
}

func TestCase10TheKeyTravelsInTheHeaderOnly(t *testing.T) {
	p := plant(t, reply{body: ok("1")})
	c, _ := testClient(t, p, nil)
	if _, err := c.GetSlot(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	got := p.seen()[0]
	if got.path != "/" || got.header.Get("X-Api-Key") != testKey || got.header.Get("Authorization") != "" {
		t.Fatalf("path %q, headers %v", got.path, got.header)
	}
	if !strings.HasPrefix(got.header.Get("Solana-Client"), "go/carbium-go@") || got.header.Get("Content-Type") != "application/json" {
		t.Fatalf("headers %v", got.header)
	}
	if strings.Contains(got.path, "c_serv_") || string(got.body) != `{"jsonrpc":"2.0","id":1,"method":"getSlot"}` {
		t.Fatalf("body %s", got.body)
	}
}

func TestCase11VersionOneTransactionsAreAskedForUnlessTheCallerChose(t *testing.T) {
	p := plant(t, reply{body: ok("null")})
	c, _ := testClient(t, p, nil)
	ctx := context.Background()
	if tx, err := c.GetTransaction(ctx, "sig", nil); err != nil || tx != nil {
		t.Fatal(tx, err)
	}
	if _, err := c.GetBlock(ctx, 5, &BlockConfig{TransactionDetails: TransactionDetailsNone}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetTransaction(ctx, "sig", &TransactionConfig{MaxSupportedTransactionVersion: Ptr[uint64](0)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Call(ctx, "getBlock", []any{6, nil}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetSlot(ctx, nil); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`["sig",{"maxSupportedTransactionVersion":1}]`,
		`[5,{"maxSupportedTransactionVersion":1,"transactionDetails":"none"}]`,
		`["sig",{"maxSupportedTransactionVersion":0}]`,
		`[6,{"maxSupportedTransactionVersion":1}]`,
		``,
	}
	for i, r := range p.seen() {
		var body struct{ Params json.RawMessage }
		_ = json.Unmarshal(r.body, &body)
		if string(body.Params) != want[i] {
			t.Errorf("call %d sent params %s, want %s", i, body.Params, want[i])
		}
	}
}

// rpc.md: a scan index behind (429 -32010) carries Retry-After and gets at most 4 attempts, as every 429.
func TestCase12AScanIndexBehindIsTriedAtMostFourTimesAndTheCallerCanOnlyLowerThat(t *testing.T) {
	row := reply{status: 429, body: rpcErr(-32010, "scan index temporarily unavailable, retry", "CHOT_INDEX_UNAVAILABLE", map[string]any{"retryable": true}), header: map[string]string{"Retry-After-Ms": "100"}}
	p := plant(t, row)
	c, w := testClient(t, p, nil)
	_, err := c.GetProgramAccounts(context.Background(), "p", nil)
	if e := asError(t, err); e.Kind != KindRateLimit || len(p.seen()) != 4 {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
	if !sameWaits(w.list(), ms(250), ms(500), ms(1000)) {
		t.Fatalf("waits %v", w.list())
	}
	c2, _ := testClient(t, p, &Options{MaxAttempts: 2})
	_, _ = c2.GetProgramAccounts(context.Background(), "p", nil)
	if n := len(p.seen()); n != 6 {
		t.Fatalf("%d requests in all, want 4 + 2", n)
	}
	c3, _ := testClient(t, p, &Options{MaxAttempts: 9})
	_, _ = c3.GetProgramAccounts(context.Background(), "p", nil)
	if n := len(p.seen()); n != 10 {
		t.Fatalf("%d requests in all, want 4 + 2 + 4: MaxAttempts must not raise a row's count", n)
	}
}

func TestCase13ANodeBehindTheAskedSlotWaitsForIt(t *testing.T) {
	p := plant(t, reply{body: rpcErr(-32016, "Minimum context slot has not been reached", "", map[string]any{"contextSlot": 100})}, reply{body: ok(`{"context":{"slot":105},"value":7}`)})
	c, w := testClient(t, p, nil)
	bal, err := c.GetBalance(context.Background(), "So11111111111111111111111111111111111111112", &CommitmentConfig{MinContextSlot: Ptr[uint64](105)})
	if err != nil || bal.Value != 7 || bal.Context.Slot != 105 {
		t.Fatal(bal, err)
	}
	if !sameWaits(w.list(), ms(1100)) {
		t.Fatalf("waits %v, want 220 ms × 5 missing slots", w.list())
	}
}

// skill.md: a network error or timeout with no response gets 4 attempts.
func TestCase14ATimeoutIsANetworkErrorTriedFourTimesAndKeepsItsCause(t *testing.T) {
	p := plant(t, reply{body: ok("1"), delay: 1500 * time.Millisecond})
	c, _ := testClient(t, p, &Options{Timeout: 150 * time.Millisecond})
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if len(p.seen()) != 4 || e.Kind != KindTransport || e.HTTPStatus != 0 || !e.Retryable {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the cause is not the timeout: %v", errors.Unwrap(err))
	}
}

// quote.md: the three 503 not-configured answers mean no quote service is behind the endpoint: stop. Another quote
// upstream 503 is momentary and retried.
func Test503NotConfiguredIsSentOnceAndAnotherQuoteUpstream503IsRetried(t *testing.T) {
	for _, msg := range []string{"quote upstream not configured", "swap upstream not configured", "quote plane upstream not configured"} {
		p := plant(t, reply{status: 503, body: rpcErr(-32011, msg, "", nil)})
		c, _ := testClient(t, p, nil)
		_, err := c.GetSlot(context.Background(), nil)
		if e := asError(t, err); len(p.seen()) != 1 || e.HTTPStatus != 503 {
			t.Fatalf("%s: %d requests, %+v", msg, len(p.seen()), e)
		}
	}
	p := plant(t, reply{status: 503, body: rpcErr(-32011, "quote upstream stale", "", nil)}, reply{body: ok("1")})
	c, _ := testClient(t, p, nil)
	if slot, err := c.GetSlot(context.Background(), nil); err != nil || slot != 1 || len(p.seen()) != 2 {
		t.Fatalf("%v %v after %d requests", slot, err, len(p.seen()))
	}
}

// das.md: 503 compat verbs not initialised and 200 -32603 Internal error or das upstream refused the request get at most
// 4 attempts; another -32603 is final.
func TestTheGuidesAtMostFourRowsAreTriedFourTimes(t *testing.T) {
	for _, r := range []reply{
		{status: 503, body: rpcErr(-32011, "compat verbs not initialised", "", nil)},
		{body: rpcErr(-32603, "Internal error", "", nil)},
		{body: rpcErr(-32603, "das upstream refused the request", "", nil)},
	} {
		p := plant(t, r)
		c, _ := testClient(t, p, nil)
		_, err := c.GetSlot(context.Background(), nil)
		if e := asError(t, err); len(p.seen()) != 4 || !e.Retryable {
			t.Fatalf("%s: %d requests, %+v", r.body, len(p.seen()), e)
		}
	}
	p := plant(t, reply{body: rpcErr(-32603, "boom", "", nil)})
	c, _ := testClient(t, p, nil)
	_, _ = c.GetSlot(context.Background(), nil)
	if n := len(p.seen()); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
}

// rpc.md: 503 upstream RPC unavailable waits its Retry-After, then the standard backoff (it climbed 2, 4, 8 s).
func TestUpstreamRPCUnavailableWaitsItsRetryAfterThenTheStandardBackoff(t *testing.T) {
	unavailable := rpcErr(-32011, "upstream RPC unavailable, retry later", "", nil)
	p := plant(t, reply{status: 503, body: unavailable, header: map[string]string{"Retry-After": "2"}}, reply{status: 503, body: unavailable}, reply{body: ok("7")})
	c, w := testClient(t, p, nil)
	if slot, err := c.GetSlot(context.Background(), nil); err != nil || slot != 7 || len(p.seen()) != 3 {
		t.Fatalf("%v %v after %d requests", slot, err, len(p.seen()))
	}
	if !sameWaits(w.list(), 2*time.Second, ms(500)) {
		t.Fatalf("waits %v, want [2s 500ms]", w.list())
	}
}

// skill.md: retry a 5xx on a read; a send is never sent twice.
func TestA500OnAReadIsRetriedAndOnASendIsNot(t *testing.T) {
	p := plant(t, reply{status: 500, body: rpcErr(-32603, "Internal error", "", nil)}, reply{body: ok("5")})
	c, _ := testClient(t, p, nil)
	if slot, err := c.GetSlot(context.Background(), nil); err != nil || slot != 5 || len(p.seen()) != 2 {
		t.Fatalf("%v %v after %d requests", slot, err, len(p.seen()))
	}
	p2 := plant(t, reply{status: 500, body: rpcErr(-32603, "Internal error", "", nil)})
	c2, _ := testClient(t, p2, nil)
	_, err := c2.SendTransaction(context.Background(), "AQ==", nil)
	if e := asError(t, err); len(p2.seen()) != 1 || e.HTTPStatus != 500 {
		t.Fatalf("%d requests, %+v", len(p2.seen()), e)
	}
}

func TestCallerCancelIsReturnedAsIs(t *testing.T) {
	p := plant(t, reply{status: 503, body: rpcErr(-32005, "load shed", "LOAD_SHED", nil), header: map[string]string{"Retry-After": "5"}})
	c, err := NewClient(testKey, &Options{Endpoint: p.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.GetSlot(ctx, nil)
	if err != context.DeadlineExceeded || time.Since(start) > time.Second {
		t.Fatalf("got %v after %v, want the context's own error at once", err, time.Since(start))
	}
}

func TestACancelInFlightReturnsPromptly(t *testing.T) {
	p := plant(t, reply{body: ok("1"), delay: 3 * time.Second})
	c, err := NewClient(testKey, &Options{Endpoint: p.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	start := time.Now()
	_, err = c.GetSlot(ctx, nil)
	if !errors.Is(err, context.Canceled) || time.Since(start) > time.Second || len(p.seen()) != 1 {
		t.Fatalf("got %v after %v and %d requests, want context.Canceled at once", err, time.Since(start), len(p.seen()))
	}
}

// timeoutTransport fails every request with a network timeout, as a dial or TLS handshake timeout does.
type timeoutTransport struct{}

type netTimeout struct{}

func (netTimeout) Error() string   { return "dial tcp: i/o timeout" }
func (netTimeout) Timeout() bool   { return true }
func (netTimeout) Temporary() bool { return true }

func (timeoutTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, netTimeout{} }

// Only the attempt's own deadline cuts the attempts to two; a dial timeout is a network error like any other.
func TestADialTimeoutKeepsTheNetworkErrorRow(t *testing.T) {
	p := plant(t)
	c, w := testClient(t, p, &Options{HTTPClient: &http.Client{Transport: timeoutTransport{}}})
	_, err := c.GetSlot(context.Background(), nil)
	if e := asError(t, err); e.Kind != KindTransport || len(w.list()) != 3 {
		t.Fatalf("%v after %d waits, want 4 attempts", e, len(w.list()))
	}
}

func TestAZeroValueClientRefusesEveryCall(t *testing.T) {
	var c Client
	var nilClient *Client
	for _, call := range []func() error{
		func() error { _, err := c.GetSlot(context.Background(), nil); return err },
		func() error { return c.Call(context.Background(), "getSlot", nil, nil) },
		func() error { _, err := c.Batch(context.Background(), []BatchCall{{Method: "getSlot"}}); return err },
		func() error { _, err := nilClient.GetSlot(context.Background(), nil); return err },
	} {
		if e := asError(t, call()); e.Kind != KindRequest || !strings.Contains(e.Message, "NewClient") {
			t.Fatalf("%+v", e)
		}
	}
	if c.Endpoint() != "" || fmt.Sprint(&c) == "" {
		t.Fatal("Endpoint and Format must not panic")
	}
}

func TestCase15ABatchRefusedAsAWholeIsOneError(t *testing.T) {
	refused := `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch exceeds the cardinality cap","data":{"reason":"BATCH_TOO_LARGE","retryable":false}}}]`
	everyOne := func(body []byte) string {
		var calls []struct{ ID uint64 }
		_ = json.Unmarshal(body, &calls)
		var out []map[string]any
		for _, call := range calls {
			out = append(out, map[string]any{"jsonrpc": "2.0", "id": call.ID, "error": map[string]any{"code": -32600, "message": "scan is not batchable", "data": map[string]any{"reason": "SCAN_NOT_BATCHABLE", "retryable": false}}})
		}
		b, _ := json.Marshal(out)
		return string(b)
	}
	p := plant(t, reply{status: 400, body: refused}, reply{answer: everyOne})
	c, _ := testClient(t, p, nil)
	calls := []BatchCall{{Method: "getSlot"}, {Method: "getHealth"}}
	_, err := c.Batch(context.Background(), calls)
	if e := asError(t, err); e.Kind != KindRequest || e.Reason != "BATCH_TOO_LARGE" {
		t.Fatalf("%+v", e)
	}
	_, err = c.Batch(context.Background(), calls)
	if e := asError(t, err); e.Kind != KindRequest || e.Reason != "SCAN_NOT_BATCHABLE" {
		t.Fatalf("%+v", e)
	}
	_, err = c.Batch(context.Background(), []BatchCall{{Method: "getSlot"}, {Method: "notAMethod"}})
	if e := asError(t, err); e.Kind != KindRequest || e.Code != -32601 {
		t.Fatalf("%+v", e)
	}
	if err := c.Call(context.Background(), "notAMethod", nil, nil); asError(t, err).Code != -32601 {
		t.Fatal(err)
	}
	if n := len(p.seen()); n != 2 {
		t.Fatalf("%d requests, want 2: unserved names are refused before sending", n)
	}
}

func TestCase16AnAnswerThatIsNotJSONRPCIsAnUpstreamError(t *testing.T) {
	p := plant(t, reply{body: "null"}, reply{body: "<html>proxy</html>"}, reply{body: `{"jsonrpc":"2.0","id":1}`})
	c, _ := testClient(t, p, &Options{MaxAttempts: 1})
	_, err := c.GetSlot(context.Background(), nil)
	if e := asError(t, err); e.Kind != KindUpstream || e.RequestID != "rid-1" {
		t.Fatalf("%+v", e)
	}
	_, err = c.GetSlot(context.Background(), nil)
	if e := asError(t, err); e.Kind != KindUpstream || !strings.Contains(e.Message, "proxy") {
		t.Fatalf("%+v", e)
	}
	_, err = c.GetSlot(context.Background(), nil)
	if e := asError(t, err); e.Kind != KindUpstream || !strings.Contains(e.Message, "neither result nor error") {
		t.Fatalf("%+v", e)
	}
	if len(p.seen()) != 3 {
		t.Fatalf("%d requests", len(p.seen()))
	}
}

func TestCase17ANetworkErrorKeepsItsCause(t *testing.T) {
	p := plant(t)
	url := p.srv.URL
	p.srv.Close()
	c, err := NewClient(testKey, &Options{Endpoint: url, MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	var op *net.OpError
	if e.Kind != KindTransport || e.HTTPStatus != 0 || !e.Retryable || errors.Unwrap(err) == nil || !errors.As(err, &op) {
		t.Fatalf("%+v (cause %v)", e, errors.Unwrap(err))
	}
}

func TestCase18ABatchTheServiceWouldRefuseIsRefusedBeforeItIsSent(t *testing.T) {
	p := plant(t)
	c, _ := testClient(t, p, nil)
	ctx := context.Background()
	many := make([]BatchCall, 101)
	for i := range many {
		many[i] = BatchCall{Method: "getSlot"}
	}
	keys := make([]string, 2000)
	for i := range keys {
		keys[i] = strings.Repeat("x", 44)
	}
	for _, tc := range []struct {
		calls []BatchCall
		want  string
	}{
		{nil, "1 to 100"},
		{many, "1 to 100"},
		{[]BatchCall{{Method: "getSlot"}, {Method: "getProgramAccounts", Params: []any{"x"}}}, "not batchable"},
		{[]BatchCall{{Method: "quote", Params: QuoteParams{SrcMint: "a", DstMint: "b", AmountIn: "1", SlippageBps: 50}}}, "not batchable"},
		{[]BatchCall{{Method: "getAsset", Params: GetAssetParams{ID: "x"}}, {Method: "getSlot"}}, "DAS"},
		{[]BatchCall{{Method: "getAccountInfo", Params: []any{"a"}}, {Method: "getTransaction", Params: []any{"b"}}, {Method: "getMultipleAccounts", Params: []any{[]string{"c"}}}}, "permit"},
		{[]BatchCall{{Method: "getMultipleAccounts", Params: []any{keys}}}, "51200"},
		{[]BatchCall{{Method: "simulateTransaction", Params: []any{"a"}}, {Method: "simulateTransaction", Params: []any{"b"}}}, "compute permit"},
		{[]BatchCall{{Method: "simulateTransaction", Params: []any{"a"}}, {Method: "sendTransaction", Params: []any{"b"}}}, "compute permit"},
		{[]BatchCall{{Method: "getBlock", Params: []any{1}}, {Method: "getBlock", Params: []any{2}}, {Method: "getBlock", Params: []any{3}}}, "getBlock calls, not 3"},
		{[]BatchCall{{Method: "getSlot"}, {Method: "getTokenLargestAccounts", Params: []any{"m"}}}, "not batchable"},
	} {
		_, err := c.Batch(ctx, tc.calls)
		if e := asError(t, err); e.Kind != KindRequest || !strings.Contains(e.Message, tc.want) {
			t.Errorf("%d calls: %+v, want a request error naming %q", len(tc.calls), e, tc.want)
		}
	}
	_, err := c.GetMultipleAccounts(ctx, keys, nil)
	if e := asError(t, err); e.Kind != KindRequest || !strings.Contains(e.Message, "51200") {
		t.Fatalf("%+v", e)
	}
	if n := len(p.seen()); n != 0 {
		t.Fatalf("%d requests sent, want 0", n)
	}
}

func TestABatchWithASkipPreflightSendNeedsNoComputePermitAndTwoGetBlockCallsShareIt(t *testing.T) {
	p := plant(t, reply{answer: func(body []byte) string {
		var calls []struct{ ID uint64 }
		_ = json.Unmarshal(body, &calls)
		var out []map[string]any
		for _, call := range calls {
			out = append(out, map[string]any{"jsonrpc": "2.0", "id": call.ID, "result": nil})
		}
		b, _ := json.Marshal(out)
		return string(b)
	}})
	c, _ := testClient(t, p, nil)
	skip := true
	res, err := c.Batch(context.Background(), []BatchCall{
		{Method: "simulateTransaction", Params: []any{"a"}},
		{Method: "sendTransaction", Params: []any{"b", &SendTransactionConfig{SkipPreflight: &skip}}},
		{Method: "getBlock", Params: []any{1}},
		{Method: "getBlock", Params: []any{2}},
	})
	if err != nil || len(res) != 4 || len(p.seen()) != 1 {
		t.Fatalf("err %v, %d results, %d requests: want the batch sent once", err, len(res), len(p.seen()))
	}
}

func TestCase19ABatchComesBackInTheOrderSent(t *testing.T) {
	p := plant(t, reply{answer: func(body []byte) string {
		var calls []struct{ ID uint64 }
		_ = json.Unmarshal(body, &calls)
		out := []map[string]any{
			{"jsonrpc": "2.0", "id": calls[1].ID, "error": map[string]any{"code": -32602, "message": "invalid params"}},
			{"jsonrpc": "2.0", "id": calls[2].ID, "result": "ok"},
			{"jsonrpc": "2.0", "id": calls[0].ID, "result": 7},
		}
		b, _ := json.Marshal(out)
		return string(b)
	}})
	c, _ := testClient(t, p, nil)
	res, err := c.Batch(context.Background(), []BatchCall{{Method: "getSlot"}, {Method: "getBalance", Params: []any{"x"}}, {Method: "getHealth"}})
	if err != nil {
		t.Fatal(err)
	}
	var slot uint64
	var health string
	if res[0].Decode(&slot) != nil || slot != 7 || res[2].Decode(&health) != nil || health != "ok" {
		t.Fatalf("%+v", res)
	}
	if res[1].Err == nil || res[1].Err.Kind != KindRequest || res[1].Err.Method != "getBalance" {
		t.Fatalf("%+v", res[1])
	}
	var sent []struct {
		ID     uint64
		Method string
	}
	_ = json.Unmarshal(p.seen()[0].body, &sent)
	if len(sent) != 3 || sent[0].Method != "getSlot" || sent[1].Method != "getBalance" || sent[2].Method != "getHealth" || !(sent[0].ID < sent[1].ID && sent[1].ID < sent[2].ID) {
		t.Fatalf("sent %+v", sent)
	}
}

// byMethod answers a batch last element first, each element with the member planted for its method: a result or an error.
func byMethod(members map[string]string) reply {
	return reply{answer: func(body []byte) string {
		var calls []request
		_ = json.Unmarshal(body, &calls)
		var out []string
		for i := len(calls) - 1; i >= 0; i-- {
			out = append(out, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,%s}`, calls[i].ID, members[calls[i].Method]))
		}
		return "[" + strings.Join(out, ",") + "]"
	}}
}

// callsSent are the calls of each batch the planted server got, by id and method.
func callsSent(p *planted) [][]string {
	var out [][]string
	for _, s := range p.seen() {
		var calls []request
		_ = json.Unmarshal(s.body, &calls)
		var names []string
		for _, call := range calls {
			names = append(names, fmt.Sprintf("%d %s", call.ID, call.Method))
		}
		out = append(out, names)
	}
	return out
}

const (
	historyDown = `"error":{"code":-32011,"message":"address history index temporarily unavailable, retry","data":{"reason":"HISTORY_INDEX_UNAVAILABLE","retryable":true}}`
	dasTimedOut = `"error":{"code":-32011,"message":"das upstream timed out"}`
)

// historyBatch is two answered calls around one history page.
var historyBatch = []BatchCall{{Method: "getSlot"}, {Method: "getSignaturesForAddress", Params: []any{"a"}}, {Method: "getBlockHeight"}}

func TestABatchResendsOnlyTheHistoryPageThatFailed(t *testing.T) {
	members := map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`}
	p := plant(t, byMethod(members), byMethod(map[string]string{"getSignaturesForAddress": `"result":["page"]`}))
	c, w := testClient(t, p, nil)
	res, err := c.Batch(context.Background(), historyBatch)
	if err != nil {
		t.Fatal(err)
	}
	if string(res[0].Result) != "7" || string(res[1].Result) != `["page"]` || res[1].Err != nil || string(res[2].Result) != "5" {
		t.Fatalf("%+v", res)
	}
	if got := fmt.Sprint(callsSent(p)); got != "[[1 getSlot 2 getSignaturesForAddress 3 getBlockHeight] [2 getSignaturesForAddress]]" {
		t.Fatalf("sent %s", got)
	}
	if !sameWaits(w.list(), time.Second) {
		t.Fatalf("waits %v, want 1s: the guide's first wait, which the element does not carry", w.list())
	}
}

func TestADASBatchResendsOnlyTheElementsThatTimedOut(t *testing.T) {
	calls := []BatchCall{{Method: "getAsset", Params: GetAssetParams{ID: "x"}}, {Method: "getAssetsByOwner", Params: GetAssetsByOwnerParams{OwnerAddress: "o"}}, {Method: "searchAssets", Params: map[string]any{"ownerAddress": "o"}}}
	for _, tc := range []struct{ owner, sent string }{
		{`"result":2`, "[[1 getAsset 2 getAssetsByOwner 3 searchAssets] [3 searchAssets]]"},
		{dasTimedOut, "[[1 getAsset 2 getAssetsByOwner 3 searchAssets] [2 getAssetsByOwner 3 searchAssets]]"},
	} {
		p := plant(t, byMethod(map[string]string{"getAsset": `"result":1`, "getAssetsByOwner": tc.owner, "searchAssets": dasTimedOut}),
			byMethod(map[string]string{"getAssetsByOwner": `"result":2`, "searchAssets": `"result":3`}))
		c, w := testClient(t, p, nil)
		res, err := c.Batch(context.Background(), calls)
		if err != nil || string(res[0].Result) != "1" || string(res[1].Result) != "2" || string(res[2].Result) != "3" {
			t.Errorf("%+v, %v", res, err)
		}
		if got := fmt.Sprint(callsSent(p)); got != tc.sent || !sameWaits(w.list(), ms(250)) {
			t.Errorf("sent %s after %v, want %s after 250ms", got, w.list(), tc.sent)
		}
	}
}

func TestABatchOfHistoryPagesOnlyKeepsAnErrorPerElement(t *testing.T) {
	for _, tc := range []struct {
		pages, maxAttempts int
		waits              []time.Duration
	}{
		{1, 0, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}},
		{2, 0, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}},
		{2, 2, []time.Duration{time.Second}},
		{1, 1, nil},
	} {
		p := plant(t, byMethod(map[string]string{"getSignaturesForAddress": historyDown}))
		c, w := testClient(t, p, &Options{MaxAttempts: tc.maxAttempts})
		res, err := c.Batch(context.Background(), slices.Repeat(historyBatch[1:2], tc.pages))
		if err != nil || len(res) != tc.pages {
			t.Errorf("%+v: %d results, %v: want an error per element", tc, len(res), err)
			continue
		}
		for _, r := range res {
			if r.Err == nil || r.Err.Reason != "HISTORY_INDEX_UNAVAILABLE" || !r.Err.Retryable || r.Err.Method != "getSignaturesForAddress" {
				t.Errorf("%+v: %+v", tc, r)
			}
		}
		if len(p.seen()) != len(tc.waits)+1 || !sameWaits(w.list(), tc.waits...) {
			t.Errorf("%+v: %d requests, waits %v", tc, len(p.seen()), w.list())
		}
	}
}

func TestOneAttemptCountCoversTheWholeBatchCall(t *testing.T) {
	for _, status := range []int{429, 503} {
		p := plant(t, reply{status: status, body: rpcErr(-32005, "slow down", "", nil)},
			byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`}))
		c, _ := testClient(t, p, nil)
		res, err := c.Batch(context.Background(), historyBatch)
		if err != nil || string(res[0].Result) != "7" || res[1].Err == nil || len(p.seen()) != 4 {
			t.Errorf("%d first: %+v, %v, %d requests, want 4", status, res, err, len(p.seen()))
		}
	}
}

func TestAFailedResendLosesNoAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		resend   reply
		requests int
	}{
		"402":           {reply{status: 402, body: rpcErr(-32002, "credits exhausted", "", nil)}, 2},
		"503":           {reply{status: 503, body: rpcErr(-32000, "upstream RPC unavailable", "", nil)}, 4},
		"one object":    {reply{body: ok("1")}, 2},
		"not JSON":      {reply{body: "<html>"}, 2},
		"no element":    {reply{body: "[]"}, 2},
		"no outcome":    {reply{body: `[{"jsonrpc":"2.0","id":2}]`}, 2},
		"another's id":  {reply{body: `[{"jsonrpc":"2.0","id":1,"result":"stray"}]`}, 2},
		"a null for id": {reply{body: `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"x","data":{"reason":"BATCH_TOO_LARGE"}}}]`}, 2},
	} {
		p := plant(t, byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`}), tc.resend)
		c, _ := testClient(t, p, nil)
		res, err := c.Batch(context.Background(), historyBatch)
		if err != nil || string(res[0].Result) != "7" || string(res[2].Result) != "5" || res[1].Err == nil || res[1].Err.Code != -32011 {
			t.Errorf("%s: %+v, %v", name, res, err)
		}
		if len(p.seen()) != tc.requests {
			t.Errorf("%s: %d requests, want %d", name, len(p.seen()), tc.requests)
		}
	}
}

func TestABatchHoldingASendIsNotResent(t *testing.T) {
	p := plant(t, byMethod(map[string]string{"sendTransaction": `"result":"sig"`, "getSignaturesForAddress": historyDown}))
	c, w := testClient(t, p, nil)
	res, err := c.Batch(context.Background(), []BatchCall{{Method: "sendTransaction", Params: []any{"tx"}}, historyBatch[1]})
	if err != nil || string(res[0].Result) != `"sig"` || res[1].Err == nil || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("%+v, %v, %d requests, waits %v: want the signature at once", res, err, len(p.seen()), w.list())
	}
}

func TestABatchElementIsNotResentPastTheHintLimitOrMarkedNotRetryable(t *testing.T) {
	long := byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`})
	long.header = map[string]string{"Retry-After": "60"}
	final := byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": strings.Replace(historyDown, "true", "false", 1), "getBlockHeight": `"result":5`})
	for _, tc := range []struct {
		first reply
		hint  time.Duration
	}{{long, time.Minute}, {final, 0}} {
		p := plant(t, tc.first)
		c, _ := testClient(t, p, nil)
		res, err := c.Batch(context.Background(), historyBatch)
		if err != nil || string(res[0].Result) != "7" || res[1].Err == nil || res[1].Err.RetryAfter != tc.hint || len(p.seen()) != 1 {
			t.Errorf("%+v, %v, %d requests, want 1", res, err, len(p.seen()))
		}
	}
}

func TestOtherFailedBatchElementsAreNeverResent(t *testing.T) {
	p := plant(t, byMethod(map[string]string{"getSlot": `"error":{"code":-32005,"message":"slow down"}`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"error":{"code":-32602,"message":"invalid params"}`}))
	c, _ := testClient(t, p, nil)
	res, err := c.Batch(context.Background(), historyBatch)
	if err != nil || res[0].Err == nil || res[0].Err.Code != -32005 || res[2].Err == nil || res[2].Err.Code != -32602 {
		t.Fatalf("%+v, %v", res, err)
	}
	for _, sent := range callsSent(p)[1:] {
		if fmt.Sprint(sent) != "[2 getSignaturesForAddress]" {
			t.Fatalf("resent %v", sent)
		}
	}
}

func TestACancelDuringTheBatchWaitReturnsTheAnswersHeld(t *testing.T) {
	p := plant(t, byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`}))
	c, _ := testClient(t, p, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.c.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	res, err := c.Batch(ctx, historyBatch)
	if err != nil || string(res[0].Result) != "7" || string(res[2].Result) != "5" || res[1].Err == nil || res[1].Err.Code != -32011 || len(p.seen()) != 1 {
		t.Fatalf("%+v, %v, %d requests", res, err, len(p.seen()))
	}
}

func TestADeadlineDuringAResendReturnsTheAnswersHeld(t *testing.T) {
	late := byMethod(map[string]string{"getSignaturesForAddress": `"result":["page"]`})
	late.delay = 2 * time.Second
	p := plant(t, byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`}), late)
	c, _ := testClient(t, p, nil)
	ctx, cancel := context.WithTimeout(context.Background(), ms(300))
	defer cancel()
	res, err := c.Batch(ctx, historyBatch)
	if err != nil || string(res[0].Result) != "7" || string(res[2].Result) != "5" || res[1].Err == nil || res[1].Err.Code != -32011 || len(p.seen()) != 2 {
		t.Fatalf("%+v, %v, %d requests", res, err, len(p.seen()))
	}
}

func TestAResendWaitsTheHintAndItsOwnErrorReplacesTheFirst(t *testing.T) {
	first := byMethod(map[string]string{"getSlot": `"result":7`, "getSignaturesForAddress": historyDown, "getBlockHeight": `"result":5`})
	first.header = map[string]string{"Retry-After": "3"}
	p := plant(t, reply{body: ok("7")}, first, byMethod(map[string]string{"getSignaturesForAddress": `"error":{"code":-32602,"message":"bad"}`}))
	c, w := testClient(t, p, nil)
	if _, err := c.GetSlot(context.Background(), nil); err != nil { // the batch's ids do not start at 1
		t.Fatal(err)
	}
	res, err := c.Batch(context.Background(), historyBatch)
	if err != nil || string(res[0].Result) != "7" || string(res[2].Result) != "5" || res[1].Err == nil || res[1].Err.Code != -32602 {
		t.Fatalf("%+v, %v", res, err)
	}
	if len(p.seen()) != 3 || !sameWaits(w.list(), 3*time.Second) {
		t.Fatalf("%d requests after %v, want 3 after 3s", len(p.seen()), w.list())
	}
}

func TestCase21AKeyOfTheWrongKindOrAnUnservedSchemeIsRefused(t *testing.T) {
	account := "c_acct_" + "Abc123Def456"
	for _, tc := range []struct {
		key, endpoint string
		kind          ErrorKind
	}{
		{account, "", KindAuth},
		{"not a key", "", KindAuth},
		{testKey + "!", "", KindAuth},
		{testKey, "ftp://services.carbium.sh", KindRequest},
	} {
		_, err := NewClient(tc.key, &Options{Endpoint: tc.endpoint})
		e := asError(t, err)
		if e.Kind != tc.kind || strings.Contains(e.Error(), testKey) || strings.Contains(e.Error(), account) {
			t.Errorf("%q at %q: %v", tc.key, tc.endpoint, e)
		}
	}
	if _, err := NewClient("", nil); err != nil {
		t.Fatalf("an empty key is keyless: %v", err)
	}
}

func TestKeylessSendsNoKeyHeader(t *testing.T) {
	p := plant(t, reply{status: 401, body: rpcErr(-32001, "missing api key", "UNKNOWN_KEY", nil)})
	c, err := NewClient("", &Options{Endpoint: p.srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetLatestBlockhash(context.Background(), nil)
	if e := asError(t, err); e.Kind != KindAuth || e.HTTPStatus != 401 || len(p.seen()) != 1 || p.seen()[0].header.Get("X-Api-Key") != "" {
		t.Fatalf("%+v", e)
	}
}

func TestDecideRetryRows(t *testing.T) {
	mcs := uint64(105)
	data := func(s string) map[string]json.RawMessage {
		var m map[string]json.RawMessage
		_ = json.Unmarshal([]byte(s), &m)
		return m
	}
	for _, tc := range []struct {
		rc   retryContext
		want *retryPlan
	}{
		{retryContext{method: "sendTransaction", httpStatus: 503}, nil},
		{retryContext{method: "getSlot"}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 503, data: data(`{"retryable":false}`)}, nil},
		{retryContext{method: "getSlot", httpStatus: 429, code: -32010, hasCode: true}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 500}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 429, code: -32005, hasCode: true}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 425}, &retryPlan{maxAttempts: 2}},
		{retryContext{method: "getSlot", httpStatus: 502, message: "response too large"}, nil},
		{retryContext{method: "getSlot", httpStatus: 502}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 503, message: "upstream RPC unavailable: x"}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 503, message: "compat verbs not initialised"}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 503, message: "swap upstream not configured"}, nil},
		{retryContext{method: "getSlot", httpStatus: 503, message: "quote plane upstream not configured"}, nil},
		{retryContext{method: "getSlot", httpStatus: 504, message: "upstream_slow scan"}, nil},
		{retryContext{method: "getSlot", httpStatus: 504}, withAttempts(standardPlan, 2)},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32005, hasCode: true, data: data(`{"reason":"X"}`)}, nil},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32602, hasCode: true, message: "the walk read no history yet"}, standardPlan},
		{retryContext{method: "getTransactionsForAddress", httpStatus: 200, code: -32602, hasCode: true, message: "the walk read no history: the validator answered no page within the walk's time budget, or answered an error. Retry; if it persists, check the address and paginationToken"}, standardPlan},
		{retryContext{method: "getTransactionsForAddress", httpStatus: 200, code: -32602, hasCode: true, message: "the walk read no history: a token filter's pages come from the address history index, and it has none for this request. Check the address, the commitment (confirmed or finalized) and the paginationToken, which is a signature an earlier page of this method returned"}, nil},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32602, hasCode: true, message: "bad"}, nil},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32016, hasCode: true, data: data(`{"contextSlot":100}`), minContextSlot: &mcs}, &retryPlan{base: ms(1100), cap: ms(1100), maxAttempts: 4}},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32016, hasCode: true}, &retryPlan{base: ms(250), cap: ms(250), maxAttempts: 4}},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32004, hasCode: true}, &retryPlan{base: time.Second, cap: 2 * time.Second, maxAttempts: 4}},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32014, hasCode: true}, &retryPlan{base: time.Second, cap: time.Second, maxAttempts: 4}},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32024, hasCode: true}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32011, hasCode: true, message: "das upstream timed out"}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32011, hasCode: true, data: data(`{"reason":"HISTORY_INDEX_UNAVAILABLE","retryable":true}`)}, &retryPlan{base: time.Second, cap: 4 * time.Second, maxAttempts: 4}},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32011, hasCode: true, data: data(`{"reason":"HISTORY_INDEX_UNAVAILABLE","retryable":false}`)}, nil},
		{retryContext{method: "sendTransaction", httpStatus: 200, code: -32011, hasCode: true, data: data(`{"reason":"HISTORY_INDEX_UNAVAILABLE"}`)}, nil},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32603, hasCode: true, message: "Internal error"}, standardPlan},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32603, hasCode: true, message: "Internal error: more"}, nil},
		{retryContext{method: "getSlot", httpStatus: 200, code: -32010, hasCode: true, message: "the peer refused the copy"}, &retryPlan{base: 20 * time.Second, cap: 20 * time.Second, maxAttempts: 2}},
		{retryContext{method: "getSlot", httpStatus: 401}, nil},
		{retryContext{method: "getSlot", httpStatus: 402}, nil},
		{retryContext{method: "getSlot", httpStatus: 400}, nil},
	} {
		got := decideRetry(tc.rc)
		if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
			t.Errorf("%+v: got %+v, want %+v", tc.rc, got, tc.want)
		}
	}
}

func TestServerHintOrder(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	h := map[string][]string{"Retry-After": {"Thu, 01 Jan 2026 00:00:09 GMT"}}
	if d, ok := serverHint(h, nil, now); !ok || d != 9*time.Second {
		t.Fatalf("date form: %v %v", d, ok)
	}
	if d, ok := serverHint(map[string][]string{"Retry-After": {"3"}}, map[string]json.RawMessage{"retryAfterMs": json.RawMessage("700")}, now); !ok || d != ms(700) {
		t.Fatalf("data wins over Retry-After: %v", d)
	}
	if d, ok := serverHint(map[string][]string{"Retry-After-Ms": {"1200"}}, map[string]json.RawMessage{"retryAfterMs": json.RawMessage("700")}, now); !ok || d != ms(1200) {
		t.Fatalf("retry-after-ms wins over data: %v", d)
	}
	if _, ok := serverHint(map[string][]string{"Retry-After": {"soon"}}, nil, now); ok {
		t.Fatal("an unreadable Retry-After is no hint")
	}
}

// A 3xx is never followed: the key header would go to the other host.
func TestARedirectIsNotFollowed(t *testing.T) {
	other := plant(t, reply{body: ok("1")})
	p := plant(t, reply{status: 302, body: "", header: map[string]string{"Location": other.srv.URL + "/"}})
	c, w := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	if e := asError(t, err); e.HTTPStatus != 302 || e.Kind != KindUpstream || !strings.Contains(e.Message, "redirect") {
		t.Fatalf("%+v", e)
	}
	if len(other.seen()) != 0 || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("the other host saw %d requests; %d sent, waits %v", len(other.seen()), len(p.seen()), w.list())
	}
}

// A hint above the cap goes back to the caller on the 200 error path too, and an absurd hint is no hint.
func TestHintsNeverHangOrOverflow(t *testing.T) {
	p := plant(t, reply{body: rpcErr(-32004, "Block not available for slot 5", "", map[string]any{"retryAfterMs": 60000})})
	c, w := testClient(t, p, nil)
	_, err := c.GetBlock(context.Background(), 5, nil)
	if e := asError(t, err); e.RetryAfter != time.Minute || e.Code != -32004 || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("%d requests, waits %v, %+v", len(p.seen()), w.list(), e)
	}
	for _, h := range []map[string]string{{"Retry-After": "Fri, 31 Dec 9999 23:59:59 GMT"}, {"Retry-After-Ms": "99999999999999999999"}, {"Retry-After-Ms": "9223372036854775807"}, {"Retry-After": "9223372036854775807"}} {
		p := plant(t, reply{status: 503, body: rpcErr(-32005, "load shed", "LOAD_SHED", nil), header: h})
		c, w := testClient(t, p, nil)
		_, err := c.GetSlot(context.Background(), nil)
		e := asError(t, err)
		if len(p.seen()) != 1 || len(w.list()) != 0 || e.RetryAfter != maxServerHint || !e.Retryable {
			t.Errorf("%v: %d requests, waits %v, hint %v: a hint too long to wait goes back to the caller, clamped", h, len(p.seen()), w.list(), e.RetryAfter)
		}
	}
}

var capQuote = QuoteParams{SrcMint: "So11111111111111111111111111111111111111112", DstMint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", AmountIn: "1", SlippageBps: 50, SwapTag: Ptr[uint64](1)}

func TestAPlainText400IsARequestErrorWithItsTextAndAnEchoedKeyCut(t *testing.T) {
	text := "Failed to parse the request body near " + testKey + "Leaked"
	p := plant(t, reply{status: 400, body: text, header: map[string]string{"Content-Type": "text/plain; charset=utf-8"}})
	c, w := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)
	if e.Kind != KindRequest || e.HTTPStatus != 400 || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("%d requests, %+v", len(p.seen()), e)
	}
	if !strings.HasPrefix(e.Message, "Failed to parse the request body near") || strings.Contains(e.Message, testKey) || !strings.Contains(e.Message, "c_serv_…") {
		t.Fatalf("message %q", e.Message)
	}
}

func TestAQuoteWithNoRouteIsARouteErrorSentOnceWithItsWhyAsServed(t *testing.T) {
	p := plant(t, reply{body: rpcErr(-32051, "no route", "no_route", map[string]any{"why": "curve_room_exceeded"})})
	c, w := testClient(t, p, nil)
	_, err := c.Quote(context.Background(), QuoteParams{SrcMint: "So11111111111111111111111111111111111111112", DstMint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", AmountIn: "1", SlippageBps: 50})
	e := asError(t, err)
	var data struct{ Why string }
	_ = json.Unmarshal(e.Data, &data)
	if e.Kind != KindRoute || e.Code != -32051 || e.Retryable || data.Why != "curve_room_exceeded" || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("%d requests, waits %v, %+v", len(p.seen()), w.list(), e)
	}
}

func TestAQuoteWithNoRouteUnderTheAccountCapIsARouteErrorSentOnce(t *testing.T) {
	p := plant(t, reply{body: rpcErr(-32055, "no route fits the account cap", "", map[string]any{"why": "accounts_over_cap"})})
	c, w := testClient(t, p, nil)
	_, err := c.Quote(context.Background(), capQuote)
	e := asError(t, err)
	if e.Kind != KindRoute || e.Code != -32055 || e.HTTPStatus != 200 || e.Retryable || len(p.seen()) != 1 || len(w.list()) != 0 {
		t.Fatalf("%d requests, waits %v, %+v", len(p.seen()), w.list(), e)
	}
}

func TestAQuoteSendsTheAccountCapAndTheIntegratorFeeByTheirLongNamesAndTypesTheFee(t *testing.T) {
	const sol, usdc, wallet = "So11111111111111111111111111111111111111112", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "11111111111111111111111111111111"
	quote := ok(`{"srcAmountIn":"100000000","destAmountOut":"14250000","minAmountOut":"14178750","slippageBps":50,"swapMode":"ExactIn","inputMint":"` + sol +
		`","outputMint":"` + usdc + `","routePlan":[],"quoteId":"q","integratorFee":{"amount":"35625","feeBps":25,"mint":"` + usdc + `","account":"` + wallet + `"}}`)
	p := plant(t, reply{body: quote})
	c, _ := testClient(t, p, nil)
	plain := QuoteParams{SrcMint: sol, DstMint: usdc, AmountIn: "100000000", SlippageBps: 50}
	ask := plain
	ask.MaxAccounts, ask.IntegratorFeeBps, ask.IntegratorFeeAccount = Ptr[uint64](8), "25", wallet
	q, err := c.Quote(context.Background(), ask)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Quote(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	var sent []map[string]any
	for _, r := range p.seen() {
		var one struct{ Params map[string]any }
		if err := json.Unmarshal(r.body, &one); err != nil {
			t.Fatal(err)
		}
		sent = append(sent, one.Params)
	}
	base := map[string]any{"src_mint": sol, "dst_mint": usdc, "amount_in": "100000000", "slippage_bps": float64(50)}
	asked := map[string]any{"maxAccounts": float64(8), "integrator_fee_bps": "25", "integrator_fee_account": wallet}
	for k, v := range base {
		asked[k] = v
	}
	if !reflect.DeepEqual(sent, []map[string]any{asked, base}) {
		t.Fatalf("sent %v", sent)
	}
	if f := q.IntegratorFee; f == nil || *f != (QuoteIntegratorFee{Amount: "35625", FeeBps: 25, Mint: usdc, Account: wallet}) {
		t.Fatalf("integratorFee %+v", f)
	}
}

func TestAQuoteSendsTheSigningWalletUSDAndXmmAndTypesFeeSkippedAndASwapSendsItsFeePayer(t *testing.T) {
	const sol, usdc, wallet = "So11111111111111111111111111111111111111112", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "11111111111111111111111111111111"
	quote := ok(`{"srcAmountIn":"100000000","destAmountOut":"14250000","minAmountOut":"14178750","slippageBps":50,"swapMode":"ExactIn","inputMint":"` + sol +
		`","outputMint":"` + usdc + `","routePlan":[],"quoteId":"q","feeSkipped":"waived","srcAmountUsd":14.25,"dstAmountUsd":null}`)
	swap := ok(`{"transaction":"t","blockhash":"b","lastValidBlockHeight":1,"minAmountOut":"1","computeUnitLimit":1,"priorityFeeLamports":"0","rentLamports":null,"ataCreates":0,` +
		`"feeSkipped":"no_sol","feePayer":"` + wallet + `","gaslessAdvanceLamports":"5","gaslessReimburseLamports":"6"}`)
	p := plant(t, reply{body: quote}, reply{body: swap})
	c, _ := testClient(t, p, nil)
	q, err := c.Quote(context.Background(), QuoteParams{SrcMint: sol, DstMint: usdc, AmountIn: "100000000", SlippageBps: 50, UserPubkey: wallet, USD: Ptr(true), Xmm: Ptr[uint64](0)})
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Swap(context.Background(), SwapParams{QuoteID: "q", UserPubkey: wallet, FeePayer: Ptr(wallet)})
	if err != nil {
		t.Fatal(err)
	}
	var sent []map[string]any
	for _, r := range p.seen() {
		var one struct{ Params map[string]any }
		if err := json.Unmarshal(r.body, &one); err != nil {
			t.Fatal(err)
		}
		sent = append(sent, one.Params)
	}
	want := []map[string]any{
		{"src_mint": sol, "dst_mint": usdc, "amount_in": "100000000", "slippage_bps": float64(50), "user_pubkey": wallet, "usd": true, "xmm": float64(0)},
		{"quote_id": "q", "user_pubkey": wallet, "fee_payer": wallet},
	}
	if !reflect.DeepEqual(sent, want) {
		t.Fatalf("sent %v", sent)
	}
	if q.FeeSkipped != FeeSkippedWaived || q.SrcAmountUSD == nil || *q.SrcAmountUSD != 14.25 || q.DstAmountUSD != nil {
		t.Fatalf("quote %+v", q)
	}
	if b.FeeSkipped != FeeSkippedNoSol || b.FeePayer != wallet || b.GaslessReimburseLamports != "6" {
		t.Fatalf("swap %+v", b)
	}
}
