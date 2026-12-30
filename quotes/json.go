package quotes

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/carbium-sh/carbium-go/quotes/internal/quotespb"
)

// call is one JSON-RPC call in its gRPC form.
type call struct {
	id      json.RawMessage
	name    string
	in, out proto.Message
	result  func() any // the JSON-RPC result of out
}

// readCall reads a JSON-RPC body. It returns nil for a batch, another method, or params the contract does not carry
// exactly as given: those go over HTTP, where the service answers them in its own words.
func readCall(body []byte) *call {
	var r map[string]json.RawMessage
	if json.Unmarshal(body, &r) != nil || string(r["jsonrpc"]) != `"2.0"` || r["id"] == nil {
		return nil
	}
	p := readParams(r["params"])
	c := &call{id: r["id"]}
	switch string(r["method"]) {
	case `"quote"`:
		in := &quotespb.QuoteRequest{
			SrcMint: need(p, p.text("src_mint")), DstMint: need(p, p.text("dst_mint")), AmountIn: need(p, p.digits("amount_in", 1, math.MaxUint64)),
			SlippageBps: proto.Uint32(need(p, p.small("slippage_bps", 5000))), Dex: p.dex(),
			TxVersion: p.small("txVersion", 1), SwapTag: p.small("swapTag", 1), MaxAccounts: p.whole("maxAccounts", math.MaxUint64),
			IntegratorFeeBps: narrow(p.digits("integrator_fee_bps", 0, 5000)), IntegratorFeeAccount: p.text("integrator_fee_account"),
			UserPubkey: p.text("user_pubkey"), Usd: p.flag("usd"), Xmm: p.small("xmm", 1),
		}
		out := new(quotespb.QuoteResponse)
		c.name, c.in, c.out, c.result = "Quote", in, out, func() any { return quoteJSON(out, in.Usd) }
	case `"swap"`:
		in := &quotespb.SwapRequest{
			QuoteId: need(p, p.text("quote_id")), UserPubkey: need(p, p.text("user_pubkey")),
			ComputeUnitPriceMicroLamports: p.whole("compute_unit_price_micro_lamports", 300000), FeePayer: p.text("fee_payer"),
		}
		out := new(quotespb.SwapResponse)
		c.name, c.in, c.out, c.result = "Swap", in, out, func() any { return swapJSON(out) }
	case `"prices"`:
		out := new(quotespb.PricesResponse)
		c.name, c.in, c.out, c.result = "Prices", &quotespb.PricesRequest{Mints: p.list("mints")}, out, func() any { return pricesJSON(out) }
	case `"health"`:
		out := new(quotespb.HealthResponse)
		c.name, c.in, c.out, c.result = "Health", new(quotespb.HealthRequest), out, func() any { return healthJSON(out) }
	default:
		return nil
	}
	if p.unfit || len(p.left) > 0 {
		return nil
	}
	return c
}

// params reads named params one by one. left holds the names not read yet; unfit is set by a value the contract does
// not carry.
type params struct {
	left  map[string]json.RawMessage
	unfit bool
}

// readParams takes one object, or a list of one object; no params at all is an empty one.
func readParams(raw json.RawMessage) *params {
	p := &params{}
	if raw == nil {
		return p
	}
	var list []json.RawMessage
	if json.Unmarshal(raw, &list) == nil && len(list) == 1 {
		raw = list[0]
	}
	p.unfit = raw[0] != '{' || json.Unmarshal(raw, &p.left) != nil
	return p
}

func (p *params) take(name string) (json.RawMessage, bool) {
	raw, ok := p.left[name]
	delete(p.left, name)
	return raw, ok
}

func need[T any](p *params, v *T) T {
	if v == nil {
		p.unfit = true
		return *new(T)
	}
	return *v
}

func (p *params) text(name string) *string {
	raw, ok := p.take(name)
	if !ok {
		return nil
	}
	var s string
	if raw[0] != '"' || json.Unmarshal(raw, &s) != nil || s == "" {
		p.unfit = true
	}
	return &s
}

// whole reads a number from 0 to most. A sign, a fraction or an exponent does not parse; JSON has no leading zero.
func (p *params) whole(name string, most uint64) *uint64 {
	raw, ok := p.take(name)
	if !ok {
		return nil
	}
	n, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil || n > most {
		p.unfit = true
	}
	return &n
}

func (p *params) small(name string, most uint64) *uint32 { return narrow(p.whole(name, most)) }

// narrow is n as the contract's smaller type; its range is checked already.
func narrow(n *uint64) *uint32 {
	if n == nil {
		return nil
	}
	return proto.Uint32(uint32(*n))
}

// digits reads a number from least to most, or the same as text of its digits without a leading zero.
func (p *params) digits(name string, least, most uint64) *uint64 {
	raw, ok := p.take(name)
	if !ok {
		return nil
	}
	text := string(raw)
	if raw[0] == '"' {
		_ = json.Unmarshal(raw, &text)
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil || n < least || n > most || (text[0] == '0' && text != "0") {
		p.unfit = true
	}
	return &n
}

func (p *params) flag(name string) bool {
	raw, ok := p.take(name)
	if ok && string(raw) != "true" && string(raw) != "false" {
		p.unfit = true
	}
	return string(raw) == "true"
}

// list reads a list of at least one text. An empty one is refused by JSON-RPC but means everything in the contract.
func (p *params) list(name string) []string {
	raw, ok := p.take(name)
	if !ok {
		return nil
	}
	var all []string
	if json.Unmarshal(raw, &all) != nil || len(all) == 0 || slices.Contains(all, "") { // a null in it reads as ""
		p.unfit = true
	}
	return all
}

// dex is a list, or one text in place of a list of one.
func (p *params) dex() []string {
	if raw := p.left["dex"]; len(raw) > 0 && raw[0] == '"' {
		return []string{*p.text("dex")}
	}
	return p.list("dex")
}

// The answers are written as the JSON-RPC door writes them: token amounts and lamports as decimal text, counters as
// numbers (protojson would write those as text too).

func dec(n uint64) string { return strconv.FormatUint(n, 10) }

// set writes an optional when it is there.
func set[T any](m map[string]any, name string, v *T) {
	if v != nil {
		m[name] = *v
	}
}

func setDec(m map[string]any, name string, v *uint64) {
	if v != nil {
		m[name] = dec(*v)
	}
}

func quoteJSON(q *quotespb.QuoteResponse, usd bool) any {
	legs := make([]any, len(q.RoutePlan))
	for i, l := range q.RoutePlan {
		s := l.GetSwapInfo()
		legs[i] = map[string]any{"hop": l.GetHop(), "percent": l.GetPercent(), "swapInfo": map[string]any{
			"ammKey": s.GetAmmKey(), "label": s.GetLabel(), "inputMint": s.GetInputMint(), "outputMint": s.GetOutputMint(),
			"inAmount": dec(s.GetInAmount()), "outAmount": dec(s.GetOutAmount())}}
	}
	m := map[string]any{"srcAmountIn": dec(q.SrcAmountIn), "destAmountOut": dec(q.DestAmountOut), "minAmountOut": dec(q.MinAmountOut),
		"slippageBps": q.SlippageBps, "swapMode": q.SwapMode, "inputMint": q.InputMint, "outputMint": q.OutputMint, "routePlan": legs}
	set(m, "quoteId", q.QuoteId)
	setDec(m, "requestedAmountIn", q.RequestedAmountIn)
	set(m, "feeSkipped", q.FeeSkipped)
	set(m, "txVersion", q.TxVersion)
	set(m, "swapTag", q.SwapTag)
	if f := q.PlatformFee; f != nil {
		m["platformFee"] = map[string]any{"amount": dec(f.Amount), "feeBps": f.FeeBps, "mint": f.Mint}
	}
	if f := q.IntegratorFee; f != nil {
		m["integratorFee"] = map[string]any{"amount": dec(f.Amount), "feeBps": f.FeeBps, "mint": f.Mint, "account": f.Account}
	}
	if q.Partial {
		m["partial"] = true
	}
	if q.UsdUnavailable {
		m["usdUnavailable"] = true
	} else if usd {
		m["srcAmountUsd"], m["dstAmountUsd"] = q.SrcAmountUsd, q.DstAmountUsd // null when that side has no market price
	}
	return m
}

func swapJSON(s *quotespb.SwapResponse) any {
	m := map[string]any{"transaction": base64.StdEncoding.EncodeToString(s.Transaction), "blockhash": s.Blockhash,
		"lastValidBlockHeight": s.LastValidBlockHeight, "minAmountOut": dec(s.MinAmountOut), "computeUnitLimit": s.ComputeUnitLimit,
		"priorityFeeLamports": dec(s.PriorityFeeLamports), "rentLamports": nil, "ataCreates": s.AtaCreates}
	setDec(m, "rentLamports", s.RentLamports)
	set(m, "txVersion", s.TxVersion)
	set(m, "swapTag", s.SwapTag)
	set(m, "feePayer", s.FeePayer)
	setDec(m, "gaslessAdvanceLamports", s.GaslessAdvanceLamports)
	setDec(m, "gaslessReimburseLamports", s.GaslessReimburseLamports)
	set(m, "feeSkipped", s.FeeSkipped)
	if r := s.RouteRerouted; r != nil {
		way := map[string]any{"why": r.Why, "quotedOut": dec(r.QuotedOut), "reroutedOut": dec(r.ReroutedOut), "floor": dec(r.Floor)}
		set(way, "deadPool", r.DeadPool)
		m["routeRerouted"] = way
	}
	return m
}

func pricesJSON(p *quotespb.PricesResponse) any {
	rows := make([]any, len(p.Rows))
	for i, r := range p.Rows {
		rows[i] = []any{r.Mint, r.PriceUsd, r.TvlUsd, r.QuoteMint}
	}
	return map[string]any{"solUsd": p.SolUsd, "builtUnix": p.BuiltUnix, "priced": p.Priced, "stale": p.Stale, "noroute": p.Noroute,
		"total": p.Total, "rows": rows}
}

func healthJSON(h *quotespb.HealthResponse) any {
	return map[string]any{"ok": h.Ok, "quoteUpstream": h.QuoteUpstream, "canBuild": h.CanBuild, "families": append([]string{}, h.Families...),
		"poolStore": h.PoolStore, "chainRpc": h.ChainRpc, "priced": h.Priced, "total": h.Total, "stale": h.Stale,
		"tableAgeSecs": h.TableAgeSecs, "quote_refusal_ratio": h.QuoteRefusalRatio}
}

// errorJSON is the JSON-RPC error a refusal carries. Its reason is not copied into data, since it can come from
// data.code and a reason there changes what the client retries, except where data was too large for the trailer.
func errorJSON(q *quotespb.QuoteError) any {
	m := map[string]any{"code": q.Code, "message": q.Message}
	if q.DataCut {
		data := map[string]any{}
		if q.Reason != "" {
			data["reason"] = q.Reason
		}
		if q.Why != "" {
			data["why"] = q.Why
		}
		set(data, "retryable", q.Retryable)
		if len(data) > 0 {
			m["data"] = data
		}
	} else if json.Valid([]byte(q.DataJson)) {
		m["data"] = json.RawMessage(q.DataJson)
	}
	return m
}
