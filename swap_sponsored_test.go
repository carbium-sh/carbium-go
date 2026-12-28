package carbium

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

const sponsorKey, sponsoredUser = "cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8", "HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa"

// Two recorded answers of the exchange as the service renders them, their transactions cut: one names an account the payer
// opens, one none.
const (
	sponsoredOpens = `{"transaction":"AQ==","blockhash":"Cvr8SMJ22TF5WtLCbJ9yHoJkj83gR419RxqCXRuRpU6R","lastValidBlockHeight":464358718,"minAmountOut":"296837","computeUnitLimit":193889,"priorityFeeLamports":"1939","rentLamports":"754475","ataCreates":1,"swapTag":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"11939","lendLamports":"754475","payerMaxLamports":"1520889","payerAccounts":[{"address":"DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw","owner":"HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa","mint":"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v","lamports":"754475"}],"feeSkipped":"waived"}`
	sponsoredPlain = `{"transaction":"AQ==","blockhash":"7QRzYixq3d2Sw5XD3aHQjuqTE47JDns6FkFLBjMG9a8X","lastValidBlockHeight":464358655,"minAmountOut":"296951","computeUnitLimit":222639,"priorityFeeLamports":"2226","rentLamports":"754475","ataCreates":1,"txVersion":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"12226","lendLamports":"754475","payerMaxLamports":"766701","payerAccounts":[],"feeSkipped":"waived"}`
)

// sentParams are the params of each request, as the bytes that went out.
func sentParams(t *testing.T, p *planted) []string {
	t.Helper()
	var out []string
	for _, r := range p.seen() {
		var one struct {
			Method string
			Params json.RawMessage
		}
		if err := json.Unmarshal(r.body, &one); err != nil || one.Method != "swap" {
			t.Fatalf("%s: %v", r.body, err)
		}
		out = append(out, string(one.Params))
	}
	return out
}

func TestSwapSponsoredSendsAPayerThatIsNotRepaidAndReadsBackWhatItCanCost(t *testing.T) {
	p := plant(t, reply{body: ok(sponsoredOpens)}, reply{body: ok(sponsoredPlain)}, reply{body: ok(`{"repaid":true}`)}, reply{body: ok(`{}`)})
	c, _ := testClient(t, p, nil)
	ctx, ask := context.Background(), SwapParams{QuoteID: "q", UserPubkey: sponsoredUser}
	call := func(params SwapParams) *SponsoredSwap {
		t.Helper()
		s, err := c.SwapSponsored(ctx, params, sponsorKey)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := call(ask)
	opened := []SwapPayerAccount{{Address: "DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw", Owner: sponsoredUser, Mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", Lamports: "754475"}}
	if s.FeePayer != sponsorKey || s.Repaid == nil || *s.Repaid || s.NetworkFeeLamports != "11939" || s.LendLamports != "754475" || s.PayerMaxLamports != "1520889" || !reflect.DeepEqual(s.PayerAccounts, opened) {
		t.Fatalf("%+v", s)
	}
	if s.Transaction != "AQ==" || s.MinAmountOut != "296837" || s.SwapTag == nil || s.LastValidBlockHeight != 464358718 {
		t.Fatalf("the fields of a swap: %+v", s.Swap)
	}
	ask.ComputeUnitPriceMicroLamports = Ptr[uint64](10_000)
	if s = call(ask); s.PayerMaxLamports != "766701" || s.PayerAccounts == nil || len(s.PayerAccounts) != 0 {
		t.Fatalf("%+v", s)
	}
	// Repaid is what the service says: true reads as true, and an answer without it as nil.
	if s = call(ask); s.Repaid == nil || !*s.Repaid {
		t.Fatalf("%+v", s)
	}
	if s = call(ask); s.Repaid != nil {
		t.Fatalf("%+v", s)
	}
	// Two payers in one ask: refused here, nothing is sent.
	ask.FeePayer = Ptr(sponsorKey)
	var e *Error
	if _, err := c.SwapSponsored(ctx, ask, sponsorKey); !errors.As(err, &e) || e.Kind != KindRequest {
		t.Fatalf("%v", err)
	}
	head, tail := `{"quote_id":"q","user_pubkey":"`+sponsoredUser+`",`, `"fee_payer":{"key":"`+sponsorKey+`","repaid":false}}`
	if sent := sentParams(t, p); len(sent) != 4 || sent[0] != head+tail || sent[1] != head+`"compute_unit_price_micro_lamports":10000,`+tail {
		t.Fatalf("sent %q", sent)
	}
}

// Code written for Swap before SwapSponsored: unkeyed literals, a payer read as a string pointer, == on the answer.
func TestCodeWrittenForSwapBeforeSwapSponsoredCompilesAndSendsTheSame(t *testing.T) {
	p := plant(t, reply{body: ok(`{}`)}, reply{body: ok(`{}`)})
	c, _ := testClient(t, p, nil)
	params := SwapParams{"q", "u", nil, nil}
	b, err := c.Swap(context.Background(), params)
	if err != nil || *b != (Swap{}) {
		t.Fatalf("%+v %v", b, err)
	}
	params.FeePayer = Ptr("w")
	var payer *string = params.FeePayer
	if _, err := c.Swap(context.Background(), params); err != nil || *payer != "w" {
		t.Fatal(err)
	}
	want := []string{`{"quote_id":"q","user_pubkey":"u"}`, `{"quote_id":"q","user_pubkey":"u","fee_payer":"w"}`}
	if sent := sentParams(t, p); !reflect.DeepEqual(sent, want) {
		t.Fatalf("sent %q", sent)
	}
}
