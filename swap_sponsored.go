package carbium

import "context"

// SponsoredSwap is the answer of SwapSponsored: the swap, and what it can cost the payer, in lamports as decimal strings.
// Swap itself stays free of these fields, so that a Swap compares with == and an unkeyed literal of it compiles.
type SponsoredSwap struct {
	Swap
	// Repaid is false: the payer is not paid back.
	Repaid *bool `json:"repaid"`
	// NetworkFeeLamports is the network fee with its priority part.
	NetworkFeeLamports string `json:"networkFeeLamports"`
	// LendLamports is what the router borrows from the payer inside the swap.
	LendLamports string `json:"lendLamports"`
	// PayerMaxLamports is the most the payer can be out: both, and the rent of every account in PayerAccounts.
	PayerMaxLamports string `json:"payerMaxLamports"`
	// PayerAccounts are the token accounts the payer opens. They stay their owner's.
	PayerAccounts []SwapPayerAccount `json:"payerAccounts"`
}

// SwapSponsored is one swap call for a swap your app pays for, on any pair: payer is your app's own wallet. It covers the
// network fee and the rents and is not paid back. The payer signs key 0, the user key 1. Leave params.FeePayer nil: it
// names a payer that is paid back.
func (c *Client) SwapSponsored(ctx context.Context, params SwapParams, payer string) (*SponsoredSwap, error) {
	if params.FeePayer != nil {
		return nil, NewError(ErrorInit{Kind: KindRequest, Method: "swap", Message: "FeePayer is set already: name one payer"})
	}
	sent := struct {
		SwapParams
		FeePayer SwapSponsor `json:"fee_payer"` // in place of the embedded one
	}{params, SwapSponsor{Key: payer}}
	var out SponsoredSwap
	if err := c.call(ctx, "swap", sent, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
