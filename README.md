# carbium-go

The guide in your language: [Español](https://carbium.sh/es/sdk/go) · [日本語](https://carbium.sh/ja/sdk/go) · [Português](https://carbium.sh/pt/sdk/go) · [한국어](https://carbium.sh/ko/sdk/go) · [简体中文](https://carbium.sh/zh/sdk/go) · [Bahasa Indonesia](https://carbium.sh/id/sdk/go) · [Deutsch](https://carbium.sh/de/sdk/go) · [Français](https://carbium.sh/fr/sdk/go) · [Italiano](https://carbium.sh/it/sdk/go)

Typed Go client for Carbium's Solana services on [services.carbium.sh](https://carbium.sh): JSON-RPC (every served
method, DAS included), the quote plane, WebSocket subscriptions, the account API, webhook signature checks, the DCA API
on the dex, the token API, and Carbon Stream in its own module. Standard library only, plus one WebSocket package. Go
1.26 or later.

The module never holds a private key, signs or sends on its own: swap and DCA calls return one unsigned transaction
for your own wallet to sign, and `SendTransaction` takes bytes you signed. Every method the module offers is served;
what the services do not serve is not here.

```sh
go get github.com/carbium-sh/carbium-go
```

To update: `go get github.com/carbium-sh/carbium-go@latest`; each version's notes are at
https://github.com/carbium-sh/carbium-go/releases.

## Quick start

A service key (`c_serv_…`) comes from the dashboard at carbium.sh. Keep it in `CARBIUM_KEY`. Without one,
services.carbium.sh answers twelve methods at 30 calls a minute per IP address: `Quote`, `Swap`, `Prices`, `Health`
and the reads `GetHealth`, `GetVersion`, `GetSlot`, `GetBlockHeight`, `GetEpochInfo`, `GetLatestBlockhash`,
`IsBlockhashValid` and `GetGenesisHash`. Every other call is refused with 401, which the quick start prints.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	carbium "github.com/carbium-sh/carbium-go"
)

func main() {
	c, err := carbium.NewClient(os.Getenv("CARBIUM_KEY"), nil)
	if err != nil {
		panic(err)
	}
	bh, err := c.GetLatestBlockhash(context.Background(), nil)
	var e *carbium.Error
	if errors.As(err, &e) {
		fmt.Println(e.Kind, e.HTTPStatus, e.Code, e.Reason, e.Message)
		return
	}
	fmt.Println("blockhash", bh.Value.Blockhash, "valid until block height", bh.Value.LastValidBlockHeight, "at slot", bh.Context.Slot)
}
```

## RPC, DAS and the quote plane

Every served method is a method on `*carbium.Client` that takes a `context.Context` first. Addresses and signatures
are plain strings. Optional configs are pointers; pass nil to leave them out.

```go
ctx := context.Background()

// Standard Solana methods take positional params, as on the wire.
bal, err := c.GetBalance(ctx, "So11111111111111111111111111111111111111112", nil)
accts, err := c.GetMultipleAccounts(ctx, []string{a, b}, &carbium.AccountInfoConfig{Encoding: carbium.EncodingBase64})
fees, err := c.GetPriorityFeeEstimate(ctx, carbium.PriorityFeeEstimateParams{AccountKeys: []string{a}})

// DAS methods take one params struct in Helius field names.
asset, err := c.GetAsset(ctx, carbium.GetAssetParams{ID: mint})
page, err := c.GetAssetsByOwner(ctx, carbium.GetAssetsByOwnerParams{OwnerAddress: owner, Limit: carbium.Ptr[uint64](1000)})

// Any served method by name, decoded into your own value.
var slot uint64
err = c.Call(ctx, "getSlot", []any{map[string]string{"commitment": "confirmed"}}, &slot)

// A JSON-RPC batch: 1 to 100 calls, at most two permit methods, one simulateTransaction or preflighted
// sendTransaction and two getBlock calls, DAS only with DAS. Scans (getTokenLargestAccounts among them), getSupply,
// getLargestAccounts, the fee extras, getTransactionsForAddress and the quote plane never batch.
res, err := c.Batch(ctx, []carbium.BatchCall{{Method: "getSlot"}, {Method: "getHealth"}})
err = res[0].Decode(&slot)
```

`getTransaction` and `getBlock` send `maxSupportedTransactionVersion: 1` unless your config sets it.

Token scans (`getTokenAccountsByOwner`, `getTokenAccountsByDelegate`) are billed by rows, 1 credit for 20 then 1 per row,
up to 9,981 credits; `getProgramAccounts` costs 10; a `getTransactionsForAddress` walk costs 1 plus 1 per upstream call
after the first, up to 1,025 at `limit` 1000. Name a mint, keep `limit` small, and read "Scans" in https://carbium.sh/skill/rpc.md before running
one in a loop.

### Swap: quote, build, sign with your own wallet, send

With a key, the quote plane needs the account's quote module (free plan) and the quote scope on the key. With no key
it answers at the limit above.

From 1 January 2027 every quote plan has a number of quotes a month (https://carbium.sh/pricing.md). Past it, `quote`
and `prices` on the free plan answer 402 with `Reason` `FREE_QUOTES_SPENT` until the 1st of the next month, 00:00 UTC,
or until you take a paid quote plan. On a paid plan they go on at up to 10 a second, once the quotes you added are used
too, and above that answer 429 `QUOTES_SPENT`. The account client's `Usage.Quote` says in `Month` how many are used.

```go
q, err := c.Quote(ctx, carbium.QuoteParams{SrcMint: sol, DstMint: usdc, AmountIn: "100000000", SlippageBps: 50})
swap, err := c.Swap(ctx, carbium.SwapParams{QuoteID: q.QuoteID, UserPubkey: wallet})
// swap.Transaction is one unsigned v0 transaction, base64; your wallet is its only signer.
// Sign it with your own wallet library, such as github.com/gagliardetto/solana-go
// (solana.TransactionFromBase64, tx.Sign, tx.ToBase64), then:
sig, err := c.SendTransaction(ctx, signedBase64, &carbium.SendTransactionConfig{Encoding: carbium.BinaryEncodingBase64, SkipPreflight: carbium.Ptr(true)})
```

Then poll `GetSignatureStatuses` and resend the same bytes until the block height passes
`swap.LastValidBlockHeight`. The module never retries `SendTransaction`. Quote again (never re-sign the old message)
when the blockhash expires or when `Swap` answers a route error that asks for a new quote.

Check a swap transaction before your wallet signs it: a tampered answer can take more than the quote says. Sign only a
version 0 transaction that your wallet alone signs and pays for and that holds nothing but a compute-unit limit and price
under your cap, idempotent creates of your own token accounts, and one Carbium Router instruction
(`cqXpiki8fwAWY72xtzqPLmstzf3MZ4kjJBhRatZrWMs`), last, carrying the quote's input, a floor at least its minimum and route
legs that spend exactly their share; then simulate it on an RPC you trust and sign only if your output rises by at least
the minimum and nothing else of yours falls. The TypeScript SDK's `swapRefusals` and `swapBalanceRefusals` make both
checks and are the reference for the byte layout:
https://github.com/carbium-sh/carbium-js/blob/main/packages/sdk/src/swap-check.ts

A swap your app pays for, on any pair: `c.SwapSponsored(ctx, carbium.SwapParams{QuoteID: q.QuoteID, UserPubkey: user},
app)` names your app's own wallet as payer. It covers the network fee and the rent of every account the swap leaves
open and is not paid back; the user needs no SOL beyond the SOL they sell. The answer says what that can cost the
payer: `NetworkFeeLamports`, `LendLamports` (what the router borrows from it inside the swap), `PayerAccounts` (each
token account it opens; that stays its owner's, the user or your integrator fee wallet) and `PayerMaxLamports`, all of
it together. A user can close an account you opened and keep its rent, so limit what you pay per user. The payer signs
key 0, the user key 1, over the same bytes. This module does not check the transaction: before either signs, run the
TypeScript SDK's two checks on it with `feePayer` and `repaid: false`, or the list under "Fee payer" in
https://carbium.sh/skill/quote.md. Two refusals of its own: `fee_payer_short`, the payer holds less than
`PayerMaxLamports` and a wallet's rent minimum (fund it), or is no plain wallet; and `gasless_out_short`, the user
would keep some SOL but less than that minimum: on a swap from SOL, sell all of it or leave the minimum.

A quote also takes an account cap (the transaction loads, or the router instruction lists, at most this many) and your own integrator fee:

```go
capped, err := c.Quote(ctx, carbium.QuoteParams{SrcMint: sol, DstMint: usdc, AmountIn: "100000000", SlippageBps: 50,
	MaxAccounts: carbium.Ptr[uint64](32), IntegratorFeeBps: "25", IntegratorFeeAccount: treasury})
// capped.IntegratorFee is {Amount, FeeBps, Mint, Account}; DestAmountOut and MinAmountOut are what the trader
// receives after it.
```

The fee is taken in the token `IntegratorFee.Mint` names. A SOL fee goes to that wallet itself, a token fee to its
associated token account; when that is missing, the swap opens it and the trader pays its rent, once. A fee that cannot
be paid is skipped and the swap still lands: a small SOL fee to a wallet that holds no SOL is lost, so keep 0.001 SOL on
it.

A quote with no route under `MaxAccounts` answers `-32055` (kind `route`): change the ask, a retry gives the same
answer.

Carbium's router fee depends on the pair: 0 between USDC and USDT and when SOL or USDC buys SPDR
(`SPDRqi64yCd5seujmhHs6sdzCkkS5BqgJ4BN3arDDWA`), 0.02% between SOL and USDC and between any other two of USDC, USDT,
PYUSD, USDG, USD1 and USDS, 0.05% for every other pair. `PlatformFee` in the quote names it, and is nil when no fee is
taken: also on a very small amount, and for some Token-2022 tokens.

Name the wallet that will sign in `UserPubkey`: a wallet on Carbium's fee list is quoted with no router fee
(`FeeSkipped` is `FeeSkippedWaived` and `PlatformFee` is nil) unless you ask an integrator fee. `USD: carbium.Ptr(true)`
adds `SrcAmountUSD` and `DstAmountUSD`, or `USDUnavailable`.

Quote with `Quote`. The old REST path `GET /cq1/quote` is no longer offered, and with it went `Client.Cq1Quote`, the
`Cq1QuoteParams`, `Cq1Quote`, `Cq1RouteLeg` and `Cq1SwapInfo` types and `RESTRoutes`; to move off it, see
"Moving off `GET /cq1/quote`" in https://carbium.sh/skill/quote.md. `account.SignupPinStartReq.TermsVersion` is now a
`string`, as carbium.sh lists `terms_version` as required for `account.PinStart`.

## Errors and retries

Every failure is a `*carbium.Error`; check it with `errors.As`.

| Field | Meaning |
|---|---|
| `Kind` | `auth`, `credits`, `rate_limit`, `request`, `upstream`, `node`, `route`, `transport`, `socket`, `stream`, `account`, `dca`, `tokens`, `webhook` |
| `HTTPStatus` | the HTTP status, 0 when nothing answered |
| `Code` | the JSON-RPC code or a close code |
| `ErrorCode` | the account, DCA or token API's error string |
| `Reason` | the service's `error.data.reason`, a close reason or a webhook check's reason |
| `Retryable` | whether waiting and sending the same request can change the answer |
| `RetryAfter` | the server's wait hint |
| `RequestID` | `x-request-id`, to quote to support |
| `Data` | `error.data` as served |

The retry policy is the one published under "One retry and backoff policy (all planes)" in
https://carbium.sh/skill/account.md and applies to every HTTP call on services.carbium.sh: wait the
larger of the server's hint (`retry-after-ms`, else `retryAfterMs` in the error's data, else `Retry-After`) and 250
ms doubling to 4 s, plus up to 250 ms of jitter; a hint is never cut, and a hint over `MaxHint` (30 s by default) is
not waited for: the error comes back at once with it in `RetryAfter`; at most 4 attempts unless the published row
says otherwise; a 500, 502, 503 or 504 on a read is retried (a 504 once), except a 502 `response too large`, a 504 `upstream_slow` and the 503s
that say no quote service stands behind the endpoint (`quote upstream not configured`, `swap upstream not
configured`, `quote plane upstream not configured`). `SendTransaction`, 401, 402 (credits, or the free plan's quotes of the month, used up), 403, bad params
(apart from `GetTransactionsForAddress`'s `-32602` "the walk read no history", which is retried unless it names a
token filter: then check the address, the commitment and the pagination token), unknown methods and every answer marked `retryable: false` are never retried. `Options{MaxAttempts: 1}` turns retries off; `MaxAttempts`
lowers the attempt count. Each attempt times out after 100 s by default. In a batch, only an element that failed with
`HISTORY_INDEX_UNAVAILABLE` or `das upstream timed out` is sent again, within the same attempts and never when the batch
holds a `sendTransaction`; every other element's error comes back as it is.

Keys never appear in error messages, data, URLs or formatted output: `%v`, `%+v` and `%#v` of a client or an error show
a placeholder. An endpoint or URL that carries a key or a token is refused, in any spelling: a key label (`c_serv_`,
`c_acct_`, `whsec_`) anywhere in it, the subprotocol form `api-key.<key>`, or a parameter whose name is or ends in
`api-key`, `api_key`, `apiKey` or `token` (such as `x-api-key` or `access_token`), in any case, also percent-encoded or
split by a tab or line break. An http:// or ws:// endpoint is refused unless its host is loopback (localhost,
127.0.0.0/8 or [::1]), so a plain-http endpoint on a LAN host no longer works: use https or wss. The check reads the URL
only. Where a request then goes is up to a proxy in your environment and the Transport of an `HTTPClient` you pass in;
Go's default transport never sends a loopback request through a proxy.

## WebSocket subscriptions

```go
import "github.com/carbium-sh/carbium-go/ws"

s, err := ws.New(os.Getenv("CARBIUM_KEY"), &ws.Options{OnReseed: func(last ws.CloseInfo, gap bool) { reloadStateOverRPC() }})
sub, err := s.AccountSubscribe(pubkey, &ws.AccountConfig{Commitment: carbium.CommitmentConfirmed},
	func(n carbium.WithContext[carbium.AccountInfo]) { fmt.Println(n.Context.Slot, n.Value.Lamports) })
id, err := sub.Ready(ctx)
err = sub.Unsubscribe(ctx)
```

All nine served subscriptions have a method (`AccountSubscribe`, `ProgramSubscribe`, `LogsSubscribe`,
`SignatureSubscribe`, `SlotSubscribe`, `RootSubscribe`, `SlotsUpdatesSubscribe`, `BlockSubscribe`, `PriceSubscribe`).
`PriceSubscribe` pushes the prices table as it changes (it needs the quote module, a quote plan with price streams
and a key with the QUOTE scope, -32001 otherwise): first the table, or the 1 to 1,000 mints you name (nil for all of
it), with its header, then the changed rows only; about once a minute a notification carries the header again, and
after a reconnect the stream starts again with a snapshot that replaces your table. The socket follows the server's
close codes: it reconnects and binds every live subscription again after 1013, 1012, 1001 and network drops,
reconnects once after 1008 `credits_exhausted`, and stops with `OnFatal` on a key refusal, except a first handshake
refused because the plan term ended: the account moves to Free within about a minute, so it waits a minute and tries
once more. Nothing is replayed by the server after a disconnect: `OnReseed` runs after every reconnect so you read
again what you may have missed (`gap` is true after `stream_gap_reseed_required`). `SignatureSubscribe` fires once;
after a reconnect, check `GetSignatureStatuses`. With no subscription left the socket closes its connection: at once
after the last `Unsubscribe`, half a second later when the last one ended by itself (the one message of
`SignatureSubscribe`, a refusal); the next subscribe opens it again. Callbacks run on the socket's reader and must not
block.

The key travels in the `x-api-key` handshake header by default; `Carrier: "subprotocol"` sends it in
`Sec-WebSocket-Protocol` instead, the form browsers need. `Unsubscribe` returns before its frame is necessarily
written, so a program that exits at once may not have told the server (closing the socket ends its subscriptions
either way). A refused handshake comes to both `OnFatal` and `Ready`, so a caller that prints in both prints twice.

## Carbon Stream (Yellowstone gRPC)

Carbon Stream is its own module, so gRPC never enters this one: `go get github.com/carbium-sh/carbium-go/stream`. The
key needs the grpc scope and a plan with streams; it travels as `x-token` metadata.

```go
import (
	"github.com/carbium-sh/carbium-go/stream"
	"github.com/carbium-sh/carbium-go/stream/geyserpb"
	"google.golang.org/protobuf/proto"
)

sc, err := stream.Connect(os.Getenv("CARBIUM_KEY"), nil)
live, err := sc.SubscribeWithReconnect(ctx, stream.Filters{
	Transactions: map[string]*geyserpb.SubscribeRequestFilterTransactions{"pool": {AccountInclude: []string{programID}, Vote: proto.Bool(false)}},
}, stream.Handlers{
	OnUpdate: func(u *geyserpb.SubscribeUpdate) { /* must not block */ },
	OnReseed: func(ctx context.Context, lastSlot *uint64) { reloadOverRPC() },
})
// later
live.Close()
```

`SubscribeWithReconnect` puts the whole filter set in the first message (a filter change needs a new stream), pings
every 10 s, retries with the published waits, re-seeds through `OnReseed` on `OUT_OF_RANGE` (after a wait when it comes
again within 30 s), and resumes from the last slot when the retained floor allows; when it cannot resume (confirmed or
finalized commitment, no slot seen yet, a floor past the last slot or one that cannot be read, or no floor at all:
nothing retained to replay), it re-seeds through `OnReseed` before it goes live. A replay can start one slot before
`from_slot` and overlap what you already have: dedupe transactions on `(slot, signature)` and accounts on `(pubkey,
slot, writeVersion)`. Fields the service refuses (`token_accounts`, cuckoo filters, `include_update_parent`), a
`transactions_status` filter that names no account and no signature (`account_exclude` alone does not count), and a
`transactions` filter that names neither and sets neither `vote` nor `failed` are caught before any call. The seven
unary calls (`GetSlot`, `GetBlockHeight`, `GetLatestBlockhash`, `IsBlockhashValid`, `GetVersion`, `Ping`,
`SubscribeReplayInfo`) are on the same client. The `geyserpb` types are generated from the upstream Yellowstone protos
(Apache-2.0, see `stream/NOTICE`).

## Carbon Quotes (the quote plane over gRPC)

`Quote`, `Swap`, `Prices` and `Health` can go over one gRPC connection to `services.carbium.sh`, on port 443 like every
other call. One line changes; the methods, params, answers, errors and retries stay the same. It is a module of its own too:
`go get github.com/carbium-sh/carbium-go/quotes`.

```go
import "github.com/carbium-sh/carbium-go/quotes"

c, err := carbium.NewClient(os.Getenv("CARBIUM_KEY"), &carbium.Options{HTTPClient: quotes.HTTPClient()})
q, err := c.Quote(ctx, carbium.QuoteParams{SrcMint: sol, DstMint: usdc, AmountIn: "100000000", SlippageBps: 50})
```

Make the client once and share it: it holds the connection. Every other method and every batch goes over HTTP as before,
and so does a call with a param the contract does not carry as it is written, such as the older name `Dexes`. With
`Options.Endpoint` set to another host nothing goes over gRPC, so a key stays with the host it was
given for; `quotes.Transport` takes a gRPC `Endpoint` of your own (a local stand-in, say) and the `Base` transport for the
rest. The service also answers on port 2053: `Endpoint: "https://services.carbium.sh:2053"`. The messages come from
`spec/quotes.proto`, the contract at https://carbium.sh/proto/carbium/quotes/v1/quotes.proto, under a private proto name, so
your own generated copy fits in the same program.

## Webhooks

```go
import "github.com/carbium-sh/carbium-go/webhooks"

// in your HTTPS handler, with the RAW body bytes (never a re-encoded JSON string)
events, err := webhooks.Verify(rawBody, r.Header, os.Getenv("CARBIUM_WEBHOOK_SECRET"), nil)
```

Standard Webhooks: HMAC-SHA256 over `webhook-id.webhook-timestamp.body` with the secret's base64 after `whsec_`,
`v1,` entries in `webhook-signature` (two during a rotation), compared in constant time, 300 s of clock tolerance.
Header names match in any case, from an `http.Header` or a plain map. A timestamp or clock that cannot be compared is
refused as `stale`. Errors are kind `webhook` with reason `missing_header`, `bad_timestamp`, `stale`, `bad_secret`,
`no_match` or `bad_json`. Dedupe on `webhook-id`: it stays the same across retries.

## Account API

An account API key (`c_acct_…`, made on the dashboard; keep it in `CARBIUM_ACCOUNT_KEY`) runs the account by API:
service keys, webhooks, usage and records. Calls cost no credits; 600 per 10 minutes per key. Nothing here is
retried, because creates are not safe to repeat.

```go
import "github.com/carbium-sh/carbium-go/account"

a, err := account.New(os.Getenv("CARBIUM_ACCOUNT_KEY"), nil)
keys, err := a.Keys.List(ctx)
created, err := a.Webhooks.Create(ctx, account.WebhooksCreateReq{KeyID: keys[0].KeyID, URL: "https://hooks.example.com/carbium", Addresses: []string{wallet}})
result, err := a.Webhooks.Test(ctx, created.Webhook.WebhookID) // read result.Outcome
secret := created.Secret.Reveal() // shown once: store it
```

Groups: `Keys` (List, Create, Rotate, Revoke, Delete, Rename, SetScope, SetCaps, SetAllowlist, SetLimits),
`Webhooks` (List, Get, Deliveries, Create, Update, Delete, RotateSecret, Test), `Usage` (Daily, PerKey, Load, Hourly,
Latency, Quote), `Account` (Get, Balance, Invoices, Payments, Modules, CryptoIntent), `Modules.EnableFree`,
`Partners.Request`, `Self`, `Activity`. A key or secret the service shows once comes back as `carbium.Secret`, which
prints as a placeholder; `Reveal` returns it. `account.Session` and the sign-in functions cover the dashboard session calls. Payments, plan
changes and closing the account stay on the dashboard.

`Usage.Quote` with `Group: "key"` answers one line per day, service key and kind of call: `KeyID` says which key used the
quotes, `FailedBy` why calls failed (`lamports_short: 19`). `KeyID` is nil for a key rotated or deleted since.

A partner request goes to Carbium in your name, so read it before you send it. The same `ID` sent again makes no second request.

```go
import "github.com/carbium-sh/carbium-go/account"
q, err := account.PartnerQuestions(ctx, nil) // q.Common is asked of everybody, q.Kinds[0].Fields of the first kind
a, err := account.New(os.Getenv("CARBIUM_ACCOUNT_KEY"), nil)
id := os.Getenv("PARTNER_REQUEST_ID") // a UUID you make, a new one when an answer changes (Go 1.27's uuid package or github.com/google/uuid)
sent, err := a.Partners.Request(ctx, account.PartnersRequest{ID: id, Kind: "other", Name: "Ada Example", Email: "ada@example.com",
	Company: "Example Labs", Message: "We would like to show your quotes in our app.", Details: map[string]any{"subject": "Quotes in our app"}})
```
A 400 names the first wrong answer: `Data` of the error holds its `code`, `field` and `reason`. Without a key,
`RequestPartnership` sends it with a solved `SignupChallenge` in `Pow`.

To ask for a sponsored plan, set `Sponsor` to `carbium.Ptr("yes")` and fill `SponsorPlan`, `SponsorMonths` and
`SponsorUse`. The choices are in `q.Common`.

## DCA API

```go
import "github.com/carbium-sh/carbium-go/dca"

d, err := dca.New(nil)
q, err := d.Quote(ctx, dca.QuoteRequest{InputMint: usdc, OutputMint: sol, Amount: 1000000})
per := dca.U64(1000000)
build, err := d.Open(ctx, dca.OpenRequest{Owner: owner, InputMint: usdc, OutputMint: sol, Cycles: 10, AmountPerCycle: &per, Frequency: "daily"})
// build.TxnBase64 is unsigned: sign it with the owner's wallet, then send it yourself or relay it:
sent, err := d.Send(ctx, dca.SendRequest{TxnBase64: signedBase64})
```

Reads: `Quote`, `Positions`, `History`, `Position`, `Health`. Builders: `Open`, `Update`, `Withdraw`, `Close`. `Send`
relays bytes the owner signed, once. Server side only: a browser page is refused with `forbidden_origin`. Errors are
kind `dca` with the API's `err` string as `ErrorCode`.

Every new DCA has a signer of its own. The opening's answer names it in `Signer`, and the opening puts a small SOL deposit
on it, `Cost["signerDeposit"]`, which pays the network fee of each buy; what is left comes back when the DCA ends. On
`Quote`, `Cycles` with `Owner` counts the deposit in `Cost`. Verify the signer before the owner signs, with `keeperOf` in
the DCA guide's [check.mjs](https://carbium.io/docs/dca/check.mjs). `Certified` is still accepted: a quote with it needs
`Cycles` and `Owner`, and it changes nothing else.

## Token API

```go
import "github.com/carbium-sh/carbium-go/tokens"

t, err := tokens.New(nil)
sol, err := t.Lookup(ctx, "So11111111111111111111111111111111111111112") // nil when unknown
top, err := t.Search(ctx, "", &tokens.SearchOptions{Limit: 20})
b, err := t.Batch(ctx, mints) // up to 500
src := t.ImageURL(mint)
```

Keyless, 300 requests a minute per client. These four calls are the token API's public routes.

## Limits checked before sending

Body 51,200 bytes; batch 1 to 100 calls with at most two permit methods, one call that needs a compute permit
(`simulateTransaction`, `sendTransaction` with preflight) and two `getBlock` calls (the client refuses a batch over them
before sending it, a request error with no code; the door's own answer to one is 400 `-32600` `BATCH_PERMIT_CAP`); DAS only with DAS; methods that never batch are refused in a batch; a method the services do not serve is refused before it is sent; token `Batch` up to 500
mints.

Every JSON-RPC call over HTTP names this package and its version in the header `solana-client` (`go/carbium-go@<version>`), so that we
can count which versions are in use. It holds no key and nothing about your app.

## Working on this module

`go generate ./...` rewrites `methods_gen.go` from `spec/openrpc.json` and `account/account_gen.go` from
`spec/account-openapi.json`, and fails on anything it cannot type; CI checks both are current. Run
`git config core.hooksPath hooks` once per clone: the pre-push hook runs `scripts/leak-check.sh`.

MIT. Issues: https://github.com/carbium-sh/carbium-go/issues. Docs: https://carbium.sh/docs and https://carbium.sh/skill.md.
