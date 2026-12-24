package carbium

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// Case 20: no key or secret survives in anything an error or the client shows.
func TestNoKeyOrSecretSurvivesInAnErrorOrTheClient(t *testing.T) {
	leaked := testKey + "Leaked"
	account := "c_acct_" + "Abc123Def456"
	webhook := "whsec_" + "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	text := fmt.Sprintf("bad key %s and %s and %s at https://x.example/?api-key=%s via api-key.%s", leaked, account, webhook, leaked, leaked)
	p := plant(t, reply{status: 401, body: rpcErr(-32001, text, "UNKNOWN_KEY", map[string]any{"echo": []any{text, map[string]any{text: text}}})})
	c, _ := testClient(t, p, nil)
	_, err := c.GetSlot(context.Background(), nil)
	e := asError(t, err)

	cause := NewError(ErrorInit{Kind: KindTransport, Message: "dial failed", Cause: fmt.Errorf("proxy said %s: %w", text, io.ErrUnexpectedEOF)})
	shown := []string{e.Error(), e.Message, string(e.Data), cause.Error()}
	for _, x := range []error{err, cause} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q"} {
			shown = append(shown, fmt.Sprintf(verb, x))
		}
		deref := *x.(*Error)
		shown = append(shown, fmt.Sprintf("%v", deref), fmt.Sprintf("%+v", deref), fmt.Sprintf("%#v", deref))
		j, jerr := json.Marshal(x)
		if jerr != nil {
			t.Fatal(jerr)
		}
		shown = append(shown, string(j))
		for layer := errors.Unwrap(x); layer != nil; layer = errors.Unwrap(layer) {
			shown = append(shown, layer.Error(), fmt.Sprintf("%+v", layer), fmt.Sprintf("%#v", layer))
		}
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		shown = append(shown, fmt.Sprintf(verb, c), fmt.Sprintf(verb, *c))
	}
	all := strings.Join(shown, "\n")
	for _, secret := range []string{testKey, leaked, account, webhook, webhook[6:]} {
		if strings.Contains(all, secret) {
			t.Errorf("a secret survives: %.12s…", secret)
		}
	}
	for _, mark := range []string{"c_serv_…", "c_acct_…", "whsec_…", "api-key=…", "api-key.…"} {
		if !strings.Contains(e.Message, mark) {
			t.Errorf("message %q lacks the placeholder %q", e.Message, mark)
		}
	}
	if !strings.Contains(fmt.Sprintf("%+v", c), "c_serv_…") {
		t.Errorf("the client should show the key's label: %+v", c)
	}
	if !errors.Is(cause, io.ErrUnexpectedEOF) {
		t.Error("errors.Is must still reach a redacted cause")
	}
}

func TestAKeyIsRedactedWhereverItsLabelAppears(t *testing.T) {
	tail := "ABCDEFGHIJKLMNOP"
	for in, want := range map[string]string{
		"1c_acct_" + tail:  "1c_acct_…",  // a digit before the label let it through whole
		"xc_serv_" + tail:  "xc_serv_…",  // and a letter
		"x_c_serv_" + tail: "x_c_serv_…", // \b let it through whole
		"_whsec_" + tail:   "_whsec_…",
		"id=_c_acct_" + tail + " and (c_serv_" + tail + ")":      "id=_c_acct_… and (c_serv_…)",
		"sync" + "_acct_balance and magi" + "c_serv_" + "status": "sync" + "_acct_… and magi" + "c_serv_…", // the accepted cost
	} {
		if got := RedactSecrets(in); got != want {
			t.Errorf("RedactSecrets(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTheDashboardPrefixStaysReadable(t *testing.T) {
	if got := RedactSecrets("keys c_serv_AbCd and c_acct_Zz99"); got != "keys c_serv_AbCd and c_acct_Zz99" {
		t.Fatal(got)
	}
	if got := RedactSecrets("key c_serv_" + "AbCde"); got != "key c_serv_…" {
		t.Fatal(got)
	}
	if got := RedactSecrets("Bearer c_acct_" + "Abcdef12"); got != "Bearer c_acct_…" {
		t.Fatal(got)
	}
}

func TestAKeySplitByACharacterThatDoesNotShowIsCutWhole(t *testing.T) {
	key := "c_serv_" + "AbCdEfGhTailTailTail"
	for _, hidden := range []string{"\x00", "\x7f", "\u00ad", "\u180e", "\u200b", "\u202e", "\u2060", "\ufe0f", "\ufeff", "\U000e0041",
		`\u200b`, `\u0000`, `\udb40\udc41`, `\u{200b}`, `\0`, `\x00`, `\b`, `\U000e0041`} { // and as raw JSON, Rust, Go or Python text writes one
		for _, at := range []int{3, 9, 15} { // in the label, right after it, and later: the part after the split went through
			if got := RedactSecrets("bad key " + key[:at] + hidden + key[at:] + ", stop"); got != "bad key c_serv_…, stop" {
				t.Errorf("%+q at %d: %q", hidden, at, got)
			}
		}
	}
	if got := RedactSecrets("?api-\u200bkey=" + "a1b2c3" + "\u200bd4&x=1"); got != "?api-key=…&x=1" {
		t.Errorf("a key in an address: %q", got)
	}
	if in := "a \U0001f469\u200d\U0001f4bb and c_serv_Ab\u200bCd"; RedactSecrets(in) != in {
		t.Errorf("text without a key changed: %q", RedactSecrets(in))
	}
}
