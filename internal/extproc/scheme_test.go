package extproc_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"apivend.io/apivend/internal/extproc"
	"apivend.io/apivend/internal/pricing"
	"apivend.io/apivend/internal/x402"
)

// stubScheme takes payments on network "test:card" whose payload names a
// token; "good" tokens are accepted once at a time.
type stubScheme struct {
	mu        sync.Mutex
	claimed   map[string]bool
	events    []string
	chargeErr error
	lastReq   extproc.SchemeRequest
}

func (s *stubScheme) Requirements(route *pricing.Route, url string) []x402.Requirements {
	if route.Name != "search" {
		return nil
	}
	return []x402.Requirements{{Scheme: "exact", Network: "test:card", Amount: "0.01", Asset: "iso4217:USD", PayTo: "urn:test", Extra: map[string]any{"url": url}}}
}

func (s *stubScheme) Handles(a x402.Requirements) bool { return a.Network == "test:card" }

func (s *stubScheme) Accept(_ context.Context, r extproc.SchemeRequest, p *x402.PaymentPayload) (extproc.SchemePayment, *extproc.SchemeError) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastReq = r
	var in struct{ Token string }
	json.Unmarshal(p.Payload, &in)
	switch in.Token {
	case "":
		return nil, &extproc.SchemeError{Reason: "invalid_payment", Malformed: true}
	case "down":
		return nil, &extproc.SchemeError{Reason: "invalid_payment", Unavailable: true}
	case "good":
	default:
		return nil, &extproc.SchemeError{Reason: "invalid_payment"}
	}
	if s.claimed == nil {
		s.claimed = map[string]bool{}
	}
	if s.claimed[in.Token] {
		return nil, &extproc.SchemeError{Reason: "payment_replayed"}
	}
	s.claimed[in.Token] = true
	return &stubPayment{s: s, token: in.Token}, nil
}

func (s *stubScheme) log(e string) {
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

type stubPayment struct {
	s     *stubScheme
	token string
}

func (p *stubPayment) Payer() string { return "card:buyer-1" }

func (p *stubPayment) Charge(context.Context) (x402.SettlementResponse, error) {
	p.s.log("charge")
	if p.s.chargeErr != nil {
		return x402.SettlementResponse{}, p.s.chargeErr
	}
	return x402.SettlementResponse{Success: true, Payer: "buyer-1", Transaction: "pay-1", Network: "test:card"}, nil
}

func (p *stubPayment) Release(context.Context, string) error {
	p.s.log("release")
	p.s.mu.Lock()
	delete(p.s.claimed, p.token)
	p.s.mu.Unlock()
	return nil
}

func schemePayment(t *testing.T, accepted x402.Requirements, token string) string {
	t.Helper()
	b, _ := json.Marshal(map[string]string{"token": token})
	h, err := x402.EncodeHeader(x402.PaymentPayload{X402Version: 2, Accepted: accepted, Payload: b})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestSchemeOfferedAfterPriceTable(t *testing.T) {
	st := &stubScheme{}
	c := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{Schemes: []extproc.Scheme{st}})
	pr := challenge(t, open(t, c).request("/search?q=1"), 402)
	if len(pr.Accepts) != 2 || pr.Accepts[0].Network != "eip155:84532" || pr.Accepts[1].Network != "test:card" {
		t.Fatalf("accepts = %+v", pr.Accepts)
	}
	if pr.Accepts[1].Extra["url"] != "https://api.example.com/search" {
		t.Fatalf("scheme saw url %v", pr.Accepts[1].Extra["url"])
	}
	// A route the scheme does not offer.
	pr = challenge(t, open(t, c).request("/lenient"), 402)
	if len(pr.Accepts) != 1 {
		t.Fatalf("accepts = %+v", pr.Accepts)
	}
}

func TestSchemePaymentChargedOn2xx(t *testing.T) {
	st := &stubScheme{}
	state := &spyState{events: make(chan string, 16)}
	c := serveWith(t, state, extproc.Options{Schemes: []extproc.Scheme{st}})
	pr := challenge(t, open(t, c).request("/search"), 402)
	acc := pr.Accepts[1]

	e := open(t, c)
	resp := e.request("/search", "payment-signature", schemePayment(t, acc, "good"), "dpop", "proof", "x-x402-payer", "0xforged")
	rh := resp.GetRequestHeaders()
	if rh == nil {
		t.Fatalf("paid request refused: %v", resp)
	}
	hm := rh.Response.HeaderMutation
	if got := mutation(hm.SetHeaders)[extproc.HeaderPayer]; got != "card:buyer-1" {
		t.Fatalf("payer header = %q", got)
	}
	if len(hm.RemoveHeaders) != 2 || hm.RemoveHeaders[0] != "payment-signature" || hm.RemoveHeaders[1] != "dpop" {
		t.Fatalf("payment or proof leaks to backend: %v", hm.RemoveHeaders)
	}
	if st.lastReq.Method != "GET" || st.lastReq.URL != "https://api.example.com/search" || st.lastReq.Headers["dpop"] != "proof" {
		t.Fatalf("scheme request = %+v", st.lastReq)
	}
	// In flight: the same payment is refused.
	pr = challenge(t, open(t, c).request("/search", "payment-signature", schemePayment(t, acc, "good")), 402)
	if pr.Error != "payment_replayed" {
		t.Fatalf("replay: %q", pr.Error)
	}

	out := mutation(e.response("200").GetResponseHeaders().Response.HeaderMutation.SetHeaders)
	var sr x402.SettlementResponse
	if err := x402.DecodeHeader(out[x402.HeaderPaymentResponse], &sr); err != nil {
		t.Fatal(err)
	}
	if !sr.Success || sr.Transaction != "pay-1" || sr.Network != "test:card" {
		t.Fatalf("PAYMENT-RESPONSE = %+v", sr)
	}
	// Nothing went through the payer state or the settlement queue.
	state.expectNone(t)
	if len(st.events) != 1 || st.events[0] != "charge" {
		t.Fatalf("events %v", st.events)
	}
}

func TestSchemePaymentReleasedOnError(t *testing.T) {
	st := &stubScheme{}
	c := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{Schemes: []extproc.Scheme{st}})
	acc := challenge(t, open(t, c).request("/search"), 402).Accepts[1]
	e := open(t, c)
	if e.request("/search", "payment-signature", schemePayment(t, acc, "good")).GetRequestHeaders() == nil {
		t.Fatal("refused")
	}
	e.response("502")
	if len(st.events) != 1 || st.events[0] != "release" {
		t.Fatalf("events %v", st.events)
	}
	// Released: the buyer can present it again.
	if open(t, c).request("/search", "payment-signature", schemePayment(t, acc, "good")).GetRequestHeaders() == nil {
		t.Fatal("released payment refused")
	}
}

func TestSchemeChargeFailureWithholdsAnswer(t *testing.T) {
	st := &stubScheme{chargeErr: errors.New("redis down")}
	c := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{Schemes: []extproc.Scheme{st}})
	acc := challenge(t, open(t, c).request("/search"), 402).Accepts[1]
	e := open(t, c)
	if e.request("/search", "payment-signature", schemePayment(t, acc, "good")).GetRequestHeaders() == nil {
		t.Fatal("refused")
	}
	resp := e.response("200")
	im := resp.GetImmediateResponse()
	if im == nil || im.Status.Code != 503 {
		t.Fatalf("answer not withheld: %v", resp)
	}
	if len(st.events) != 2 || st.events[1] != "release" {
		t.Fatalf("events %v", st.events)
	}
}

func TestSchemeRefusals(t *testing.T) {
	st := &stubScheme{}
	c := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{Schemes: []extproc.Scheme{st}})
	acc := challenge(t, open(t, c).request("/search"), 402).Accepts[1]
	challenge(t, open(t, c).request("/search", "payment-signature", schemePayment(t, acc, "")), 400)
	challenge(t, open(t, c).request("/search", "payment-signature", schemePayment(t, acc, "bad")), 402)
	im := open(t, c).request("/search", "payment-signature", schemePayment(t, acc, "down")).GetImmediateResponse()
	if im == nil || im.Status.Code != 503 {
		t.Fatalf("unavailable not 503: %v", im)
	}
	// A required parameter is missing: refused before the payment is read.
	im = open(t, c).request("/needs", "payment-signature", schemePayment(t, acc, "good")).GetImmediateResponse()
	if im == nil || im.Status.Code != 400 {
		t.Fatalf("missing parameter: %v", im)
	}
	if len(st.claimed) != 0 {
		t.Fatal("payment claimed for a refused request")
	}
	// Without the scheme, its network is just an unknown offer.
	plain := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{})
	if open(t, plain).request("/search", "payment-signature", schemePayment(t, acc, "good")).GetRequestHeaders() != nil {
		t.Fatal("scheme payment accepted without the scheme")
	}
}

func TestChallengeNote(t *testing.T) {
	c := serveWith(t, &spyState{events: make(chan string, 16)}, extproc.Options{ChallengeNote: func(r *pricing.Route, url string) string {
		if r.Name == "search" && url == "https://api.example.com/search" {
			return "Tell us what you need: https://ask.example.com"
		}
		return ""
	}})
	pr := challenge(t, open(t, c).request("/search?q=1"), 402)
	if pr.Error != "PAYMENT-SIGNATURE header is required. Tell us what you need: https://ask.example.com" {
		t.Fatalf("error = %q", pr.Error)
	}
	if pr = challenge(t, open(t, c).request("/lenient"), 402); pr.Error != "PAYMENT-SIGNATURE header is required" {
		t.Fatalf("other route: %q", pr.Error)
	}
	// A refused payment's 402 carries the refusal only.
	bad, _ := x402.EncodeHeader(x402.PaymentPayload{X402Version: 2, Accepted: pr.Accepts[0], Payload: []byte(`{}`)})
	im := open(t, c).request("/search", "payment-signature", bad).GetImmediateResponse()
	if im == nil || strings.Contains(string(im.Body), "ask.example.com") {
		t.Fatalf("note on a refusal: %v", im)
	}
}

// exclusiveStub is the only way to pay for "search" on its own host.
type exclusiveStub struct{ *stubScheme }

func (x exclusiveStub) Exclusive(route *pricing.Route, url string) bool {
	return route.Name == "search"
}

func TestExclusiveSchemeIsTheOnlyOffer(t *testing.T) {
	st := exclusiveStub{&stubScheme{}}
	state := &spyState{events: make(chan string, 16)}
	c := serveWith(t, state, extproc.Options{Schemes: []extproc.Scheme{st}})
	pr := challenge(t, open(t, c).request("/search?q=1"), 402)
	if len(pr.Accepts) != 1 || pr.Accepts[0].Network != "test:card" {
		t.Fatalf("accepts = %+v", pr.Accepts)
	}
	// A payment for the price table's offer is refused there, untouched.
	usdc := x402.Requirements{Scheme: "exact", Network: "eip155:84532", Amount: "10000", Asset: "0x036CbD53842c5426634e7929541eC2318f3dCF7e", PayTo: "0x0000000000000000000000000000000000000001"}
	pr = challenge(t, open(t, c).request("/search", "payment-signature", schemePayment(t, usdc, "x")), 402)
	if pr.Error != x402.ErrInvalidNetwork || len(pr.Accepts) != 1 {
		t.Fatalf("usdc payment: %q %+v", pr.Error, pr.Accepts)
	}
	state.expectNone(t)
	// Elsewhere the price table is offered as before.
	if pr = challenge(t, open(t, c).request("/lenient"), 402); len(pr.Accepts) != 1 || pr.Accepts[0].Network != "eip155:84532" {
		t.Fatalf("lenient accepts = %+v", pr.Accepts)
	}
	// The scheme's own payment still works.
	if rh := open(t, c).request("/search", "payment-signature", schemePayment(t, x402.Requirements{Scheme: "exact", Network: "test:card"}, "good")).GetRequestHeaders(); rh == nil {
		t.Fatal("scheme payment refused")
	}
}
