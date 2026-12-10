package extproc

import (
	"context"
	"strings"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"

	"apivend.io/apivend/internal/metrics"
	"apivend.io/apivend/internal/pricing"
	"apivend.io/apivend/internal/x402"
)

// Scheme is a way to pay that the price table does not describe: the
// scheme offers its own requirements in a route's 402, verifies its own
// payments and records them itself. It uses neither the payer state nor the
// settlement queue. Optional: see Options.Schemes.
type Scheme interface {
	// Requirements returns this scheme's entries for a route's 402, or none
	// when it does not offer the route at this URL (scheme://host/path).
	Requirements(route *pricing.Route, url string) []x402.Requirements
	// Handles reports whether a payment is for this scheme.
	Handles(accepted x402.Requirements) bool
	// Accept verifies a payment and claims it, so that it cannot be used
	// for another request while this one runs or once it is charged. On an
	// error nothing is claimed.
	Accept(ctx context.Context, r SchemeRequest, p *x402.PaymentPayload) (SchemePayment, *SchemeError)
}

// SchemeRequest is the request a scheme payment is presented with.
type SchemeRequest struct {
	Route *pricing.Route
	// Method is the HTTP method; URL is scheme://host/path without query
	// or fragment.
	Method, URL string
	// Headers are the request headers, lower-case keys (pseudo-headers
	// included).
	Headers map[string]string
}

// SchemeError is a refused scheme payment.
type SchemeError struct {
	Reason  string // x402 error code
	Message string
	// Malformed: the payment cannot be read (400). Unavailable: it could
	// not be checked (503; fail closed). Otherwise it is refused (402).
	Malformed, Unavailable bool
}

// SchemePayment is an accepted scheme payment, held while its request runs.
type SchemePayment interface {
	// Payer names the buyer for the backend (the payer header) and logs.
	Payer() string
	// Charge records that the answer was served and returns the
	// PAYMENT-RESPONSE. An error withholds the answer.
	Charge(ctx context.Context) (x402.SettlementResponse, error)
	// Release: the answer was not served (or was unusable). The payment's
	// claim is dropped, so the buyer may present it again.
	Release(ctx context.Context, why string) error
}

// ExclusiveScheme is a Scheme that, at some URLs, is the only way to pay:
// there the 402 offers only its requirements, and a payment for the price
// table's offers is refused, for a host whose buyers can pay only that way.
type ExclusiveScheme interface {
	Scheme
	// Exclusive reports whether it is the only way to pay for route at url.
	Exclusive(route *pricing.Route, url string) bool
}

// exclusive reports whether a scheme is the only way to pay for route at
// url.
func (s *Server) exclusive(route *pricing.Route, url string) bool {
	for _, sch := range s.schemes {
		if x, ok := sch.(ExclusiveScheme); ok && x.Exclusive(route, url) {
			return true
		}
	}
	return false
}

// schemeFor returns the scheme that takes a payment, or nil.
func (s *Server) schemeFor(accepted x402.Requirements) Scheme {
	for _, sch := range s.schemes {
		if sch.Handles(accepted) {
			return sch
		}
	}
	return nil
}

// decideScheme handles a payment for one of Options.Schemes.
func (s *Server) decideScheme(ctx context.Context, t *txn, hdr map[string]string, route *pricing.Route, resource x402.ResourceInfo, sch Scheme, payload *x402.PaymentPayload) (*extprocv3.ProcessingResponse, string) {
	p, serr := sch.Accept(ctx, SchemeRequest{Route: route, Method: strings.ToUpper(hdr[":method"]), URL: resource.URL, Headers: hdr}, payload)
	if serr != nil {
		s.log.Info("payment rejected", "route", route.Name, "network", payload.Accepted.Network, "reason", serr.Reason, "detail", serr.Message)
		s.m.Rejection(route.Name, serr.Reason)
		switch {
		case serr.Malformed:
			return s.challenge(route, resource, typev3.StatusCode_BadRequest, serr.Reason, "rejected"), metrics.DecisionMalformed
		case serr.Unavailable:
			return immediate(typev3.StatusCode_ServiceUnavailable, []*corev3.HeaderValueOption{setHeader("retry-after", "2")}, []byte(`{"error":"payment verification unavailable"}`), "x402_verify_unavailable"), metrics.DecisionUnavailable
		}
		return s.challenge(route, resource, typev3.StatusCode_PaymentRequired, serr.Reason, "rejected"), metrics.DecisionRejected
	}
	t.requestID, t.verifiedAt, t.payload = hdr["x-request-id"], s.now(), payload
	t.ext, t.extNetwork = p, payload.Accepted.Network
	s.log.Info("payment accepted", "route", route.Name, "payer", p.Payer(), "network", payload.Accepted.Network, "amount", payload.Accepted.Amount)
	// The backend sees who paid, never the payment or its proof.
	return t.pass(
		s.answerEncoding(hdr, setHeader(HeaderPayer, p.Payer())),
		[]string{x402.HeaderPaymentSignature, "dpop"},
	), metrics.DecisionReserved
}

// chargeScheme records a scheme payment's served answer.
func (s *Server) chargeScheme(ctx context.Context, t *txn) ([]*corev3.HeaderValueOption, *extprocv3.ProcessingResponse) {
	sr, err := t.ext.Charge(ctx)
	if err != nil {
		s.m.Request(t.route.Name, metrics.DecisionCommitLost)
		s.log.Error("scheme charge failed; response withheld", "route", t.route.Name, "payer", t.ext.Payer(), "network", t.extNetwork, "err", err)
		// Not recorded as served: the claim goes, so the buyer can try the
		// same payment again.
		if rerr := t.ext.Release(ctx, "charge_failed"); rerr != nil {
			s.log.Error("scheme release failed", "route", t.route.Name, "network", t.extNetwork, "err", rerr)
		}
		t.finished = true
		return nil, immediate(typev3.StatusCode_ServiceUnavailable, nil, []byte(`{"error":"payment_unavailable","message":"the payment could not be recorded; the answer was withheld and the payment can be presented again"}`), "x402_commit_failed")
	}
	t.finished = true
	s.m.Request(t.route.Name, metrics.DecisionServed)
	s.log.Info("payment committed", "route", t.route.Name, "payer", t.ext.Payer(), "network", t.extNetwork)
	value, err := x402.EncodeHeader(sr)
	if err != nil {
		return nil, nil
	}
	return []*corev3.HeaderValueOption{
		setHeader(x402.HeaderPaymentResponse, value),
		appendHeader("access-control-expose-headers", "PAYMENT-RESPONSE"),
	}, nil
}

// releaseScheme drops a scheme payment's claim.
func (s *Server) releaseScheme(ctx context.Context, t *txn, why string) {
	if err := t.ext.Release(ctx, why); err != nil {
		s.log.Error("scheme release failed", "route", t.route.Name, "payer", t.ext.Payer(), "network", t.extNetwork, "err", err)
		return
	}
	s.m.Request(t.route.Name, metrics.DecisionReleased)
	s.log.Info("payment released", "route", t.route.Name, "payer", t.ext.Payer(), "network", t.extNetwork, "why", why)
}
