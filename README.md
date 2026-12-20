# apivend

An open-source [x402](https://www.x402.org) payment gateway for Envoy and
Kubernetes. Put a price on an HTTP route, and callers pay for each request in
USDC: no account, no API key, no change to the API behind it.

```yaml
apiVersion: apivend.io/v1alpha1
kind: PaymentPolicy
metadata: { name: search, namespace: prod }
spec:
  targetRef: { group: gateway.networking.k8s.io, kind: HTTPRoute, name: search }
  price: { amount: "0.01", currency: USD }
  accepts:
    - { network: base, asset: USDC, payTo: "0xYourWallet" }
```

A request without payment gets `402 Payment Required` with the terms. The
caller signs a USDC authorization and sends the request again; the gateway
verifies it, passes the request to your API and charges only if the API
answered with a 2xx. Payments go from the caller's wallet straight to yours.

Prefer not to run it yourself? [apivend.io](https://apivend.io) hosts it: put
a price on your API in a few minutes, and your coding agent can set it up for
you.

## What it does

- **Verifies payments locally.** Signatures are checked in the gateway, and
  each payment is reserved in Redis before your API sees the request, so a
  balance cannot be spent twice and a payment cannot be replayed.
- **Charges only for answers.** A reservation becomes a charge only when your
  API answers 2xx. Errors, timeouts and aborted requests cost the caller
  nothing.
- **Protects buyers from broken answers.** The gateway looks at the form of
  a 2xx answer before charging: an empty body, JSON cut off, an HTML page
  where JSON was expected, or an error dressed as a 200 is not charged and
  never reaches the caller. Content is never judged: "no results" is an
  answer. On by default; it can watch only, or be turned off.
- **Does not charge twice for a dropped connection.** When a caller's
  connection drops after the charge, x402 clients retry with a new payment.
  For a minute, the same payer repeating the same GET gets the answer it
  already paid for, with its original receipt, and the new payment is not
  charged. A retry that arrives while the first call is still running
  waits for it. For routes that settle first, and JSON answers; see
  [docs/install.md](docs/install.md#buyer-protection).
- **Refuses what cannot be served before anyone pays.** A request missing a
  required query parameter, a paid HEAD (headers only) and a payment to the
  route's own payee are refused before a payment is reserved.
- **Settles after the response, or before it.** By default the response goes
  out first and the payment settles about a second later, with a cap on what
  any one payer can owe in the meantime. A route can instead settle first and
  return the transaction in `PAYMENT-RESPONSE`.
- **Settles through more than one service.** Settlement goes through x402
  facilitators in your order of preference (for example x402.org, Coinbase's
  CDP, PayAI), skips one that is down, and can fall back to settling with your
  own gas key.
- **Accepts smart wallets.** Besides ordinary wallets: contract wallets
  (EIP-1271) and smart wallets not yet deployed (ERC-6492, from factories you
  allow).
- **Fails closed.** If the filter, Redis or chain data is unavailable, a
  priced request is refused rather than served for free, unless a route opts
  out.
- **Keeps records.** One receipt per payment in PostgreSQL, Prometheus
  metrics, alert rules and a Grafana dashboard.
- **Holds no payer keys.** Nothing in the cluster can move a payer's money.

Networks: Base and Base Sepolia, USDC. Schemes: `exact`, and
`batch-settlement` (payment channels: one deposit, then signed vouchers,
claimed in batches). See [docs/BATCH-SETTLEMENT.md](docs/BATCH-SETTLEMENT.md).

## Status

**v0.8: early.** The gateway has served and settled real payments on Base
Sepolia and on Base mainnet, behind Envoy Gateway on Kubernetes. It has not
run at volume yet. What has been tested, and against what, is in
[docs/status.md](docs/status.md).

Clients that have paid through it: the x402 Foundation's TypeScript
(`@x402/fetch`), Go and Python clients, on every pull request. See
[docs/COMPATIBILITY.md](docs/COMPATIBILITY.md).

## Install

On Kubernetes with Envoy Gateway, the Helm chart installs the filter, the
settler and the controller:

```sh
helm install x402 oci://ghcr.io/apivend-io/charts/x402 --version 0.10.0 \
  -n x402-system --create-namespace \
  --set redis.url=redis://redis.x402-system.svc:6379/0
```

Then create a `SettlementProvider` and a `PaymentPolicy`. The full guide,
including standalone Envoy without Kubernetes, is in
[docs/install.md](docs/install.md).

## How it fits together

```mermaid
flowchart LR
  caller --> envoy[Envoy] --> api[your API]
  envoy -- ext_proc --> filter[x402-filter]
  controller["x402-controller<br/>(PaymentPolicy, SettlementProvider)"] -- price table --> filter
  filter --> redis[(Redis)]
  settler[x402-settler] --> redis
  settler --> chain[facilitator or chain]
  settler --> pg[("PostgreSQL<br/>(receipts)")]
```

[docs/architecture.md](docs/architecture.md) explains each part and the rules
it follows.

## Develop

Requires Go 1.26. Tests that need Redis or PostgreSQL start their own servers
and skip when the binaries are not installed.

```sh
make test   # vet, then all tests with the race detector
make e2e    # a real Envoy (Docker), Redis, a fake chain and a mock facilitator,
            # paid with the x402 Foundation's clients
```

`hack/e2e.sh` is also the shortest complete example of wiring every part
together by hand.

## Contributing

Contributions are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md); commits
are signed off under the Developer Certificate of Origin. To report a
security issue, see [SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0, see [LICENSE](LICENSE). "apivend" is a trademark; see
[TRADEMARKS.md](TRADEMARKS.md) for how to use the name.
