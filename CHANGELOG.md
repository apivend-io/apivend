# Changelog

## v0.10.0

The price table in shards. Until now the controller wrote every priced
route into one ConfigMap, and Kubernetes refuses any object over 1 MiB:
a few hundred routes with discovery data. v0.9.0 made that limit fail
closed. This release removes it.

### Added

- **Shards** (chart `tables.enabled`, default on; controller and filter
  `-tables-namespace`). The controller writes one ConfigMap per namespace
  with priced routes, plus an index naming each shard's SHA-256, in a
  namespace of their own (chart `tables.namespace`, default `x402-tables`,
  created with the release; the filter and the demo may read ConfigMaps
  there and nowhere else).
- **One bad shard never blocks the rest.**
  - A shard may hold only its own namespace's routes and refusals, matched
    only by Envoy route name.
  - A shard that is missing, invalid or not the version the index names
    keeps its last good version for the routes it knows; any other route
    of that namespace answers 503.
  - With no good version at all, that namespace alone answers 503.
  - Every other namespace keeps serving, at start and at run time.
  - The new `pricing.Config.RefuseNamespaces` carries these refusals.
- **The filter compares, then serves** (`-table-source`, chart
  `tables.source`: `whole` or `shards`). While the controller also writes
  the whole table, the filter compares the two route by route and reports
  any difference (`x402_table_shard_differences`, `x402_table_shards`, and
  a log line once a difference or a refused shard has lasted 30 seconds).
- **Shards only** (controller `-shards-only`, chart `tables.wholeTable:
  false`). The shards are the price table, and `-table-bytes` bounds each
  namespace's shard instead of the whole table. The ConfigMap that held
  the whole table keeps only a refusal for every priced route, so a filter
  from before this release refuses those routes (503) instead of serving
  them free. Needs `tables.source: shards` and a route cap.
- **A route cap** (controller `-max-routes`, chart `tables.maxRoutes`): at
  most this many priced routes in all, which is what the filters hold in
  memory. The rest are rejected `TableFull` and answer 503.
- A shard or index that cannot be written keeps that namespace's policies
  at `Programmed=False` (`ShardNotWritten`, `IndexNotWritten`).
- `internal/tablewatch`, the sharded table reader, shared by the filter
  and the demo; `kubewatch.ConfigMaps` (a namespace's ConfigMaps).
- The demo reads its prices from the shards once the whole table is off.

### Changed

- **A version conflict on a status write is retried after a second, not
  reported as an error.** It happens when an edit and the controller's
  status write cross. Before, quick successive edits filled the
  controller's log with errors.
- The `-table-bytes` help text says what v0.9.0 does: policies already
  serving keep their place, then oldest first.

### Upgrading

Upgrade in two steps, as we did:

1. **Install v0.10.0.** Shards are written and compared, and the whole
   table still serves (`tables.source: whole`, `tables.wholeTable: true`).
   Wait for `x402_table_shard_differences` to stay 0 while routes change.
2. **Serve the shards, then write only them:**

   ```yaml
   tables:
     source: shards
     wholeTable: false
     maxRoutes: 1500   # what your nodes hold: we measured about 1 MB of node memory per route with Envoy Gateway
   ```

   To switch back, set `wholeTable: true`; the whole table is written
   again within seconds.

`-tables-namespace`, `-table-source`, `-shards-only` and `-max-routes` are
new flags: with an image older than v0.10.0 the filter and controller do
not start. Upgrade the chart and the images together, and leave the
`tables` values out before going back to an older image.

## v0.9.0

This release comes from a load test and a security review of the
controller's price table. The table is one ConfigMap that every filter
replica reads, and Kubernetes refuses any object over 1 MiB. Before this
release, once the routes outgrew it, every reconcile failed: new priced
routes were refused (never served free), but no later change took effect,
for any route.

### Changed

- **The price table has a budget.** The controller admits routes while
  they fit in `-table-bytes` (default 900 KiB, leaving room under the
  1 MiB limit for the refuse list). A route that does not fit is refused on
  its own: its policy gets `Accepted=False` with reason `TableFull` (or
  `TooLarge`, over 64 KiB for one route), and the route answers 503 until
  room is made. It is never served free. It is admitted by itself once
  room is made.
- **Routes already serving keep their place.** Room goes first to
  policies that are serving and unchanged, then to serving policies that
  were edited, then to the rest, oldest first within each. A policy that
  grows takes only the room left: if it no longer fits, it alone is
  refused, and the routes already serving stay in the table.
- **One object's failure no longer stops the others.** A status update
  that conflicts, or an EnvoyExtensionPolicy the API server refuses, is
  recorded and retried with the next reconcile. Before, it ended the
  reconcile there, and later policies waited for it.

### Fixed

- **A policy whose name is too long for `x402-<name>`** (names of 249 to
  253 characters) made every reconcile fail on its EnvoyExtensionPolicy, so
  with per-route policies its route never got the payment filter. Such a
  name now gets a shortened EnvoyExtensionPolicy name ending in a hash of
  the full name. Shorter names keep `x402-<name>`, so nothing changes on
  upgrade.

### Added

- **`-table-bytes`** on the controller: the price table's budget in bytes
  (default 921600).
- **`pricing.WireTerms`**: the CAIP-2 network, asset address and atomic
  amount a price becomes on the wire. Use it to check what a route's `402`
  should offer.

### Upgrading

Nothing to change. A table under the budget is written exactly as before.
Watch for policies with reason `TableFull`: they mean the table is full,
and their routes answer 503 until you make room or raise `-table-bytes`.
Stay well under 1 MiB in total, because the refuse list is written beyond
the budget.

## v0.8.0

### Changed

- **Settlement is `sync` by default.** A route that sets no
  `settlement.mode` now answers only once its payment has settled, with the
  transaction in `PAYMENT-RESPONSE`; before, it answered first and settled
  right after. This is how we run every route ourselves. Set `mode: async`
  to keep the old behaviour. The controller gives such routes the longer
  ext_proc message timeout sync needs (the settlement wait plus two seconds).
- **The chart caps unsettled payments per async route at 5 USD by
  default** (`controller.defaultMaxUnsettledPerRoute`, was no cap), for
  policies that set no `maxUnsettledPerRoute`; never below a route's price.
  Set it to `""` for no cap. Sync routes are not capped.

### Fixed

- **A repeated paid request gets its kept answer for the whole
  `-redeliver-window`.** A repeat that resent the payment it was charged
  to was refused with `invalid_exact_evm_payload_authorization_valid_before`
  once that payment had less than `-min-validity-remaining` (default 30 s)
  left, so with the usual 60 s signatures a repeat after about 30 s got a
  402 instead of its answer. That payment now unlocks its own kept answer
  until the window ends, however little validity it has left. Every other
  check still applies (signature, amount, payee, the same payer and
  request), it is never reserved or charged again, and nothing else is
  exempt from the expiry check: a payment that was never used must still
  have the validity to be charged.
- **Generated discovery schemas describe every array element.** The output
  schema derived from a route's example took array items from the first
  element only, so an example whose elements differ failed its own schema,
  and directories that check it (Coinbase's x402 Bazaar) dropped the route.
  Items now cover all elements: properties of any, required only if in all.

### Added

- **`-no-route-policies` (chart `controller.noRoutePolicies`, default
  off).** The controller writes no EnvoyExtensionPolicy per priced route
  and removes those it wrote before; the gateway's listener-wide policies
  apply the payment filter. With per-route policies, Envoy can switch a new
  route to its new filter before the listener carrying that filter is in
  place, and serve the route unchecked for a few seconds. Turn it on only
  when every listener with priced routes has a fail-closed
  EnvoyExtensionPolicy of its own (`failOpen: false`, a message timeout
  covering your `sync` routes' settlement wait plus two seconds, mode
  override allowed); a route whose listener has none keeps its own policy.
- **Other ways to pay, as plug-ins.** `extproc.Options.Schemes` takes
  payment schemes the price table does not describe: each offers its own
  entries in a route's `402`, verifies and records its own payments, and
  can be the only way to pay on hosts it names. The open-source filter
  builds with none; `cmd/x402-filter` has a hook for builds that add some.
- **Chart: `filter.extraEnv`, `filter.extraVolumes` and
  `filter.extraVolumeMounts`** for settings a build of the filter reads
  beyond its flags.
- **`x402-pay -d`** sends a request body with the unpaid and the paid
  request (`@file` reads it from a file), for paid `POST` routes.

## v0.7.0

### Changed

- **The defaults are now the settings we run in production.** The answer
  check is on: `-answer-check` (chart: `filter.answerCheck`) defaults to
  `enforce`, where it was `off`. Set it to `off` to keep the old behaviour.
  It needs Envoy's ext_proc mode override, which `deploy/envoy/envoy.yaml`
  and the controller's policies already allow. An unquoted `off` in your
  values (YAML reads it as `false`) still means off.

### Added

- **A repeated paid request is not charged twice.** A paid GET answer that
  the answer check held, on a `sync` route once its payment has settled, is
  kept for `-redeliver-window` (env `X402_REDELIVER_WINDOW`, chart
  `filter.redeliverWindow`; default `60s`, at most `1h`, `0` turns it off).
  When the same payer sends the same request (method, host, path and query,
  and the headers that commonly pick the answer: `Authorization`,
  `Proxy-Authorization`, `Cookie`, `X-API-Key`, `Accept`,
  `Accept-Language`, `Accept-Encoding`, `Origin`) again within it, with a
  new valid payment, the filter returns the kept answer with its original
  `PAYMENT-RESPONSE` and `x-x402-redelivered: true`; the API is not called
  and the new payment is never reserved or charged. This is for a buyer
  whose connection dropped after the charge: x402 clients sign a new
  payment on retry rather than resend the old one. Only GET; only answers
  held whole (JSON up to 256 KiB: the answer check's limits apply); only
  `exact` payments; only settled ones (an answer served before settlement
  may yet go unpaid, so async routes and sync waits that time out keep
  nothing); only `200` answers to requests without `Range` or a
  `Content-Length` body, and not when the answer's `Vary` names a header
  outside the list above. The payment the answer was charged to, resent, is
  accepted too (a payment used for another request is not); since a settled
  payment is public on chain, turn redelivery off if answers depend on who
  paid (see the install guide). A repeat that arrives while the first call
  is still being answered (a client that timed out) waits for it, up to the
  route's settlement wait, instead of being charged too (at most 8 per
  request and 256 per filter replica wait at once). Kept answers are in the
  gateway's Redis until the window ends. Metric:
  `x402_requests_total{decision="redelivered"}`.
- `x402-check` checks replay protection with the used payment on another
  request (still `402` `payment_already_used`), and accepts a redelivered
  answer for the same request. An older `x402-check` reports redelivery as
  a failed replay check. Its overspend payments each use their own query.

## v0.6.0

### Added

- **Buyer protection: an answer is checked before it is charged.** With
  `-answer-check` (chart: `filter.answerCheck`) set to `enforce`, the
  filter holds a paid 2xx answer that may be JSON and looks at its form
  before charging. An answer that is empty, does not parse (cut off), is
  an HTML page where JSON was expected, is an object of only error fields
  (`{"error":"upstream timed out"}`), or lacks at least half of the fields
  the route reliably returns is not charged: the reservation is released
  and the caller gets `503` with `{"error":"unusable_answer","reason":...}`.
  The answer itself is never passed on. Content is never judged: an empty
  list or "not found" in the normal structure is an answer and is charged.
  `watch` runs the same check and only counts the verdicts; `off` (the
  default) charges on the headers as before. JSON is expected when the
  answer says `application/json` (or `+json`) or the route's discovery
  output is JSON; answers over 256 KiB (`-answer-check-max-bytes`), streams
  and other content types are charged unchecked. The check needs Envoy's
  ext_proc mode override (see the install guide). Metrics:
  `x402_answer_checks_total{route,verdict}` and
  `x402_answer_hold_seconds{part}` (about a millisecond in our production).
- With the check on, a paid request asks the API for `gzip` or no
  compression, so the answer can be read: proxies such as Cloudflare offer
  `br` and `zstd` on the caller's behalf.

### Changed

- **A paid HEAD request is refused before payment.** It would be charged
  for headers only: `405`, nothing reserved. An unpaid HEAD still gets its
  402 with the terms.
- **The controller's policies allow mode override** (`allowModeOverride`),
  and so does `deploy/envoy/envoy.yaml`. Nothing changes while the answer
  check is off.

## v0.5.0

### Changed

- **A payment to oneself is refused up front.** When the payer is the
  route's `payTo` (an exact authorization from that address, or a
  batch-settlement channel paid by it), the gateway answers 402 with
  `error: self_send_not_allowed` before anything is reserved or the API
  is called. Facilitators refuse to settle such a transfer, so before
  this the API answered and the payment was then recorded as unpaid.
- **The demo page shows its payment record without JavaScript.** The
  newest receipts, the totals per network and the counters are rendered
  into the HTML, so agents and other readers that fetch the page as text
  see them; the script replaces them with the live ones as before.

## v0.4.0

### Changed

- **Required query parameters are checked before payment.** A route whose
  policy marks a query parameter `required` (in `discovery.queryParams`)
  now refuses a paid request without it: 400, before the payment is
  looked at, so nothing is reserved or charged. An unpaid request still
  gets its 402, since directories find routes by calling the bare URL;
  the 402's `error` names the missing parameter. A batch-settlement
  refund, which never calls the API, needs no parameters.
- **The bazaar extension describes the output.** A route with
  `discovery.output.example` now publishes a JSON Schema inferred from it
  (types, properties, array items) instead of an empty one: directories
  such as Coinbase's Bazaar count the output schema towards a listing's
  quality. When the schema would take the extension past its 16 KB limit,
  the route is published without it rather than refused; an example over
  16 KB is refused.

### Added

- **`chain.RPC.UseClient`** sends a client's JSON-RPC calls through an
  HTTP client of the caller's choosing, for callers whose network policy
  allows only guarded connections.

## v0.3.0

### Fixed

- **Client headers in the gateway's namespaces reached the upstream.** A
  client could send `X-Apivend-*` or `X-X402-*` headers (other than the
  payer header, which the filter already replaced), and a backend that
  trusts them would believe them. Every request the filter forwards now
  loses them, along with a client's `X-Forwarded-Host` and anything from
  Cloudflare Access in front of the gateway: every `Cf-Access-*` header and
  its session cookies (other cookies are kept). Found by an outside tester
  and an independent code review.
- **A 503 for a payment that could not be verified** (the chain unreachable,
  or contract-wallet checks over their budget, which is per filter replica)
  now says when to try again: `Retry-After: 2`.
- **Rollouts could drop requests.** Envoy keeps sending to a pod for a
  moment after Kubernetes takes it out of its Service. The filter and the
  demo now wait before stopping (`rolloutDrainSeconds`, default 5; on
  Kubernetes 1.30 or newer, 0 turns it off).

### Documentation

- **Securing Redis** in `docs/install.md`: a user per role with Redis
  ACLs, the URL from a Secret (`redis.existingSecret`), a memory ceiling
  without eviction, persistence, a separate Redis for Envoy Gateway's rate
  limiter, and a network policy.

## v0.2.0

Most of this release comes from a security review of a production
deployment before it opened to the public: ways a request could be served
without being paid for, found and closed. Upgrade notes at the end.

### Fixed: served without payment

- **OPTIONS requests** reached the upstream unpaid. Browser CORS preflights
  (OPTIONS with `Origin` and `Access-Control-Request-Method`) are now
  answered by the filter itself (204, with the CORS headers x402 clients
  need); any other OPTIONS request is priced like the route's other
  methods.
- **A cancelled authorization counted as settled.** USDC reports a
  cancelled EIP-3009 authorization the same way as a used one; a payer
  could cancel theirs and be served. The settler now requires the
  authorization's transfer on chain; a cancellation is unpaid and blocks
  the payer.
- **A nonce spent on another transfer counted as payment.** A payer could
  sign a second authorization with the same nonce (say, 1 unit to their own
  address) and have it settled first, by any facilitator, right after the
  gateway served an async answer: the nonce's AuthorizationUsed log was
  taken as proof of this payment. The settler now requires the token's
  Transfer logged right after it in the same transaction, from the payer to
  the route's payTo for exactly the price; anything else is unpaid and
  blocks the payer. Found by an outside tester.
- **An answer was served after its payment had expired.** If the
  authorization ran out while the upstream worked, or the hold could not
  be committed, the response still went out. It is now withheld (402, or
  503 when the store failed). Authorizations must have 30 seconds left
  (was 10).
- **Connection upgrades** (WebSocket) released the payment without serving
  anything chargeable. They are refused on paid routes (400).
- **A rejected PaymentPolicy left its route free.** The controller now
  keeps the filter on the route and the filter answers 503 until the policy
  is fixed or deleted (deleting a policy still frees its route).
- **Routes that must be priced** can be listed for the filter
  (`filter.refuseUnpricedRoutes`, patterns of Envoy route names): before
  their prices load, they are refused instead of passed through.
- **A made-up `X-X402-Payer` header** passed through on unpriced requests;
  it is now removed from every request the filter sees.

### Fixed: other

- After a facilitator **refused** a payment, the settler tried the next
  one. Only an unavailable facilitator fails over now.
- Contract-wallet signature checks (EIP-1271, ERC-6492) made one RPC call
  per junk signature from a fresh address. They now spend from a budget
  (`-contract-wallet-checks-per-second`, default 10); past it the payment
  gets 503 and may be retried. Payments signed by the payer's own key never
  use it.
- Merging a change no longer restarts every pod: `helm.sh/chart` (which
  carries Flux's per-commit chart version) is out of the pod templates.
- The settler retries its first PostgreSQL
  connection for 30 seconds instead of exiting.

### New

- **`settlement.maxUnsettledPerRoute`**: what a route may have served and
  not yet settled, across all payers. Payer addresses are free, so the
  per-payer cap alone does not bound an async route. Past it the route
  answers 503 with `Retry-After` until settlements catch up; nothing is
  held. The chart's `controller.defaultMaxUnsettledPerRoute` sets it for
  async routes that do not (never below a route's price).
- Smart-wallet signatures over any hash (`verify.ChainChecker.VerifyHash`),
  for sign-in flows: EIP-1271, and ERC-6492 for wallets from an allowed
  factory.

### Upgrading from v0.1

- Apply the CRDs first (`kubectl apply -f deploy/crds/`): Helm does not
  upgrade them, and `maxUnsettledPerRoute` is new.
- Upgrade the controller and the filter together (one chart release): the
  price table may now carry a `refuse` list that a v0.1 filter cannot
  read.
- Behaviour you may notice: plain OPTIONS requests now answer 402 on paid
  routes; upgrades answer 400; routes of rejected policies answer 503.
