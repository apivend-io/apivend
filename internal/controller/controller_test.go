package controller

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	x402v1 "apivend.io/apivend/api/v1alpha1"
	"apivend.io/apivend/internal/pricing"
	"apivend.io/apivend/internal/settle"
)

const (
	systemNS = "x402-system"
	payTo    = "0x209693Bc6afc0C5328bA36FaF03C514EF312287C"
)

func httpRoute(ns, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(httpRouteGVK)
	u.SetNamespace(ns)
	u.SetName(name)
	return u
}

func policy(ns, name, target string, created time.Time) *x402v1.PaymentPolicy {
	return &x402v1.PaymentPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "-" + name), CreationTimestamp: metav1.NewTime(created)},
		Spec: x402v1.PaymentPolicySpec{
			TargetRef: x402v1.TargetRef{Group: "gateway.networking.k8s.io", Kind: "HTTPRoute", Name: target},
			Price:     x402v1.Price{Amount: "0.01", Currency: "USD"},
			Accepts:   []x402v1.Accept{{Network: "base", Asset: "USDC", PayTo: payTo}},
		},
	}
}

func provider(name string) *x402v1.SettlementProvider {
	return &x402v1.SettlementProvider{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: x402v1.SettlementProviderSpec{Backends: []x402v1.SettlementBackend{{
			Type: "facilitator", URL: "https://facilitator.example", Priority: 1,
			CredentialsRef: &x402v1.SecretKeyRef{Name: "fac-key"},
		}}},
	}
}

var t0 = time.Unix(1_800_000_000, 0)

type world struct {
	t *testing.T
	c client.Client
	r *Reconciler
}

func newWorld(t *testing.T, objs ...client.Object) *world {
	scheme := runtime.NewScheme()
	clientgoscheme.AddToScheme(scheme)
	x402v1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&x402v1.PaymentPolicy{}, &x402v1.SettlementProvider{}).Build()
	return &world{t: t, c: c, r: &Reconciler{Client: c, Namespace: systemNS, RoutesConfigMap: "x402-routes",
		ProvidersSecret: "x402-providers", FilterService: "x402-filter", FilterPort: 9002}}
}

func (w *world) reconcile() {
	w.t.Helper()
	if _, err := w.r.Reconcile(context.Background(), syncRequest); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) condition(ns, name, typ string) *metav1.Condition {
	w.t.Helper()
	var p x402v1.PaymentPolicy
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &p); err != nil {
		w.t.Fatal(err)
	}
	return meta.FindStatusCondition(p.Status.Conditions, typ)
}

func (w *world) accepted(ns, name string, want bool, reason string) {
	w.t.Helper()
	c := w.condition(ns, name, x402v1.ConditionAccepted)
	if c == nil || (c.Status == metav1.ConditionTrue) != want || c.Reason != reason {
		w.t.Fatalf("%s/%s Accepted = %+v; want %v/%s", ns, name, c, want, reason)
	}
}

// table loads the generated ConfigMap with the filter's own parser.
func (w *world) table() *pricing.Table {
	w.t.Helper()
	var cm corev1.ConfigMap
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-routes"}, &cm); err != nil {
		w.t.Fatal(err)
	}
	path := w.t.TempDir() + "/routes.yaml"
	writeFile(w.t, path, cm.Data[RoutesKey])
	table, err := pricing.Load(path)
	if err != nil {
		w.t.Fatalf("filter cannot load the generated price table: %v\n%s", err, cm.Data[RoutesKey])
	}
	return table
}

func (w *world) extensionPolicy(ns, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(extensionGVK)
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, u); err != nil {
		return nil
	}
	return u
}

func base() []client.Object {
	return []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: systemNS, Name: "fac-key"}, Data: map[string][]byte{"token": []byte("s3cret\n")}},
		provider("default"),
		httpRoute("prod", "search"),
	}
}

// The controller's default per-route cap reaches async routes that set
// none, never below their price; sync routes and explicit caps keep theirs.
func TestDefaultMaxUnsettledPerRoute(t *testing.T) {
	cheap := policy("prod", "search-price", "search", t0)
	cheap.Spec.Settlement = &x402v1.Settlement{Mode: "async"}
	dear := policy("prod", "dear-price", "dear", t0)
	dear.Spec.Price.Amount = "20"
	dear.Spec.Settlement = &x402v1.Settlement{Mode: "async", MaxUnsettledPerPayer: "50"}
	// No mode: sync, the default since v0.8.
	sync := policy("prod", "sync-price", "sync", t0)
	own := policy("prod", "own-price", "own", t0)
	own.Spec.Settlement = &x402v1.Settlement{Mode: "async", MaxUnsettledPerRoute: "2"}
	w := newWorld(t, append(base(), httpRoute("prod", "dear"), httpRoute("prod", "sync"), httpRoute("prod", "own"), cheap, dear, sync, own)...)
	w.r.DefaultMaxUnsettledPerRoute = "5.00"
	w.reconcile()
	table := w.table()
	for name, want := range map[string]string{"prod/search-price": "5000000", "prod/dear-price": "20000000", "prod/own-price": "2000000", "prod/sync-price": ""} {
		r := table.Route(name)
		if r == nil {
			t.Fatalf("%s not in the table", name)
		}
		got := ""
		if c := r.Offers[0].MaxUnsettledPerRoute; c != nil {
			got = c.String()
		}
		if got != want {
			t.Errorf("%s: cap %q, want %q", name, got, want)
		}
	}
}

func TestPolicyIsProgrammed(t *testing.T) {
	p := policy("prod", "search-price", "search", t0)
	p.Spec.Description = "Search API"
	p.Spec.Settlement = &x402v1.Settlement{Mode: "async", MaxUnsettledPerPayer: "0.50"}
	p.Spec.Risk = &x402v1.Risk{Freshness: &metav1.Duration{Duration: 2 * time.Second}, OnStateUnavailable: "allow"}
	w := newWorld(t, append(base(), p)...)
	w.reconcile()
	w.reconcile() // idempotent

	w.accepted("prod", "search-price", true, "Accepted")
	if c := w.condition("prod", "search-price", x402v1.ConditionProgrammed); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Programmed = %+v", c)
	}

	// The price table prices exactly that HTTPRoute, by Envoy route name.
	table := w.table()
	route := table.Match("any.host", "/whatever", "httproute/prod/search/rule/0/match/0")
	if route == nil || route.Name != "prod/search-price" || route.Description != "Search API" {
		t.Fatalf("route = %+v", route)
	}
	if o := route.Offers[0]; o.Wire.Amount != "10000" || o.Wire.Network != "eip155:8453" || o.MaxUnsettled.String() != "500000" {
		t.Fatalf("offer = %+v", o)
	}
	if route.Freshness != 2*time.Second || !route.AllowOnUnavailable || route.Provider != "default" {
		t.Fatalf("risk not carried over: %+v", route)
	}
	if table.Match("any.host", "/whatever", "httproute/prod/other/rule/0/match/0") != nil {
		t.Fatal("another HTTPRoute is priced")
	}

	// The gateway extension policy targets the route and fails closed.
	eep := w.extensionPolicy("prod", "x402-search-price")
	if eep == nil {
		t.Fatal("no EnvoyExtensionPolicy")
	}
	target, _, _ := unstructured.NestedSlice(eep.Object, "spec", "targetRefs")
	extProc, _, _ := unstructured.NestedSlice(eep.Object, "spec", "extProc")
	ep := extProc[0].(map[string]any)
	backend := ep["backendRefs"].([]any)[0].(map[string]any)
	attrs, _, _ := unstructured.NestedSlice(ep, "processingMode", "request", "attributes")
	_, hasResponse, _ := unstructured.NestedMap(ep, "processingMode", "response")
	// The filter asks for a paid answer's body when it checks answers.
	if override, _, _ := unstructured.NestedBool(ep, "processingMode", "allowModeOverride"); !override {
		t.Fatalf("allowModeOverride not set: %v", ep["processingMode"])
	}
	if target[0].(map[string]any)["name"] != "search" || backend["name"] != "x402-filter" || backend["namespace"] != systemNS ||
		backend["port"] != int64(9002) || ep["failOpen"] != false || len(attrs) != 1 || attrs[0] != "xds.route_name" || !hasResponse {
		t.Fatalf("EnvoyExtensionPolicy spec = %v", eep.Object["spec"])
	}
	// Envoy's 200ms default is shorter than a cold chain read over a real
	// network (measured 105-155ms to sepolia.base.org alone): a timeout is a 504.
	if got := ep["messageTimeout"]; got != DefaultMessageTimeout.String() {
		t.Fatalf("async messageTimeout = %v, want %v", got, DefaultMessageTimeout)
	}
	if owners := eep.GetOwnerReferences(); len(owners) != 1 || owners[0].Kind != "PaymentPolicy" || owners[0].Name != "search-price" {
		t.Fatalf("owner refs = %+v (deleting the policy must remove the extension policy)", owners)
	}

	// And it may reference the filter Service across namespaces.
	grant := &unstructured.Unstructured{}
	grant.SetGroupVersionKind(referenceGrantGVK)
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-filter-from-prod"}, grant); err != nil {
		t.Fatalf("no ReferenceGrant: %v", err)
	}
}

func TestProvidersSecret(t *testing.T) {
	w := newWorld(t, append(base(), provider("broken"))...)
	// "broken" references a secret that does not exist.
	var broken x402v1.SettlementProvider
	w.c.Get(context.Background(), types.NamespacedName{Name: "broken"}, &broken)
	broken.Spec.Backends[0].CredentialsRef.Name = "missing"
	w.c.Update(context.Background(), &broken)
	w.reconcile()

	var sec corev1.Secret
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-providers"}, &sec); err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/providers.yaml"
	writeFile(t, path, string(sec.Data[ProvidersKey]))
	backends, err := settle.LoadProviders(path, time.Second)
	if err != nil {
		t.Fatalf("settler cannot load the generated providers: %v", err)
	}
	if len(backends) != 1 || len(backends["default"]) != 1 {
		t.Fatalf("providers = %v", backends)
	}
	if !strings.Contains(string(sec.Data[ProvidersKey]), "s3cret") || strings.Contains(string(sec.Data[ProvidersKey]), "s3cret\\n") {
		t.Fatalf("token not resolved cleanly: %s", sec.Data[ProvidersKey])
	}

	w.c.Get(context.Background(), types.NamespacedName{Name: "broken"}, &broken)
	c := meta.FindStatusCondition(broken.Status.Conditions, x402v1.ConditionAccepted)
	if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "missing") {
		t.Fatalf("broken provider condition = %+v", c)
	}
}

// A CDP backend: the key file in the Secret reaches the settler, which can
// load it; a malformed key is reported on the provider, not at settle time.
func TestProvidersCDPAuth(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	keyFile, _ := json.Marshal(map[string]string{"id": "3f1c2a9e-0d4b-4c1e-9a7f-1b2c3d4e5f60", "privateKey": base64.StdEncoding.EncodeToString(priv)})
	cdp := &x402v1.SettlementProvider{
		ObjectMeta: metav1.ObjectMeta{Name: "cdp"},
		Spec: x402v1.SettlementProviderSpec{Backends: []x402v1.SettlementBackend{{
			Type: "facilitator", URL: "https://api.cdp.coinbase.com/platform/v2/x402", Auth: "cdp",
			CredentialsRef: &x402v1.SecretKeyRef{Name: "cdp-key", Key: "key.json"},
		}}},
	}
	bad := cdp.DeepCopy()
	bad.Name = "cdp-bad"
	bad.Spec.Backends[0].CredentialsRef = &x402v1.SecretKeyRef{Name: "cdp-bad-key", Key: "key.json"}
	secrets := []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: systemNS, Name: "cdp-key"}, Data: map[string][]byte{"key.json": keyFile}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: systemNS, Name: "cdp-bad-key"}, Data: map[string][]byte{"key.json": []byte(`{"id":"x","privateKey":"bm9wZQ=="}`)}},
	}
	w := newWorld(t, append(append(base(), cdp, bad), secrets...)...)
	w.reconcile()

	var sec corev1.Secret
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-providers"}, &sec); err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/providers.yaml"
	writeFile(t, path, string(sec.Data[ProvidersKey]))
	backends, err := settle.LoadProviders(path, time.Second)
	if err != nil {
		t.Fatalf("settler cannot load the generated providers: %v", err)
	}
	if len(backends["cdp"]) != 1 {
		t.Fatalf("cdp provider missing: %v", backends)
	}
	if _, ok := backends["cdp-bad"]; ok {
		t.Fatal("a provider with a malformed CDP key was rendered")
	}
	var got x402v1.SettlementProvider
	w.c.Get(context.Background(), types.NamespacedName{Name: "cdp-bad"}, &got)
	c := meta.FindStatusCondition(got.Status.Conditions, x402v1.ConditionAccepted)
	if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "cdp key") {
		t.Fatalf("malformed key condition = %+v", c)
	}
	if strings.Contains(c.Message, "bm9wZQ") {
		t.Fatal("the condition message leaks the key")
	}
}

func TestRejections(t *testing.T) {
	invalid := policy("prod", "invalid", "search", t0)
	invalid.Spec.Accepts[0].Network = "dogechain"
	orphan := policy("prod", "orphan", "does-not-exist", t0)
	noProvider := policy("prod", "no-provider", "search", t0)
	noProvider.Spec.Settlement = &x402v1.Settlement{ProviderRef: &x402v1.ProviderRef{Name: "nope"}}
	tooTight := policy("prod", "too-tight", "search", t0)
	tooTight.Spec.Settlement = &x402v1.Settlement{MaxUnsettledPerPayer: "0.001"} // below the price

	w := newWorld(t, append(base(), invalid, orphan, noProvider, tooTight)...)
	w.reconcile()

	w.accepted("prod", "invalid", false, "Invalid")
	w.accepted("prod", "orphan", false, "TargetNotFound")
	w.accepted("prod", "no-provider", false, "ProviderNotFound")
	w.accepted("prod", "too-tight", false, "Invalid")
	if n := w.table().Len(); n != 0 {
		t.Fatalf("%d rejected policies reached the price table", n)
	}
	// A rejected policy's route is refused, not served free: the filter
	// stays attached and the table lists the route.
	if !w.table().Refused("httproute/prod/search/rule/0/match/0") {
		t.Fatal("route of a rejected policy is not refused")
	}
	if w.extensionPolicy("prod", "x402-invalid") == nil {
		t.Fatal("rejected policy's route lost the filter")
	}
	if w.table().Refused("httproute/prod/searching/rule/0/match/0") {
		t.Fatal("refusal reaches a route that only shares a name prefix")
	}
	// Fixing it prices the route and lifts the refusal.
	fixed := policy("prod", "invalid", "search", t0)
	cur := &x402v1.PaymentPolicy{}
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "invalid"}, cur); err != nil {
		t.Fatal(err)
	}
	cur.Spec = fixed.Spec
	for _, n := range []string{"no-provider", "too-tight", "orphan"} {
		o := &x402v1.PaymentPolicy{}
		w.c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: n}, o)
		w.c.Delete(context.Background(), o)
	}
	if err := w.c.Update(context.Background(), cur); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if w.table().Refused("httproute/prod/search/rule/0/match/0") || w.table().Match("h", "/", "httproute/prod/search/rule/0/match/0") == nil {
		t.Fatal("fixed policy: route still refused or not priced")
	}
}

// A policy whose target is not an HTTPRoute never refuses an HTTPRoute that
// happens to share its name.
func TestRejectedWrongKindRefusesNothing(t *testing.T) {
	p := policy("prod", "wrong-kind", "search", t0)
	p.Spec.TargetRef.Kind = "Service"
	w := newWorld(t, append(base(), p)...)
	w.reconcile()
	w.accepted("prod", "wrong-kind", false, "Invalid")
	if w.table().Refused("httproute/prod/search/rule/0/match/0") || w.extensionPolicy("prod", "x402-wrong-kind") != nil {
		t.Fatal("a non-HTTPRoute policy refused an HTTPRoute")
	}
}

func TestOldestPolicyWinsARoute(t *testing.T) {
	first := policy("prod", "zz-first", "search", t0)
	second := policy("prod", "aa-second", "search", t0.Add(time.Minute))
	second.Spec.Price.Amount = "5.00"
	second.Spec.Settlement = &x402v1.Settlement{MaxUnsettledPerPayer: "10"}
	w := newWorld(t, append(base(), first, second)...)
	w.reconcile()

	w.accepted("prod", "zz-first", true, "Accepted")
	w.accepted("prod", "aa-second", false, "Conflicted")
	if w.table().Refused("httproute/prod/search/rule/0/match/0") {
		t.Fatal("a conflicting policy refused a route another policy prices")
	}
	if o := w.table().Match("h", "/", "httproute/prod/search/rule/0/match/0").Offers[0]; o.Wire.Amount != "10000" {
		t.Fatalf("the newer policy repriced the route: %s", o.Wire.Amount)
	}
}

func TestDeletingPolicyFreesTheRoute(t *testing.T) {
	p := policy("prod", "search-price", "search", t0)
	w := newWorld(t, append(base(), p)...)
	w.reconcile()
	if w.table().Len() != 1 || w.extensionPolicy("prod", "x402-search-price") == nil {
		t.Fatal("setup: policy not programmed")
	}

	if err := w.c.Delete(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if n := w.table().Len(); n != 0 {
		t.Fatalf("price table still has %d routes", n)
	}
	// The fake client has no garbage collector; the controller prunes too.
	if w.extensionPolicy("prod", "x402-search-price") != nil {
		t.Fatal("EnvoyExtensionPolicy outlived its PaymentPolicy")
	}
	grant := &unstructured.Unstructured{}
	grant.SetGroupVersionKind(referenceGrantGVK)
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-filter-from-prod"}, grant); err == nil {
		t.Fatal("ReferenceGrant outlived the last policy in its namespace")
	}
}

// The documented example must be accepted by the same validation users hit.
func TestExampleManifestIsValid(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/example/k8s/payment-policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	docs := strings.Split(string(raw), "\n---\n")
	var sp x402v1.SettlementProvider
	var p x402v1.PaymentPolicy
	if err := yaml.UnmarshalStrict([]byte(docs[0]), &sp); err != nil {
		t.Fatal(err)
	}
	if err := yaml.UnmarshalStrict([]byte(docs[1]), &p); err != nil {
		t.Fatal(err)
	}
	w := newWorld(t, &sp, &p, httpRoute(p.Namespace, p.Spec.TargetRef.Name))
	w.reconcile()
	w.accepted(p.Namespace, p.Name, true, "Accepted")
	if w.table().Match("h", "/", "httproute/prod/search/rule/0/match/0") == nil {
		t.Fatal("example policy did not price its route")
	}
}

func TestSyncPolicyRaisesMessageTimeout(t *testing.T) {
	p := policy("prod", "reports", "search", t0)
	p.Spec.Settlement = &x402v1.Settlement{Mode: "sync"}
	w := newWorld(t, append(base(), p)...)
	w.reconcile()
	w.accepted("prod", "reports", true, "Accepted")

	if r := w.table().Match("h", "/", "httproute/prod/search/rule/0/match/0"); !r.Sync || r.SyncTimeout != pricing.DefaultSyncTimeout {
		t.Fatalf("route is not sync: %+v", r)
	}
	extProc, _, _ := unstructured.NestedSlice(w.extensionPolicy("prod", "x402-reports").Object, "spec", "extProc")
	if got := extProc[0].(map[string]any)["messageTimeout"]; got != "12s" {
		t.Fatalf("messageTimeout = %v; Envoy would cut off the settlement wait", got)
	}
}

func attached(u *unstructured.Unstructured, section string) *unstructured.Unstructured {
	u.Object["spec"] = map[string]any{"parentRefs": []any{map[string]any{"name": "public", "namespace": "edge", "sectionName": section}}}
	return u
}

func listenerPolicy(name string, failOpen bool, sections ...string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(extensionGVK)
	u.SetNamespace("edge")
	u.SetName(name)
	var targets []any
	for _, s := range sections {
		targets = append(targets, map[string]any{"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": "public", "sectionName": s})
	}
	u.Object["spec"] = map[string]any{"targetRefs": targets, "extProc": []any{map[string]any{"failOpen": failOpen}}}
	return u
}

// With NoRoutePolicies the routes are priced and refused as usual, but a
// route on a listener with its own fail-closed policy gets no per-route
// EnvoyExtensionPolicy or ReferenceGrant (those written before are removed).
// A route on a listener without one (none, or one failing open) keeps its
// own: it is never left unchecked.
func TestNoRoutePolicies(t *testing.T) {
	p := policy("prod", "search-price", "search", t0)
	bad := policy("prod", "broken-price", "broken", t0.Add(time.Second))
	bad.Spec.Settlement = &x402v1.Settlement{ProviderRef: &x402v1.ProviderRef{Name: "missing"}}
	demo := policy("prod", "demo-price", "demo", t0.Add(2*time.Second))
	shop := policy("prod", "shop-price", "shop", t0.Add(3*time.Second))
	objs := []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: systemNS, Name: "fac-key"}, Data: map[string][]byte{"token": []byte("s3cret\n")}},
		provider("default"),
		attached(httpRoute("prod", "search"), "api"), attached(httpRoute("prod", "broken"), "api"),
		attached(httpRoute("prod", "demo"), "demo"), attached(httpRoute("prod", "shop"), "shop"),
		listenerPolicy("api-fail-closed", false, "api", "aws"),
		listenerPolicy("shop-open", true, "shop"),
		p, bad, demo, shop,
	}
	w := newWorld(t, objs...)
	w.reconcile()
	for _, n := range []string{"x402-search-price", "x402-broken-price", "x402-demo-price", "x402-shop-price"} {
		if w.extensionPolicy("prod", n) == nil {
			t.Fatalf("setup: %s not written", n)
		}
	}

	w.r.NoRoutePolicies = true
	w.reconcile()
	w.reconcile() // idempotent
	if w.extensionPolicy("prod", "x402-search-price") != nil || w.extensionPolicy("prod", "x402-broken-price") != nil {
		t.Fatal("per-route EnvoyExtensionPolicy kept on a covered listener")
	}
	if w.extensionPolicy("prod", "x402-demo-price") == nil {
		t.Fatal("route on a listener without a policy left unchecked")
	}
	if w.extensionPolicy("prod", "x402-shop-price") == nil {
		t.Fatal("route on a listener whose policy fails open left unchecked")
	}
	grant := &unstructured.Unstructured{}
	grant.SetGroupVersionKind(referenceGrantGVK)
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-filter-from-prod"}, grant); err != nil {
		t.Fatal("ReferenceGrant removed while a route policy still needs it")
	}
	table := w.table()
	if r := table.Match("h", "/", "httproute/prod/search/rule/0/match/0"); r == nil || r.Name != "prod/search-price" {
		t.Fatalf("route not priced: %+v", r)
	}
	if !table.Refused("httproute/prod/broken/rule/0/match/0") {
		t.Fatal("the rejected policy's route is not refused")
	}
	if c := w.condition("prod", "search-price", x402v1.ConditionProgrammed); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "listener-wide") {
		t.Fatalf("Programmed = %+v", c)
	}
	if c := w.condition("prod", "demo-price", x402v1.ConditionProgrammed); c == nil || !strings.Contains(c.Message, "no fail-closed") {
		t.Fatalf("demo Programmed = %+v", c)
	}

	// A price applied before its route: no route policy for it (the route
	// arrives under the listener's filter), and none once it is there.
	early := policy("prod", "early-price", "early", t0.Add(4*time.Second))
	if err := w.c.Create(context.Background(), early); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if w.extensionPolicy("prod", "x402-early-price") != nil {
		t.Fatal("route policy written for a route that does not exist")
	}
	if !w.table().Refused("httproute/prod/early/rule/0/match/0") {
		t.Fatal("the missing route is not refused")
	}
	if err := w.c.Create(context.Background(), attached(httpRoute("prod", "early"), "api")); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if w.extensionPolicy("prod", "x402-early-price") != nil {
		t.Fatal("route policy written when the route arrived on a covered listener")
	}
	if r := w.table().Match("h", "/", "httproute/prod/early/rule/0/match/0"); r == nil {
		t.Fatal("the arrived route is not priced")
	}

	// The listener's policy deleted: its routes get their own at once.
	if err := w.c.Delete(context.Background(), listenerPolicy("api-fail-closed", false, "api", "aws")); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if w.extensionPolicy("prod", "x402-search-price") == nil || w.extensionPolicy("prod", "x402-early-price") == nil {
		t.Fatal("routes left unchecked after their listener's policy was deleted")
	}
	if err := w.c.Create(context.Background(), listenerPolicy("api-fail-closed", false, "api", "aws")); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if w.extensionPolicy("prod", "x402-search-price") != nil {
		t.Fatal("route policy kept after the listener's policy came back")
	}

	// All routes covered: no route policy and no grant left.
	if err := w.c.Delete(context.Background(), demo); err != nil {
		t.Fatal(err)
	}
	if err := w.c.Delete(context.Background(), shop); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-filter-from-prod"}, grant); err == nil {
		t.Fatal("ReferenceGrant kept with no route policy")
	}
}

// The price table has a byte budget. Policies are admitted oldest first
// while they fit: the one that does not is refused alone (TableFull, its
// route answers 503), instead of the table becoming unwritable for every
// policy (staging, 2026-12-19). Room made later admits it.
func TestTableBudget(t *testing.T) {
	objs := append(base(), httpRoute("prod", "b"), httpRoute("prod", "c"),
		policy("prod", "a", "search", t0), policy("prod", "b", "b", t0.Add(time.Minute)), policy("prod", "c", "c", t0.Add(2*time.Minute)))
	w := newWorld(t, objs...)
	w.reconcile()
	for _, n := range []string{"a", "b", "c"} {
		w.accepted("prod", n, true, "Accepted")
	}
	var cm corev1.ConfigMap
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: systemNS, Name: "x402-routes"}, &cm); err != nil {
		t.Fatal(err)
	}
	var cfg pricing.Config
	if err := yaml.Unmarshal([]byte(cm.Data[RoutesKey]), &cfg); err != nil || len(cfg.Routes) != 3 {
		t.Fatalf("table: %v %d", err, len(cfg.Routes))
	}
	size := routeBytes(cfg.Routes[0])

	w.r.TableBytes = 2*size + size/2
	w.reconcile()
	w.accepted("prod", "a", true, "Accepted")
	w.accepted("prod", "b", true, "Accepted")
	w.accepted("prod", "c", false, "TableFull")
	if p := w.condition("prod", "c", x402v1.ConditionProgrammed); p == nil || p.Status != metav1.ConditionFalse {
		t.Fatalf("c Programmed: %+v", p)
	}
	table := w.table()
	if !table.Refused("httproute/prod/c/rule/0/match/0") {
		t.Fatal("the route that did not fit is not refused: it would be served free")
	}
	if table.Refused("httproute/prod/b/rule/0/match/0") || table.Match("h", "/", "httproute/prod/b/rule/0/match/0") == nil {
		t.Fatal("a route that fits lost its price")
	}

	// The oldest policy goes: c fits now.
	var a x402v1.PaymentPolicy
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a"}, &a); err != nil {
		t.Fatal(err)
	}
	if err := w.c.Delete(context.Background(), &a); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	w.accepted("prod", "c", true, "Accepted")
	if w.table().Refused("httproute/prod/c/rule/0/match/0") {
		t.Fatal("still refused after room was made")
	}
}

// A status write that fails (a conflict with the console's own update) is
// retried by the next reconcile; it no longer stops the price table or the
// other policies' statuses (review 2026-12-19).
func TestStatusConflictBlocksNothing(t *testing.T) {
	scheme := runtime.NewScheme()
	clientgoscheme.AddToScheme(scheme)
	x402v1.AddToScheme(scheme)
	objs := append(base(), httpRoute("prod", "b"), policy("prod", "a", "search", t0), policy("prod", "b", "b", t0.Add(time.Minute)))
	failing := true
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&x402v1.PaymentPolicy{}, &x402v1.SettlementProvider{}).
		WithInterceptorFuncs(interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
			if p, ok := o.(*x402v1.PaymentPolicy); ok && p.Name == "a" && failing {
				return apierrors.NewConflict(schema.GroupResource{Group: "apivend.io", Resource: "paymentpolicies"}, "a", errors.New("the object has been modified"))
			}
			return cl.SubResource(sub).Update(ctx, o, opts...)
		}}).Build()
	w := &world{t: t, c: c, r: &Reconciler{Client: c, Namespace: systemNS, RoutesConfigMap: "x402-routes",
		ProvidersSecret: "x402-providers", FilterService: "x402-filter", FilterPort: 9002}}
	// A conflict is retried in a moment, quietly: not an error (review
	// 2026-12-20: they tripped the "price table not updating" alert).
	if res, err := w.r.Reconcile(context.Background(), syncRequest); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("conflict: want a quiet retry, got %v %+v", err, res)
	}
	table := w.table()
	for _, r := range []string{"search", "b"} {
		if table.Match("h", "/", "httproute/prod/"+r+"/rule/0/match/0") == nil {
			t.Fatalf("%s not priced after another policy's status conflict", r)
		}
	}
	w.accepted("prod", "b", true, "Accepted")
	failing = false
	w.reconcile()
	w.accepted("prod", "a", true, "Accepted")
}

// A policy whose EnvoyExtensionPolicy name (x402-<name>) would be invalid is
// rejected alone; it used to fail every reconcile at that create.
func TestPolicyNameTooLongForItsExtensionPolicy(t *testing.T) {
	long := strings.Repeat("a", 250)
	w := newWorld(t, append(base(), httpRoute("prod", "b"), policy("prod", long, "b", t0), policy("prod", "ok", "search", t0.Add(time.Minute)))...)
	w.reconcile()
	w.accepted("prod", long, true, "Accepted")
	w.accepted("prod", "ok", true, "Accepted")
	p := &x402v1.PaymentPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: long}}
	n := extensionPolicyName(p)
	if errs := validation.IsDNS1123Subdomain(n); len(errs) > 0 {
		t.Fatalf("%s: %v", n, errs)
	}
	if w.extensionPolicy("prod", n) == nil {
		t.Fatal("no EnvoyExtensionPolicy under its shortened name")
	}
	if w.table().Refused("httproute/prod/b/rule/0/match/0") {
		t.Fatal("its route is refused")
	}
	// Shortened where a label ends, the name stays valid; a short name is
	// unchanged.
	for _, name := range []string{strings.Repeat("a", 238) + ".-b" + strings.Repeat("c", 20), strings.Repeat("ab.", 84)} {
		if errs := validation.IsDNS1123Subdomain(extensionPolicyName(&x402v1.PaymentPolicy{ObjectMeta: metav1.ObjectMeta{Name: name}})); len(errs) > 0 {
			t.Fatalf("%q: %v", name, errs)
		}
	}
	if got := extensionPolicyName(&x402v1.PaymentPolicy{ObjectMeta: metav1.ObjectMeta{Name: "search"}}); got != "x402-search" {
		t.Fatal(got)
	}
}

// edit changes a policy's spec the way an apply does: a new generation.
func (w *world) edit(ns, name string, f func(*x402v1.PaymentPolicy)) {
	w.t.Helper()
	var p x402v1.PaymentPolicy
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &p); err != nil {
		w.t.Fatal(err)
	}
	f(&p)
	p.Generation++
	if err := w.c.Update(context.Background(), &p); err != nil {
		w.t.Fatal(err)
	}
}

// A seller who grows a live route takes only the room left: the policies
// already serving keep their place, whatever their age (review 2026-12-20:
// oldest first alone let an older policy that grew push newer ones out).
func TestTableBudgetServingKeepTheirPlace(t *testing.T) {
	w := newWorld(t, append(base(), httpRoute("prod", "b"), httpRoute("prod", "c"),
		policy("prod", "a", "search", t0), policy("prod", "b", "b", t0.Add(time.Minute)))...)
	w.reconcile()
	size := routeBytes(RouteConfigFor(policy("prod", "a", "search", t0)))
	w.r.TableBytes = 2*size + size/2
	w.reconcile()
	w.accepted("prod", "a", true, "Accepted")
	w.accepted("prod", "b", true, "Accepted")

	// a grows past the room left: a alone is refused, b keeps serving.
	w.edit("prod", "a", func(p *x402v1.PaymentPolicy) { p.Spec.Description = strings.Repeat("x", size) })
	w.reconcile()
	w.accepted("prod", "a", false, "TableFull")
	w.accepted("prod", "b", true, "Accepted")
	if table := w.table(); table.Refused("httproute/prod/b/rule/0/match/0") || !table.Refused("httproute/prod/search/rule/0/match/0") {
		t.Fatal("the grown route should be refused, not the one already serving")
	}

	// a shrinks back: it fits again. Then c, older than b, waits for room
	// while b serves.
	w.edit("prod", "a", func(p *x402v1.PaymentPolicy) { p.Spec.Description = "" })
	w.reconcile()
	w.accepted("prod", "a", true, "Accepted")
	c := policy("prod", "c", "c", t0.Add(-time.Hour))
	if err := w.c.Create(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	w.accepted("prod", "c", false, "TableFull")
	w.accepted("prod", "b", true, "Accepted")

	// An edit that does not grow b gets b its own room back before c.
	w.edit("prod", "b", func(p *x402v1.PaymentPolicy) { p.Spec.Price.Amount = "0.02" })
	w.reconcile()
	w.accepted("prod", "b", true, "Accepted")
	w.accepted("prod", "c", false, "TableFull")
	if rt := w.table().Match("h", "/", "httproute/prod/b/rule/0/match/0"); rt == nil {
		t.Fatal("b lost its price")
	}
}

const tablesNS = "x402-tables"

func (w *world) configMap(ns, name string) (*corev1.ConfigMap, bool) {
	var cm corev1.ConfigMap
	if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &cm); err != nil {
		return nil, false
	}
	return &cm, true
}

// mergedFromShards is what a filter reading the shards would serve.
func (w *world) mergedFromShards() (*pricing.Table, []pricing.ShardStatus) {
	w.t.Helper()
	cm, ok := w.configMap(tablesNS, pricing.IndexName)
	if !ok {
		w.t.Fatal("no shard index")
	}
	idx, err := pricing.ParseIndex([]byte(cm.Data[pricing.IndexKey]))
	if err != nil {
		w.t.Fatal(err)
	}
	cur := map[string][]byte{}
	for _, s := range idx.Shards {
		if sc, ok := w.configMap(tablesNS, pricing.ShardName(s.Namespace)); ok {
			cur[s.Namespace] = []byte(sc.Data[pricing.ShardKey])
		}
	}
	cfg, st := pricing.MergeShards(idx, cur, map[string]pricing.GoodShard{})
	t, err := pricing.Build(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	return t, st
}

// The shards and their index make up exactly the whole table, one shard
// per namespace, and follow it as policies come and go.
func TestShards(t *testing.T) {
	w := newWorld(t, append(base(), httpRoute("prod", "b"), httpRoute("t-a", "x"), httpRoute("t-a", "y"),
		policy("prod", "a", "search", t0), policy("t-a", "x", "x", t0.Add(time.Minute)),
		policy("t-a", "y", "y", t0.Add(2*time.Minute)), policy("prod", "b", "b", t0.Add(3*time.Minute)))...)
	w.r.TablesNamespace = tablesNS
	w.reconcile()
	whole := w.table()
	merged, st := w.mergedFromShards()
	if len(st) != 2 || merged.Len() != whole.Len() || whole.Len() != 4 {
		t.Fatalf("shards %+v: %d routes, whole %d", st, merged.Len(), whole.Len())
	}
	for _, s := range st {
		if s.State != "current" {
			t.Fatalf("%+v", s)
		}
	}
	for _, name := range []string{"prod/a", "prod/b", "t-a/x", "t-a/y"} {
		if merged.Route(name) == nil {
			t.Fatalf("%s missing from the shards", name)
		}
	}

	// A refused route is refused in its namespace's shard too.
	w.r.TableBytes = routeBytes(RouteConfigFor(policy("prod", "a", "search", t0))) * 3
	w.reconcile()
	merged, _ = w.mergedFromShards()
	if !w.table().Refused("httproute/prod/b/rule/0") || !merged.Refused("httproute/prod/b/rule/0") || merged.Route("prod/b") != nil {
		t.Fatal("refusal not in the shards")
	}
	w.r.TableBytes = 0

	// A shard deleted behind the controller's back comes back.
	sc, _ := w.configMap(tablesNS, pricing.ShardName("t-a"))
	if err := w.c.Delete(context.Background(), sc); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if _, ok := w.configMap(tablesNS, pricing.ShardName("t-a")); !ok {
		t.Fatal("deleted shard not rewritten")
	}

	// A namespace without policies loses its shard, and the index its entry.
	for _, n := range []string{"x", "y"} {
		var p x402v1.PaymentPolicy
		if err := w.c.Get(context.Background(), types.NamespacedName{Namespace: "t-a", Name: n}, &p); err != nil {
			t.Fatal(err)
		}
		if err := w.c.Delete(context.Background(), &p); err != nil {
			t.Fatal(err)
		}
	}
	w.reconcile()
	if _, ok := w.configMap(tablesNS, pricing.ShardName("t-a")); ok {
		t.Fatal("shard of a namespace without policies kept")
	}
	if _, st := w.mergedFromShards(); len(st) != 1 || st[0].Namespace != "prod" {
		t.Fatalf("index: %+v", st)
	}
	// The whole table is still written, alone in its object (release A).
	if cm, _ := w.configMap(systemNS, "x402-routes"); cm.Data[RoutesKey] == "" || len(cm.Data) != 1 {
		t.Fatalf("whole table: %v", cm.Data)
	}

	// Pruning touches only labelled shards: another object in the tables
	// namespace, even one the controller manages, stays.
	other := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: tablesNS, Name: "not-a-shard", Labels: map[string]string{managedByLabel: managedByValue}}}
	if err := w.c.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	if _, ok := w.configMap(tablesNS, "not-a-shard"); !ok {
		t.Fatal("pruned an object that is not a shard")
	}
	if _, ok := w.configMap(tablesNS, pricing.IndexName); !ok {
		t.Fatal("pruned the index")
	}
}

// Without -tables-namespace nothing changes: no index, no shards.
func TestNoShardsByDefault(t *testing.T) {
	w := newWorld(t, append(base(), policy("prod", "a", "search", t0))...)
	w.reconcile()
	cm, _ := w.configMap(systemNS, "x402-routes")
	if _, ok := w.configMap(tablesNS, pricing.IndexName); ok || len(cm.Data) != 1 {
		t.Fatalf("data keys: %v", cm.Data)
	}
}

// Shards only (release B): the shards price every route, and the whole
// table holds a refusal for each priced route, so that an older reader
// refuses them (503) instead of serving them free. Budgets are per shard.
func TestShardsOnly(t *testing.T) {
	w := newWorld(t, append(base(), httpRoute("prod", "b"), httpRoute("t-a", "x"),
		policy("prod", "a", "search", t0), policy("t-a", "x", "x", t0.Add(time.Minute)), policy("prod", "b", "b", t0.Add(2*time.Minute)))...)
	w.r.TablesNamespace, w.r.ShardsOnly = tablesNS, true
	size := routeBytes(RouteConfigFor(policy("prod", "a", "search", t0)))
	// Two routes of prod fit, t-a has its own room: with one budget for
	// the whole table, the third route would not fit.
	w.r.TableBytes = 2*size + size/2
	w.reconcile()
	for _, n := range [][2]string{{"prod", "a"}, {"prod", "b"}, {"t-a", "x"}} {
		w.accepted(n[0], n[1], true, "Accepted")
	}
	merged, _ := w.mergedFromShards()
	if merged.Len() != 3 {
		t.Fatalf("shards price %d routes", merged.Len())
	}
	whole := w.table() // what an older filter reads
	if whole.Len() != 0 {
		t.Fatalf("whole table still prices %d routes", whole.Len())
	}
	for _, r := range []string{"httproute/prod/search/rule/0", "httproute/prod/b/rule/0", "httproute/t-a/x/rule/0"} {
		if !whole.Refused(r) {
			t.Fatalf("%s not refused in the whole table: an older reader would serve it free", r)
		}
	}
	if cm, _ := w.configMap(tablesNS, pricing.IndexName); cm.Data[pricing.WholeKey] != "off" {
		t.Fatalf("index: %v", cm.Data)
	}
	// Per shard: a third route of prod no longer fits prod's shard.
	if err := w.c.Create(context.Background(), httpRoute("prod", "c")); err != nil {
		t.Fatal(err)
	}
	if err := w.c.Create(context.Background(), policy("prod", "c", "c", t0.Add(3*time.Minute))); err != nil {
		t.Fatal(err)
	}
	w.reconcile()
	w.accepted("prod", "c", false, "TableFull")
	if merged, _ := w.mergedFromShards(); !merged.Refused("httproute/prod/c/rule/0") {
		t.Fatal("the route over the shard's budget is not refused")
	}
}

// MaxRoutes caps the routes admitted in all; the rest are refused.
func TestMaxRoutes(t *testing.T) {
	w := newWorld(t, append(base(), httpRoute("prod", "b"), httpRoute("prod", "c"),
		policy("prod", "a", "search", t0), policy("prod", "b", "b", t0.Add(time.Minute)), policy("prod", "c", "c", t0.Add(2*time.Minute)))...)
	w.r.MaxRoutes = 2
	w.reconcile()
	w.accepted("prod", "a", true, "Accepted")
	w.accepted("prod", "b", true, "Accepted")
	w.accepted("prod", "c", false, "TableFull")
	if !w.table().Refused("httproute/prod/c/rule/0") {
		t.Fatal("the route over the cap is not refused")
	}
}

func TestOnlyConflicts(t *testing.T) {
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "paymentpolicies"}, "a", errors.New("modified"))
	if !onlyConflicts(errors.Join(nil, errors.Join(conflict, nil), fmt.Errorf("shard t-a: %w", conflict))) {
		t.Fatal("conflicts only")
	}
	if onlyConflicts(errors.Join(conflict, errors.New("refused"))) {
		t.Fatal("a real error hidden behind a conflict")
	}
}

// A shard that cannot be written leaves its own policies not Programmed (the
// console then keeps their routes closed); other namespaces carry on.
func TestShardNotWrittenNotProgrammed(t *testing.T) {
	scheme := runtime.NewScheme()
	clientgoscheme.AddToScheme(scheme)
	x402v1.AddToScheme(scheme)
	objs := append(base(), httpRoute("t-a", "x"), policy("prod", "a", "search", t0), policy("t-a", "x", "x", t0.Add(time.Minute)))
	refuse := func(o client.Object) error {
		if o.GetNamespace() == tablesNS && o.GetName() == pricing.ShardName("t-a") {
			return errors.New("refused by the API server")
		}
		return nil
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&x402v1.PaymentPolicy{}, &x402v1.SettlementProvider{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				if err := refuse(o); err != nil {
					return err
				}
				return cl.Create(ctx, o, opts...)
			},
			Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
				if err := refuse(o); err != nil {
					return err
				}
				return cl.Update(ctx, o, opts...)
			}}).Build()
	w := &world{t: t, c: c, r: &Reconciler{Client: c, Namespace: systemNS, RoutesConfigMap: "x402-routes",
		ProvidersSecret: "x402-providers", FilterService: "x402-filter", FilterPort: 9002,
		TablesNamespace: tablesNS, ShardsOnly: true, MaxRoutes: 100}}
	if _, err := w.r.Reconcile(context.Background(), syncRequest); err == nil {
		t.Fatal("the failed shard write was not reported")
	}
	if p := w.condition("t-a", "x", x402v1.ConditionProgrammed); p == nil || p.Status != metav1.ConditionFalse || p.Reason != "ShardNotWritten" {
		t.Fatalf("t-a/x Programmed: %+v", p)
	}
	if p := w.condition("prod", "a", x402v1.ConditionProgrammed); p == nil || p.Status != metav1.ConditionTrue {
		t.Fatalf("prod/a Programmed: %+v", p)
	}
}
