package tablewatch

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/yaml"

	"apivend.io/apivend/internal/pricing"
)

func sroute(ns, name string) pricing.RouteConfig {
	return pricing.RouteConfig{Name: ns + "/" + name, Match: pricing.MatchConfig{EnvoyRoutePrefix: "httproute/" + ns + "/" + name + "/"},
		Price:   pricing.PriceConfig{Amount: "0.01", Currency: "USD"},
		Accepts: []pricing.AcceptConfig{{Network: "base", Asset: "USDC", PayTo: "0x209693Bc6afc0C5328bA36FaF03C514EF312287C"}}}
}

func ymarshal(t *testing.T, v any) string {
	t.Helper()
	b, err := yaml.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// tables writes what the controller does: the whole table, the shards and
// their index (shard content overridable to simulate damage).
type tablesFixture struct {
	t     *testing.T
	cs    *fake.Clientset
	mu    sync.Mutex
	table *pricing.Table
}

func (f *tablesFixture) write(shards map[string]pricing.Config, damage map[string]string, withIndex bool) {
	ctx := context.Background()
	whole := pricing.Config{}
	idx := pricing.Index{}
	for ns, c := range shards {
		whole.Routes = append(whole.Routes, c.Routes...)
		whole.Refuse = append(whole.Refuse, c.Refuse...)
		raw := ymarshal(f.t, c)
		idx.Shards = append(idx.Shards, pricing.ShardRef{Namespace: ns, SHA256: pricing.ShardHash([]byte(raw))})
		if d, ok := damage[ns]; ok {
			raw = d
		}
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "x402-tables", Name: pricing.ShardName(ns)}, Data: map[string]string{pricing.ShardKey: raw}}
		if _, err := f.cs.CoreV1().ConfigMaps("x402-tables").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			f.cs.CoreV1().ConfigMaps("x402-tables").Create(ctx, cm, metav1.CreateOptions{})
		}
	}
	if withIndex {
		ic := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "x402-tables", Name: pricing.IndexName}, Data: map[string]string{pricing.IndexKey: ymarshal(f.t, idx)}}
		if _, err := f.cs.CoreV1().ConfigMaps("x402-tables").Update(ctx, ic, metav1.UpdateOptions{}); err != nil {
			f.cs.CoreV1().ConfigMaps("x402-tables").Create(ctx, ic, metav1.CreateOptions{})
		}
	} else {
		f.cs.CoreV1().ConfigMaps("x402-tables").Delete(ctx, pricing.IndexName, metav1.DeleteOptions{})
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "x402-system", Name: "x402-routes"}, Data: map[string]string{"routes.yaml": ymarshal(f.t, whole)}}
	if _, err := f.cs.CoreV1().ConfigMaps("x402-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		f.cs.CoreV1().ConfigMaps("x402-system").Create(ctx, cm, metav1.CreateOptions{})
	}
}

func (f *tablesFixture) start(serveShards bool) (*Source, *[2]any) {
	var last [2]any
	var mu sync.Mutex
	st, err := StartWith(context.Background(), f.cs, slog.New(slog.NewTextHandler(io.Discard, nil)),
		"x402-system", "x402-routes", "routes.yaml", "x402-tables", serveShards, func(s map[string]int, d int) {
			mu.Lock()
			last = [2]any{s, d}
			mu.Unlock()
		})
	if err != nil {
		f.t.Fatal(err)
	}
	f.mu.Lock()
	f.table = st.Initial
	f.mu.Unlock()
	st.Follow(func(t *pricing.Table) { f.mu.Lock(); f.table = t; f.mu.Unlock() })
	return st, &last
}

func (f *tablesFixture) eventually(what string, ok func(*pricing.Table) bool) {
	f.t.Helper()
	for i := 0; i < 100; i++ {
		f.mu.Lock()
		t := f.table
		f.mu.Unlock()
		if ok(t) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	f.t.Fatal(what)
}

func (f *tablesFixture) current() *pricing.Table {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.table
}

func priced(t *pricing.Table, ns, name string) bool {
	return t.Match("h", "/", "httproute/"+ns+"/"+name+"/rule/0") != nil
}

func TestShardedTables(t *testing.T) {
	f := &tablesFixture{t: t, cs: fake.NewClientset()}
	shards := map[string]pricing.Config{
		"t-a": {Routes: []pricing.RouteConfig{sroute("t-a", "p1")}},
		"t-b": {Routes: []pricing.RouteConfig{sroute("t-b", "p1")}},
	}
	f.write(shards, nil, true)
	st, _ := f.start(true)
	if _, d := st.Status(); !priced(f.current(), "t-a", "p1") || !priced(f.current(), "t-b", "p1") || d != 0 {
		t.Fatalf("start: differs %d", d)
	}

	// A seller's change reaches the served table through its shard.
	shards["t-b"] = pricing.Config{Routes: []pricing.RouteConfig{sroute("t-b", "p1"), sroute("t-b", "p2")}}
	f.write(shards, nil, true)
	f.eventually("new route not served", func(t *pricing.Table) bool { return priced(t, "t-b", "p2") })

	// A damaged shard keeps its last good version for its known routes; a
	// route priced since in that namespace is refused, never free; the
	// other namespace is untouched.
	shards["t-b"] = pricing.Config{Routes: []pricing.RouteConfig{sroute("t-b", "p1"), sroute("t-b", "p2"), sroute("t-b", "p3")}}
	f.write(shards, map[string]string{"t-b": "routes: [{"}, true)
	f.eventually("damaged shard", func(tb *pricing.Table) bool { return tb.Refused("httproute/t-b/p3/rule/0") })
	if states, _ := st.Status(); !priced(f.current(), "t-b", "p2") || priced(f.current(), "t-b", "p3") || !priced(f.current(), "t-a", "p1") || states["t-b"] != "stale" {
		t.Fatalf("damaged shard: states %v", states)
	}

	// The index removed (a controller writing no shards): the whole table.
	f.write(shards, nil, false)
	f.eventually("whole table after the index went", func(tb *pricing.Table) bool { return priced(tb, "t-b", "p3") && !tb.Refused("httproute/t-b/p3/rule/0") })
}

// A filter starting while a shard is damaged refuses that namespace alone
// (owner, 2026-12-20: one bad shard never blocks production).
func TestShardedTablesStartWithBadShard(t *testing.T) {
	f := &tablesFixture{t: t, cs: fake.NewClientset()}
	shards := map[string]pricing.Config{
		"t-a": {Routes: []pricing.RouteConfig{sroute("t-a", "p1")}},
		"t-b": {Routes: []pricing.RouteConfig{sroute("t-b", "p1")}},
	}
	f.write(shards, map[string]string{"t-b": "not: [yaml"}, true)
	st, _ := f.start(true)
	if tb := f.current(); !priced(tb, "t-a", "p1") || priced(tb, "t-b", "p1") || !tb.Refused("httproute/t-b/p1/rule/0") {
		t.Fatal("bad shard at start: t-a must serve, t-b must be refused")
	}
	if states, d := st.Status(); d == 0 || states["t-b"] != "refused" {
		t.Fatalf("the difference from the whole table is not reported: %d %v", d, states)
	}

	// Serving the whole table, the same damage changes nothing for buyers.
	g := &tablesFixture{t: t, cs: fake.NewClientset()}
	g.write(shards, map[string]string{"t-b": "not: [yaml"}, true)
	g.start(false)
	if !priced(g.current(), "t-b", "p1") {
		t.Fatal("whole-table mode affected by a shard")
	}
}

// Without an index (a controller that writes no shards) the whole table
// serves, whatever -table-source says.
func TestShardedTablesNoIndex(t *testing.T) {
	f := &tablesFixture{t: t, cs: fake.NewClientset()}
	f.write(map[string]pricing.Config{"t-a": {Routes: []pricing.RouteConfig{sroute("t-a", "p1")}}}, nil, false)
	f.start(true)
	if !priced(f.current(), "t-a", "p1") {
		t.Fatal("whole table not served without an index")
	}
}

// A shard refused, or shards differing from the whole table, is logged only
// once it has lasted shardGrace: the watches deliver the controller's
// writes in either order (review 2026-12-20).
func TestShardProblemsLoggedAfterGrace(t *testing.T) {
	var buf bytes.Buffer
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	st := &Source{log: slog.New(slog.NewTextHandler(&buf, nil)), now: func() time.Time { return now },
		states:   map[string]pricing.ShardStatus{"t-a": {Namespace: "t-a", State: "refused", Reason: "shard missing"}},
		badSince: map[string]time.Time{}, badLogged: map[string]string{}, diff: []string{"route t-a/p1"}}
	st.logProblems()
	now = now.Add(20 * time.Second)
	st.logProblems()
	if buf.Len() != 0 {
		t.Fatalf("logged within the grace: %s", buf.String())
	}
	now = now.Add(15 * time.Second)
	st.logProblems()
	st.logProblems()
	out := buf.String()
	if strings.Count(out, "price table shard refused") != 1 || strings.Count(out, "price table shards differ") != 1 {
		t.Fatalf("after the grace, once each: %s", out)
	}
	st.states["t-a"] = pricing.ShardStatus{Namespace: "t-a", State: "current"}
	st.diff = nil
	st.logProblems()
	if !strings.Contains(buf.String(), "current again") || !strings.Contains(buf.String(), "match the whole table again") {
		t.Fatalf("recovery not logged: %s", buf.String())
	}
}

// An event that changes nothing the tables are built from (another object
// in the tables namespace) does not rebuild or swap the served table.
func TestShardedTablesUnchangedInputsKeepTable(t *testing.T) {
	f := &tablesFixture{t: t, cs: fake.NewClientset()}
	f.write(map[string]pricing.Config{"t-a": {Routes: []pricing.RouteConfig{sroute("t-a", "p1")}}}, nil, true)
	f.start(true)
	before := f.current()
	ctx := context.Background()
	f.cs.CoreV1().ConfigMaps("x402-tables").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}, Data: map[string]string{"x": "y"}}, metav1.CreateOptions{})
	time.Sleep(300 * time.Millisecond)
	if f.current() != before {
		t.Fatal("served table swapped although nothing it is built from changed")
	}
}

// Once the controller writes only shards (index "whole: off"), the whole
// table holds only refusals: nothing is compared, and even a reader set to
// serve the whole table serves the shards rather than refusing every route.
func TestWholeTableOff(t *testing.T) {
	f := &tablesFixture{t: t, cs: fake.NewClientset()}
	shards := map[string]pricing.Config{"t-a": {Routes: []pricing.RouteConfig{sroute("t-a", "p1")}}}
	f.write(shards, nil, true)
	ctx := context.Background()
	// The controller in shards-only mode: refusals in the whole table, and
	// the index says so.
	tomb := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "x402-system", Name: "x402-routes"},
		Data: map[string]string{"routes.yaml": ymarshal(t, pricing.Config{Refuse: []string{"httproute/t-a/p1/"}})}}
	f.cs.CoreV1().ConfigMaps("x402-system").Update(ctx, tomb, metav1.UpdateOptions{})
	ic, _ := f.cs.CoreV1().ConfigMaps("x402-tables").Get(ctx, pricing.IndexName, metav1.GetOptions{})
	ic.Data[pricing.WholeKey] = "off"
	f.cs.CoreV1().ConfigMaps("x402-tables").Update(ctx, ic, metav1.UpdateOptions{})

	st, _ := f.start(false) // set to serve the whole table
	if !priced(f.current(), "t-a", "p1") {
		t.Fatal("whole table off: the shards must serve")
	}
	if _, d := st.Status(); d != 0 {
		t.Fatalf("compared against a table of refusals: %d differences", d)
	}
}
