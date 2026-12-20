package pricing

import (
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// shardRoute prices Envoy route httproute/<ns>/<name>/.
func shardRoute(ns, name string) RouteConfig {
	rc := route(ns+"/"+name, "")
	rc.Match = MatchConfig{EnvoyRoutePrefix: "httproute/" + ns + "/" + name + "/"}
	return rc
}

func shardBytes(t *testing.T, cfg Config) []byte {
	t.Helper()
	b, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func index(shards map[string][]byte) Index {
	idx := Index{}
	for ns, raw := range shards {
		idx.Shards = append(idx.Shards, ShardRef{Namespace: ns, SHA256: ShardHash(raw)})
	}
	return idx
}

func stateOf(st []ShardStatus, ns string) string {
	for _, s := range st {
		if s.Namespace == ns {
			return s.State
		}
	}
	return ""
}

func TestMergeShards(t *testing.T) {
	a := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-a", "p1"), shardRoute("t-a", "p2")}})
	b := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-b", "p1")}, Refuse: []string{"httproute/t-b/full/"}})
	cur := map[string][]byte{"t-a": a, "t-b": b}
	idx := index(cur)
	good := map[string]GoodShard{}
	cfg, st := MergeShards(idx, cur, good)
	table, err := Build(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if table.Len() != 3 || !table.Refused("httproute/t-b/full/rule/0") || table.Match("h", "/", "httproute/t-a/p2/rule/0") == nil {
		t.Fatalf("merged: %d routes", table.Len())
	}
	if stateOf(st, "t-a") != "current" || stateOf(st, "t-b") != "current" || len(good) != 2 {
		t.Fatalf("status %+v", st)
	}
}

// One bad shard never blocks the rest (owner, 2026-12-20): it keeps its last
// good version, or its namespace alone is refused, never served free.
func TestMergeShardsBadShardIsolated(t *testing.T) {
	a := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-a", "p1")}})
	b := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-b", "p1")}})
	good := map[string]GoodShard{}

	cases := map[string][]byte{
		"corrupt":          []byte("routes: [ {"),
		"invalid route":    shardBytes(t, Config{Routes: []RouteConfig{func() RouteConfig { r := shardRoute("t-b", "p1"); r.Accepts[0].PayTo = "0xYourAddress"; return r }()}}),
		"another's route":  shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-a", "p9")}}),
		"another's refuse": shardBytes(t, Config{Refuse: []string{"httproute/t-a/p1/"}}),
		"path-only route":  shardBytes(t, Config{Routes: []RouteConfig{func() RouteConfig { r := route("t-b/p1", "/v1"); return r }()}}),
		"namespace-wide": shardBytes(t, Config{Routes: []RouteConfig{func() RouteConfig {
			r := shardRoute("t-b", "p1")
			r.Match.EnvoyRoutePrefix = "httproute/t-b/"
			return r
		}()}}),
		"refuses a namespace": shardBytes(t, Config{RefuseNamespaces: []string{"t-a"}}),
	}
	for name, bad := range cases {
		cur := map[string][]byte{"t-a": a, "t-b": bad}
		idx := index(cur)
		cfg, st := MergeShards(idx, cur, map[string]GoodShard{})
		table, err := Build(cfg)
		if err != nil {
			t.Fatalf("%s: merged table invalid: %v", name, err)
		}
		if stateOf(st, "t-b") != "refused" || !table.Refused("httproute/t-b/p1/rule/0") || table.Match("h", "/v1", "httproute/t-b/p1/rule/0") != nil {
			t.Fatalf("%s: t-b not refused: %+v", name, st)
		}
		if stateOf(st, "t-a") != "current" || table.Match("h", "/", "httproute/t-a/p1/rule/0") == nil || table.Refused("httproute/t-a/p1/rule/0") {
			t.Fatalf("%s: t-a affected: %+v", name, st)
		}
	}

	// With a last good version, a bad or missing shard keeps it.
	cur := map[string][]byte{"t-a": a, "t-b": b}
	MergeShards(index(cur), cur, good)
	broken := map[string][]byte{"t-a": a, "t-b": []byte("{{")}
	cfg, st := MergeShards(index(broken), broken, good)
	table, _ := Build(cfg)
	if stateOf(st, "t-b") != "stale" || table.Match("h", "/", "httproute/t-b/p1/rule/0") == nil {
		t.Fatalf("bad shard did not keep its last good version: %+v", st)
	}
	missing := map[string][]byte{"t-a": a}
	cfg, st = MergeShards(index(cur), missing, good)
	table, _ = Build(cfg)
	if stateOf(st, "t-b") != "stale" || table.Match("h", "/", "httproute/t-b/p1/rule/0") == nil {
		t.Fatalf("missing shard did not keep its last good version: %+v", st)
	}
	// The index names a newer version that has not arrived yet: the last
	// good one serves meanwhile.
	newer := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-b", "p1"), shardRoute("t-b", "p2")}})
	idx := index(map[string][]byte{"t-a": a, "t-b": newer})
	cfg, st = MergeShards(idx, cur, good)
	table, _ = Build(cfg)
	if stateOf(st, "t-b") != "stale" || table.Match("h", "/", "httproute/t-b/p1/rule/0") == nil {
		t.Fatalf("in-flight shard: %+v", st)
	}
	// Dropped from the index: forgotten.
	MergeShards(index(map[string][]byte{"t-a": a}), cur, good)
	if _, ok := good["t-b"]; ok {
		t.Fatal("a namespace gone from the index kept its last good shard")
	}
}

func TestRefuseNamespaces(t *testing.T) {
	table, err := Build(Config{RefuseNamespaces: []string{"t-x"}})
	if err != nil {
		t.Fatal(err)
	}
	if !table.Refused("httproute/t-x/any/rule/0") || table.Refused("httproute/t-xy/any/rule/0") || table.Refused("") {
		t.Fatal("namespace refusal")
	}
	for _, bad := range []string{"", "T-X", "a/b", strings.Repeat("a", 64)} {
		if _, err := Build(Config{RefuseNamespaces: []string{bad}}); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestParseIndex(t *testing.T) {
	if _, err := ParseIndex([]byte("shards:\n- namespace: t-a\n  sha256: x\n- namespace: t-a\n  sha256: y\n")); err == nil {
		t.Fatal("duplicate namespace accepted")
	}
	if _, err := ParseIndex([]byte("shards:\n- namespace: ../x\n  sha256: x\n")); err == nil {
		t.Fatal("bad namespace accepted")
	}
	if _, err := ParseIndex([]byte("shards: []\nextra: 1\n")); err == nil {
		t.Fatal("unknown field accepted")
	}
}

// A stale namespace serves only the routes its last good version knows:
// anything priced since is refused, not free (review 2026-12-20).
func TestMergeShardsStaleRefusesNewRoutes(t *testing.T) {
	a := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-a", "p1")}})
	good := map[string]GoodShard{}
	cur := map[string][]byte{"t-a": a}
	MergeShards(index(cur), cur, good)
	newer := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-a", "p1"), shardRoute("t-a", "p2")}})
	cfg, st := MergeShards(index(map[string][]byte{"t-a": newer}), cur, good) // index ahead of the shard
	table, err := Build(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if stateOf(st, "t-a") != "stale" || table.Match("h", "/", "httproute/t-a/p1/rule/0") == nil {
		t.Fatalf("known route: %+v", st)
	}
	if table.Match("h", "/", "httproute/t-a/p2/rule/0") != nil || !table.Refused("httproute/t-a/p2/rule/0") {
		t.Fatal("a route priced since is not refused")
	}
}

// A last good version that no longer builds with the batch terms in force
// refuses its own namespace; the merged table still builds (review
// 2026-12-20: one namespace must never freeze the whole table).
func TestMergeShardsStaleAfterBatchChange(t *testing.T) {
	batch := &BatchConfig{ReceiverAuthorizer: "0x209693Bc6afc0C5328bA36FaF03C514EF312287C", WithdrawDelay: 3600}
	br := shardRoute("t-a", "p1")
	br.Accepts[0].Schemes = []string{"exact", "batch-settlement"}
	a := shardBytes(t, Config{Routes: []RouteConfig{br}})
	b := shardBytes(t, Config{Routes: []RouteConfig{shardRoute("t-b", "p1")}})
	good := map[string]GoodShard{}
	cur := map[string][]byte{"t-a": a, "t-b": b}
	idx := index(cur)
	idx.Batch = batch
	if _, st := MergeShards(idx, cur, good); stateOf(st, "t-a") != "current" {
		t.Fatalf("with batch: %+v", st)
	}
	idx2 := index(map[string][]byte{"t-a": []byte("new version not here yet"), "t-b": b})
	cfg, st := MergeShards(idx2, cur, good) // no batch terms any more; t-a's shard lags
	table, err := Build(cfg)
	if err != nil {
		t.Fatalf("one namespace broke the merged table: %v", err)
	}
	if stateOf(st, "t-a") != "refused" || !table.Refused("httproute/t-a/p1/rule/0") || table.Match("h", "/", "httproute/t-b/p1/rule/0") == nil {
		t.Fatalf("%+v", st)
	}
}
