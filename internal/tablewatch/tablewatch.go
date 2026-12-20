// Package tablewatch follows the gateway's price table through the
// Kubernetes API: the whole table the controller writes, and its shards (one
// per namespace, with an index, in a namespace of their own). It serves the
// whole table or the one the shards make up (pricing.MergeShards: a bad shard
// keeps its last good version for its known routes, or refuses its own
// namespace alone), and compares the two while both are written.
package tablewatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"

	"apivend.io/apivend/internal/kubewatch"
	"apivend.io/apivend/internal/pricing"
)

// shardGrace is how long a shard may be refused, or the shards may differ
// from the whole table, before it is logged as a problem: the controller
// writes the shards, the index and the whole table one after the other, and
// the filter sees them through separate watches, in either order.
const shardGrace = 30 * time.Second

// shardWait is how long a filter serving the whole table waits for the
// shards at start.
const shardWait = 10 * time.Second

// Source follows the whole price table and, in their own namespace,
// the shard index and the shards. It serves the whole table, or with
// serveShards the table the shards make up (pricing.MergeShards: a bad
// shard keeps its last good version for its known routes, or refuses its
// own namespace alone). Either way it compares the two, so shards can be
// checked before they serve. Without an index (a controller that writes no
// shards) it serves the whole table.
type Source struct {
	log         *slog.Logger
	source      string
	tablesNS    string
	serveShards bool
	report      func(states map[string]int, differences int)
	now         func() time.Time
	Initial     *pricing.Table

	mu      sync.Mutex
	started bool // the first table is out: later changes update it
	set     func(*pricing.Table)
	serving *pricing.Table

	// what the watches delivered
	whole      string
	wholeOK    bool
	tables     map[string]map[string]string // tables namespace: ConfigMap -> data
	tablesSeen bool

	// inputs of the last tables built (rebuilt only when they change)
	wholeBuilt  string
	mergedBuilt string

	// last good
	wholeTable *pricing.Table
	wholeCfg   *pricing.Config
	index      *pricing.Index
	wholeOff   bool // the controller writes only shards; the whole table is refusals
	merged     *pricing.Table
	mergedCfg  *pricing.Config
	lastGood   map[string]pricing.GoodShard

	// problems, logged once they last shardGrace
	states     map[string]pricing.ShardStatus // namespace -> its last status
	badSince   map[string]time.Time           // namespace -> when it stopped being current
	badLogged  map[string]string              // namespace -> state logged
	diff       []string
	diffSince  time.Time
	diffLogged bool
}

func Start(ctx context.Context, log *slog.Logger, namespace, name, key, tablesNS string, serveShards bool, report func(map[string]int, int)) (*Source, error) {
	if namespace == "" {
		namespace = kubewatch.PodNamespace()
	}
	if namespace == "" {
		return nil, errors.New("-config-configmap needs -config-namespace or POD_NAMESPACE outside a pod")
	}
	if tablesNS == namespace {
		return nil, errors.New("-tables-namespace must be a namespace of its own, not the price table's")
	}
	client, err := kubewatch.Client()
	if err != nil {
		return nil, err
	}
	t, err := StartWith(ctx, client, log, namespace, name, key, tablesNS, serveShards, report)
	if err != nil {
		return nil, err
	}
	go func() {
		tick := time.NewTicker(10 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				t.mu.Lock()
				t.logProblems()
				t.mu.Unlock()
			}
		}
	}()
	return t, nil
}

func StartWith(ctx context.Context, client kubernetes.Interface, log *slog.Logger, namespace, name, key, tablesNS string, serveShards bool, report func(map[string]int, int)) (*Source, error) {
	t := &Source{log: log, source: namespace + "/" + name, tablesNS: tablesNS, serveShards: serveShards, report: report,
		now: time.Now, lastGood: map[string]pricing.GoodShard{}, states: map[string]pricing.ShardStatus{},
		badSince: map[string]time.Time{}, badLogged: map[string]string{}}
	whole := &kubewatch.ConfigMap{Client: client, Namespace: namespace, Name: name, Key: key, OnChange: func(v string, ok bool) {
		t.mu.Lock()
		t.whole, t.wholeOK = v, ok
		started := t.started
		t.mu.Unlock()
		if started {
			t.update()
		}
	}}
	shards := &kubewatch.ConfigMaps{Client: client, Namespace: tablesNS, OnChange: func(d map[string]map[string]string) {
		t.mu.Lock()
		t.tables, t.tablesSeen = d, true
		started := t.started
		t.mu.Unlock()
		if started {
			t.update()
		}
	}}
	log.Info("reading price table and its shards from the Kubernetes API", "configmap", t.source, "shards", tablesNS, "serving", servedName(serveShards))
	if err := whole.Start(ctx); err != nil {
		return nil, err
	}
	if serveShards {
		if err := shards.Start(ctx); err != nil {
			return nil, err
		}
	} else {
		// Serving the whole table, the shards are compared, or serve once
		// the controller writes only them: wait for them a little, never
		// for good (a missing permission must not keep the filter down).
		synced := make(chan struct{})
		go func() {
			if err := shards.Start(ctx); err != nil && ctx.Err() == nil {
				log.Error("watch price table shards; comparing nothing", "namespace", tablesNS, "err", err)
			}
			close(synced)
		}()
		select {
		case <-synced:
		case <-time.After(shardWait):
			log.Warn("price table shards not read yet; starting with the whole table", "namespace", tablesNS)
		}
	}
	// Started first: a change that arrives from here on runs its own update.
	t.mu.Lock()
	t.started = true
	t.mu.Unlock()
	wholeErr := t.update()
	t.mu.Lock()
	t.Initial = t.serving
	t.mu.Unlock()
	if t.Initial == nil {
		if wholeErr != nil {
			return nil, fmt.Errorf("%s: %w", t.source, wholeErr)
		}
		log.Warn("price table ConfigMap does not exist yet; no route is priced until it appears", "configmap", t.source)
		t.Initial = pricing.Empty()
	}
	return t, nil
}

func servedName(shards bool) string {
	if shards {
		return "shards"
	}
	return "whole table"
}

// update recomputes both tables from what the watches delivered and serves
// the chosen one. It returns the whole table's parse error, if any.
func (t *Source) update() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var wholeErr error
	if t.wholeOK && (t.wholeTable == nil || t.whole != t.wholeBuilt) {
		var cfg pricing.Config
		table, err := pricing.Parse([]byte(t.whole))
		if err == nil {
			err = yaml.Unmarshal([]byte(t.whole), &cfg)
		}
		if err != nil {
			wholeErr = err
			t.log.Error("reload price table; keeping current", "configmap", t.source, "err", err)
		} else {
			t.wholeTable, t.wholeCfg, t.wholeBuilt = table, &cfg, t.whole
		}
	}
	if t.tablesSeen {
		raw, ok := t.tables[pricing.IndexName][pricing.IndexKey]
		switch idx, err := pricing.ParseIndex([]byte(raw)); {
		case !ok:
			// No index (a controller that writes no shards): the whole table.
			if t.index != nil {
				t.log.Warn("price table shard index gone; using the whole table", "namespace", t.tablesNS)
			}
			t.index, t.merged, t.mergedCfg, t.mergedBuilt = nil, nil, nil, ""
			clear(t.lastGood)
			clear(t.states)
		case err != nil:
			t.log.Error("price table shard index invalid; keeping the last good one", "namespace", t.tablesNS, "err", err)
		default:
			t.index = &idx
		}
		off := ok && t.tables[pricing.IndexName][pricing.WholeKey] == "off"
		if off && !t.wholeOff && !t.serveShards {
			t.log.Error("the controller writes only shards; serving them although -table-source is whole (the whole table holds only refusals)")
		}
		t.wholeOff = off
	}
	if t.index != nil {
		cur := map[string][]byte{}
		var key strings.Builder
		ib, _ := yaml.Marshal(t.index)
		key.Write(ib)
		for _, s := range t.index.Shards {
			if v, ok := t.tables[pricing.ShardName(s.Namespace)][pricing.ShardKey]; ok {
				cur[s.Namespace] = []byte(v)
				key.WriteString("\x00" + s.Namespace + "\x00" + v)
			}
		}
		// Merged again only when something it reads changed.
		if t.merged == nil || key.String() != t.mergedBuilt {
			t.mergedBuilt = key.String()
			cfg, st := pricing.MergeShards(*t.index, cur, t.lastGood)
			clear(t.states)
			for _, s := range st {
				t.states[s.Namespace] = s
			}
			if table, err := pricing.Build(cfg); err != nil {
				t.log.Error("price table from shards invalid; keeping the last good one", "err", err)
			} else {
				t.merged, t.mergedCfg = table, &cfg
			}
		}
	}
	t.diff = nil
	if t.wholeCfg != nil && t.mergedCfg != nil && !t.wholeOff {
		t.diff = differences(*t.wholeCfg, *t.mergedCfg)
	}
	t.logProblems()
	next := t.wholeTable
	if (t.serveShards || t.wholeOff) && t.merged != nil {
		next = t.merged
	}
	if next != nil && next != t.serving {
		t.serving = next
		if t.set != nil {
			t.set(next)
		}
		t.log.Info("price table reloaded", "configmap", t.source, "routes", next.Len(), "from", servedName(next == t.merged))
	}
	return wholeErr
}

// logProblems reports the shards' states and differences, and logs a
// refused or stale shard, or a difference from the whole table, once it has
// lasted shardGrace (and its end). Called with t.mu held.
func (t *Source) logProblems() {
	now := t.now()
	counts := map[string]int{"current": 0, "stale": 0, "refused": 0}
	for ns, s := range t.states {
		counts[s.State]++
		if s.State == "current" {
			if t.badLogged[ns] != "" {
				t.log.Info("price table shard current again", "namespace", ns)
			}
			delete(t.badSince, ns)
			delete(t.badLogged, ns)
			continue
		}
		since, ok := t.badSince[ns]
		if !ok {
			t.badSince[ns] = now
			continue
		}
		if now.Sub(since) < shardGrace || t.badLogged[ns] == s.State {
			continue
		}
		t.badLogged[ns] = s.State
		if s.State == "refused" {
			t.log.Error("price table shard refused: its namespace answers 503", "namespace", ns, "reason", s.Reason, "serving", servedName(t.serveShards))
		} else {
			t.log.Warn("price table shard stale: its known routes keep their last good terms, others answer 503", "namespace", ns, "reason", s.Reason, "serving", servedName(t.serveShards))
		}
	}
	for ns := range t.badSince {
		if _, ok := t.states[ns]; !ok {
			delete(t.badSince, ns)
			delete(t.badLogged, ns)
		}
	}
	switch {
	case len(t.diff) == 0:
		if t.diffLogged {
			t.log.Info("price table shards match the whole table again")
		}
		t.diffSince, t.diffLogged = time.Time{}, false
	case t.diffSince.IsZero():
		t.diffSince = now
	case !t.diffLogged && now.Sub(t.diffSince) >= shardGrace:
		t.diffLogged = true
		t.log.Warn("price table shards differ from the whole table", "differences", len(t.diff), "first", t.diff[:min(5, len(t.diff))])
	}
	if t.report != nil {
		t.report(counts, len(t.diff))
	}
}

// differences names the routes and refusals that are not the same in the
// whole table and the one the shards make up.
func differences(whole, merged pricing.Config) []string {
	routes := func(c pricing.Config) map[string]string {
		m := map[string]string{}
		for _, r := range c.Routes {
			b, _ := yaml.Marshal(r)
			m[r.Name] = string(b)
		}
		return m
	}
	w, m := routes(whole), routes(merged)
	var out []string
	for name, v := range w {
		if m[name] != v {
			out = append(out, "route "+name)
		}
	}
	for name := range m {
		if _, ok := w[name]; !ok {
			out = append(out, "route "+name)
		}
	}
	refusals := func(c pricing.Config) map[string]bool {
		s := map[string]bool{}
		for _, p := range c.Refuse {
			s[p] = true
		}
		for _, ns := range c.RefuseNamespaces {
			s["httproute/"+ns+"/"] = true
		}
		return s
	}
	wr, mr := refusals(whole), refusals(merged)
	for p := range wr {
		if !mr[p] {
			out = append(out, "refuse "+p)
		}
	}
	for p := range mr {
		if !wr[p] {
			out = append(out, "refuse "+p)
		}
	}
	slices.Sort(out)
	return out
}

func (t *Source) Follow(set func(*pricing.Table)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.set = set
	if t.serving != nil && t.serving != t.Initial {
		set(t.serving)
	}
}

// status is the shards' states and the differences from the whole table.
func (t *Source) Status() (map[string]string, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[string]string{}
	for ns, s := range t.states {
		out[ns] = s.State
	}
	return out, len(t.diff)
}
