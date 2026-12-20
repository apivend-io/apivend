package pricing

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"sigs.k8s.io/yaml"
)

// A sharded price table: the controller writes one shard per namespace
// (a ConfigMap of its own, ShardName) and an index naming every shard with
// a hash of its contents (IndexName), all in a namespace of their own. No shard can outgrow the 1 MiB object limit the
// whole table would hit, and a seller's change rewrites only its own shard.
//
// The filter merges them (MergeShards). One bad shard never blocks the
// rest: a shard that is missing, invalid, or not the version the index
// names keeps its last good version, and without one its namespace is
// refused (503), never served free. A shard may only hold routes and
// refusals of its own namespace.

// The objects of a sharded table: the index (IndexName, key IndexKey) and
// one shard per namespace (ShardName, key ShardKey), each labelled
// TableLabel with its role, in the tables namespace. The index has its own
// object so that it never shares the 1 MiB limit with anything else.
const (
	IndexName = "index"
	IndexKey  = "index.yaml"
	// WholeKey, beside the index: "on" while the controller also writes
	// the whole table (filters compare the two), "off" once the shards are
	// the price table and the whole table holds only refusals.
	WholeKey   = "whole"
	ShardKey   = "routes.yaml"
	TableLabel = "apivend.io/price-table"
)

var namespaceName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Index lists the shards that make up the table.
type Index struct {
	// Batch is the batch-settlement terms for every shard (shards carry none).
	Batch  *BatchConfig `json:"batch,omitempty"`
	Shards []ShardRef   `json:"shards"`
}

// ShardRef names a namespace's shard and the SHA-256 of its contents.
type ShardRef struct {
	Namespace string `json:"namespace"`
	SHA256    string `json:"sha256"`
}

// ShardName is the ConfigMap holding namespace ns's shard.
func ShardName(ns string) string { return "routes-" + ns }

// ShardHash is the hash an index names for a shard's contents.
func ShardHash(raw []byte) string {
	h := sha256.Sum256(raw)
	return hex.EncodeToString(h[:])
}

// ParseIndex validates an index.
func ParseIndex(raw []byte) (Index, error) {
	var idx Index
	if err := yaml.UnmarshalStrict(raw, &idx); err != nil {
		return Index{}, err
	}
	seen := map[string]bool{}
	for i, s := range idx.Shards {
		if !namespaceName.MatchString(s.Namespace) {
			return Index{}, fmt.Errorf("shards[%d] %q: a namespace name", i, s.Namespace)
		}
		if seen[s.Namespace] {
			return Index{}, fmt.Errorf("shards[%d]: namespace %q twice", i, s.Namespace)
		}
		seen[s.Namespace] = true
	}
	return idx, nil
}

// ParseShard reads namespace ns's shard and checks that it holds only that
// namespace's routes and refusals, priced only by their Envoy route name.
func ParseShard(ns string, raw []byte, batch *BatchConfig) (Config, error) {
	var cfg Config
	if err := yaml.UnmarshalStrict(raw, &cfg); err != nil {
		return Config{}, err
	}
	if err := checkShard(ns, cfg); err != nil {
		return Config{}, err
	}
	cfg.Batch = batch
	if _, err := Build(cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func checkShard(ns string, cfg Config) error {
	if cfg.Batch != nil || len(cfg.RefuseNamespaces) > 0 {
		return errors.New("a shard carries no batch terms and refuses no namespace")
	}
	own := "httproute/" + ns + "/"
	for i, rc := range cfg.Routes {
		if !strings.HasPrefix(rc.Name, ns+"/") {
			return fmt.Errorf("routes[%d] %q: not in namespace %s", i, rc.Name, ns)
		}
		// Only an Envoy route name ties a route to its namespace: hosts and
		// paths could match another namespace's requests.
		if !strings.HasPrefix(rc.Match.EnvoyRoutePrefix, own) || len(rc.Match.EnvoyRoutePrefix) == len(own) {
			return fmt.Errorf("routes[%d] %q: must match an Envoy route of namespace %s", i, rc.Name, ns)
		}
	}
	for i, p := range cfg.Refuse {
		if !strings.HasPrefix(p, own) {
			return fmt.Errorf("refuse[%d] %q: not in namespace %s", i, p, ns)
		}
	}
	return nil
}

// buildsWith reports whether a shard's table still builds with batch, the
// batch terms in force now (a last good version was checked with older
// ones).
func buildsWith(cfg Config, batch *BatchConfig) bool {
	cfg.Batch = batch
	_, err := Build(cfg)
	return err == nil
}

// GoodShard is the last version of a shard the filter could use.
type GoodShard struct {
	SHA256 string
	Config Config
}

// ShardStatus says how a namespace's shard went into a merge.
type ShardStatus struct {
	Namespace string
	// State: "current" (the version the index names), "stale" (its last
	// good version serves its known routes, the named one missing or
	// unusable; any other route of the namespace answers 503), or
	// "refused" (no usable version: every route of the namespace answers
	// 503).
	State  string
	Reason string // why it is not current
}

// MergeShards builds the table idx describes from the shards' contents
// (current, by namespace; absent when its ConfigMap or key is missing).
// lastGood holds each namespace's last usable shard and is updated: a
// shard not usable now falls back to it, and a namespace with neither is
// refused. A namespace no longer in the index is dropped from lastGood.
func MergeShards(idx Index, current map[string][]byte, lastGood map[string]GoodShard) (Config, []ShardStatus) {
	out := Config{Batch: idx.Batch}
	var status []ShardStatus
	inIndex := map[string]bool{}
	for _, ref := range idx.Shards {
		inIndex[ref.Namespace] = true
		st := ShardStatus{Namespace: ref.Namespace, State: "current"}
		raw, ok := current[ref.Namespace]
		var cfg Config
		var err error
		switch {
		case !ok:
			err = errors.New("shard missing")
		case ShardHash(raw) != ref.SHA256:
			err = errors.New("shard is not the version the index names")
		default:
			cfg, err = ParseShard(ref.Namespace, raw, idx.Batch)
		}
		if err == nil {
			lastGood[ref.Namespace] = GoodShard{SHA256: ref.SHA256, Config: cfg}
		} else if g, ok := lastGood[ref.Namespace]; ok && buildsWith(g.Config, idx.Batch) {
			// Its known routes keep their last good terms; anything else in
			// the namespace (a route priced since) is refused, not free:
			// Match is checked before Refused.
			cfg, st.State, st.Reason = g.Config, "stale", err.Error()
			out.RefuseNamespaces = append(out.RefuseNamespaces, ref.Namespace)
		} else {
			st.State, st.Reason = "refused", err.Error()
			out.RefuseNamespaces = append(out.RefuseNamespaces, ref.Namespace)
			status = append(status, st)
			continue
		}
		out.Routes = append(out.Routes, cfg.Routes...)
		out.Refuse = append(out.Refuse, cfg.Refuse...)
		status = append(status, st)
	}
	for ns := range lastGood {
		if !inIndex[ns] {
			delete(lastGood, ns)
		}
	}
	sort.Slice(status, func(i, j int) bool { return status[i].Namespace < status[j].Namespace })
	return out, status
}
