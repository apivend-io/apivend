// x402-filter is the Envoy external processor that enforces x402 payment on
// priced routes.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"apivend.io/apivend/engine/evm"
	"apivend.io/apivend/engine/payerstate"
	"apivend.io/apivend/engine/statesource"
	"apivend.io/apivend/internal/cliutil"
	"apivend.io/apivend/internal/extproc"
	"apivend.io/apivend/internal/metrics"
	"apivend.io/apivend/internal/pricing"
	"apivend.io/apivend/internal/tablewatch"
	"apivend.io/apivend/internal/verify"
)

func main() {
	var (
		listen          = flag.String("listen", ":9002", "gRPC listen address for Envoy ext_proc")
		configPath      = flag.String("config", "/etc/x402/routes.yaml", "price table file")
		configMap       = flag.String("config-configmap", "", "read the price table from this ConfigMap through the Kubernetes API instead of -config, so every replica sees a change within about a second (a mounted ConfigMap takes up to a minute, at a different moment in each pod)")
		configKey       = flag.String("config-configmap-key", "routes.yaml", "key of the price table in -config-configmap")
		configNS        = flag.String("config-namespace", "", "namespace of -config-configmap; default env POD_NAMESPACE, then the pod's own namespace")
		tablesNS        = flag.String("tables-namespace", "", "with -config-configmap: also read the price table's shards from this namespace (the controller's -tables-namespace) and compare them with the whole table")
		tableSource     = flag.String("table-source", "whole", "with -tables-namespace: serve the whole table (whole) or the one its shards make up (shards); a shard that cannot be used keeps its last good version or refuses its own namespace alone")
		answerCheck     = flag.String("answer-check", "enforce", "what to do with a paid 2xx answer before charging: enforce (an unusable answer is not charged; the buyer gets 503), watch (check it and count the verdict, charge anyway) or off (charge on the headers). watch and enforce need Envoy's ext_proc config to allow mode override")
		redeliverWindow = flag.Duration("redeliver-window", envDuration("X402_REDELIVER_WINDOW", extproc.DefaultRedeliverWindow), "(env X402_REDELIVER_WINDOW) keep each paid GET answer the answer check held this long: the same payer repeating the same request with a new payment gets it again and is not charged twice (a dropped connection). At most 1h; 0 disables. Needs -answer-check watch or enforce")
		answerMax       = flag.Int("answer-check-max-bytes", extproc.DefaultAnswerMaxBytes, "answers larger than this are charged unchecked")
		refuseUnpriced  = flag.String("refuse-unpriced-routes", "", "comma-separated Envoy route-name patterns that are always priced, per-segment globs (e.g. httproute/t-*/p-*): such a route missing from the price table is refused, not served free")
		minRemaining    = flag.Duration("min-validity-remaining", 30*time.Second, "reject authorizations that expire sooner than this")
		redisAddr       = flag.String("redis", os.Getenv("X402_REDIS"), "Redis address or URL for shared payer state (env X402_REDIS); empty = in-memory, single replica")
		readTimeout     = flag.Duration("chain-read-timeout", 300*time.Millisecond, "budget for the synchronous balance read of an unknown payer, across all state sources (hedged)")
		warmEvery       = flag.Duration("rpc-keep-warm", 20*time.Second, "call every -rpc endpoint this often so a connection stays open and a cold read does not spend -chain-read-timeout on connection setup; 0 disables")
		metricsAddr     = flag.String("metrics", ":9102", "listen address for /metrics and /healthz; empty disables")
		optional        = flag.Bool("config-optional", false, "start with no priced routes when the price table file does not exist yet (the controller writes it)")
		reloadEvery     = flag.Duration("reload-interval", 5*time.Second, "how often to check the price table file for changes")
		confirmations   = flag.Uint64("credit-confirmations", 0, "blocks a balance increase must age before it counts (reorg protection); decreases count at once")
		hostedURL       = flag.String("hosted-state", os.Getenv("X402_HOSTED_STATE"), "URL of the hosted payer-state service (env X402_HOSTED_STATE). Preferred over -rpc, which then is the fallback")
		hostedKeyFile   = flag.String("hosted-state-key-file", "", "file holding the hosted service API key (or env X402_HOSTED_STATE_KEY)")
		rpcs            = cliutil.RPCFlag{}
		factories       = flag.String("eip6492-factories", "", "comma-separated smart-wallet factories allowed to deploy an ERC-6492 wallet during verification (simulated only); default: Coinbase Smart Wallet v1.1 and v1")
		contractRate    = flag.Float64("contract-wallet-checks-per-second", 10, "RPC calls a second that contract-wallet signature checks may make in this replica, across all payers (bursts of twice that); past it such payments get 503 and may retry. Payer-key signatures never use it")
		contractTimeout = flag.Duration("contract-wallet-timeout", time.Second, "how long a contract-wallet signature check (EIP-1271 eth_call) may take; only payments whose signature is not the payer's own key wait on it")
	)
	flag.Var(rpcs, "rpc", "chain RPC endpoints as network=url[,url...]; repeatable. Networks without one get no balance checks")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	m := metrics.NewFilter()
	var table *pricing.Table
	var follow func(func(*pricing.Table))
	if *tableSource != "whole" && *tableSource != "shards" {
		log.Error("-table-source: whole or shards", "got", *tableSource)
		os.Exit(1)
	}
	if *configMap != "" && *tablesNS != "" {
		st, err := tablewatch.Start(ctx, log, *configNS, *configMap, *configKey, *tablesNS, *tableSource == "shards", m.TableShards)
		if err != nil {
			log.Error("watch price table ConfigMap and shards", "err", err)
			os.Exit(1)
		}
		follow, table = st.Follow, st.Initial
	} else if *configMap != "" {
		ct, err := startConfigMapTables(ctx, log, *configNS, *configMap, *configKey)
		if err != nil {
			log.Error("watch price table ConfigMap", "err", err)
			os.Exit(1)
		}
		follow, table = ct.follow, ct.initial
	} else {
		var err error
		table, err = pricing.Load(*configPath)
		if err != nil && *optional && errors.Is(err, os.ErrNotExist) {
			log.Warn("price table file does not exist yet; no route is priced until it appears", "path", *configPath)
			table, err = pricing.Empty(), nil
		}
		if err != nil {
			log.Error("load price table", "err", err)
			os.Exit(1)
		}
	}

	var state payerstate.PayerState
	var stateRedis redis.UniversalClient // batch-settlement channels live next to payer state
	watchState := func(context.Context) {}
	keepWarm := func(context.Context) {}
	if *redisAddr == "" {
		// Nonce replay protection for a single replica; no balance checks,
		// no exposure cap, and nothing is queued for settlement.
		state = payerstate.NewMemory()
		log.Warn("no -redis: in-memory payer state, single replica only, payments are never settled")
	} else {
		rdb, err := cliutil.Redis(context.Background(), *redisAddr)
		if err != nil {
			log.Error("connect to redis", "err", err)
			os.Exit(1)
		}
		var sources []statesource.Source
		served := map[string]bool{}
		if *hostedURL != "" {
			key := os.Getenv("X402_HOSTED_STATE_KEY")
			if *hostedKeyFile != "" {
				b, err := os.ReadFile(*hostedKeyFile)
				if err != nil {
					log.Error("read hosted state key", "err", err)
					os.Exit(1)
				}
				key = strings.TrimSpace(string(b))
			}
			if key == "" {
				log.Error("-hosted-state needs an API key: -hosted-state-key-file or X402_HOSTED_STATE_KEY")
				os.Exit(1)
			}
			hosted, err := statesource.NewHosted(*hostedURL, key)
			if err != nil {
				log.Error("configure hosted state", "err", err)
				os.Exit(1)
			}
			sources = append(sources, hosted)
			if len(rpcs) == 0 {
				// Allowed, but then the hosted service's uptime is ours.
				log.Warn("hosted state source without an -rpc fallback: if the hosted service is unreachable, priced requests are refused")
			}
			for _, n := range table.Networks() {
				served[n] = true // assumed; an unserved chain is discovered on first use
			}
		}
		rpcSource, err := rpcs.Source(*readTimeout, statesource.RPCOptions{Confirmations: *confirmations})
		if err != nil {
			log.Error("configure rpc", "err", err)
			os.Exit(1)
		}
		if rpcSource != nil {
			sources = append(sources, rpcSource)
			if *warmEvery > 0 {
				keepWarm = func(ctx context.Context) { rpcSource.KeepWarm(ctx, *warmEvery) }
			}
			for _, n := range rpcSource.Chains() {
				served[n] = true
			}
		}
		for _, network := range table.Networks() {
			if !served[network] {
				log.Warn("no state source for network: payer balances are not checked there", "network", network)
			}
		}
		stateRedis = rdb
		r := payerstate.NewRedis(rdb, sources...)
		r.ReadTimeout = *readTimeout
		r.OnStateRead = m.StateRead
		r.Log = log
		watchState = r.Run
		state = r
	}

	// Contract wallets (EIP-1271): a signature that is not the payer's own
	// key is checked with the payer contract over the same RPC endpoints.
	var contract verify.ContractChecker
	var channels *payerstate.Channels
	if len(rpcs) > 0 {
		readers, err := rpcs.Readers(*contractTimeout)
		if err != nil {
			log.Error("configure rpc", "err", err)
			os.Exit(1)
		}
		cc := &verify.ChainChecker{Chains: map[string]verify.Caller{}, Timeout: *contractTimeout,
			PerSecond: *contractRate, Burst: int(2 * *contractRate)}
		for _, f := range strings.Split(*factories, ",") {
			if f = strings.TrimSpace(f); f == "" {
				continue
			}
			a, err := evm.ParseAddress(f)
			if err != nil {
				log.Error("-eip6492-factories", "err", err)
				os.Exit(1)
			}
			cc.AllowedFactories = append(cc.AllowedFactories, a)
		}
		chans := map[string]payerstate.Caller{}
		for network, r := range readers {
			if c, ok := r.(verify.Caller); ok {
				cc.Chains[network] = c
				chans[network] = c
			}
		}
		contract = cc
		// Batch-settlement vouchers: channel state in Redis, mirrored from
		// the chain. Without Redis (memory state) vouchers are refused.
		if stateRedis != nil {
			channels = payerstate.NewChannels(stateRedis, payerstate.ChainChannelReader(chans))
		}
	}
	var refuse []string
	for _, p := range strings.Split(*refuseUnpriced, ",") {
		if p = strings.TrimSpace(p); p != "" {
			refuse = append(refuse, p)
		}
	}
	check, ok := extproc.ParseAnswerCheck(*answerCheck)
	if !ok {
		log.Error("-answer-check must be off, watch or enforce")
		os.Exit(2)
	}
	var redeliver extproc.Redeliveries
	switch {
	case *redeliverWindow < 0 || *redeliverWindow > extproc.MaxRedeliverWindow:
		log.Error("-redeliver-window must be between 0 and 1h")
		os.Exit(2)
	case *redeliverWindow == 0:
	case stateRedis != nil:
		redeliver = extproc.RedisRedeliveries{RDB: stateRedis}
	default:
		redeliver = &extproc.MemoryRedeliveries{}
	}
	if redeliver != nil && check == extproc.AnswerCheckOff {
		log.Warn("-redeliver-window has no effect with -answer-check=off: only answers the check holds are kept")
	}
	var schemes []extproc.Scheme
	for _, setup := range schemeSetups {
		sch, err := setup(stateRedis, log)
		if err != nil {
			log.Error("payment scheme", "err", err)
			os.Exit(2)
		}
		if sch != nil {
			schemes = append(schemes, sch)
		}
	}
	opts := extproc.Options{Logger: log, MinRemaining: *minRemaining, Metrics: m, Contract: contract, Channels: channels, RefuseUnpriced: refuse,
		AnswerCheck: check, AnswerMaxBytes: *answerMax, Redeliveries: redeliver, RedeliverWindow: *redeliverWindow, Schemes: schemes}
	for _, adjust := range optionSetups {
		adjust(&opts, log)
	}
	srv := extproc.NewServer(table, state, opts)

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	g := grpc.NewServer()
	extprocv3.RegisterExternalProcessorServer(g, srv)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(g, hs)

	go watchState(ctx)
	keepWarm(ctx)
	if *metricsAddr != "" {
		if err := metrics.Serve(ctx, *metricsAddr, m.Registry, log); err != nil {
			log.Error("metrics listen", "err", err)
			os.Exit(1)
		}
	}

	// The price table is reloaded when the ConfigMap or the file changes (or
	// on SIGHUP for the file). A bad table keeps the current one.
	if follow != nil {
		follow(srv.SetTable)
	} else {
		watchConfigFile(ctx, log, srv, *configPath, *reloadEvery)
	}

	go func() {
		<-ctx.Done()
		hs.Shutdown()
		g.GracefulStop()
	}()

	log.Info("x402-filter listening", "addr", lis.Addr().String(), "routes", srv.Table().Len())
	if err := g.Serve(lis); err != nil {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

// schemeSetups set up other ways to pay (extproc.Options.Schemes), each
// from its own configuration; a setup returns nil when it is not
// configured. Files built into this binary beside main.go add to it; the
// open-source build has none.
var schemeSetups []func(rdb redis.UniversalClient, log *slog.Logger) (extproc.Scheme, error)

// optionSetups adjust the server's options from their own configuration,
// like schemeSetups; the open-source build has none.
var optionSetups []func(o *extproc.Options, log *slog.Logger)

func watchConfigFile(ctx context.Context, log *slog.Logger, srv *extproc.Server, configPath string, every time.Duration) {
	reload := func() {
		t, err := pricing.Load(configPath)
		if err != nil {
			log.Error("reload price table; keeping current", "err", err)
			return
		}
		srv.SetTable(t)
		log.Info("price table reloaded", "routes", t.Len())
	}
	cliutil.WatchFile(ctx, configPath, every, reload)
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	go func() {
		for range hup {
			reload()
		}
	}()
}

// envDuration reads a duration default from the environment (the chart sets
// new settings as env vars: an older image ignores them, where an unknown
// flag would stop it).
func envDuration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Error("invalid duration", "env", name)
		os.Exit(2)
	}
	return d
}
