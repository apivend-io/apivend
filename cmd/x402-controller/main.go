// x402-controller reconciles PaymentPolicy and SettlementProvider objects into
// the price table, the settler's providers and the gateway configuration.
package main

import (
	"flag"
	"os"
	"regexp"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	x402v1 "apivend.io/apivend/api/v1alpha1"
	"apivend.io/apivend/internal/controller"
	"apivend.io/apivend/internal/pricing"
)

func main() {
	var (
		namespace     = flag.String("namespace", os.Getenv("POD_NAMESPACE"), "namespace of the data plane; generated config is written here (env POD_NAMESPACE)")
		routesCM      = flag.String("routes-configmap", "x402-routes", "ConfigMap to write the price table to")
		providersSec  = flag.String("providers-secret", "x402-providers", "Secret to write settlement providers to")
		filterService = flag.String("filter-service", "x402-filter", "Service of the ext_proc filter")
		filterPort    = flag.Int64("filter-port", 9002, "gRPC port of the filter Service")
		msgTimeout    = flag.Duration("message-timeout", controller.DefaultMessageTimeout, "ext_proc message timeout on every priced route; must exceed the filter's -chain-read-timeout")
		metricsAddr   = flag.String("metrics", ":9104", "listen address for controller metrics")
		probeAddr     = flag.String("health", ":9105", "listen address for health probes")
		leaderElect   = flag.Bool("leader-elect", true, "run only one active controller")
		batchAuth     = flag.String("batch-receiver-authorizer", "", "address of our batch-settlement claim key (the settler holds the key); empty: no route may offer batch-settlement")
		routeCap      = flag.String("default-max-unsettled-per-route", "", "served-but-unsettled cap per async route across payers, in USD, for policies that set none (empty: no cap)")
		tableBytes    = flag.Int("table-bytes", controller.DefaultTableBytes, "bytes of the price table routes may take (the ConfigMap limit is 1 MiB); policies are admitted while they fit (those serving and unchanged first, then oldest first), the rest are rejected TableFull and answer 503")
		shardsOnly    = flag.Bool("shards-only", false, "with -tables-namespace: the shards are the price table (-table-bytes then bounds each namespace's shard); the whole table holds only a refusal for every priced route, for older readers. Filters must serve the shards")
		maxRoutes     = flag.Int("max-routes", 0, "at most this many priced routes in all (what the filters hold in memory); the rest are rejected TableFull and answer 503. 0: no cap")
		tablesNS      = flag.String("tables-namespace", "", "also write the price table in shards, one ConfigMap per namespace in this namespace, with an index beside the whole table (filters read them with -tables-namespace); empty: whole table only")
		noRoutePol    = flag.Bool("no-route-policies", false, "write no per-route EnvoyExtensionPolicies (and remove earlier ones); only when every listener serving priced routes has its own fail-closed policy to the filter with a message timeout of at least 12s")
		batchDelay    = flag.Uint64("batch-withdraw-delay", 86400, "batch-settlement withdrawal delay in seconds (900 to 2592000): how long a payer waits to withdraw, and our window to claim")
	)
	flag.Parse()
	ctrl.SetLogger(zap.New())
	log := ctrl.Log.WithName("setup")
	if *namespace == "" {
		log.Info("-namespace (or POD_NAMESPACE) is required")
		os.Exit(1)
	}
	if *routeCap != "" && !amountRE.MatchString(*routeCap) {
		log.Info("-default-max-unsettled-per-route: an amount such as 5.00", "value", *routeCap)
		os.Exit(1)
	}

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = x402v1.AddToScheme(scheme)

	if *shardsOnly && (*tablesNS == "" || *maxRoutes <= 0) {
		// Without a cap, per-shard budgets leave the total (memory, and the
		// whole table's refusals) unbounded (review 2026-12-20).
		log.Error(nil, "-shards-only needs -tables-namespace and -max-routes")
		os.Exit(1)
	}
	if *tablesNS != "" && *tablesNS == *namespace {
		log.Error(nil, "-tables-namespace must be a namespace of its own, not the controller's")
		os.Exit(1)
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress:  *probeAddr,
		LeaderElection:          *leaderElect,
		LeaderElectionID:        "x402-controller",
		LeaderElectionNamespace: *namespace,
		// Secrets and ConfigMaps are only ever read in our own namespace;
		// do not cache (or need RBAC for) the rest of the cluster's.
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&corev1.Secret{}:    {Namespaces: map[string]cache.Config{*namespace: {}}},
			&corev1.ConfigMap{}: {Namespaces: configMapNamespaces(*namespace, *tablesNS)},
		}},
	})
	if err != nil {
		log.Error(err, "create manager")
		os.Exit(1)
	}
	r := &controller.Reconciler{
		Client:          mgr.GetClient(),
		Namespace:       *namespace,
		RoutesConfigMap: *routesCM,
		ProvidersSecret: *providersSec,
		FilterService:   *filterService,
		FilterPort:      *filterPort,
		NoRoutePolicies: *noRoutePol,
		TableBytes:      *tableBytes,
		TablesNamespace: *tablesNS,
		ShardsOnly:      *shardsOnly,
		MaxRoutes:       *maxRoutes,
		MessageTimeout:  *msgTimeout,

		DefaultMaxUnsettledPerRoute: *routeCap,
	}
	if *batchAuth != "" {
		r.Batch = &pricing.BatchConfig{ReceiverAuthorizer: *batchAuth, WithdrawDelay: *batchDelay}
	}
	if err := r.SetupWithManager(mgr); err != nil {
		log.Error(err, "set up controller")
		os.Exit(1)
	}
	_ = mgr.AddHealthzCheck("healthz", healthz.Ping)
	_ = mgr.AddReadyzCheck("readyz", healthz.Ping)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Error(err, "run manager")
		os.Exit(1)
	}
}

// amountRE is the CRD's pattern for USD amounts.
var amountRE = regexp.MustCompile(`^[0-9]*\.?[0-9]+$`)

// configMapNamespaces: the controller's own namespace, and the shards'.
func configMapNamespaces(own, tables string) map[string]cache.Config {
	m := map[string]cache.Config{own: {}}
	if tables != "" {
		m[tables] = cache.Config{}
	}
	return m
}
