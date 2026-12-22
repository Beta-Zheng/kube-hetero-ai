// Command controller runs the GPUAllocation reconciler: it reconciles GPUAllocation objects,
// letting Kueue decide online/offline preemption and translating that into remote node switches.
package main

import (
	"flag"
	"os"
	"strings"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC) to allow
	// authenticating with kubeconfig files when running locally.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	heterov1 "github.com/charm/kube-hetero-ai/controller/api/v1alpha1"
	"github.com/charm/kube-hetero-ai/controller/internal/controller"
	"github.com/charm/kube-hetero-ai/controller/internal/remotenode"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(heterov1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var watchNamespace string
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8090", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8091", "The address the health probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election to run a single active controller replica.")
	flag.StringVar(&watchNamespace, "watch-namespace", "", "Namespace to watch. Defaults to the pod's namespace in-cluster; 'all' watches every namespace (requires a ClusterRole).")
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// The informer cache performs cluster-wide LIST/WATCH by default, which a namespaced Role
	// cannot authorise. Scope the cache to the namespace this controller is deployed in so a
	// namespaced Role stays the least-privilege setup; 'all' opts into cluster-wide caching.
	cacheOpts := cache.Options{}
	if ns := watchNamespace; ns == "" || ns == "all" {
		if ns == "" {
			if podNS := inClusterNamespace(); podNS != "" {
				cacheOpts.DefaultNamespaces = map[string]cache.Config{podNS: {}}
				setupLog.Info("caching scoped to pod namespace", "namespace", podNS)
			}
		}
	} else {
		cacheOpts.DefaultNamespaces = map[string]cache.Config{ns: {}}
		setupLog.Info("caching scoped to namespace", "namespace", ns)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "gpu-allocation-controller.hetero.ai",
		Cache:                  cacheOpts,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	if err := (&controller.GPUAllocationReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Remote:   remotenode.NewHTTPClient(),
		Recorder: mgr.GetEventRecorderFor("gpu-allocation-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "GPUAllocation")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager", "leaderElection", enableLeaderElection)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

// inClusterNamespace returns the namespace of the pod this binary runs in, or "" outside a cluster.
func inClusterNamespace() string {
	raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}
