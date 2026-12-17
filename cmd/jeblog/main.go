// Command jeblog watches a Kubernetes cluster for crashed containers and
// events, and delivers them, with the last log lines of each crashed
// container, to the configured sinks.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	// Time zones for the hours of a match, wherever the binary runs.
	_ "time/tzdata"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	apiwatch "k8s.io/apimachinery/pkg/watch"
	autoscalingv2client "k8s.io/client-go/kubernetes/typed/autoscaling/v2"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/jeblog-dev/jeblog/internal/claim"
	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/metrics"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/pipeline"
	"github.com/jeblog-dev/jeblog/internal/presence"
	"github.com/jeblog-dev/jeblog/internal/route"
	"github.com/jeblog-dev/jeblog/internal/sink"
	"github.com/jeblog-dev/jeblog/internal/watch"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

func main() {
	var (
		configPath  = flag.String("config", "/etc/jeblog/config.yaml", "path to the configuration file")
		kubeconfig  = flag.String("kubeconfig", "", "path to a kubeconfig; empty uses the in-cluster configuration")
		namespace   = flag.String("namespace", "", "namespace for the coordination leases; defaults to the namespace jeblog runs in")
		instance    = flag.String("instance", "jeblog", "name of this installation; its replicas share it, and installations that keep their leases in one namespace must differ in it")
		validate    = flag.Bool("validate", false, "check the configuration file and exit")
		showVersion = flag.Bool("version", false, "print the version and exit")
	)
	flag.Parse()

	if *showVersion {
		fmt.Println(version)
		return
	}

	// Diagnostics go to stderr; stdout is reserved for the stdout sink.
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(log)

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Error("loading configuration failed", "path", *configPath, "error", err)
		os.Exit(1)
	}
	if *validate {
		fmt.Fprintln(os.Stderr, "configuration is valid")
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if problems := validation.IsDNS1123Label(*instance); len(problems) > 0 {
		log.Error("--instance must be a DNS label", "instance", *instance, "problem", strings.Join(problems, "; "))
		os.Exit(1)
	}
	if err := run(ctx, log, cfg, *kubeconfig, *namespace, *instance); err != nil {
		log.Error("jeblog failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger, cfg *config.Config, kubeconfig, namespace, instance string) error {
	restConfig, err := kubeConfig(kubeconfig)
	if err != nil {
		return fmt.Errorf("kubernetes configuration: %w", err)
	}
	restConfig.UserAgent = "jeblog/" + version
	// The defaults of client-go, 5 requests a second, are meant for a
	// controller that reconciles now and then. Here every record costs a few
	// calls for its claim, and a burst of events must not make the logs of a
	// crashed container wait until they are gone. One limiter serves all the
	// calls: claims, log reads and the watches.
	restConfig.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(50, 100)
	client, err := newAPI(restConfig)
	if err != nil {
		return fmt.Errorf("kubernetes client: %w", err)
	}
	if namespace == "" {
		namespace = ownNamespace()
	}
	return serve(ctx, log, cfg, client, namespace, instance, processIdentity(), os.Stdout)
}

// serve runs one replica of the installation named instance until ctx is cancelled.
func serve(ctx context.Context, log *slog.Logger, cfg *config.Config, client clients,
	namespace, instance, identity string, stdout io.Writer) error {
	log.Info("starting", "version", version, "instance", instance, "identity", identity, "leaseNamespace", namespace,
		"crashes", cfg.Crashes.Enabled, "events", cfg.Events.Enabled, "routes", len(cfg.Routes), "sinks", len(cfg.Sinks))

	sinks, err := sink.Build(cfg, stdout)
	if err != nil {
		return err
	}
	leases := claim.NewLeases(client.CoordinationV1().Leases(namespace), instance, identity)

	var pipe *pipeline.Pipeline
	var report *reporter
	m := metrics.New(version, func() float64 {
		if pipe == nil {
			return 0
		}
		return pipe.QueueLen()
	})
	pipe = pipeline.New(pipeline.Options{
		Router:    route.New(cfg),
		Claimer:   leases,
		Sinks:     sinks,
		Metrics:   m,
		Logger:    log,
		ClaimTTL:  cfg.HA.ClaimTTL.D(),
		Retention: cfg.HA.Retention.D(),
		// Longer than maxAge: once an ID is forgotten here, the record is too
		// old to be picked up again.
		SeenTTL: cfg.MaxAge.D() + 5*time.Minute,
		OnTakeover: func(rec *model.Record) {
			report.takenOver(rec)
		},
	})
	report = newReporter(ctx, cfg, log, pipe, namespace, identity)
	// Reports may be on their way whichever way the replica stops; give them a moment.
	defer report.finish(5 * time.Second)
	submit := func(rec *model.Record, enrich func(context.Context, *model.Record)) {
		pipe.Submit(ctx, rec, enrich)
	}

	// Pods are always watched: crashes come from them, and events are
	// attributed to workloads through them. Managed fields are a large part
	// of every object and of no use here, so they are dropped from the cache.
	stripManagedFields := func(obj any) (any, error) {
		if o, ok := obj.(metav1.Object); ok && o.GetManagedFields() != nil {
			o.SetManagedFields(nil)
		}
		return obj, nil
	}
	pods := client.CoreV1().Pods(metav1.NamespaceAll)
	podInformer, err := newInformer(client, &corev1.Pod{}, stripManagedFields,
		func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) { return pods.List(ctx, o) },
		func(ctx context.Context, o metav1.ListOptions) (apiwatch.Interface, error) { return pods.Watch(ctx, o) })
	if err != nil {
		return err
	}
	podLister := corelisters.NewPodLister(podInformer.GetIndexer())
	synced := []cache.InformerSynced{podInformer.HasSynced}

	if cfg.Crashes.Enabled {
		crashes := &watch.Crashes{
			Cluster:    cfg.Cluster,
			Config:     cfg.Crashes,
			MaxAge:     cfg.MaxAge.D(),
			Client:     client.CoreV1(),
			Pods:       podLister,
			Submit:     submit,
			Logger:     log,
			OnLogError: m.LogErrors.Inc,
		}
		if _, err := podInformer.AddEventHandler(crashes.Handler()); err != nil {
			return err
		}
	}

	heartbeat := presence.New(client.CoordinationV1().Leases(namespace), instance, identity, cfg.HA.ClaimTTL.D()).
		Running(presence.Release{Version: version, Config: cfg.Digest()})

	var eventInformer cache.SharedIndexInformer
	var events *watch.Events
	var objects []*objectCache
	if cfg.Events.Enabled {
		// What events are about besides pods, for its labels.
		found := watch.Objects{}
		for _, kind := range watch.ObjectKinds {
			c, err := newObjectCache(log, client, kind)
			if err != nil {
				return err
			}
			objects = append(objects, c)
			found[kind.Kind] = c.informer.GetStore()
		}
		events = &watch.Events{
			Cluster: cfg.Cluster,
			Config:  cfg.Events,
			MaxAge:  cfg.MaxAge.D(),
			Pods:    podLister,
			Objects: found,
			Submit:  submit,
			Fetch: func(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
				return client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
			},
			SubmitIncomplete: func(rec *model.Record, complete func(context.Context, *model.Record)) {
				pipe.SubmitIncomplete(ctx, rec, complete)
			},
		}
		selector := events.FieldSelector()
		all := client.CoreV1().Events(metav1.NamespaceAll)
		eventInformer, err = newInformer(client, &corev1.Event{}, stripManagedFields,
			func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
				o.FieldSelector = selector
				return all.List(ctx, o)
			},
			func(ctx context.Context, o metav1.ListOptions) (apiwatch.Interface, error) {
				o.FieldSelector = selector
				return all.Watch(ctx, o)
			})
		if err != nil {
			return err
		}
		if _, err := eventInformer.AddEventHandler(events.Handler()); err != nil {
			return err
		}
		synced = append(synced, eventInformer.HasSynced)
	}

	var ready atomic.Bool
	server := &http.Server{
		Addr:              cfg.Listen,
		Handler:           httpHandler(m, &ready),
		ReadHeaderTimeout: 10 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()

	pipeDone := make(chan struct{})
	go func() { defer close(pipeDone); pipe.Run(ctx) }()

	// Start pods first and wait for them, so that the first events already
	// find their pods in the cache. The same goes for the other objects,
	// except that jeblog does not depend on them.
	go podInformer.RunWithContext(ctx)
	for _, c := range objects {
		go c.informer.RunWithContext(ctx)
	}
	if !cache.WaitForCacheSync(ctx.Done(), podInformer.HasSynced) {
		return shutdown(ctx, log, server, pipeDone, errors.New("the pod cache did not sync"))
	}
	awaitObjects(ctx, log, objects, objectsTimeout)
	if eventInformer != nil {
		events.Since = handedOver(ctx, log, heartbeat)
		go eventInformer.RunWithContext(ctx)
	}
	if !cache.WaitForCacheSync(ctx.Done(), synced...) {
		return shutdown(ctx, log, server, pipeDone, errors.New("the caches did not sync"))
	}
	ready.Store(true)
	log.Info("watching")

	go sweep(ctx, log, leases)
	go announce(ctx, log, report, heartbeat)

	select {
	case <-ctx.Done():
		report.stopping()
		return shutdown(ctx, log, server, pipeDone, nil)
	case err := <-serverErr:
		return shutdown(ctx, log, server, pipeDone, fmt.Errorf("http server: %w", err))
	}
}

func shutdown(ctx context.Context, log *slog.Logger, server *http.Server, pipeDone <-chan struct{}, cause error) error {
	if cause != nil && ctx.Err() != nil {
		// Interrupted while starting up; that is not a failure.
		cause = nil
	}
	log.Info("shutting down")
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = server.Shutdown(stopCtx)
	if ctx.Err() != nil {
		<-pipeDone
	}
	return cause
}

// clients is the part of the Kubernetes API jeblog talks to. The full
// clientset would do, and brings the clients of fifty API groups with it.
type clients interface {
	CoreV1() corev1client.CoreV1Interface
	CoordinationV1() coordinationv1client.CoordinationV1Interface
	// AutoscalingV2 reads the autoscalers, which say what they scale.
	AutoscalingV2() autoscalingv2client.AutoscalingV2Interface
	// Metadata reads the metadata of objects of any kind, and nothing else
	// of them.
	Metadata() metadata.Interface
}

type api struct {
	core         *corev1client.CoreV1Client
	coordination *coordinationv1client.CoordinationV1Client
	autoscaling  *autoscalingv2client.AutoscalingV2Client
	metadata     metadata.Interface
}

func (a *api) CoreV1() corev1client.CoreV1Interface { return a.core }
func (a *api) CoordinationV1() coordinationv1client.CoordinationV1Interface {
	return a.coordination
}
func (a *api) AutoscalingV2() autoscalingv2client.AutoscalingV2Interface { return a.autoscaling }
func (a *api) Metadata() metadata.Interface                              { return a.metadata }

// newAPI builds the clients on one connection pool. They also share the rate
// limiter, which the configuration carries.
func newAPI(cfg *rest.Config) (*api, error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	core, err := corev1client.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	coordination, err := coordinationv1client.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	autoscaling, err := autoscalingv2client.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	meta, err := metadata.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	return &api{core: core, coordination: coordination, autoscaling: autoscaling, metadata: meta}, nil
}

type (
	listFunc  = func(context.Context, metav1.ListOptions) (runtime.Object, error)
	watchFunc = func(context.Context, metav1.ListOptions) (apiwatch.Interface, error)
)

// newInformer returns a cache of the objects that list and watch return,
// indexed by namespace, as the listers expect.
func newInformer(client any, example runtime.Object, transform cache.TransformFunc, list listFunc, watch watchFunc) (cache.SharedIndexInformer, error) {
	informer := cache.NewSharedIndexInformerWithOptions(
		// The client is asked whether it can stream the initial list; the fake one cannot.
		cache.ToListWatcherWithWatchListSemantics(&cache.ListWatch{ListWithContextFunc: list, WatchFuncWithContext: watch}, client),
		example,
		cache.SharedIndexInformerOptions{Indexers: cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}})
	if err := informer.SetTransform(transform); err != nil {
		return nil, err
	}
	return informer, nil
}

// handover is how far before the last sign of life of jeblog a starting
// replica still looks for events. A replica that was running had every
// event that was written by then, but an event is written a moment after
// the time it bears, by the clock of another machine.
const handover = 15 * time.Second

// handedOver returns from when on the events of the past are this replica's
// to report: the others have been dealt with by a replica that was running
// when they occurred, or are reported by the replicas that still are. It is
// the zero time, for all that maxAge allows, when jeblog has not run or
// that cannot be told.
//
// Catching up on what a running replica saw is not only needless. A record
// that was dropped leaves no trace, so it would be judged again, and by
// what is true now: an event dropped as that of a young pod would be
// reported after all once the pod is gone.
func handedOver(ctx context.Context, log *slog.Logger, heartbeat *presence.Heartbeat) time.Time {
	alive, err := heartbeat.LastAlive(ctx)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			log.Warn("could not tell when jeblog was last running; looking back the whole of maxAge", "error", err)
		}
		return time.Time{}
	case alive.IsZero():
		return time.Time{}
	}
	if now := time.Now(); alive.After(now) {
		alive = now
	}
	return alive.Add(-handover)
}

// objectsTimeout is how long the start waits for the objects that events
// are about. Listing them takes a moment; an API server that does not answer
// must not keep jeblog from the crashes.
const objectsTimeout = 30 * time.Second

// lastApplied is where kubectl apply keeps a copy of the whole manifest.
const lastApplied = "kubectl.kubernetes.io/last-applied-configuration"

// objectCache is what records need of the objects of one kind.
type objectCache struct {
	kind     watch.ObjectKind
	informer cache.SharedIndexInformer
	// refused is closed when the API server has said that jeblog may not
	// read the kind, or that there is no such kind in this cluster.
	refused chan struct{}
}

// newObjectCache returns a cache of the objects of a kind. Only their
// metadata is asked for, so a status that changes all day costs little, and
// of that only what records can use is kept. An autoscaler is read whole,
// because what it scales is not in its metadata, and cut down to that.
func newObjectCache(log *slog.Logger, client clients, kind watch.ObjectKind) (*objectCache, error) {
	var informer cache.SharedIndexInformer
	var err error
	if kind.Kind == watch.Autoscaler {
		all := client.AutoscalingV2().HorizontalPodAutoscalers(metav1.NamespaceAll)
		informer, err = newInformer(client, &autoscalingv2.HorizontalPodAutoscaler{}, slim,
			func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) { return all.List(ctx, o) },
			func(ctx context.Context, o metav1.ListOptions) (apiwatch.Interface, error) { return all.Watch(ctx, o) })
	} else {
		all := client.Metadata().Resource(kind.Resource)
		informer, err = newInformer(client.Metadata(), &metav1.PartialObjectMetadata{}, slim,
			func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) { return all.List(ctx, o) },
			func(ctx context.Context, o metav1.ListOptions) (apiwatch.Interface, error) { return all.Watch(ctx, o) })
	}
	if err != nil {
		return nil, err
	}
	c := &objectCache{kind: kind, informer: informer, refused: make(chan struct{})}
	var refused, warned sync.Once
	err = informer.SetWatchErrorHandlerWithContext(func(ctx context.Context, r *cache.Reflector, err error) {
		switch {
		case ctx.Err() != nil:
		case apierrors.IsForbidden(err) || apierrors.IsNotFound(err):
			refused.Do(func() { close(c.refused) })
			// It is tried again and again; said once.
			warned.Do(func() {
				log.Warn("cannot read the objects of a kind; events about them carry no labels",
					"kind", kind.Kind, "resource", kind.Resource.GroupResource().String(), "error", err)
			})
		default:
			// A watch that ended, or a failure that passes: the cache
			// connects again by itself.
			cache.DefaultWatchErrorHandler(ctx, r, err)
		}
	})
	return c, err
}

// slim drops from an object what is large and of no use to a record.
func slim(obj any) (any, error) {
	if o, ok := obj.(metav1.Object); ok {
		if o.GetManagedFields() != nil {
			o.SetManagedFields(nil)
		}
		if a := o.GetAnnotations(); a[lastApplied] != "" {
			delete(a, lastApplied)
		}
	}
	if hpa, ok := obj.(*autoscalingv2.HorizontalPodAutoscaler); ok {
		// What it scales is all that is read of it besides its metadata.
		// Written only when there is something to drop.
		target := hpa.Spec.ScaleTargetRef
		if !reflect.DeepEqual(hpa.Spec, autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: target}) {
			hpa.Spec = autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: target}
		}
		if !reflect.DeepEqual(hpa.Status, autoscalingv2.HorizontalPodAutoscalerStatus{}) {
			hpa.Status = autoscalingv2.HorizontalPodAutoscalerStatus{}
		}
	}
	return obj, nil
}

// awaitObjects waits until the caches are filled, for as long as that can
// be expected to happen soon. A cache that is not filled then fills later,
// when it can; until then the events about its objects carry no labels.
func awaitObjects(ctx context.Context, log *slog.Logger, caches []*objectCache, timeout time.Duration) {
	late := time.NewTimer(timeout)
	defer late.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for _, c := range caches {
		for waiting := true; waiting && !c.informer.HasSynced(); {
			select {
			case <-ctx.Done():
				return
			case <-c.refused:
				waiting = false
			case <-late.C:
				var missing []string
				for _, c := range caches {
					if !c.informer.HasSynced() {
						missing = append(missing, c.kind.Kind)
					}
				}
				log.Warn("not waiting any longer for the objects that events are about; events about them carry no labels for now",
					"kinds", missing)
				return
			case <-tick.C:
			}
		}
	}
}

// announce finds out whether jeblog was already running, reports how this
// replica came to run, and from then on keeps the heartbeat of the service.
func announce(ctx context.Context, log *slog.Logger, report *reporter, heartbeat *presence.Heartbeat) {
	// Finding out takes a while; the outage ended when this replica was up.
	up := time.Now()
	start, err := heartbeat.Join(ctx)
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		log.Warn("could not tell whether jeblog was already running; its start is not reported", "error", err)
	default:
		report.started(start, up)
	}
	heartbeat.Run(ctx, func(err error) {
		log.Warn("renewing the heartbeat failed", "error", err)
	})
}

// sweep removes expired leases now and then, so that they do not pile up.
func sweep(ctx context.Context, log *slog.Logger, leases *claim.Leases) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := leases.Sweep(ctx, time.Minute)
			if err != nil && ctx.Err() == nil {
				log.Warn("removing expired leases failed", "error", err)
			} else if n > 0 {
				log.Debug("removed expired leases", "count", n)
			}
		}
	}
}

func httpHandler(m *metrics.Metrics, ready *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "caches are not synced", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	return mux
}

func kubeConfig(path string) (*rest.Config, error) {
	if path != "" {
		return clientcmd.BuildConfigFromFlags("", path)
	}
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	// Not in a cluster: fall back to the usual kubeconfig lookup, for running locally.
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
}

func ownNamespace() string {
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	if data, err := os.ReadFile(namespaceFile); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns
		}
	}
	return corev1.NamespaceDefault
}

// processIdentity is unique per process, not per pod: after a container
// restart the new process must not treat the claims of the old one as its own.
func processIdentity() string {
	host, _ := os.Hostname()
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	return host + "_" + hex.EncodeToString(suffix)
}
