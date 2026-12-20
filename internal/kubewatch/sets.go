package kubewatch

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// ConfigMaps watches every ConfigMap in Namespace.
type ConfigMaps struct {
	Client    kubernetes.Interface
	Namespace string
	// OnChange receives every ConfigMap's data by name whenever any of them
	// changes.
	OnChange func(data map[string]map[string]string)
}

// Start begins watching, like ConfigMap.Start.
func (w *ConfigMaps) Start(ctx context.Context) error {
	f := informers.NewSharedInformerFactoryWithOptions(w.Client, 0, informers.WithNamespace(w.Namespace))
	cms := f.Core().V1().ConfigMaps()
	lister := cms.Lister().ConfigMaps(w.Namespace)
	return followMap(ctx, f, cms.Informer(), func() (map[string]string, bool) {
		list, err := lister.List(labels.Everything())
		if err != nil {
			return nil, false
		}
		// Flattened for comparison: name, then key, separated by NUL.
		out := map[string]string{}
		for _, cm := range list {
			for k, v := range cm.Data {
				out[cm.Name+"\x00"+k] = v
			}
		}
		return out, true
	}, func(flat map[string]string, _ bool) {
		data := map[string]map[string]string{}
		for nk, v := range flat {
			name, key, _ := strings.Cut(nk, "\x00")
			if data[name] == nil {
				data[name] = map[string]string{}
			}
			data[name][key] = v
		}
		w.OnChange(data)
	})
}

// followMap is follow for values that are maps.
func followMap(ctx context.Context, f informers.SharedInformerFactory, inf cache.SharedIndexInformer,
	read func() (map[string]string, bool), onChange func(map[string]string, bool)) error {
	kick := make(chan struct{}, 1)
	signal := func() {
		select {
		case kick <- struct{}{}:
		default:
		}
	}
	if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { signal() },
		UpdateFunc: func(any, any) { signal() },
		DeleteFunc: func(any) { signal() },
	}); err != nil {
		return err
	}
	var (
		mu      sync.Mutex
		started bool
		last    map[string]string
		lastOK  bool
	)
	deliver := func() {
		mu.Lock()
		defer mu.Unlock()
		value, ok := read()
		if started && ok == lastOK && maps.Equal(value, last) {
			return
		}
		started, last, lastOK = true, value, ok
		onChange(maps.Clone(value), ok)
	}
	f.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), inf.HasSynced) {
		if err := ctx.Err(); err != nil {
			return err
		}
		return errors.New("watch did not sync")
	}
	deliver()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-kick:
				deliver()
			}
		}
	}()
	return nil
}
