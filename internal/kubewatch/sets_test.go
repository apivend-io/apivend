package kubewatch

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("no change delivered")
	}
	var zero T
	return zero
}

func TestConfigMaps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cs := fake.NewClientset(
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "tables", Name: "routes-a"}, Data: map[string]string{"routes.yaml": "a"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "tables", Name: "other"}, Data: map[string]string{"x": "y"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "elsewhere", Name: "routes-z"}, Data: map[string]string{"routes.yaml": "z"}},
	)
	ch := make(chan map[string]map[string]string, 16)
	w := &ConfigMaps{Client: cs, Namespace: "tables", OnChange: func(v map[string]map[string]string) { ch <- v }}
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if v := recv(t, ch); len(v) != 2 || v["routes-a"]["routes.yaml"] != "a" || v["other"]["x"] != "y" {
		t.Fatalf("first: %v", v)
	}
	cms := cs.CoreV1().ConfigMaps("tables")
	cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes-b"}, Data: map[string]string{"routes.yaml": "b"}}, metav1.CreateOptions{})
	if v := recv(t, ch); len(v) != 3 || v["routes-b"]["routes.yaml"] != "b" {
		t.Fatalf("after create: %v", v)
	}
	cms.Delete(ctx, "routes-a", metav1.DeleteOptions{})
	if v := recv(t, ch); len(v) != 2 || v["routes-b"]["routes.yaml"] != "b" || v["routes-a"] != nil {
		t.Fatalf("after delete: %v", v)
	}
}
