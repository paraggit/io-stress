package leak

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/red-hat-storage/odf-io-stress/pkg/k8s"
)

const csiConfigJSON = `[
  {"clusterID":"other","rbd":{"radosNamespace":"nope"}},
  {"clusterID":"openshift-storage","rbd":{"radosNamespace":"csi"},"cephFS":{"subvolumeGroup":"csi"}}
]`

func TestParseRBDRadosNamespace(t *testing.T) {
	if got := parseRBDRadosNamespace(csiConfigJSON, "openshift-storage"); got != "csi" {
		t.Errorf("got %q", got)
	}
	for name, raw := range map[string]string{
		"unknown cluster": `[{"clusterID":"x","rbd":{"radosNamespace":"y"}}]`,
		"no namespace":    `[{"clusterID":"openshift-storage","rbd":{}}]`,
		"bad json":        `not json`,
		"empty":           ``,
	} {
		if got := parseRBDRadosNamespace(raw, "openshift-storage"); got != "" {
			t.Errorf("%s: got %q, want the default namespace", name, got)
		}
	}
}

func TestRBDRadosNamespaceReadsTheConfigMap(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: csiConfigMap, Namespace: "openshift-storage"},
		Data:       map[string]string{"config.json": csiConfigJSON},
	}
	c := &k8s.Client{Clientset: k8sfake.NewSimpleClientset(cm)}
	if got := RBDRadosNamespace(context.Background(), c, "openshift-storage", "openshift-storage"); got != "csi" {
		t.Errorf("got %q", got)
	}
	// A missing ConfigMap must degrade to the default namespace, not fail.
	empty := &k8s.Client{Clientset: k8sfake.NewSimpleClientset()}
	if got := RBDRadosNamespace(context.Background(), empty, "openshift-storage", "openshift-storage"); got != "" {
		t.Errorf("got %q", got)
	}
}
