package k8s

import (
	"fmt"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Client struct {
	Clientset  kubernetes.Interface
	Dynamic    dynamic.Interface
	RestConfig *rest.Config

	snaps podSnapshots
}

// Client-side rate limits. client-go defaults to 5 QPS and a burst of 10,
// which a run with a dozen worker pods exceeds on pod polling and log reads
// alone, so requests queue for seconds ("client-side throttling"). A kubeconfig
// that sets neither keeps these; they only fill in a zero.
const (
	defaultQPS   = 50
	defaultBurst = 100
)

func applyRateLimits(cfg *rest.Config) {
	if cfg.QPS == 0 {
		cfg.QPS = defaultQPS
	}
	if cfg.Burst == 0 {
		cfg.Burst = defaultBurst
	}
}

// NewClient builds a Kubernetes client. When kubeconfigPath is empty, the
// standard loading rules apply (KUBECONFIG env, then ~/.kube/config).
func NewClient(kubeconfigPath string) (*Client, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		loadingRules.ExplicitPath = kubeconfigPath
	}
	configOverrides := &clientcmd.ConfigOverrides{}
	kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides)

	cfg, err := kubeConfig.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}

	applyRateLimits(cfg)

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create clientset: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create dynamic client: %w", err)
	}

	return &Client{Clientset: clientset, Dynamic: dyn, RestConfig: cfg}, nil
}
