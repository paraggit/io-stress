package worker

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
)

// SpecVersion is the handshake between the control plane and the worker image.
// Bump it when Spec's meaning changes. A mismatch refuses the run before any S3 call.
const SpecVersion = 1

// SpecPath is where the worker pod mounts the job spec.
const SpecPath = "/etc/objstress/spec.json"

// CAPath is the injected OpenShift service CA inside the worker pod.
const CAPath = "/etc/ssl/service-ca/service-ca.crt"

// Spec is one worker generation: one role over one shard of one or more buckets.
type Spec struct {
	SpecVersion           int                 `json:"specVersion"`
	Phase                 string              `json:"phase"`
	Role                  string              `json:"role"`
	Worker                int                 `json:"worker"`
	Workers               int                 `json:"workers"`
	Seed                  string              `json:"seed"`
	Buckets               []BucketSpec        `json:"buckets"`
	ObjectsPerBucket      int                 `json:"objectsPerBucket"`
	KeyPrefix             string              `json:"keyPrefix"`
	KeyLayout             string              `json:"keyLayout"`
	SizeMix               []config.SizeWeight `json:"sizeMix"`
	Concurrency           int                 `json:"concurrency"`
	VerifyMode            string              `json:"verifyMode"`
	VerifySamplePct       float64             `json:"verifySamplePct"`
	RangeReadsPct         float64             `json:"rangeReadsPct"`
	MultipartEnabled      bool                `json:"multipartEnabled"`
	MultipartThreshold    int64               `json:"multipartThreshold"`
	MultipartPartSize     int64               `json:"multipartPartSize"`
	AbortCases            int                 `json:"abortCases"`
	OpTimeout             config.Duration     `json:"opTimeout"`
	MaxRetries            int                 `json:"maxRetries"`
	InsecureTLS           bool                `json:"insecureTLS"`
	CAFile                string              `json:"caFile"`
	VersionsPerKey        int                 `json:"versionsPerKey"`
	ErrorRateThresholdPct float64             `json:"errorRateThresholdPct"`
	Region                string              `json:"region"`
	Provisioning          string              `json:"provisioning"`
	Resume                bool                `json:"resume"`

	// RunID is stamped on every event and result this worker writes.
	RunID string `json:"runId,omitempty"`
	// TrackInflight turns on the same-key upload diagnostic. It records an
	// overlap and never delays an upload.
	TrackInflight bool `json:"trackInflight,omitempty"`

	// EventsPath is where this worker writes one NDJSON objstore.Event per
	// attempted S3 call. Empty disables the stream. "-" writes to the
	// worker's stdout, which is how an in-cluster run ships the stream out:
	// the control plane already collects pod logs, so no extra volume or
	// copy step is needed. Event lines carry no "type" field, so the
	// control plane's result parser ignores them. Any other value is a file
	// path, which is what a local run uses.
	EventsPath string `json:"eventsPath,omitempty"`
	// EventSampleRate emits 1 in N successful operations. Errors and
	// retries are never sampled out. Zero or one records everything.
	EventSampleRate int `json:"eventSampleRate,omitempty"`

	// Duration turns a write or read role into a sustained loop: instead of
	// walking its shard once, the worker keeps re-walking until this much
	// time has passed. Zero is a single pass, which is the default and the
	// pre-existing behaviour.
	//
	// Only write and read sustain. Delete cannot, because a concurrent
	// delete makes an object's existence underivable from the seed, and
	// verify must not, because it is the quiescent check that runs after
	// the load stops.
	//
	// Rewrites are byte-identical: the payload is a pure function of the
	// seed, bucket, key and version, so a re-walk overwrites each object
	// with exactly what it already held and a later verify is unaffected.
	Duration config.Duration `json:"duration,omitempty"`
}

// BucketSpec is one bucket the worker may touch. Credentials are read from CredDir.
type BucketSpec struct {
	Name         string            `json:"name"`
	Ordinal      int               `json:"ordinal"`
	Versioned    bool              `json:"versioned"`
	DeletePath   string            `json:"deletePath"`
	Endpoint     string            `json:"endpoint"`
	Region       string            `json:"region"`
	CredDir      string            `json:"credDir"`
	Capabilities map[string]string `json:"capabilities,omitempty"`
	ProbeDetail  map[string]string `json:"probeDetail,omitempty"`

	// UnwrittenRanges are object indices an earlier write phase reported it
	// never wrote to this bucket, as [lo, hi) pairs. A verify role treats
	// them as an exclusion list so a write a fault already killed is not
	// re-reported as storage losing an object.
	UnwrittenRanges [][2]uint64 `json:"unwrittenRanges,omitempty"`
}

// LoadSpec reads a worker spec and refuses a specVersion the binary does not speak.
func LoadSpec(path string) (*Spec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read spec %s: %w", path, err)
	}
	var spec Spec
	if err := json.Unmarshal(data, &spec); err != nil {
		return nil, fmt.Errorf("parse spec %s: %w", path, err)
	}
	if spec.SpecVersion != SpecVersion {
		return nil, fmt.Errorf("specVersion mismatch: worker speaks %d, spec is %d (the worker image does not match this control plane; rebuild and push the image)", SpecVersion, spec.SpecVersion)
	}
	if spec.Role == "" {
		spec.Role = spec.Phase
	}
	return &spec, nil
}
