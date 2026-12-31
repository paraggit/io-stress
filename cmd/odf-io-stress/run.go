package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/red-hat-storage/odf-io-stress/pkg/config"
	"github.com/red-hat-storage/odf-io-stress/pkg/workload"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// startRun is the cluster run. Tests replace it so command parsing can be
// checked without talking to a cluster.
var (
	startRun     = workload.Run
	startTestRun = workload.RunTest
)

const (
	namespaceUsage      = "Kubernetes namespace. When not set, the run id is appended to the default (odf-io-stress-<run-id>)"
	runIDUsage          = "Run id appended to every resource name, the namespace (unless --namespace is set), and the results directory and files (default: random 8 hex characters)"
	initialCleanupUsage = "Delete and recreate the namespace before the run starts (default: leave existing resources alone)"
)

type runFlagMode int

const (
	runFlagsLegacy runFlagMode = iota
	runFlagsFIO
	runFlagsObject
)

func newRunCmd() *cobra.Command {
	runCmd := &cobra.Command{
		Use:          "run",
		Short:        "Run a FIO or object workload",
		Long:         "Run a FIO or object workload. With no workload name, run still runs FIO, and --object and --object-only still select the object workload.",
		Example:      "  odf-io-stress run fio --app-type vm --runtime 60\n  odf-io-stress run object --object-profile smoke\n  odf-io-stress run object noobaa --object-profile smoke\n  odf-io-stress run object rgw --object-profile smoke\n  odf-io-stress run fio --recipe smoke --object --object-backend rgw",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeRun(cmd, "", "")
		},
	}
	addRunFlags(runCmd.Flags(), runFlagsLegacy)

	fioCmd := &cobra.Command{
		Use:           "fio",
		Short:         "Run the FIO suite on RBD and CephFS",
		Long:          "Run the FIO suite on RBD and CephFS. --object also runs the object workload in the same namespace. --object-backend selects noobaa or rgw for that combined run.",
		SilenceUsage:  true,
		SilenceErrors: true,
		Args:          cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeRun(cmd, "fio", "")
		},
	}
	addRunFlags(fioCmd.Flags(), runFlagsFIO)

	objectCmd := &cobra.Command{
		Use:           "object [noobaa|rgw]",
		Short:         "Run the object workload",
		Long:          "Run only the object workload. noobaa is the default backend. rgw discovers the Ceph bucket StorageClass and rejects s3 provisioning.",
		Example:       "  odf-io-stress run object --object-profile smoke\n  odf-io-stress run object noobaa --object-profile smoke\n  odf-io-stress run object rgw --object-profile smoke",
		SilenceUsage:  true,
		SilenceErrors: true,
		ValidArgs:     []string{config.BackendNooBaa, config.BackendRGW},
		Args:          objectBackendArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			backend := ""
			if len(args) == 1 {
				backend = args[0]
			}
			return executeRun(cmd, "object", backend)
		},
	}
	addRunFlags(objectCmd.Flags(), runFlagsObject)

	testCmd := &cobra.Command{
		Use:   "test",
		Short: "Run lifecycle test suites (snapshot-lifecycle, clone-lifecycle, snapshot-inflight-io, clone-expand-lifecycle, clone-flatten-stress, snapshot-fork-lifecycle, block-lifecycle, snapshot-burst-storm, cephfs-rwx-lifecycle, block-snap-clone-integrity, block-snapshot-integrity, block-clone-integrity, check-sensitive-info-leak)",
		Long:  "Run lifecycle test suites such as snapshot-lifecycle, clone-lifecycle, snapshot-inflight-io, clone-expand-lifecycle, clone-flatten-stress, snapshot-fork-lifecycle, block-lifecycle, snapshot-burst-storm, cephfs-rwx-lifecycle, block-snap-clone-integrity, block-snapshot-integrity, block-clone-integrity, or check-sensitive-info-leak.",
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}
	addTestFlags(testCmd.PersistentFlags())

	snapTestCmd := &cobra.Command{
		Use:           "snapshot-lifecycle",
		Short:         "Run the snapshot lifecycle test chain",
		Long:          "Run the snapshot lifecycle test: create snapshot chain up to depth, validate snapshot creation at each level, repeat for run-loop iterations, and clean up resources.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "snapshot-lifecycle")
		},
	}
	addTestFlags(snapTestCmd.Flags())

	cloneTestCmd := &cobra.Command{
		Use:           "clone-lifecycle",
		Short:         "Run the clone lifecycle test chain",
		Long:          "Run the clone lifecycle test: create clone chain up to depth, mount each clone and verify read/write data integrity, repeat for run-loop iterations, and clean up resources.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "clone-lifecycle")
		},
	}
	addTestFlags(cloneTestCmd.Flags())

	inflightTestCmd := &cobra.Command{
		Use:           "snapshot-inflight-io",
		Short:         "Run snapshot creation under active in-flight I/O (Critical)",
		Long:          "Run snapshot creation while direct I/O is actively streaming to the volume, validate CSI snapshot creation without deadlock, and verify crash-consistency upon restore.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "snapshot-inflight-io")
		},
	}
	addTestFlags(inflightTestCmd.Flags())

	expandTestCmd := &cobra.Command{
		Use:           "clone-expand-lifecycle",
		Short:         "Run clone creation with online volume expansion (High)",
		Long:          "Run clone creation requesting expanded volume capacity at each depth level, verify filesystem online grow, parent data retention, and new headroom write integrity.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "clone-expand-lifecycle")
		},
	}
	addTestFlags(expandTestCmd.Flags())

	flattenTestCmd := &cobra.Command{
		Use:           "clone-flatten-stress",
		Short:         "Run parent deletion and asynchronous COW flattening stress (High)",
		Long:          "Create a clone chain, start active I/O on the leaf volume, concurrently delete all parent volumes, and verify zero I/O errors and clean finalizer release.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "clone-flatten-stress")
		},
	}
	addTestFlags(flattenTestCmd.Flags())

	forkTestCmd := &cobra.Command{
		Use:           "snapshot-fork-lifecycle",
		Short:         "Run snapshot fork divergence and branch isolation test (High)",
		Long:          "Take multiple point-in-time snapshots of distinct dataset revisions, restore independent clones, write divergent data, and verify strict branch isolation.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "snapshot-fork-lifecycle")
		},
	}
	addTestFlags(forkTestCmd.Flags())

	blockTestCmd := &cobra.Command{
		Use:           "block-lifecycle",
		Short:         "Run raw block mode snapshot and clone lifecycle test (Medium)",
		Long:          "Run raw block mode (volumeMode: Block) snapshot and clone chain test with crc32c block verification and discard/alignment testing.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "block-lifecycle")
		},
	}
	addTestFlags(blockTestCmd.Flags())

	burstTestCmd := &cobra.Command{
		Use:           "snapshot-burst-storm",
		Short:         "Run snapshot burst and CSI rate-limiting storm test (Medium)",
		Long:          "Trigger a rapid burst of simultaneous snapshots to test CSI controller rate-limiting, thread pool exhaustion, and batch deletion.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "snapshot-burst-storm")
		},
	}
	addTestFlags(burstTestCmd.Flags())

	cephfsRWXTestCmd := &cobra.Command{
		Use:           "cephfs-rwx-lifecycle",
		Short:         "Run CephFS ReadWriteMany multi-pod snapshot and clone test (Medium)",
		Long:          "Create a shared CephFS RWX volume mounted by multiple concurrent pods, snapshot and clone the volume, and verify MDS capability coherency across nodes.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "cephfs-rwx-lifecycle")
		},
	}
	addTestFlags(cephfsRWXTestCmd.Flags())

	bsciTestCmd := &cobra.Command{
		Use:           "block-snap-clone-integrity",
		Short:         "Run Block PVC snapshot→clone byte-level data integrity test (Critical)",
		Long:          "Write known byte-patterns at fixed offsets (64/128/256/512 MiB) on a raw Block PVC, snapshot the PVC, delete the source, restore a clone from the snapshot, take a second snapshot while the clone is mounted, then verify every region and the full-device SHA-256 on the clone to detect silent data corruption.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "block-snap-clone-integrity")
		},
	}
	addTestFlags(bsciTestCmd.Flags())

	bsiTestCmd := &cobra.Command{
		Use:           "block-snapshot-integrity",
		Short:         "Run Block PVC snapshot byte-level data integrity test (Critical)",
		Long:          "Write known byte-patterns at fixed offsets (64/128/256/512 MiB) on a raw Block PVC, snapshot the PVC, delete the source, restore a PVC from the snapshot, and verify every region and the full-device SHA-256 on the restored volume.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "block-snapshot-integrity")
		},
	}
	addTestFlags(bsiTestCmd.Flags())

	bciTestCmd := &cobra.Command{
		Use:           "block-clone-integrity",
		Short:         "Run Block PVC clone byte-level data integrity test (Critical)",
		Long:          "Write known byte-patterns at fixed offsets (64/128/256/512 MiB) on a raw Block PVC, clone the PVC directly (no snapshot), delete the source, and verify every region and the full-device SHA-256 on the clone.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, "block-clone-integrity")
		},
	}
	addTestFlags(bciTestCmd.Flags())

	sensitiveTestCmd := &cobra.Command{
		Use:           workload.TestSensitiveInfoLeak,
		Short:         "Scan the logs of every pod and container in a namespace for sensitive information (Critical)",
		Long:          "Read the logs of every pod and every container (init, regular, sidecar and ephemeral, plus the previous log of restarted containers) in --namespace, default openshift-storage, and match them against password, token, API key, private key and credential patterns. Matched values are masked in all output. Read-only: it creates, changes and deletes nothing, and runs no workload.",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeTestRun(cmd, workload.TestSensitiveInfoLeak)
		},
	}
	addSensitiveFlags(sensitiveTestCmd.Flags())

	testCmd.AddCommand(snapTestCmd, cloneTestCmd, inflightTestCmd, expandTestCmd, flattenTestCmd, forkTestCmd, blockTestCmd, burstTestCmd, cephfsRWXTestCmd, bsciTestCmd, bsiTestCmd, bciTestCmd, sensitiveTestCmd)
	runCmd.AddCommand(fioCmd, objectCmd, testCmd)
	return runCmd
}

func executeTestRun(cmd *cobra.Command, testType string) error {
	cfg, err := prepareTestRun(cmd, testType)
	if err != nil {
		return err
	}
	configPath, err := cmd.Flags().GetString("config")
	if err != nil {
		return err
	}
	if cfg.Cluster.DryRun {
		return workload.DryRunTest(cfg, testType)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return startTestRun(ctx, cfg, testType, configPath)
}

func prepareTestRun(cmd *cobra.Command, testType string) (*config.Config, error) {
	configPath, err := cmd.Flags().GetString("config")
	if err != nil {
		return nil, err
	}
	cfg := config.NewDefault()
	if configPath != "" {
		loaded, err := config.Load(configPath)
		if err != nil {
			return nil, err
		}
		cfg = loaded
		if len(cfg.Tools.VDBench) > 0 {
			log.Printf("WARNING: tools.vdbench is set but not supported yet; ignoring")
		}
		if len(cfg.Tools.SmallFiles) > 0 {
			log.Printf("WARNING: tools.smallfiles is set but not supported yet; ignoring")
		}
	}
	if err := config.ApplyChangedFlags(cmd.Flags(), cfg); err != nil {
		return nil, err
	}
	if testType == workload.TestSensitiveInfoLeak {
		// The scan reads an existing namespace. Its default is the ODF
		// namespace, and it must keep that name: the run id is appended only
		// to a namespace that was not set explicitly.
		if !cfg.Cluster.NamespaceExplicit {
			cfg.Cluster.Namespace = config.DefaultSensitiveNamespace
			cfg.Cluster.NamespaceExplicit = true
		}
		if err := config.ValidateSensitive(cfg); err != nil {
			return nil, err
		}
	}
	if err := config.Validate(cfg); err != nil {
		return nil, err
	}
	if err := config.ApplyRunID(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// addSensitiveFlags registers the flags specific to check-sensitive-info-leak.
// The namespace is declared here so its default reads openshift-storage in
// help instead of the inherited odf-io-stress.
func addSensitiveFlags(fs *pflag.FlagSet) {
	def := config.NewDefault()
	fs.StringP("namespace", "N", config.DefaultSensitiveNamespace,
		"Namespace whose pod logs are scanned. The run id is never appended to it")
	fs.String("sensitive-patterns-file", def.Cluster.Sensitive.PatternsFile,
		"YAML or JSON file of extra detection patterns (and disable_patterns) merged over the built-in ones")
	fs.Int64("sensitive-max-log-bytes", def.Cluster.Sensitive.MaxLogBytes,
		"Maximum bytes read from each container log, from the start of the log; 0 reads everything")
}

func addTestFlags(fs *pflag.FlagSet) {
	def := config.NewDefault()
	if fs.Lookup("depth") == nil {
		fs.Int("depth", def.Cluster.Depth, "Number of snapshot/clone levels in the chain. Each new snapshot or clone is created from the previous one.")
	}
	if fs.Lookup("run-loop") == nil {
		fs.Int("run-loop", def.Cluster.RunLoop, "Number of times the complete lifecycle operation should be repeated.")
	}
	if fs.Lookup("count") == nil {
		fs.IntP("count", "c", def.Cluster.Count, "Number of parallel snapshot or clone operations configured.")
	}
	if fs.Lookup("config") == nil {
		fs.String("config", "", "Path to YAML/JSON config file")
	}
	if fs.Lookup("kubeconfig") == nil {
		fs.String("kubeconfig", def.Cluster.Kubeconfig, "Path to kubeconfig (default: KUBECONFIG or ~/.kube/config)")
	}
	if fs.Lookup("namespace") == nil {
		fs.StringP("namespace", "N", def.Cluster.Namespace, namespaceUsage)
	}
	if fs.Lookup("run-id") == nil {
		fs.String("run-id", "", runIDUsage)
	}
	if fs.Lookup("initial-cleanup") == nil {
		fs.Bool("initial-cleanup", def.Cluster.InitialCleanup, initialCleanupUsage)
	}
	if fs.Lookup("prefix") == nil {
		fs.StringP("prefix", "p", def.Cluster.Prefix, "Resource name prefix")
	}
	if fs.Lookup("results-dir") == nil {
		fs.String("results-dir", def.Cluster.ResultsDir, "Directory for report.json and summary.json (default: results/<timestamp>)")
	}
	if fs.Lookup("timeout") == nil {
		fs.DurationP("timeout", "t", def.Cluster.WaitTimeout.Duration(), "Wait timeout for PVC/pod readiness")
	}
	if fs.Lookup("clone-timeout") == nil {
		fs.Duration("clone-timeout", def.Cluster.CloneTimeout.Duration(), "Timeout for clone/restore PVC Bound waits")
	}
	if fs.Lookup("no-cleanup") == nil {
		fs.Bool("no-cleanup", def.Cluster.NoCleanup, "Skip resource cleanup on exit")
	}
	if fs.Lookup("dry-run") == nil {
		fs.Bool("dry-run", def.Cluster.DryRun, "Emit YAML manifests without creating resources")
	}
	if fs.Lookup("rbd-storage-class") == nil {
		fs.String("rbd-storage-class", def.Cluster.RBD.StorageClass, "RBD StorageClass name")
	}
	if fs.Lookup("cephfs-storage-class") == nil {
		fs.String("cephfs-storage-class", def.Cluster.CephFS.StorageClass, "CephFS StorageClass name")
	}
	if fs.Lookup("pvc-size") == nil {
		fs.String("pvc-size", def.Cluster.PVCSize, "PVC size")
	}
	if fs.Lookup("image") == nil {
		fs.StringP("image", "i", def.Tools.FIO.Image, "FIO container image")
	}
	if fs.Lookup("snapshot-class") == nil {
		fs.String("snapshot-class", def.Cluster.SnapshotClass, "Override VolumeSnapshotClass")
	}
	if fs.Lookup("seed-size") == nil {
		fs.String("seed-size", def.Cluster.SeedSize, "Block integrity seed/verify extent")
	}
	if fs.Lookup("expand-factor") == nil {
		fs.Int("expand-factor", def.Cluster.ExpandFactor, "PVC expand size multiplier for clone expansion testing")
	}
	addCheckFlags(fs)
}

// addCheckFlags registers the cluster-level oracles. They are shared by run
// and run test, and both are off by default so an existing command line
// behaves exactly as it did before.
func addCheckFlags(fs *pflag.FlagSet) {
	def := config.NewDefault()
	if fs.Lookup("health-gate") == nil {
		fs.Bool("health-gate", def.Cluster.Checks.HealthGate,
			"Snapshot Ceph, ODF pod and Warning-event state before and after the run, and scrape operator errors; fail a passing run that degraded the cluster")
	}
	if fs.Lookup("leak-check") == nil {
		fs.Bool("leak-check", def.Cluster.Checks.LeakCheck,
			"Reconcile RBD images, CephFS subvolumes and ceph-csi omap keys against Kubernetes; fail a passing run that leaked one")
	}
	if fs.Lookup("resource-check") == nil {
		fs.Bool("resource-check", def.Cluster.Checks.ResourceCheck,
			"Analyze node and namespace CPU and memory consumption to detect ODF product bugs (memory leaks, excessive CPU, OOM risk)")
	}
	if fs.Lookup("ceph-tools-namespace") == nil {
		fs.String("ceph-tools-namespace", def.Cluster.Checks.ToolsNS,
			"Namespace holding the rook-ceph-tools pod and the ODF components")
	}
	if fs.Lookup("leak-confirm-delay") == nil {
		fs.Duration("leak-confirm-delay", def.Cluster.Checks.ConfirmDelay.Duration(),
			"Gap between the leak check's two passes; an orphan must survive it to be reported")
	}
}

func objectBackendArgs(cmd *cobra.Command, args []string) error {
	if len(args) > 1 {
		return &plainUsageError{msg: "object accepts one backend: noobaa or rgw\n\n  odf-io-stress run object noobaa\n  odf-io-stress run object rgw"}
	}
	if len(args) == 1 && args[0] != config.BackendNooBaa && args[0] != config.BackendRGW {
		return &plainUsageError{msg: fmt.Sprintf("unknown object backend %q\n\n  odf-io-stress run object noobaa\n  odf-io-stress run object rgw", args[0])}
	}
	return nil
}

func executeRun(cmd *cobra.Command, workloadName, backend string) error {
	cfg, err := prepareRun(cmd, workloadName, backend)
	if err != nil {
		return err
	}
	configPath, err := cmd.Flags().GetString("config")
	if err != nil {
		return err
	}
	recipe := ""
	if cmd.Flags().Lookup("recipe") != nil {
		recipe, err = cmd.Flags().GetString("recipe")
		if err != nil {
			return err
		}
	}
	if cfg.Cluster.DryRun {
		if err := resolveDryRunObject(cfg); err != nil {
			return err
		}
		return workload.DryRun(cfg)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return startRun(ctx, cfg, configPath, recipe)
}

func prepareRun(cmd *cobra.Command, workloadName, backend string) (*config.Config, error) {
	configPath, err := cmd.Flags().GetString("config")
	if err != nil {
		return nil, err
	}
	recipe := ""
	if cmd.Flags().Lookup("recipe") != nil {
		recipe, err = cmd.Flags().GetString("recipe")
		if err != nil {
			return nil, err
		}
	}
	cfg := config.NewDefault()
	if configPath != "" {
		loaded, err := config.Load(configPath)
		if err != nil {
			return nil, err
		}
		cfg = loaded
		if len(cfg.Tools.VDBench) > 0 {
			log.Printf("WARNING: tools.vdbench is set but not supported yet; ignoring")
		}
		if len(cfg.Tools.SmallFiles) > 0 {
			log.Printf("WARNING: tools.smallfiles is set but not supported yet; ignoring")
		}
	}
	if recipe != "" {
		if err := config.ApplyRecipe(cfg, recipe); err != nil {
			return nil, err
		}
	}
	if err := config.ApplyChangedFlags(cmd.Flags(), cfg); err != nil {
		return nil, err
	}
	switch workloadName {
	case "fio":
		if err := applyFIOWorkload(cmd, cfg); err != nil {
			return nil, err
		}
	case "object":
		if err := applyObjectWorkload(cmd, cfg, backend); err != nil {
			return nil, err
		}
	}
	if cfg.Cluster.SustainRuntime == 0 {
		cfg.Cluster.SustainRuntime = cfg.Tools.FIO.Runtime * 3
	}
	config.ApplyObjectOnly(cfg)
	if err := config.Validate(cfg); err != nil {
		return nil, err
	}
	config.ApplyWriteVerify(cfg)
	config.ApplySetupOnly(cfg)
	config.ApplyObjectOnly(cfg)
	if err := config.ApplyRunID(cfg); err != nil {
		return nil, err
	}
	if err := workload.EnsureObjectSeed(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// applyFIOWorkload keeps a fio command on the volume suite unless --object is set.
func applyFIOWorkload(cmd *cobra.Command, cfg *config.Config) error {
	if cmd.Flags().Changed("object-only") {
		only, err := cmd.Flags().GetBool("object-only")
		if err != nil {
			return err
		}
		if only {
			return &plainUsageError{msg: "run fio does not take --object-only\n\n  odf-io-stress run object"}
		}
	}
	cfg.Tools.Object.Only = false
	if !cmd.Flags().Changed("object") {
		cfg.Tools.Object.Enabled = false
	}
	return nil
}

// applyObjectWorkload makes `run object` an object-only run and applies the backend word.
func applyObjectWorkload(cmd *cobra.Command, cfg *config.Config, backend string) error {
	cfg.Tools.Object.Enabled = true
	cfg.Tools.Object.Only = true
	if backend == "" {
		return nil
	}
	if cmd.Flags().Changed("object-backend") {
		got, err := cmd.Flags().GetString("object-backend")
		if err != nil {
			return err
		}
		if got != backend {
			return &plainUsageError{msg: fmt.Sprintf("object backend %q does not match --object-backend %q\n\n  odf-io-stress run object %s\n  odf-io-stress run object %s", backend, got, backend, got)}
		}
	}
	cfg.Tools.Object.Backend = backend
	return nil
}

func addRunFlags(fs *pflag.FlagSet, mode runFlagMode) {
	def := config.NewDefault()
	obj := def.Tools.Object
	fio := mode != runFlagsObject

	fs.String("config", "", "Path to YAML/JSON config file")
	if fio {
		fs.String("recipe", "", "Named run: smoke, write-verify, app-vm, app-database, or full. Explicit flags override it")
	}
	fs.String("kubeconfig", def.Cluster.Kubeconfig, "Path to kubeconfig (default: KUBECONFIG or ~/.kube/config)")
	fs.StringP("namespace", "N", def.Cluster.Namespace, namespaceUsage)
	fs.String("run-id", "", runIDUsage)
	fs.Bool("initial-cleanup", def.Cluster.InitialCleanup, initialCleanupUsage)
	fs.StringP("prefix", "p", def.Cluster.Prefix, "Resource name prefix")
	fs.String("results-dir", def.Cluster.ResultsDir, "Directory for report.json and summary.json (default: results/<timestamp>)")
	fs.DurationP("timeout", "t", def.Cluster.WaitTimeout.Duration(), "Wait timeout for PVC/pod readiness")
	fs.Bool("no-cleanup", def.Cluster.NoCleanup, "Skip resource cleanup on exit")
	fs.Bool("dry-run", def.Cluster.DryRun, "Emit YAML manifests without creating resources")
	fs.Int("max-parallel", def.Cluster.MaxParallelPods, "Max concurrent pods (0=unlimited)")
	addCheckFlags(fs)

	if fio {
		fs.IntP("num-pvc", "n", def.Cluster.RBD.NumPVC, "Set both RBD and CephFS PVC counts")
		fs.Int("rbd-num-pvc", def.Cluster.RBD.NumPVC, "RBD PVC/pod pairs (alone: CephFS=0)")
		fs.Int("cephfs-num-pvc", def.Cluster.CephFS.NumPVC, "CephFS PVC/pod pairs (alone: RBD=0)")
		fs.String("rbd-storage-class", def.Cluster.RBD.StorageClass, "RBD StorageClass name")
		fs.String("cephfs-storage-class", def.Cluster.CephFS.StorageClass, "CephFS StorageClass name")
		fs.String("pvc-size", def.Cluster.PVCSize, "PVC size")
		fs.StringP("image", "i", def.Tools.FIO.Image, "FIO container image")
		fs.IntP("runtime", "r", def.Tools.FIO.Runtime, "FIO runtime in seconds")
		fs.StringP("bs", "b", def.Tools.FIO.BlockSize, "FIO block size in bytes")
		fs.String("offset", def.Tools.FIO.Offset, "FIO offset in bytes")
		fs.String("fio-size", def.Tools.FIO.Size, "FIO file/device size")
		fs.String("seed-size", def.Cluster.SeedSize, "Block integrity seed/verify extent (sequential, non-time-based)")
		fs.Duration("clone-timeout", def.Cluster.CloneTimeout.Duration(), "Timeout for clone/restore PVC Bound waits (CephFS; RBD uses --timeout)")
		fs.StringP("format", "f", def.Tools.FIO.OutputFormat, "FIO output format: json, normal")
		fs.Int("lifecycle-interval", def.Cluster.LifecycleInterval, "Run lifecycle ops on every Nth pod")
		fs.Bool("skip-lifecycle", def.Cluster.SkipLifecycle, "Skip lifecycle storm and verify phases")
		fs.Bool("skip-fio-stress", def.Cluster.SkipFIOStress, "Skip FIO stress phase")
		fs.Bool("write-verify", def.Cluster.WriteVerify, "Run FIO write+immediate crc32c verify only (skips stress suite and lifecycle)")
		fs.Bool("setup-only", def.Cluster.SetupOnly, "Create PVCs and pods, wait until Ready, then exit (no FIO/lifecycle; implies --no-cleanup)")
		fs.Int("expand-factor", def.Cluster.ExpandFactor, "PVC expand size multiplier")
		fs.String("snapshot-class", def.Cluster.SnapshotClass, "Override VolumeSnapshotClass")
		fs.Int("sustain-runtime", def.Cluster.SustainRuntime, "Sustain workload duration (default: runtime*3)")
		fs.Int("max-parallel-provision", def.Cluster.MaxParallelProvision, "Max in-flight PVC create, bind, pod create, clone, restore, and expand operations")
		fs.Bool("sequential", !def.Tools.FIO.Parallel, "Run FIO workloads sequentially")
		fs.String("app-type", "", "Comma-separated app workload profiles from tools.fio.app_suites (built-ins: "+strings.Join(config.ValidAppTypes(nil), ", ")+")")
		fs.Bool("object", obj.Enabled, "Run the object workload in the same namespace as FIO")
		fs.Bool("object-only", obj.Only, "Run only the object workload (no PVCs or FIO)")
	}

	fs.String("object-backend", config.BackendNooBaa, "Object backend: noobaa or rgw")
	fs.String("object-profile", obj.Profile, "Object profile: smoke, standard, scale, or large")
	fs.String("object-image", obj.Image, "Custom object worker image (overrides the profile and config file)")
	fs.Int("object-buckets", obj.Buckets, "Number of object buckets")
	fs.Int("object-count", obj.ObjectsPerBucket, "Objects per bucket")
	fs.String("object-size-mix", config.FormatSizeMix(obj.SizeMix), "Weighted object sizes, for example 4KB:60,1MB:30,16MB:10")
	fs.Int("object-workers", obj.Workers, "Worker pods per object phase")
	fs.Int("object-concurrency", obj.WorkerConcurrency, "Concurrent S3 operations inside each worker pod")
	fs.Bool("object-track-inflight", obj.TrackInflight, "Flag and count uploads that overlap another upload of the same key; never serialises uploads")
	fs.String("object-key-layout", obj.KeyLayout, "Object key layout: hashed, flat, or deep")
	fs.String("object-verify", obj.VerifyMode, "Object verify mode: full, etag, or sample")
	fs.Int("object-versioned", obj.VersionedBuckets, "How many buckets have versioning enabled")
	fs.String("object-phases", strings.Join(obj.Phases, ","), "Comma-separated object phases")
	fs.String("object-delete-mode", obj.DeleteMode, "Object delete mode: recursive, obc-only, or both")
	fs.String("object-storage-class", obj.StorageClass, "ObjectBucketClaim StorageClass")
	fs.Duration("object-obc-delete-timeout", obj.OBCDeleteTimeout.Duration(), "Wait for ObjectBucketClaim deletion")
	fs.String("object-provisioning", obj.Provisioning, "Bucket provisioning: obc or s3")
	fs.String("object-seed", "", "Hex seed; reproduces a prior object run")
	fs.Bool("object-resume", false, "Reuse buckets from --object-seed; requires an object-only run and does not delete the namespace")
	fs.Bool("object-insecure-tls", obj.InsecureTLS, "Skip S3 TLS verification (logged)")
	fs.Bool("object-force", obj.Force, "Run the object workload even when the capacity preflight fails")
	fs.Duration("object-duration", obj.Duration.Duration(), "Hold the write and read phases under load for this long; 0 walks the objects once")
	fs.Bool("object-events", obj.Events, "Record every S3 call as NDJSON in the results directory")
	fs.Int("object-event-sample", obj.EventSampleRate, "Record 1 in N successful S3 calls; errors and retries are always recorded")

	switch mode {
	case runFlagsFIO:
		_ = fs.MarkHidden("object-only")
	case runFlagsObject:
		_ = fs.MarkHidden("object-backend")
	}
}
