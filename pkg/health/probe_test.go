package health

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func fakeExec(responses map[string][]byte) ExecFunc {
	return func(_ context.Context, cmd []string) ([]byte, error) {
		key := strings.Join(cmd, " ")
		out, ok := responses[key]
		if !ok {
			return nil, fmt.Errorf("unexpected command %q", key)
		}
		return out, nil
	}
}

func failingExec(msg string) ExecFunc {
	return func(_ context.Context, cmd []string) ([]byte, error) {
		return nil, fmt.Errorf("%s: %s", strings.Join(cmd, " "), msg)
	}
}

func TestTakeCollectsStatusAndBlocklist(t *testing.T) {
	exec := fakeExec(map[string][]byte{
		"ceph status --format json": []byte(healthyStatusJSON),
		"ceph osd blocklist ls":     []byte("10.0.0.1:0/1 2026-12-26T10:00:00.000000+0000\n"),
	})
	got := Take(context.Background(), exec, nil, "openshift-storage")
	if got.Err != "" {
		t.Fatalf("Err = %q", got.Err)
	}
	if got.Status.Health != "HEALTH_OK" {
		t.Errorf("Health = %q", got.Status.Health)
	}
	if got.Status.BlocklistedClients != 1 {
		t.Errorf("BlocklistedClients = %d", got.Status.BlocklistedClients)
	}
}

func TestTakeRecordsExecFailureInErr(t *testing.T) {
	got := Take(context.Background(), failingExec("exec: no such pod"), nil, "openshift-storage")
	if got == nil {
		t.Fatal("Take must never return nil")
	}
	if got.Err == "" {
		t.Error("want Err set")
	}
	if got.Status != nil {
		t.Error("want nil Status")
	}
}
