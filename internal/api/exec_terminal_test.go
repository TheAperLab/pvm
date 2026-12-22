package api

import (
	"testing"

	"uml-container/internal/policy"
	"uml-container/internal/state"
)

// /api/exec must reject tasks in a terminal/failed/quarantined state with
// 409 instead of running tools against a dead sandbox (default-deny
// discipline). The suspended-task behavior stays pinned by
// TestServer_ExecAutoResumeStillWorks.
func TestServer_ExecRejectsUnusableTask(t *testing.T) {
	t.Setenv("PVM_CGROUP_ROOT", t.TempDir())
	base := bootServer(t)

	gw := policy.NewGateway([]policy.Rule{
		{Name: "read_file", Action: policy.ActionAllow},
	}, nil)

	for _, tc := range []struct {
		id     string
		status state.Status
	}{
		{"tk-exec-exited", state.StatusExited},
		{"tk-exec-stopped", state.StatusStopped},
		{"tk-exec-failed", state.StatusFailed},
		{"tk-exec-quarantined", state.StatusQuarantined},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			RegisterPolicyGateway(tc.id, gw)
			t.Cleanup(func() { UnregisterPolicyGateway(tc.id) })
			seedLifecycleTask(t, tc.id, tc.status, "", false)
			resp, out := doJSON(t, "POST", base, "/api/exec?task="+tc.id, map[string]string{"cmd": "read_file"})
			if resp.StatusCode != 409 {
				t.Fatalf("exec status=%d body=%v, want 409", resp.StatusCode, out)
			}
		})
	}
}
