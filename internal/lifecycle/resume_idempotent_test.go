package lifecycle

import (
	"testing"

	"uml-container/internal/state"
)

// Resume on an already-Running task is an idempotent success (the target
// state is reached), NOT an invalid transition — mirroring CubeSandbox
// cfb7f501. Any other non-Suspended state must still be rejected.
func TestResumeIdempotentWhenRunning(t *testing.T) {
	m, id := newPauseFixture(t, state.StatusRunning)
	if err := m.Resume(id); err != nil {
		t.Fatalf("resume of a running task must be a no-op success, got %v", err)
	}
	if got := mustStatus(t, id); got != state.StatusRunning {
		t.Fatalf("idempotent resume changed the status to %q", got)
	}
}
