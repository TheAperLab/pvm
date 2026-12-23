package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"uml-container/internal/state"
)

// Unknown and terminal backend states must surface as "unknown", never
// fall back to "running" (default-deny mapping, CubeSandbox 28301e32).
func TestE2BSandboxStateDefaultDeny(t *testing.T) {
	cases := map[state.Status]string{
		state.StatusRunning:      "running",
		state.StatusPending:      "running",
		state.StatusProvisioning: "running",
		state.StatusReady:        "running",
		state.StatusResuming:     "running",
		state.StatusSuspended:    "paused",
		state.StatusExited:       "unknown",
		state.StatusStopped:      "unknown",
		state.StatusFailed:       "unknown",
		state.StatusDestroy:      "unknown",
		state.StatusQuarantined:  "unknown",
		state.Status("weird"):    "unknown",
	}
	for status, want := range cases {
		if got := e2bSandboxState(&state.ContainerState{Status: status}); got != want {
			t.Errorf("e2bSandboxState(%q) = %q, want %q", status, got, want)
		}
	}
}

// The info view reports the persisted create-time template and shape; the
// template falls back to Name only for pre-Template-field states.
func TestBuildE2BSandboxInfoTemplateAndShape(t *testing.T) {
	st := &state.ContainerState{
		ID: "sbx1", Name: "generated-name", Template: "tpl-1",
		Status: state.StatusRunning, CPUCount: 1, MemoryMB: 512,
	}
	info := buildE2BSandboxInfo(st)
	if info.TemplateID != "tpl-1" || info.CPUCount != 1 || info.MemoryMB != 512 {
		t.Fatalf("info lost template/shape: %+v", info)
	}
	if info.State != "running" {
		t.Fatalf("state = %q, want running", info.State)
	}
	legacy := &state.ContainerState{ID: "sbx2", Name: "legacy-name", Status: state.StatusRunning}
	if got := sandboxTemplateID(legacy); got != "legacy-name" {
		t.Fatalf("legacy template fallback = %q, want legacy-name", got)
	}
}

// List ordering is deterministic across refreshes: StartedAt descending,
// sandbox ID ascending as the tie-breaker (CubeSandbox b8a57318).
func TestE2BCompatListStableOrder(t *testing.T) {
	e := newCompatEcho(t)
	base := time.Now().UTC()
	seed := []struct {
		id       string
		started  time.Time
		template string
	}{
		{"sbx-old", base.Add(-2 * time.Hour), "tpl-old"},
		{"sbx-b", base.Add(-time.Hour), ""},
		{"sbx-a", base.Add(-time.Hour), ""},
	}
	for _, s := range seed {
		if err := state.SaveState(s.id, &state.ContainerState{
			ID: s.id, Name: s.id, Status: state.StatusRunning,
			StartedAt: s.started, Template: s.template,
		}); err != nil {
			t.Fatal(err)
		}
	}
	rec := doCompat(t, e, http.MethodGet, "/sandboxes", "secret", "", false)
	if rec.Code != http.StatusOK {
		t.Fatalf("list: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var views []struct {
		SandboxID  string `json:"sandboxID"`
		TemplateID string `json:"templateID"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &views); err != nil {
		t.Fatal(err)
	}
	wantOrder := []string{"sbx-a", "sbx-b", "sbx-old"}
	if len(views) != len(wantOrder) {
		t.Fatalf("list returned %d views, want %d", len(views), len(wantOrder))
	}
	for i, want := range wantOrder {
		if views[i].SandboxID != want {
			t.Fatalf("list order[%d] = %q, want %q (full: %+v)", i, views[i].SandboxID, want, views)
		}
	}
	if views[2].TemplateID != "tpl-old" {
		t.Fatalf("list lost the persisted template: %+v", views[2])
	}
}

// refreshes with duration=-1 clears the deadline (runtime NEVER_TIMEOUT);
// a later ordinary refresh re-arms it.
func TestE2BCompatRefreshNeverExpire(t *testing.T) {
	e := newCompatEcho(t)
	if err := state.SaveState("sbxnever", &state.ContainerState{
		ID: "sbxnever", Name: "sbxnever", Status: state.StatusRunning,
		Deadline: time.Now().UTC().Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	rec := doCompat(t, e, http.MethodPost, "/sandboxes/sbxnever/refreshes", "secret", `{"duration":-1}`, false)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh -1: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	st, err := state.LoadState("sbxnever")
	if err != nil {
		t.Fatal(err)
	}
	if !st.Deadline.IsZero() {
		t.Fatalf("refresh -1 must clear the deadline, got %v", st.Deadline)
	}
	rec = doCompat(t, e, http.MethodPost, "/sandboxes/sbxnever/refreshes", "secret", `{"duration":60}`, false)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh 60: expected 200, got %d", rec.Code)
	}
	st, err = state.LoadState("sbxnever")
	if err != nil {
		t.Fatal(err)
	}
	if st.Deadline.IsZero() {
		t.Fatal("an ordinary refresh must re-arm the deadline after -1")
	}
}

func TestE2BCompatDeadlineWritesSerializeWithLifecycle(t *testing.T) {
	e := newCompatEcho(t)
	st := &state.ContainerState{ID: "sbx-freeze", Status: state.StatusRunning}
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	unlock, err := state.LockLifecycle(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	for _, tc := range []struct{ route, body string }{
		{"/refreshes", `{"duration":60}`},
		{"/connect", `{"timeout":60}`},
	} {
		rec := doCompat(t, e, http.MethodPost, "/sandboxes/"+st.ID+tc.route, "secret", tc.body, false)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s wrote while lifecycle was locked: %d, %s", tc.route, rec.Code, rec.Body)
		}
	}
	st.Status = state.StatusSuspended
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	unlock()
	rec := doCompat(t, e, http.MethodPost, "/sandboxes/"+st.ID+"/refreshes", "secret", `{"duration":60}`, false)
	if rec.Code != http.StatusOK {
		t.Fatalf("refresh of frozen sandbox: %d, %s", rec.Code, rec.Body)
	}
	current, err := state.LoadState(st.ID)
	if err != nil || current.Status != state.StatusSuspended || current.Deadline.IsZero() {
		t.Fatalf("refresh lost the frozen state or deadline: %+v, %v", current, err)
	}
}

// Connect refuses terminal sandboxes with 409 (and must not report them as
// successfully connected).
func TestE2BCompatConnectRejectsTerminal(t *testing.T) {
	e := newCompatEcho(t)
	if err := state.SaveState("sbxdead", &state.ContainerState{
		ID: "sbxdead", Name: "sbxdead", Status: state.StatusExited,
	}); err != nil {
		t.Fatal(err)
	}
	rec := doCompat(t, e, http.MethodPost, "/sandboxes/sbxdead/connect", "secret", `{}`, false)
	if rec.Code != http.StatusConflict {
		t.Fatalf("connect on exited sandbox: expected 409, got %d: %s", rec.Code, rec.Body.String())
	}
}
