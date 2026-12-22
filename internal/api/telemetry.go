package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"uml-container/internal/fsjson"
	"uml-container/internal/metrics"
	"uml-container/internal/state"

	"github.com/labstack/echo/v4"
)

var telemetryDrops = metrics.Counter("pvm_telemetry_dropped_total", "Telemetry records dropped", "signal")

var deliveryClient = &http.Client{
	Timeout: 5 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func configuredEndpoint(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return nil, errors.New("endpoint must be an absolute HTTP URL without credentials, query or fragment")
	}
	if u.Scheme == "https" {
		return u, nil
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme == "http" && (u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())) {
		return u, nil
	}
	return nil, errors.New("endpoint must use TLS or loopback HTTP")
}

func sendTelemetry(endpoint string, payload any, id string) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if id != "" {
		req.Header.Set("Idempotency-Key", id)
	}
	res, err := deliveryClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("delivery status %d", res.StatusCode)
	}
	return nil
}

type httpSpan struct {
	TraceID      string `json:"traceId"`
	SpanID       string `json:"spanId"`
	ParentSpanID string `json:"parentSpanId,omitempty"`
	Name         string `json:"name"`
	Kind         int    `json:"kind"`
	Start        string `json:"startTimeUnixNano"`
	End          string `json:"endTimeUnixNano"`
	Status       struct {
		Code int `json:"code"`
	} `json:"status"`
}

func registerHTTPTracing(e *echo.Echo) error {
	raw := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
	appendPath := raw == ""
	if appendPath {
		raw = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	if raw == "" {
		return nil
	}
	u, err := configuredEndpoint(raw)
	if err != nil {
		return fmt.Errorf("OTLP: %w", err)
	}
	if appendPath {
		u.Path = strings.TrimRight(u.Path, "/") + "/v1/traces"
	}
	queue := make(chan httpSpan, 256)
	go func() {
		for first := range queue {
			batch := []httpSpan{first}
			for len(batch) < 64 && len(queue) > 0 {
				batch = append(batch, <-queue)
			}
			resource := map[string]any{"attributes": []any{
				map[string]any{"key": "service.name", "value": map[string]string{"stringValue": "picovm"}},
			}}
			payload := map[string]any{"resourceSpans": []any{
				map[string]any{"resource": resource, "scopeSpans": []any{map[string]any{"spans": batch}}},
			}}
			if err := sendTelemetry(u.String(), payload, ""); err != nil {
				for range batch {
					telemetryDrops.Inc("trace")
				}
			}
		}
	}()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			route := c.Path()
			if route == "" || route == "/healthz" || route == "/metrics" {
				return next(c)
			}
			start := time.Now()
			parent := strings.Split(c.Request().Header.Get("traceparent"), "-")
			traceID, parentID := traceIdentifier(16), ""
			if len(parent) == 4 && parent[0] == "00" && validTraceID(parent[1], 16) && validTraceID(parent[2], 8) {
				traceID, parentID = strings.ToLower(parent[1]), strings.ToLower(parent[2])
			}
			span := httpSpan{TraceID: traceID, ParentSpanID: parentID, SpanID: traceIdentifier(8),
				Name: c.Request().Method + " " + route, Kind: 2, Start: strconv.FormatInt(start.UnixNano(), 10)}
			if span.SpanID != "" && span.TraceID != "" {
				c.Response().Header().Set("traceparent", "00-"+span.TraceID+"-"+span.SpanID+"-01")
			}
			err := next(c)
			if err != nil || c.Response().Status >= 500 {
				span.Status.Code = 2
			}
			span.End = strconv.FormatInt(time.Now().UnixNano(), 10)
			if span.SpanID != "" && span.TraceID != "" {
				select {
				case queue <- span:
				default:
					telemetryDrops.Inc("trace")
				}
			}
			return err
		}
	})
	return nil
}

func traceIdentifier(size int) string {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return hex.EncodeToString(b)
}

func validTraceID(s string, size int) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == size && !bytes.Equal(b, make([]byte, size))
}

type lifecycleDelivery struct {
	ID       string       `json:"id"`
	Sandbox  string       `json:"sandbox_id"`
	Previous state.Status `json:"previous,omitempty"`
	Phase    state.Status `json:"phase"`
	Time     time.Time    `json:"time"`
}

func lifecycleEventsAfter(task *state.ContainerState, cursor string) []lifecycleDelivery {
	raw, _ := os.ReadFile(cursor)
	var after time.Time
	_ = json.Unmarshal(raw, &after)
	events := make([]lifecycleDelivery, 0, len(task.Transitions)+1)
	for i, transition := range task.Transitions {
		if transition.At.After(after) {
			events = append(events, lifecycleDelivery{
				ID:      fmt.Sprintf("%s/%d/%d", task.ID, transition.At.UnixNano(), i),
				Sandbox: task.ID, Previous: transition.From, Phase: transition.To, Time: transition.At,
			})
		}
	}
	if len(task.Transitions) == 0 {
		at := task.StartedAt
		if !task.EndedAt.IsZero() {
			at = task.EndedAt
		}
		if at.After(after) {
			events = append(events, lifecycleDelivery{
				ID:      fmt.Sprintf("%s/%d/%s", task.ID, at.UnixNano(), task.Status),
				Sandbox: task.ID, Phase: task.Status, Time: at,
			})
		}
	}
	return events
}

func preserveLifecycleTransitions(task *state.ContainerState, taskDir string) error {
	if task == nil || os.Getenv("PVM_LIFECYCLE_WEBHOOK_URL") == "" {
		return nil
	}
	events := lifecycleEventsAfter(task, filepath.Join(taskDir, ".lifecycle-cursor"))
	if len(events) == 0 {
		return nil
	}
	dir := filepath.Join(state.Root(), ".lifecycle-outbox")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for _, event := range events {
		_, eventIndex, _ := strings.Cut(strings.TrimPrefix(event.ID, task.ID+"/"), "/")
		name := fmt.Sprintf("%019d-%s-%s.json", event.Time.UnixNano(), task.ID, eventIndex)
		if err := fsjson.Write(filepath.Join(dir, name), event); err != nil {
			return err
		}
	}
	return nil
}

func queueLifecycleDeletion(id string, st *state.ContainerState) {
	if st == nil || os.Getenv("PVM_LIFECYCLE_WEBHOOK_URL") == "" {
		return
	}
	dir := filepath.Join(state.Root(), ".lifecycle-outbox")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		telemetryDrops.Inc("webhook")
		return
	}
	at := time.Now().UTC()
	event := lifecycleDelivery{
		ID: fmt.Sprintf("%s/%d/delete", id, at.UnixNano()), Sandbox: id,
		Previous: st.Status, Phase: state.StatusDestroy, Time: at,
	}
	name := fmt.Sprintf("%d-%s.json", at.UnixNano(), id)
	if err := fsjson.Write(filepath.Join(dir, name), event); err != nil {
		telemetryDrops.Inc("webhook")
	}
}

func deliverLifecycleEvents() {
	endpoint := os.Getenv("PVM_LIFECYCLE_WEBHOOK_URL")
	if endpoint == "" {
		return
	}
	u, err := configuredEndpoint(endpoint)
	if err != nil {
		return
	}
	dir := filepath.Join(state.Root(), ".lifecycle-outbox")
	if entries, err := os.ReadDir(dir); err == nil {
		for _, entry := range entries[:min(32, len(entries))] {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			raw, err := os.ReadFile(path)
			var event lifecycleDelivery
			if err != nil || json.Unmarshal(raw, &event) != nil || event.ID == "" {
				continue
			}
			if err := sendTelemetry(u.String(), event, event.ID); err != nil {
				return
			}
			_ = os.Remove(path)
		}
	}
	tasks, err := state.ListAll()
	if err != nil {
		return
	}
	for _, task := range tasks {
		dir, err := state.ContainerDir(task.ID)
		if err != nil {
			continue
		}
		cursor := filepath.Join(dir, ".lifecycle-cursor")
		for _, event := range lifecycleEventsAfter(task, cursor) {
			if err := sendTelemetry(u.String(), event, event.ID); err != nil {
				break
			}
			if err := fsjson.Write(cursor, event.Time); err != nil {
				break
			}
		}
	}
}
