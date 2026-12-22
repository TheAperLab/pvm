package api

import (
	"encoding/json"
	"net/http"
	"os"

	"uml-container/internal/snapshot"
	"uml-container/internal/state"

	"github.com/labstack/echo/v4"
)

// registerMCP exposes read-only task operations over the stateless MCP HTTP
// transport. Authentication is the same as the other task endpoints.
func registerMCP(api *echo.Group) {
	api.POST("/tasks/:id/mcp", func(c echo.Context) error {
		id := c.Param("id")
		if !idRegex.MatchString(id) {
			return c.NoContent(http.StatusNotFound)
		}
		st, err := state.LoadState(id)
		if err != nil || !canAccessE2BSandbox(c, st) {
			return c.NoContent(http.StatusNotFound)
		}
		if st.MCP == "" && os.Getenv("PVM_MCP_ENABLED") != "1" {
			return c.NoContent(http.StatusNotFound)
		}
		// Browser transports must not use an untrusted Origin with operator credentials.
		if origin := c.Request().Header.Get("Origin"); origin != "" &&
			origin != "https://"+c.Request().Host && origin != "http://"+c.Request().Host {
			return c.NoContent(http.StatusForbidden)
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		fail := func(code int, message string) error {
			return c.JSON(http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID,
				"error": map[string]any{"code": code, "message": message}})
		}
		if err := c.Bind(&req); err != nil {
			return fail(-32700, "parse error")
		}
		if req.JSONRPC != "2.0" || req.Method == "" {
			return fail(-32600, "invalid request")
		}
		if req.ID == nil {
			return c.NoContent(http.StatusAccepted)
		}
		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": "2025-03-26",
				"capabilities": map[string]any{"tools": map[string]any{}},
				"serverInfo":   map[string]string{"name": "picovm", "version": "1"},
			}
		case "ping":
			result = map[string]any{}
		case "tools/list":
			schema := map[string]any{"type": "object", "additionalProperties": false}
			result = map[string]any{"tools": []map[string]any{
				{"name": "task_status", "description": "Read the current sandbox state", "inputSchema": schema},
				{"name": "list_snapshots", "description": "List snapshots for this sandbox", "inputSchema": schema},
				{"name": "task_metrics", "description": "Read host-side sandbox metrics", "inputSchema": schema},
			}}
		case "tools/call":
			var params struct {
				Name      string                     `json:"name"`
				Arguments map[string]json.RawMessage `json:"arguments"`
			}
			if err := json.Unmarshal(req.Params, &params); err != nil || len(params.Arguments) != 0 {
				return fail(-32602, "tool accepts no arguments")
			}
			var data any
			switch params.Name {
			case "task_status":
				data = buildE2BSandboxInfo(st)
			case "task_metrics":
				data = taskMetricsView(id)
			case "list_snapshots":
				ss, err := snapshot.ListEventSnapshots(id)
				if err != nil {
					return fail(-32603, "unable to list snapshots")
				}
				// Expose only public identifiers. Backing image paths and audit
				// references belong to the operator-facing snapshot API.
				items := make([]map[string]any, 0, len(ss))
				for _, snap := range ss {
					items = append(items, map[string]any{"id": snap.ID, "createdAt": snap.CreatedAt})
				}
				data = items
			default:
				return fail(-32602, "unknown tool")
			}
			encoded, err := json.Marshal(data)
			if err != nil {
				return fail(-32603, "unable to encode tool result")
			}
			result = map[string]any{"content": []map[string]string{{"type": "text", "text": string(encoded)}}}
		default:
			return fail(-32601, "method not found")
		}
		return c.JSON(http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	})
}
