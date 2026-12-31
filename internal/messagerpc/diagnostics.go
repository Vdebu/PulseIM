package messagerpc

import (
	"encoding/json"
	"net/http"
)

// DiagnosticsHandler is a read-only local gateway snapshot, not a dependency
// readiness probe. Mount only on an explicitly enabled loopback HTTP listener.
func (c *Client) DiagnosticsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(c.Snapshot())
	})
}
