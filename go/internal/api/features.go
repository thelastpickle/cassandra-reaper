package api

import "net/http"

// features is the body of GET /reaper/features: which of Java's features this server has.
// Kept for API compatibility: the old UI (src/ui/app/observable.js featuresSubject) hid what is
// false; the bundled UI no longer calls it.
type features struct {
	Snapshots  bool `json:"snapshots"`
	DiagEvents bool `json:"diagEvents"`
	NodeStats  bool `json:"nodeStats"` // node stats other than tokens
	JMX        bool `json:"jmx"`
}

// featuresHandler answers GET /reaper/features. Go only: Java has no such route (the old UI
// treated its 404 as every feature present). Kept for API compatibility; the bundled UI no
// longer calls it.
func featuresHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = writeJSON(w, http.StatusOK, features{})
	})
}
