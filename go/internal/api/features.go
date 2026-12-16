package api

import "net/http"

// features is the body of GET /reaper/features: which of Java's features this server has.
// The UI (src/ui/app/observable.js featuresSubject) hides what is false.
type features struct {
	Snapshots  bool `json:"snapshots"`
	DiagEvents bool `json:"diagEvents"`
	NodeStats  bool `json:"nodeStats"` // node stats other than tokens
	JMX        bool `json:"jmx"`
}

// featuresHandler answers GET /reaper/features. Go only: Java has no such route, and the UI
// treats its 404 as every feature present.
func featuresHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = writeJSON(w, http.StatusOK, features{})
	})
}
