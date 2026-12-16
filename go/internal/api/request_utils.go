package api

// Java member                      | Go member                 | Notes
// ---------------------------------|---------------------------|----------------------------------------
// RequestUtils.isCorsEnabled       | Server.corsEnabled        | Set once from Config.EnableCrossOrigin; Java's mutable static has no Go equivalent.
// RequestUtils.setCorsEnabled      | (none)                    | See isCorsEnabled.
// RequestUtils.getSessionTimeout   | RGO-36                    | Belongs to the session handling of RGO-36.
// RequestUtils.setSessionTimeout   | RGO-36                    | Same.
// RequestUtils.isOptionsRequest    | isOptionsRequest          | Java uses it nowhere today; RGO-36's auth filters may.

import (
	"net/http"
	"strings"
)

// isOptionsRequest reports whether r is an OPTIONS request, ignoring the method's case.
//
// Java: RequestUtils.isOptionsRequest
func isOptionsRequest(r *http.Request) bool {
	return r != nil && strings.EqualFold(r.Method, http.MethodOptions)
}
