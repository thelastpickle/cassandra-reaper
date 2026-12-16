package api

// Java member                      | Go member                 | Notes
// ---------------------------------|---------------------------|----------------------------------------
// RequestUtils.isCorsEnabled       | Server.corsEnabled        | Set once from Config.EnableCrossOrigin; Java's mutable static has no Go equivalent.
// RequestUtils.setCorsEnabled      | (none)                    | See isCorsEnabled.
// RequestUtils.getSessionTimeout   | (none)                    | No reader in Java main code; the JWT expiry comes from AccessControl.SessionTimeout (RGO-36).
// RequestUtils.setSessionTimeout   | (none)                    | Same.
// RequestUtils.isOptionsRequest    | isOptionsRequest          | Java uses it nowhere today; the auth filters do not either (the router answers OPTIONS before them).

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
