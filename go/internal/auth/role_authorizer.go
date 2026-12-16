package auth

// Java member              | Go member | Notes
// -------------------------|-----------|-----------------------------------------------------------
// RoleAuthorizer.authorize | Authorize | The request method is passed in. Java's null-request-context branch ("user" denied) is unreachable in Go: the method is always known.

// Authorize reports whether user may call a route that allows role with the given HTTP method.
// Operators may do everything; "user" may only read (GET, OPTIONS) whatever the route's role;
// any other role must match the route's role exactly.
//
// Java: RoleAuthorizer.authorize
func Authorize(user User, role, method string) bool {
	// Operator role has all permissions
	if user.HasRole("operator") {
		return true
	}
	// Users with "user" role can only perform read operations (GET), regardless of required role
	if user.HasRole("user") {
		return method == "GET" || method == "OPTIONS"
	}
	// For other roles, check if user has the exact required role
	return user.HasRole(role)
}
