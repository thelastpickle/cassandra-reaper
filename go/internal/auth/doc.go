// Package auth handles users, roles, JWT login, Bearer authentication and the web UI guard. It
// mirrors io.cassandrareaper.auth and the access control block of ReaperApplication.run.
//
// New builds an *Auth from config.AccessControl; nil means access control is off and every
// method passes requests through. api.New registers LoginHandler at POST /login, endpoint
// handlers wrap themselves with RolesAllowed, and the web UI handler with WebuiFilter.
//
// Tokens are byte-identical to Java's: the secret's bytes are the HMAC key and its length picks
// the algorithm (the default secret gives HS384), the header is {"alg":...} only and the claims
// are sub, roles, iat, exp. Roles always come from the user store, never from the token.
//
// Not ported:
//   - BasicAuthenticator. Java registers it in a second AuthDynamicFeature, which Jersey ignores,
//     so Basic credentials get 401 from Java (captured). Porting it would make Go accept requests
//     Java rejects; leaving it out matches Java.
//   - The LDAP tests (EmbeddedLdapTest, LoginResourceLdapTest): they cover no main-code feature.
//   - Java's session handler (JSESSIONID): set up, but nothing reads sessions.
//
// Ported tests keep Java's names: TestJwtAuthenticator_*, TestWebuiAuthenticationFilter_*,
// TestLoginResource_*, TestJwtAuthentication_*, TestRestPermissionsFilter_*.
package auth
