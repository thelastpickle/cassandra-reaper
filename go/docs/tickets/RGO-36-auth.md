# RGO-36: Authentication and authorization

**Estimate:** 2d · **Depends on:** RGO-35 · **Spec:** REST API scope → Auth; Must-not-break list

## Scope
Package `internal/auth`. Port `auth/*.java` and the wiring in `ReaperApplication` (lines ~276–386).
1. **Users** (`UserStore`, `User`): from config (RGO-02). The admin user gets role `operator`;
   the read user gets role `user`. Startup validation errors match Java's messages: empty
   username, empty password, no roles, no users while auth is enabled, missing JWT secret.
   Password comparison is constant-time.
2. **`POST /login`** (`AuthLoginResource`): form `username`, `password`, `rememberMe`.
   - Blank username → 400 `Invalid credentials: missing username.`. Blank password → 400
     `... missing password.`. Bad credentials → 401 `Invalid credentials`.
   - Success → 200 JSON `{"token": "...", "username": "...", "roles": [...]}`.
   - JWT: HS256 with the secret bytes (check how Java derives the key: `Keys.hmacShaKeyFor(secret.getBytes(UTF_8))`
     or similar), `sub`=username, `roles` claim (an array), `iat`, and `exp` = now +
     `sessionTimeout` (PT10M), or +30 days with `rememberMe`. Tokens issued by Java must
     validate in Go and the reverse: test both directions.
   - Java has no logout endpoint and no `GET /jwt`. Don't add them. The UI logs out by dropping
     its token; confirm in `src/ui/app`.
3. **Request authentication** (`JwtAuthenticator`, `BasicAuthenticator`): `Authorization: Bearer <jwt>`
   first, then `Authorization: Basic`. The JWT check verifies signature and expiry and looks the
   user up in the store. Copy whether roles come from the token or the store.
4. **Authorization** (`RoleAuthorizer`, `@RolesAllowed`): a route table maps every kept endpoint
   to its roles. Copy each `@RolesAllowed` from the resources; the endpoint tickets list them.
   Reads need `user` or `operator`; mutations need `operator`. Not authenticated → 401, wrong
   role → 403, with the bodies Dropwizard returns (capture them; Dropwizard auth sends
   `WWW-Authenticate` headers too, so match them).
5. **Web UI guard** (`WebuiAuthenticationFilter`, applied to `/webui/*`): `login.html` and static
   assets pass through (copy the exact suffix and prefix list). Otherwise it looks for a JWT in
   the `Authorization: Bearer` header or the `jwtToken` cookie, and redirects to
   `<contextPath>/webui/login.html` when there is none or it is invalid.
6. **`REAPER_AUTH_ENABLED=false`**: everything is open, the login endpoint is not registered
   (check Java), and a warning is logged.

## Tests
Port `auth/JwtAuthenticatorTest`, `auth/WebuiAuthenticationFilterTest`,
`resources/auth/LoginResourceTest`, `resources/auth/JwtAuthenticationTest`, and
`resources/auth/RestPermissionsFilterTest`. LDAP tests (`EmbeddedLdapTest`,
`LoginResourceLdapTest`) cover no main-code feature, so skip them.

## Acceptance criteria
- Ported tests pass.
- A JWT minted by Java with the default secret is accepted by Go, and the reverse.

## Note from RGO-35
- Routes go through `api.Server.HandleApp` (Go 1.22 patterns); wrap each route's handler for its
  roles. The app chain is logging → panic recovery → CORS (when enabled) → path normalisation →
  router.
- CORS runs before routing and the router answers OPTIONS itself (Jersey's automatic OPTIONS
  response), so preflights never reach a per-route auth wrapper. In Java the CORS filter and
  Jersey's OPTIONS handling also run before the resource's `@RolesAllowed`; check Java's auth
  filters (Shiro, the JWT filter) for how they treat OPTIONS and match. `isOptionsRequest` is in
  `internal/api/request_utils.go`; `RequestUtils.sessionTimeout` was left for this ticket.
- Auth errors that Dropwizard generates use `writeError` / `writeStatusError`
  (`{"code":…,"message":…}`); string entities use `writeText` (see the RGO-38 note).
