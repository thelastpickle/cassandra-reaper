package auth

import "testing"

type authzCase struct {
	method, role string
	want         bool
}

func checkAuthorize(t *testing.T, u User, cases []authzCase) {
	t.Helper()
	for _, c := range cases {
		if got := Authorize(u, c.role, c.method); got != c.want {
			t.Errorf("Authorize(%v, %q, %s) = %v, want %v", u.Roles, c.role, c.method, got, c.want)
		}
	}
}

var (
	regularUser  = User{Name: "regular-user", Roles: []string{"user"}}
	operatorUser = User{Name: "operator-user", Roles: []string{"operator"}}
)

func TestRestPermissionsFilter_testOptionsRequestAccess(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"OPTIONS", "user", true}})
}

func TestRestPermissionsFilter_testUserReadAccess(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"GET", "user", true}})
}

func TestRestPermissionsFilter_testUserWriteAccessDenied(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"POST", "operator", false}, {"POST", "user", false}})
}

func TestRestPermissionsFilter_testUserCannotDoWriteOperationsRegardlessOfRequiredRole(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{
		{"GET", "user", true},
		{"GET", "operator", true}, // user can access operator endpoints with GET
		{"POST", "user", false},
		{"POST", "operator", false},
		{"PUT", "user", false},
		{"PUT", "operator", false},
		{"DELETE", "user", false},
		{"DELETE", "operator", false},
	})
}

func TestRestPermissionsFilter_testOperatorHasFullAccess(t *testing.T) {
	checkAuthorize(t, operatorUser, []authzCase{
		{"GET", "user", true},
		{"GET", "operator", true},
		{"POST", "user", true},
		{"POST", "operator", true},
		{"DELETE", "operator", true},
	})
}

func TestJwtAuthentication_testOperatorRoleAuthorization(t *testing.T) {
	checkAuthorize(t, operatorUser, []authzCase{
		{"POST", "operator", true},
		{"POST", "user", true}, // operator has all permissions
		{"POST", "any-role", true},
	})
}

func TestJwtAuthentication_testUserRoleAuthorization(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"GET", "user", true}, {"GET", "operator", true}})
}

func TestJwtAuthentication_testUserRoleCannotWriteOperations(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"POST", "operator", false}})
}

func TestJwtAuthentication_testUserWithoutRequiredRole(t *testing.T) {
	checkAuthorize(t, regularUser, []authzCase{{"POST", "operator", false}})
}

func TestRoleAuthorizer_otherRolesGoExtra(t *testing.T) {
	custom := User{Name: "c", Roles: []string{"auditor"}}
	checkAuthorize(t, custom, []authzCase{
		{"POST", "auditor", true},
		{"GET", "user", false},
		{"GET", "operator", false},
	})
	checkAuthorize(t, User{Name: "none"}, []authzCase{{"GET", "user", false}})
}
