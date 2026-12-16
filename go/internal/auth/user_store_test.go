package auth

import (
	"slices"
	"testing"
)

// newLoginTestStore is LoginResourceTest.setUp's store.
func newLoginTestStore() *UserStore {
	s := NewUserStore()
	s.AddUser("admin", "admin", []string{"operator"})
	s.AddUser("user", "user", []string{"user"})
	return s
}

func TestLoginResource_testUserStoreAddedUsers(t *testing.T) {
	s := newLoginTestStore()

	admin, ok := s.FindUser("admin")
	if !ok || admin.Name != "admin" || !admin.HasRole("operator") {
		t.Fatalf("admin = %+v, %v", admin, ok)
	}
	regular, ok := s.FindUser("user")
	if !ok || regular.Name != "user" || !regular.HasRole("user") {
		t.Fatalf("user = %+v, %v", regular, ok)
	}
}

func TestLoginResource_testAuthentication(t *testing.T) {
	s := newLoginTestStore()
	cases := []struct {
		user, pass string
		want       bool
	}{
		{"admin", "admin", true},
		{"admin", "wrong", false},
		{"user", "user", true},
		{"user", "wrong", false},
		{"nonexistent", "password", false},
	}
	for _, c := range cases {
		if got := s.Authenticate(c.user, c.pass); got != c.want {
			t.Errorf("Authenticate(%q, %q) = %v, want %v", c.user, c.pass, got, c.want)
		}
	}
}

func TestUserStore_rolesAndReplaceGoExtra(t *testing.T) {
	s := NewUserStore()
	s.AddUser("u", "p1", []string{"user"})
	s.AddUser("u", "p2", []string{"user", "operator", "user"}) // later wins, as HashMap.put
	if s.Authenticate("u", "p1") || !s.Authenticate("u", "p2") {
		t.Fatal("the second AddUser did not replace the first")
	}
	u, _ := s.FindUser("u")
	if want := []string{"operator", "user"}; !slices.Equal(u.Roles, want) {
		t.Fatalf("roles = %v, want %v", u.Roles, want)
	}
	if u.HasRole("admin") {
		t.Fatal("HasRole(admin) = true")
	}
	if _, ok := s.FindUser("missing"); ok {
		t.Fatal("FindUser(missing) found a user")
	}
	if s.Authenticate("u", "") || s.Authenticate("", "") {
		t.Fatal("empty password authenticated")
	}
}
