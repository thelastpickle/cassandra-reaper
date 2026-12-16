package auth

// Java member     | Go member    | Notes
// ----------------|--------------|------------------------------------------------------------
// User(name, ...) | User{}       | Roles are kept sorted and deduplicated (Java: a Set).
// getName         | User.Name    |
// getRoles        | User.Roles   | Java's HashSet order is unspecified; Go sorts.
// hasRole         | User.HasRole |
// equals/hashCode | (none)       | Only Jersey's SecurityContext used them; nothing compares users.
// toString        | (none)       | Debug output only.

import "slices"

// User is an authenticated principal: a name and its roles.
type User struct {
	Name  string
	Roles []string // sorted, deduplicated
}

// HasRole reports whether u has role.
//
// Java: User.hasRole
func (u User) HasRole(role string) bool { return slices.Contains(u.Roles, role) }

// normaliseRoles returns roles sorted and without duplicates, as a fresh slice.
func normaliseRoles(roles []string) []string {
	out := slices.Clone(roles)
	slices.Sort(out)
	return slices.Compact(out)
}
