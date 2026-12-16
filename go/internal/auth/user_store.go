package auth

// Java member            | Go member              | Notes
// -----------------------|------------------------|---------------------------------------------
// UserStore()            | NewUserStore           |
// addUser                | UserStore.AddUser      | A later user with the same name replaces the earlier one (HashMap.put).
// authenticate           | UserStore.Authenticate | Deliberate change: constant-time password comparison (Java: equals). Invisible to clients.
// findUser               | UserStore.FindUser     | Java's null becomes the bool.
// getUser                | UserStore.FindUser     | Java's Optional becomes the bool; same lookup as findUser.
// UserCredentials        | userCredentials        |

import "crypto/subtle"

type userCredentials struct {
	password string
	user     User
}

// UserStore holds the configured users. It is filled before serving and only read afterwards,
// so it needs no lock.
type UserStore struct {
	users map[string]userCredentials
}

// NewUserStore returns an empty store.
func NewUserStore() *UserStore { return &UserStore{users: map[string]userCredentials{}} }

// AddUser adds or replaces a user.
//
// Java: UserStore.addUser
func (s *UserStore) AddUser(username, password string, roles []string) {
	s.users[username] = userCredentials{
		password: password,
		user:     User{Name: username, Roles: normaliseRoles(roles)},
	}
}

// Authenticate reports whether username exists and password is its password.
//
// Java: UserStore.authenticate
func (s *UserStore) Authenticate(username, password string) bool {
	creds, ok := s.users[username]
	return ok && subtle.ConstantTimeCompare([]byte(creds.password), []byte(password)) == 1
}

// FindUser returns the user named username.
//
// Java: UserStore.findUser, UserStore.getUser
func (s *UserStore) FindUser(username string) (User, bool) {
	creds, ok := s.users[username]
	if !ok {
		return User{}, false
	}
	return creds.user, true
}
