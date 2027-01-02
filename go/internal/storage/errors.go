package storage

import (
	"errors"
	"fmt"
)

// ErrNotFound is matched (errors.Is) by every NotFoundError.
var ErrNotFound = errors.New("not found")

// ErrNotLeader is matched (errors.Is) by the refusal to update a segment whose locks another
// instance has, or none.
var ErrNotLeader = errors.New("non-leader")

// NotFoundError reports a missing row. Msg is Java's exception text where Java has one.
type NotFoundError struct{ Msg string }

func (e NotFoundError) Error() string { return e.Msg }

// Is reports whether target is ErrNotFound.
func (e NotFoundError) Is(target error) bool { return target == ErrNotFound }

// sqlError wraps a SQL error with the message of Java's RuntimeException, for example
// "Failed to add cluster".
func sqlError(javaMsg string, err error) error {
	return fmt.Errorf("%s: %w", javaMsg, err)
}
