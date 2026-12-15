package service

// Java exception          | Go error               | Notes
// IllegalArgumentException | *IllegalArgumentError | Preconditions.checkArgument and explicit throws; the API maps it to a status code (RGO-38–40).
// IllegalStateException    | *IllegalStateError    | Preconditions.checkState; a check without a message has Message "" (Java's null).

// IllegalArgumentError is Java's IllegalArgumentException (Preconditions.checkArgument).
type IllegalArgumentError struct{ Message string }

// Error returns the message.
func (e *IllegalArgumentError) Error() string { return e.Message }

// IllegalStateError is Java's IllegalStateException (Preconditions.checkState).
type IllegalStateError struct{ Message string }

// Error returns the message.
func (e *IllegalStateError) Error() string { return e.Message }
