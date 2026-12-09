package core

// Java field / member          | Go field / member                 | Notes
// ReaperException(String)      | NewReaperError(message)           | Message set, no cause.
// ReaperException(Exception e) | WrapReaperError(cause)            | Message = cause.Error() (Java super(e) uses cause.toString()); Cause = cause.
// ReaperException(String, Ex)  | NewReaperErrorWithCause(msg, c)   | Both set.
// Throwable.getCause()         | Unwrap()                          | Enables errors.Is / errors.As.
// Throwable.getMessage()       | Message / Error()                 | Error() returns Message.
// checked-exception hierarchy  | (dropped)                         | Go uses error values.

// ReaperError is the Go counterpart of Java's ReaperException.
type ReaperError struct {
	Message string
	Cause   error
}

// Error returns the message.
func (e *ReaperError) Error() string { return e.Message }

// Unwrap returns the underlying cause, if any.
func (e *ReaperError) Unwrap() error { return e.Cause }

// NewReaperError creates an error with a message.
func NewReaperError(message string) *ReaperError { return &ReaperError{Message: message} }

// WrapReaperError wraps cause, using its message.
func WrapReaperError(cause error) *ReaperError {
	return &ReaperError{Message: cause.Error(), Cause: cause}
}

// NewReaperErrorWithCause creates an error with a message and a cause.
func NewReaperErrorWithCause(message string, cause error) *ReaperError {
	return &ReaperError{Message: message, Cause: cause}
}
