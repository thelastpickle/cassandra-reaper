package logging

import (
	"io"
	"reflect"
)

// consoleSink writes to the process's stdout or stderr, which it never closes.
type consoleSink struct{ w io.Writer }

func (s consoleSink) Write(b []byte) (int, error) { return s.w.Write(b) }

// Close does nothing: stdout and stderr outlive the logger.
func (consoleSink) Close() error { return nil }

// sameWriter reports whether a and b are the same writer, without panicking on writers whose
// dynamic type cannot be compared.
func sameWriter(a, b io.Writer) bool {
	if a == nil || b == nil {
		return a == b
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	return ta == tb && ta.Comparable() && a == b
}
