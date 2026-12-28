package config

import (
	"errors"
	"testing"
)

// The decoder keeps the first error, as Jackson stops at it.
func TestDecoder_failKeepsFirst(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	d := &decoder{}
	d.fail(nil)
	d.fail(first)
	d.fail(second)
	d.fail(nil)
	if !errors.Is(d.err, first) || errors.Is(d.err, second) {
		t.Errorf("err = %v, want the first", d.err)
	}
}

// ValidationError lists its violations sorted and once each, as Dropwizard's TreeSet does.
func TestValidationError_sortedOnce(t *testing.T) {
	d := &decoder{}
	d.violate("b", "must not be null")
	d.violate("a.[0].c", "must not be null")
	d.violate("b", "must not be null")
	var ve *ValidationError
	if err := d.validation(); !errors.As(err, &ve) {
		t.Fatalf("validation = %v", err)
	}
	if got, want := ve.Error(), "  * a[0].c must not be null\n  * b must not be null"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if (&decoder{}).validation() != nil {
		t.Error("no violations must give no error")
	}
}
