package config

import (
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// Violation is one Bean Validation constraint a configuration breaks, as Dropwizard prints it.
type Violation struct{ Path, Message string }

func (v Violation) Error() string { return v.Path + " " + v.Message }

// ValidationError is every violation of a configuration, sorted and without duplicates, as
// Dropwizard's ConfigurationValidationException lists them.
type ValidationError struct{ Violations []Violation }

// Error prints one violation per line, each prefixed "  * ", as `check` does after its header.
func (e *ValidationError) Error() string {
	lines := make([]string, len(e.Violations))
	for i, v := range e.Violations {
		lines[i] = "  * " + v.Error()
	}
	return strings.Join(lines, "\n")
}

// validation returns the violations recorded while decoding, if any.
func (d *decoder) validation() error {
	if len(d.violations) == 0 {
		return nil
	}
	return &ValidationError{Violations: d.violations}
}

// validateReaper checks ReaperApplicationConfiguration's own constraints.
func validateReaper(_ *decoder, _ *yamldoc.Node, _ *Config) {}
