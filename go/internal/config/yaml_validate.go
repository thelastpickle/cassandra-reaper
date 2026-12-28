package config

import (
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// Violation is one Bean Validation constraint a configuration breaks. Path is Bean
// Validation's ("health.healthChecks[0].name"), not Jackson's.
type Violation struct{ Path, Message string }

// Error prints the violation as Dropwizard does: the path, a space, the message. A violation
// of a @ValidationMethod has no path and prints its message alone.
func (v Violation) Error() string {
	if v.Path == "" {
		return v.Message
	}
	return v.Path + " " + v.Message
}

// ValidationError is every violation of a configuration, sorted and without duplicates, as
// Dropwizard's ConfigurationValidationException lists them (a TreeSet of the printed lines).
type ValidationError struct{ Violations []Violation }

// Error prints one violation per line, each prefixed "  * ", as `check` does under its
// "<file> has an error:" header, which is left to the caller that knows the file name.
func (e *ValidationError) Error() string {
	lines := make([]string, len(e.Violations))
	for i, v := range e.Violations {
		lines[i] = "  * " + v.Error()
	}
	return strings.Join(lines, "\n")
}

// validation returns the violations recorded while decoding, sorted by their printed line, or
// nil when there are none.
func (d *decoder) validation() error {
	if len(d.violations) == 0 {
		return nil
	}
	vs := slices.Clone(d.violations)
	slices.SortFunc(vs, func(a, b Violation) int { return strings.Compare(a.Error(), b.Error()) })
	vs = slices.CompactFunc(vs, func(a, b Violation) bool { return a.Error() == b.Error() })
	return &ValidationError{Violations: vs}
}

// validateReaper checks the constraints of ReaperApplicationConfiguration's own fields. The
// nested Dropwizard blocks are checked by their shapes while decoding.
func validateReaper(d *decoder, root *yamldoc.Node, c *Config) {
	// @NotNull on a wrapper field whose setter takes a primitive: only an absent key stays null.
	for _, key := range []string{"hangingRepairTimeoutMins", "incrementalRepair", "repairIntensity", "repairRunThreadCount"} {
		if root.Get(key) == nil {
			d.violate(key, "must not be null")
		}
	}
	// repairParallelism's setter takes the enum: null stays null.
	if root.Get("repairParallelism").IsAbsent() {
		d.violate("repairParallelism", "must not be null")
	}
	// @NotEmpty (Dropwizard's message: "may not be empty").
	if c.StorageType == "" {
		d.violate("storageType", "may not be empty")
	}
	// @DecimalMin(value = "0", inclusive = false) @Max(1); a null binds 0.0.
	if root.Get("repairIntensity") != nil {
		if !(c.RepairIntensity > 0) {
			d.violate("repairIntensity", "must be greater than 0")
		}
		if c.RepairIntensity > 1 {
			d.violate("repairIntensity", "must be less than or equal to 1")
		}
	}
}
