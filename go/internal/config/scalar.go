package config

import (
	"fmt"
	"strconv"
	"strings"
)

// parseBool reads a boolean as Jackson reads it from YAML: true or false, any case.
func parseBool(s string) (bool, error) {
	switch t := strings.TrimSpace(s); {
	case strings.EqualFold(t, "true"):
		return true, nil
	case strings.EqualFold(t, "false"):
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean %q: want true or false", s)
}

// parseInt reads a decimal integer; no hex, underscores or fractions.
func parseInt(s string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q", s)
	}
	return n, nil
}

// parseFloat reads a decimal floating-point number; NaN, infinities, hex and underscores
// are refused.
func parseFloat(s string) (float64, error) {
	t := strings.TrimSpace(s)
	for _, r := range t {
		if !strings.ContainsRune("0123456789.eE+-", r) {
			return 0, fmt.Errorf("invalid number %q", s)
		}
	}
	f, err := strconv.ParseFloat(t, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q", s)
	}
	return f, nil
}
