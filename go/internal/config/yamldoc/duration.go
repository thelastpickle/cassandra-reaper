package yamldoc

import (
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"
)

// isoDurationRE is java.time.Duration's PATTERN.
var isoDurationRE = regexp.MustCompile(`(?i)^([-+]?)P(?:([-+]?[0-9]+)D)?(T(?:([-+]?[0-9]+)H)?(?:([-+]?[0-9]+)M)?(?:([-+]?[0-9]+)(?:[.,]([0-9]{0,9}))?S)?)?$`)

// ParseISODuration parses an ISO-8601 duration the way java.time.Duration.parse does:
// optional sign, P, optional days, optional T with hours, minutes and fractional seconds.
// Each number may carry its own sign. Weeks, months and years are refused. A value outside
// time.Duration's range is an error.
func ParseISODuration(s string) (time.Duration, error) {
	m := isoDurationRE.FindStringSubmatch(s)
	if m == nil || (m[2] == "" && m[3] == "") || strings.EqualFold(m[3], "T") {
		return 0, fmt.Errorf("invalid ISO-8601 duration %q", s)
	}
	total := new(big.Int)
	add := func(num string, unit time.Duration) {
		if num == "" {
			return
		}
		n, _ := new(big.Int).SetString(strings.TrimPrefix(num, "+"), 10)
		total.Add(total, n.Mul(n, big.NewInt(int64(unit))))
	}
	add(m[2], 24*time.Hour)
	add(m[4], time.Hour)
	add(m[5], time.Minute)
	add(m[6], time.Second)
	if frac := m[7]; frac != "" {
		// Java: the fraction takes the sign of the seconds text.
		n, _ := new(big.Int).SetString((frac + "000000000")[:9], 10)
		if strings.HasPrefix(m[6], "-") {
			n.Neg(n)
		}
		total.Add(total, n)
	}
	if m[1] == "-" {
		total.Neg(total)
	}
	if !total.IsInt64() {
		return 0, fmt.Errorf("ISO-8601 duration %q: %w", s, errDurationRange)
	}
	return time.Duration(total.Int64()), nil
}

var errDurationRange = errors.New("out of range")
