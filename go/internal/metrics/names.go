package metrics

import (
	"regexp"
	"strings"
)

var unsafeNameChars = regexp.MustCompile(`[^A-Za-z0-9\-_]`)

// Name joins class and the non-empty parts with '.'.
//
// Java: com.codahale.metrics.MetricRegistry.name(Class, String...) (null and empty parts skipped)
func Name(class string, parts ...string) string {
	var b strings.Builder
	b.WriteString(class)
	for _, p := range parts {
		if p == "" {
			continue
		}
		b.WriteByte('.')
		b.WriteString(p)
	}
	return b.String()
}

// CleanName drops every character outside [A-Za-z0-9-_].
//
// Java: MetricNameUtils.cleanName
func CleanName(name string) string {
	return unsafeNameChars.ReplaceAllString(name, "")
}

// CleanHostName maps "" (Java null) to "null", '.' to '-', then drops what CleanName drops.
//
// Java: MetricNameUtils.cleanHostName
func CleanHostName(host string) string {
	if host == "" {
		host = "null"
	}
	return CleanName(strings.ReplaceAll(host, ".", "-"))
}
