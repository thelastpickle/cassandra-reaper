package metrics

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"
)

// mapperConfig maps the Dropwizard names its glob matches to a Prometheus name and labels.
//
// Java: io.prometheus.client.dropwizard.samplebuilder.MapperConfig
type mapperConfig struct {
	glob   string
	name   string
	labels map[string]string // label name -> template; ${n} is the n-th '*' of glob
	re     *regexp.Regexp
}

var (
	segmentLabels       = map[string]string{"cluster": "${0}", "keyspace": "${1}", "repairid": "${2}"}
	scheduleLabels      = map[string]string{"cluster": "${0}", "keyspace": "${1}", "scheduleid": "${2}"}
	segmentRunnerLabels = map[string]string{"host": "${0}", "cluster": "${1}", "keyspace": "${2}"}
)

// mapperConfigs are PrometheusMetricsConfiguration's, in its order; the first match wins.
//
// Java: PrometheusMetricsConfiguration.getCustomSampleMethodBuilder
var mapperConfigs = compileConfigs([]mapperConfig{
	{glob: "io.cassandrareaper.service.RepairRunner.segmentsDone.*.*.*",
		name: "io.cassandrareaper.service.RepairRunner.segmentsDone", labels: segmentLabels},
	{glob: "io.cassandrareaper.service.RepairRunner.segmentsTotal.*.*.*",
		name: "io.cassandrareaper.service.RepairRunner.segmentsTotal", labels: segmentLabels},
	{glob: "io.cassandrareaper.service.RepairRunner.millisSinceLastRepair.*.*.*",
		name: "io.cassandrareaper.service.RepairRunner.millisSinceLastRepair",
		// runid is the legacy label repairid replaced; Java still exports both.
		labels: map[string]string{"cluster": "${0}", "keyspace": "${1}", "repairid": "${2}", "runid": "${2}"}},
	{glob: "io.cassandrareaper.service.RepairScheduleService.millisSinceLastRepairForSchedule.*.*.*",
		name: "io.cassandrareaper.service.RepairScheduleService.millisSinceLastRepairForSchedule", labels: scheduleLabels},
	{glob: "io.cassandrareaper.service.RepairScheduleService.unfulfilledRepairSchedule.*.*.*",
		name: "io.cassandrareaper.service.RepairScheduleService.unfulfilledRepairSchedule", labels: scheduleLabels},
	{glob: "io.cassandrareaper.service.RepairRunner.repairProgress.*.*.*",
		name: "io.cassandrareaper.service.RepairRunner.repairProgress", labels: segmentLabels},
	{glob: "io.cassandrareaper.service.SegmentRunner.repairing.*.*.*",
		name: "io.cassandrareaper.service.SegmentRunner.repairing", labels: segmentRunnerLabels},
	{glob: "io.cassandrareaper.service.SegmentRunner.postpone.*.*.*",
		name: "io.cassandrareaper.service.SegmentRunner.postpone", labels: segmentRunnerLabels},
	{glob: "io.cassandrareaper.service.SegmentRunner.runRepair.*.*.*",
		name: "io.cassandrareaper.service.SegmentRunner.runRepair", labels: segmentRunnerLabels},
})

func compileConfigs(cs []mapperConfig) []mapperConfig {
	for i := range cs {
		cs[i].re = compileGlob(cs[i].glob)
	}
	return cs
}

// compileGlob turns a Graphite glob into an anchored regexp: '*' matches one dot-free segment
// (possibly empty), everything else is literal.
//
// Java: GraphiteNamePattern.initializePattern
func compileGlob(glob string) *regexp.Regexp {
	parts := strings.Split(glob, "*")
	for i, p := range parts {
		parts[i] = regexp.QuoteMeta(p)
	}
	return regexp.MustCompile("^" + strings.Join(parts, "([^.]*)") + "$")
}

// mapName returns the Prometheus name (before sanitising) and labels for a Dropwizard name:
// the first matching mapper config's, else the name unchanged with no labels. Label names are
// sorted, values in the same order.
//
// Java: CustomMappingSampleBuilder.createSample (before DefaultSampleBuilder sanitises)
func mapName(dotted string) (name string, labelNames, labelValues []string) {
	for _, c := range mapperConfigs {
		m := c.re.FindStringSubmatch(dotted)
		if m == nil {
			continue
		}
		params := m[1:]
		labelNames = make([]string, 0, len(c.labels))
		for l := range c.labels {
			labelNames = append(labelNames, l)
		}
		slices.Sort(labelNames)
		labelValues = make([]string, len(labelNames))
		for i, l := range labelNames {
			labelValues[i] = formatTemplate(c.labels[l], params)
		}
		return formatTemplate(c.name, params), labelNames, labelValues
	}
	return dotted, nil, nil
}

// formatTemplate replaces every ${n} with the n-th parameter.
//
// Java: CustomMappingSampleBuilder.formatTemplate
func formatTemplate(template string, params []string) string {
	for i, p := range params {
		template = strings.ReplaceAll(template, fmt.Sprintf("${%d}", i), p)
	}
	return template
}

// sanitize replaces every character outside [a-zA-Z0-9:_], and a leading digit, with '_'.
// Java works on UTF-16 units, so a character outside the BMP becomes two underscores.
//
// Java: io.prometheus.client.Collector.sanitizeMetricName
func sanitize(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	i := 0
	for _, ch := range name {
		switch {
		case ch == ':' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (i > 0 && ch >= '0' && ch <= '9'):
			b.WriteRune(ch)
		case utf16.RuneLen(ch) == 2:
			b.WriteString("__")
			i++
		default:
			b.WriteByte('_')
		}
		i++
	}
	return b.String()
}
