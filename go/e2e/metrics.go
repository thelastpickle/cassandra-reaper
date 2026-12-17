package e2e

import (
	"bytes"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// GaugeValue parses a /prometheusMetrics scrape and returns the value of the first sample of the
// family name whose labels include all of labels (RGO-41: parse, don't match strings, as Go
// writes 3 where Java writes 3.0).
func GaugeValue(scrape []byte, name string, labels map[string]string) (float64, bool, error) {
	p := expfmt.NewTextParser(model.UTF8Validation)
	families, err := p.TextToMetricFamilies(bytes.NewReader(scrape))
	if err != nil {
		return 0, false, err
	}
	mf, ok := families[name]
	if !ok {
		return 0, false, nil
	}
	for _, m := range mf.GetMetric() {
		have := map[string]string{}
		for _, lp := range m.GetLabel() {
			have[lp.GetName()] = lp.GetValue()
		}
		match := true
		for k, v := range labels {
			if have[k] != v {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		switch {
		case m.GetGauge() != nil:
			return m.GetGauge().GetValue(), true, nil
		case m.GetUntyped() != nil:
			return m.GetUntyped().GetValue(), true, nil
		case m.GetCounter() != nil:
			return m.GetCounter().GetValue(), true, nil
		}
	}
	return 0, false, nil
}
