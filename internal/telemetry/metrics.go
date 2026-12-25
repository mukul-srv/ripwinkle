// Package telemetry holds the metrics of a server and the traces of its runs.
package telemetry

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
)

// Metrics are counters and gauges in the Prometheus text format. The zero value
// is ready.
type Metrics struct {
	mu     sync.Mutex
	values map[string]float64 // by series: name{label="value",...}
}

// Series names a series. labels are pairs of name and value.
func Series(name string, labels ...string) string {
	var pairs []string
	for i := 0; i+1 < len(labels); i += 2 {
		value := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(labels[i+1])
		pairs = append(pairs, labels[i]+`="`+value+`"`)
	}
	if len(pairs) == 0 {
		return name
	}
	return name + "{" + strings.Join(pairs, ",") + "}"
}

// Add raises a counter.
func (m *Metrics) Add(series string, n float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.values == nil {
		m.values = map[string]float64{}
	}
	m.values[series] += n
}

// Write writes the counters and the gauges, which are read at the time of the
// call, sorted by series.
func (m *Metrics) Write(w io.Writer, gauges map[string]float64) {
	m.mu.Lock()
	all := maps.Clone(m.values)
	m.mu.Unlock()
	if all == nil {
		all = map[string]float64{}
	}
	maps.Copy(all, gauges)
	last := ""
	for _, series := range slices.Sorted(maps.Keys(all)) {
		name, _, _ := strings.Cut(series, "{")
		if name != last {
			kind := "gauge"
			if strings.HasSuffix(name, "_total") {
				kind = "counter"
			}
			fmt.Fprintf(w, "# TYPE %s %s\n", name, kind)
			last = name
		}
		fmt.Fprintf(w, "%s %g\n", series, all[series])
	}
}
