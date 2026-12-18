package collector

import (
	"testing"

	"github.com/cern-eos/eos_exporter/eosclient"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestNSActivityExecTimes(t *testing.T) {
	Mdsact = []*eosclient.NSActivityInfo{{
		User: "all", Gid: "all", Operation: "Open", Sum: "871898296",
		Last_5s: "345.00", Last_60s: "484.90", Last_300s: "460.13", Last_3600s: "581.13",
		Exec: "0.55", Sigma: "0.55", Exec99: "5.63", Max: "1.44", CumulExec: "1068203265.19",
	}}
	defer func() { Mdsact = nil }()

	o := NewNSActivityCollector(&CollectorOpts{Cluster: "eoshome-i00"})
	if err := o.collectNSActivityDF(); err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(execOnly{o})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]struct {
		typ dto.MetricType
		val float64
	}{
		"eos_ns_stat_exec_mean_seconds":  {dto.MetricType_GAUGE, 0.00055},
		"eos_ns_stat_exec_sigma_seconds": {dto.MetricType_GAUGE, 0.00055},
		"eos_ns_stat_exec_p99_seconds":   {dto.MetricType_GAUGE, 0.00563},
		"eos_ns_stat_exec_max_seconds":   {dto.MetricType_GAUGE, 0.00144},
		"eos_ns_stat_exec_seconds_total": {dto.MetricType_COUNTER, 1068203.26519},
	}
	for _, f := range families {
		w, ok := want[f.GetName()]
		if !ok {
			continue
		}
		delete(want, f.GetName())
		if f.GetType() != w.typ {
			t.Errorf("%s: type %v, want %v", f.GetName(), f.GetType(), w.typ)
		}
		m := f.GetMetric()[0]
		got := m.GetGauge().GetValue()
		if w.typ == dto.MetricType_COUNTER {
			got = m.GetCounter().GetValue()
		}
		if d := got - w.val; d > 1e-9 || d < -1e-9 {
			t.Errorf("%s = %v, want %v", f.GetName(), got, w.val)
		}
		labels := map[string]string{}
		for _, l := range m.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		if labels["operation"] != "Open" || labels["user"] != "all" || labels["cluster"] != "eoshome-i00" {
			t.Errorf("%s labels = %v", f.GetName(), labels)
		}
	}
	for name := range want {
		t.Errorf("%s not exported", name)
	}
}

// execOnly runs the collection without the eos call made by Collect.
type execOnly struct{ o *NSActivityCollector }

func (e execOnly) Describe(ch chan<- *prometheus.Desc) { e.o.Describe(ch) }

func (e execOnly) Collect(ch chan<- prometheus.Metric) {
	for _, m := range e.o.collectorList() {
		m.Collect(ch)
	}
	e.o.collectExecTotal(ch)
}

// The ns stat parser repeats the last activity entry for every line after
// it, so Mdsact holds duplicates; the counter must still be sent once per
// user and operation, or Gather fails and the whole scrape returns 500.
func TestNSActivityExecTotalDuplicates(t *testing.T) {
	e := &eosclient.NSActivityInfo{User: "all", Gid: "all", Operation: "Open", CumulExec: "1000"}
	Mdsact = []*eosclient.NSActivityInfo{e, e, {User: "all", Gid: "all", Operation: "Stat", CumulExec: "2000"}, e}
	defer func() { Mdsact = nil }()

	o := NewNSActivityCollector(&CollectorOpts{Cluster: "eoshome-i00"})
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(execOnly{o})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "eos_ns_stat_exec_seconds_total" && len(f.GetMetric()) != 2 {
			t.Errorf("%d series, want 2", len(f.GetMetric()))
		}
	}
}
