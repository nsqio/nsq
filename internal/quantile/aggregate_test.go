package quantile

import (
	"encoding/json"
	"math"
	"testing"
)

func decodeAggregate(t *testing.T, body string) *E2eProcessingLatencyAggregate {
	t.Helper()
	var agg E2eProcessingLatencyAggregate
	if err := json.Unmarshal([]byte(body), &agg); err != nil {
		t.Fatalf("unmarshal %q: %v", body, err)
	}
	return &agg
}

func TestE2eProcessingLatencyAggregateAddMin(t *testing.T) {
	// Two nodes report the same percentile: count 10 with latency 100 and
	// count 20 with latency 400. The merged minimum must stay 100.
	first := decodeAggregate(t, `{"count":10,"percentiles":[{"quantile":0.99,"value":100}],"topic":"t","channel":"ch","host":"a"}`)
	second := decodeAggregate(t, `{"count":20,"percentiles":[{"quantile":0.99,"value":400}],"topic":"t","channel":"ch","host":"b"}`)

	agg := &E2eProcessingLatencyAggregate{Topic: "t", Channel: "ch"}
	agg.Add(first)
	agg.Add(second)

	if len(agg.Percentiles) != 1 {
		t.Fatalf("expected 1 percentile, got %d", len(agg.Percentiles))
	}
	p := agg.Percentiles[0]
	if p["min"] != 100 {
		t.Errorf("min = %v, want 100", p["min"])
	}
	if p["max"] != 400 {
		t.Errorf("max = %v, want 400", p["max"])
	}
	if p["average"] != 300 {
		t.Errorf("average = %v, want 300", p["average"])
	}
	if p["count"] != 30 {
		t.Errorf("count = %v, want 30", p["count"])
	}

	// Reversing the input order must produce the same merged values.
	reversed := &E2eProcessingLatencyAggregate{Topic: "t", Channel: "ch"}
	reversed.Add(second)
	reversed.Add(first)
	p = reversed.Percentiles[0]
	if p["min"] != 100 {
		t.Errorf("reversed min = %v, want 100", p["min"])
	}
	if p["max"] != 400 {
		t.Errorf("reversed max = %v, want 400", p["max"])
	}
	if p["average"] != 300 {
		t.Errorf("reversed average = %v, want 300", p["average"])
	}
}

func TestE2eProcessingLatencyAggregateAddIdleNode(t *testing.T) {
	// An idle node reports count 0 and a percentile value of 0; it must not
	// change the merged minimum, regardless of merge order.
	busy := decodeAggregate(t, `{"count":10,"percentiles":[{"quantile":0.99,"value":100}],"topic":"t","channel":"ch","host":"busy"}`)
	idle := decodeAggregate(t, `{"count":0,"percentiles":[{"quantile":0.99,"value":0}],"topic":"t","channel":"ch","host":"idle"}`)

	for _, tc := range []struct {
		name  string
		first *E2eProcessingLatencyAggregate
		last  *E2eProcessingLatencyAggregate
	}{
		{name: "busy then idle", first: busy, last: idle},
		{name: "idle then busy", first: idle, last: busy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg := &E2eProcessingLatencyAggregate{Topic: "t", Channel: "ch"}
			agg.Add(tc.first)
			agg.Add(tc.last)
			if len(agg.Percentiles) != 1 {
				t.Fatalf("expected 1 percentile, got %d", len(agg.Percentiles))
			}
			p := agg.Percentiles[0]
			if p["min"] != 100 {
				t.Errorf("min = %v, want 100", p["min"])
			}
			if p["max"] != 100 {
				t.Errorf("max = %v, want 100", p["max"])
			}
			if p["average"] != 100 {
				t.Errorf("average = %v, want 100", p["average"])
			}
			if p["count"] != 10 {
				t.Errorf("count = %v, want 10", p["count"])
			}
		})
	}
}

func TestE2eProcessingLatencyAggregateAddMultiPercentile(t *testing.T) {
	// Different nodes can publish different percentile sets; each merged
	// percentile keeps its own min/max/count.
	first := decodeAggregate(t, `{"count":5,"percentiles":[{"quantile":0.99,"value":100},{"quantile":0.5,"value":50}],"topic":"t","channel":"ch","host":"a"}`)
	second := decodeAggregate(t, `{"count":15,"percentiles":[{"quantile":0.99,"value":400}],"topic":"t","channel":"ch","host":"b"}`)

	agg := &E2eProcessingLatencyAggregate{Topic: "t", Channel: "ch"}
	agg.Add(first)
	agg.Add(second)

	values := map[float64]map[string]float64{}
	for _, p := range agg.Percentiles {
		values[p["quantile"]] = p
	}
	p99 := values[0.99]
	if p99["min"] != 100 || p99["max"] != 400 || p99["count"] != 20 {
		t.Errorf("p99 = %v, want min=100 max=400 count=20", p99)
	}
	wantAvg := (100*5 + 400*15) / 20.0
	if math.Abs(p99["average"]-wantAvg) > 1e-9 {
		t.Errorf("p99 average = %v, want %v", p99["average"], wantAvg)
	}
	p50 := values[0.5]
	if p50["min"] != 50 || p50["max"] != 50 || p50["count"] != 5 {
		t.Errorf("p50 = %v, want min=50 max=50 count=5", p50)
	}
}
