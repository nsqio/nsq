package quantile

import (
	"encoding/json"
	"math"
	"sort"
)

type E2eProcessingLatencyAggregate struct {
	Count       int                  `json:"count"`
	Percentiles []map[string]float64 `json:"percentiles"`
	Topic       string               `json:"topic"`
	Channel     string               `json:"channel"`
	Addr        string               `json:"host"`
}

func (e *E2eProcessingLatencyAggregate) UnmarshalJSON(b []byte) error {
	var resp struct {
		Count       int                  `json:"count"`
		Percentiles []map[string]float64 `json:"percentiles"`
		Topic       string               `json:"topic"`
		Channel     string               `json:"channel"`
		Addr        string               `json:"host"`
	}
	err := json.Unmarshal(b, &resp)
	if err != nil {
		return err
	}

	for _, p := range resp.Percentiles {
		p["min"] = p["value"]
		p["max"] = p["value"]
		p["average"] = p["value"]
		p["count"] = float64(resp.Count)
	}

	e.Count = resp.Count
	e.Percentiles = resp.Percentiles
	e.Topic = resp.Topic
	e.Channel = resp.Channel
	e.Addr = resp.Addr

	return nil
}

func (e *E2eProcessingLatencyAggregate) Len() int { return len(e.Percentiles) }
func (e *E2eProcessingLatencyAggregate) Swap(i, j int) {
	e.Percentiles[i], e.Percentiles[j] = e.Percentiles[j], e.Percentiles[i]
}
func (e *E2eProcessingLatencyAggregate) Less(i, j int) bool {
	return e.Percentiles[i]["percentile"] > e.Percentiles[j]["percentile"]
}

// Add merges e2 into e by averaging the percentiles
func (e *E2eProcessingLatencyAggregate) Add(e2 *E2eProcessingLatencyAggregate) {
	e.Addr = "*"
	p := e.Percentiles
	e.Count += e2.Count
	for _, value := range e2.Percentiles {
		i := -1
		for j, v := range p {
			if value["quantile"] == v["quantile"] {
				i = j
				break
			}
		}
		if i == -1 {
			p = append(p, map[string]float64{
				"quantile": value["quantile"],
				"min":      value["min"],
				"max":      value["max"],
				"count":    value["count"],
				"average":  value["average"],
			})
			e.Percentiles = p
			continue
		}
		p[i]["max"] = math.Max(value["max"], p[i]["max"])
		// A node with no samples in its window reports count 0 and min 0;
		// ignore it so an idle node does not pull down the merged minimum.
		if value["count"] > 0 && (p[i]["count"] == 0 || value["min"] < p[i]["min"]) {
			p[i]["min"] = value["min"]
		}
		p[i]["count"] += value["count"]
		if p[i]["count"] == 0 {
			p[i]["average"] = 0
			continue
		}
		delta := value["average"] - p[i]["average"]
		R := delta * value["count"] / p[i]["count"]
		p[i]["average"] = p[i]["average"] + R
	}
	sort.Sort(e)
}
