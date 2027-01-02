package clusterinfo

import (
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/nsqio/nsq/internal/quantile"
	"github.com/nsqio/nsq/internal/test"
)

func assertStrictWeakOrdering(t *testing.T, n int, less func(i, j int) bool) {
	t.Helper()
	equiv := func(i, j int) bool { return !less(i, j) && !less(j, i) }
	for i := 0; i < n; i++ {
		if less(i, i) {
			t.Fatalf("less(%d, %d) must be false", i, i)
		}
		for j := 0; j < n; j++ {
			if less(i, j) && less(j, i) {
				t.Fatalf("asymmetry violated for (%d, %d)", i, j)
			}
			for k := 0; k < n; k++ {
				if less(i, j) && less(j, k) && !less(i, k) {
					t.Fatalf("transitivity violated for (%d, %d, %d)", i, j, k)
				}
				if equiv(i, j) && less(j, k) && !less(i, k) {
					t.Fatalf("equivalence ordering violated for (%d, %d, %d)", i, j, k)
				}
			}
		}
	}
}

func TestClientsByHostDeterministic(t *testing.T) {
	base := []*ClientStats{
		{Hostname: "host-b.example", ClientID: "b", RemoteAddress: "10.0.0.1:100"},
		{Hostname: "host-a.example", ClientID: "z", RemoteAddress: "10.0.0.2:200"},
		{Hostname: "host-a.example", ClientID: "a2", RemoteAddress: "10.0.0.2:100"},
		{Hostname: "host-a.example", ClientID: "a1", RemoteAddress: "10.0.0.3:100"},
		{Hostname: "host-a.example", ClientID: "a1", RemoteAddress: "10.0.0.1:100"},
	}
	expected := []string{
		"host-a.example|a1|10.0.0.1:100",
		"host-a.example|a1|10.0.0.3:100",
		"host-a.example|a2|10.0.0.2:100",
		"host-a.example|z|10.0.0.2:200",
		"host-b.example|b|10.0.0.1:100",
	}
	rng := rand.New(rand.NewSource(42))
	for iter := 0; iter < 25; iter++ {
		list := ClientStatsList(append([]*ClientStats(nil), base...))
		rng.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
		sort.Sort(ClientsByHost{list})
		var got []string
		for _, c := range list {
			got = append(got, c.Hostname+"|"+c.ClientID+"|"+c.RemoteAddress)
		}
		test.Equal(t, expected, got)
	}
}

func TestClientStatsByNodeTopologyStrictWeakOrdering(t *testing.T) {
	base := []*ClientStats{
		{Node: "nsqd1:4150", Hostname: "h1", ClientID: "c1", RemoteAddress: "10.0.0.1:100",
			TopologyRegion: "us-east", TopologyZone: "us-east-1a",
			NodeTopologyRegion: "us-east", NodeTopologyZone: "us-east-1a"},
		{Node: "nsqd1:4150", Hostname: "h1", ClientID: "c2", RemoteAddress: "10.0.0.2:100",
			TopologyRegion: "us-east", TopologyZone: "us-east-1a",
			NodeTopologyRegion: "us-east", NodeTopologyZone: "us-east-1a"},
		{Node: "nsqd1:4150", Hostname: "h3", ClientID: "c3", RemoteAddress: "10.0.0.3:100",
			TopologyRegion: "us-east", TopologyZone: "us-east-1b",
			NodeTopologyRegion: "us-east", NodeTopologyZone: "us-east-1a"},
		{Node: "nsqd1:4150", Hostname: "h4", ClientID: "c4", RemoteAddress: "10.0.0.4:100",
			TopologyRegion: "us-west", TopologyZone: "us-west-1a",
			NodeTopologyRegion: "us-east", NodeTopologyZone: "us-east-1a"},
		{Node: "nsqd1:4150", Hostname: "h5", ClientID: "c5", RemoteAddress: "10.0.0.5:100",
			TopologyRegion: "us-west", TopologyZone: "us-west-1b",
			NodeTopologyRegion: "us-east", NodeTopologyZone: "us-east-1a"},
		{Node: "nsqd2:4150", Hostname: "h3", ClientID: "c6", RemoteAddress: "10.0.0.3:101",
			NodeTopologyRegion: "eu-west", NodeTopologyZone: "eu-west-1a"},
		{Node: "nsqd2:4150", Hostname: "h4", ClientID: "c7", RemoteAddress: "10.0.0.4:101",
			TopologyRegion: "eu-west", TopologyZone: "eu-west-1a",
			NodeTopologyRegion: "eu-west", NodeTopologyZone: "eu-west-1a"},
		{Node: "nsqd2:4150", Hostname: "h2", ClientID: "c8", RemoteAddress: "10.0.0.2:101"},
	}

	assertStrictWeakOrdering(t, len(base), ClientStatsByNodeTopology{ClientStatsList: base}.Less)

	sortedKeys := func(shuffled []*ClientStats) []string {
		list := ClientStatsList(append([]*ClientStats(nil), shuffled...))
		sort.Sort(ClientStatsByNodeTopology{list})
		var keys []string
		for _, c := range list {
			keys = append(keys, c.Node+"|"+c.ClientID+"|"+c.TopologyRegion+"|"+c.TopologyZone)
		}
		return keys
	}

	rng := rand.New(rand.NewSource(7))
	var expected []string
	for i := 0; i < 25; i++ {
		shuffled := append([]*ClientStats(nil), base...)
		rng.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		got := sortedKeys(shuffled)
		if i == 0 {
			expected = got
			// zone-local clients on nsqd1 must still precede region-local and cross-region clients
			idxLookup := func(clientPrefix string) int {
				for j, k := range got {
					if strings.HasPrefix(k, clientPrefix) {
						return j
					}
				}
				t.Fatalf("missing %s in %v", clientPrefix, got)
				return -1
			}
			c1 := idxLookup("nsqd1:4150|c1|")
			c2 := idxLookup("nsqd1:4150|c2|")
			c3 := idxLookup("nsqd1:4150|c3|")
			c4 := idxLookup("nsqd1:4150|c4|")
			n2 := idxLookup("nsqd2:4150|")
			test.Equal(t, true, c1 < c3 && c2 < c3 && c3 < c4 && c4 < n2)
		} else {
			test.Equal(t, expected, got)
		}
	}
}

func TestProducersByHostDeterministic(t *testing.T) {
	base := Producers{
		{Hostname: "node", BroadcastAddress: "10.0.0.2", TCPPort: 4150, HTTPPort: 4151},
		{Hostname: "node", BroadcastAddress: "10.0.0.1", TCPPort: 4152, HTTPPort: 4153},
		{Hostname: "node", BroadcastAddress: "10.0.0.1", TCPPort: 4150, HTTPPort: 4151},
		{Hostname: "a-node", BroadcastAddress: "10.0.0.3", TCPPort: 4150, HTTPPort: 4151},
		{Hostname: "node", BroadcastAddress: "10.0.0.1", TCPPort: 4150, HTTPPort: 4155},
	}
	expected := []string{
		"a-node|10.0.0.3|4150|4151",
		"node|10.0.0.1|4150|4151",
		"node|10.0.0.1|4150|4155",
		"node|10.0.0.1|4152|4153",
		"node|10.0.0.2|4150|4151",
	}

	rng := rand.New(rand.NewSource(11))
	for i := 0; i < 25; i++ {
		list := append(Producers(nil), base...)
		rng.Shuffle(len(list), func(a, b int) { list[a], list[b] = list[b], list[a] })
		sort.Sort(ProducersByHost{list})
		var got []string
		for _, p := range list {
			got = append(got,
				p.Hostname+"|"+p.BroadcastAddress+"|"+itoa(p.TCPPort)+"|"+itoa(p.HTTPPort))
		}
		test.Equal(t, expected, got)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestStatsByHostDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(13))

	topicBase := TopicStatsList{
		{Hostname: "same-host", Node: "127.0.0.1:4152"},
		{Hostname: "same-host", Node: "127.0.0.1:4150"},
		{Hostname: "a-host", Node: "127.0.0.1:4151"},
		{Hostname: "same-host", Node: "127.0.0.1:4151"},
	}
	for i := 0; i < 25; i++ {
		list := append(TopicStatsList(nil), topicBase...)
		rng.Shuffle(len(list), func(a, b int) { list[a], list[b] = list[b], list[a] })
		sort.Sort(TopicStatsByHost{list})
		var got []string
		for _, ts := range list {
			got = append(got, ts.Hostname+"|"+ts.Node)
		}
		test.Equal(t, []string{
			"a-host|127.0.0.1:4151",
			"same-host|127.0.0.1:4150",
			"same-host|127.0.0.1:4151",
			"same-host|127.0.0.1:4152",
		}, got)
	}

	channelBase := ChannelStatsList{
		{Hostname: "same-host", Node: "127.0.0.1:4152"},
		{Hostname: "same-host", Node: "127.0.0.1:4150"},
		{Hostname: "a-host", Node: "127.0.0.1:4151"},
		{Hostname: "same-host", Node: "127.0.0.1:4151"},
	}
	for i := 0; i < 25; i++ {
		list := append(ChannelStatsList(nil), channelBase...)
		rng.Shuffle(len(list), func(a, b int) { list[a], list[b] = list[b], list[a] })
		sort.Sort(ChannelStatsByHost{list})
		var got []string
		for _, cs := range list {
			got = append(got, cs.Hostname+"|"+cs.Node)
		}
		test.Equal(t, []string{
			"a-host|127.0.0.1:4151",
			"same-host|127.0.0.1:4150",
			"same-host|127.0.0.1:4151",
			"same-host|127.0.0.1:4152",
		}, got)
	}
}

func TestTopicStatsAddSortsChannels(t *testing.T) {
	mkTopic := func(node string, names []string) *TopicStats {
		ts := &TopicStats{
			Node:                 node,
			Hostname:             node,
			TopicName:            "orders",
			E2eProcessingLatency: &quantile.E2eProcessingLatencyAggregate{},
		}
		for _, name := range names {
			ts.Channels = append(ts.Channels, &ChannelStats{
				Node:                 node,
				ChannelName:          name,
				E2eProcessingLatency: &quantile.E2eProcessingLatencyAggregate{},
			})
		}
		return ts
	}

	aNames := []string{"gamma", "alpha", "shared"}
	bNames := []string{"beta", "shared", "alpha"}
	expected := []string{"alpha", "beta", "gamma", "shared"}

	orders := [][2][]string{
		{aNames, bNames},
		{bNames, aNames},
	}
	for _, pair := range orders {
		all := &TopicStats{TopicName: "orders", E2eProcessingLatency: &quantile.E2eProcessingLatencyAggregate{}}
		all.Add(mkTopic("127.0.0.1:4151", pair[0]))
		all.Add(mkTopic("127.0.0.1:4152", pair[1]))
		var got []string
		for _, c := range all.Channels {
			got = append(got, c.ChannelName)
		}
		test.Equal(t, expected, got)
	}
}
