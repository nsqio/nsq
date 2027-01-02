package clusterinfo

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nsqio/nsq/internal/http_api"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/test"
)

func TestGetNSQDProducersSortedAcrossRefreshes(t *testing.T) {
	var calls int32
	newServer := func(broadcast, hostname string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/info":
				// vary response timing so concurrent request completion order changes
				delay := time.Duration(atomic.AddInt32(&calls, 1)%3) * 3 * time.Millisecond
				time.Sleep(delay)
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"version":"1.3.0","broadcast_address":%q,"hostname":%q,"http_port":4151,"tcp_port":4150}`,
					broadcast, hostname)
			case "/stats":
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, `{"topics":[{"topic_name":"zeta"},{"topic_name":"alpha"}]}`)
			default:
				http.NotFound(w, r)
			}
		}))
	}

	s1 := newServer("10.0.0.2", "shared-host")
	defer s1.Close()
	s2 := newServer("10.0.0.1", "shared-host")
	defer s2.Close()

	ci := New(func(lg.LogLevel, string, ...interface{}) {}, http_api.NewClient(nil, time.Second, 5*time.Second))
	addrs := []string{strings.TrimPrefix(s1.URL, "http://"), strings.TrimPrefix(s2.URL, "http://")}

	var expected Producers
	for i := 0; i < 15; i++ {
		producers, err := ci.GetNSQDProducers(addrs)
		test.Nil(t, err)
		test.Equal(t, 2, len(producers))
		test.Equal(t, "10.0.0.1", producers[0].BroadcastAddress)
		test.Equal(t, "10.0.0.2", producers[1].BroadcastAddress)
		if i == 0 {
			expected = producers
		} else {
			test.Equal(t, expected[0].Address(), producers[0].Address())
			test.Equal(t, expected[1].Address(), producers[1].Address())
		}
	}
}
