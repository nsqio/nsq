package nsqd

import (
	"bufio"
	"encoding/binary"
	"io"
	"log"
	"net"
	"sync"
	"testing"

	"github.com/nsqio/nsq/internal/test"
)

func TestLookupPeerInfoConcurrentAccess(t *testing.T) {
	opts := NewOptions()
	opts.Logger = log.New(io.Discard, "", 0)
	n := &NSQD{topicMap: make(map[string]*Topic)}
	n.opts.Store(opts)

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	lp := newLookupPeer("lookupd", opts.MaxBodySize, n.logf, nil)
	lp.conn = client
	lp.state = stateConnected
	n.lookupPeers.Store([]*lookupPeer{lp})

	const iterations = 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		r := bufio.NewReader(server)
		for i := 0; i < iterations; i++ {
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			var size uint32
			if err := binary.Read(r, binary.BigEndian, &size); err != nil {
				return
			}
			if _, err := io.CopyN(io.Discard, r, int64(size)); err != nil {
				return
			}
			resp := []byte(`{"http_port":4161,"broadcast_address":"127.0.0.1"}`)
			frame := make([]byte, 4+len(resp))
			binary.BigEndian.PutUint32(frame, uint32(len(resp)))
			copy(frame[4:], resp)
			if _, err := server.Write(frame); err != nil {
				return
			}
		}
	}()

	stop := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(started)
		for {
			select {
			case <-stop:
				return
			default:
				for _, addr := range n.lookupdHTTPAddrs() {
					if addr != "127.0.0.1:4161" {
						t.Errorf("inconsistent lookupd address: %s", addr)
						return
					}
				}
			}
		}
	}()

	<-started
	connect := connectCallback(n, "localhost")
	for i := 0; i < iterations; i++ {
		connect(lp)
	}
	close(stop)
	wg.Wait()

	test.Equal(t, []string{"127.0.0.1:4161"}, n.lookupdHTTPAddrs())
	_ = client.Close()
	<-done
}
