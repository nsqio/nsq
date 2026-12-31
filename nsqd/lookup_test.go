package nsqd

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nsqio/nsq/internal/http_api"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqlookupd"
)

type registerFailLogger struct {
	t      *testing.T
	match  string
	failed chan struct{}
	once   sync.Once
}

func (l *registerFailLogger) Write(p []byte) (int, error) {
	l.t.Log(string(p))
	if strings.Contains(string(p), l.match) {
		l.once.Do(func() { close(l.failed) })
	}
	return len(p), nil
}

// lookupdProxy listens on 127.0.0.1:0 for the whole test. While target is
// empty each connection is accepted and then dropped, so the initial IDENTIFY
// fails. Otherwise both directions are copied to the real nsqlookupd.
type lookupdProxy struct {
	ln     net.Listener
	target atomic.Value // string
}

func newLookupdProxy(t *testing.T) *lookupdProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	test.Nil(t, err)
	p := &lookupdProxy{ln: ln}
	p.target.Store("")
	go func() {
		for c, err := ln.Accept(); err == nil; c, err = ln.Accept() {
			go p.forward(c)
		}
	}()
	return p
}

func (p *lookupdProxy) forward(conn net.Conn) {
	target, _ := p.target.Load().(string)
	if target == "" {
		_ = conn.Close()
		return
	}
	up, err := net.Dial("tcp", target)
	if err != nil {
		_ = conn.Close()
		return
	}
	go func() { _, _ = io.Copy(up, conn); _ = up.Close() }()
	_, _ = io.Copy(conn, up)
	_ = conn.Close()
}

func (p *lookupdProxy) Close() { _ = p.ln.Close() }

func TestLookupdRetryInitialConnect(t *testing.T) {
	topicName := fmt.Sprintf("lookupretry%d", time.Now().UnixNano())
	logger := &registerFailLogger{
		t:      t,
		match:  `command="REGISTER ` + topicName + `" error=`,
		failed: make(chan struct{}),
	}
	proxy := newLookupdProxy(t)
	defer proxy.Close()

	opts := NewOptions()
	opts.Logger = slog.New(slog.NewTextHandler(logger, nil))
	opts.BroadcastAddress = "127.0.0.1"
	opts.NSQLookupdTCPAddresses = []string{proxy.ln.Addr().String()}
	_, _, nsqd := mustStartNSQD(opts)
	defer func() { _ = os.RemoveAll(opts.DataPath) }()
	defer nsqd.Exit()

	var numLookupPeers int
	for i := 0; i < 100; i++ {
		numLookupPeers = len(nsqd.lookupPeers.Load().([]*lookupPeer))
		if numLookupPeers == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	test.Equal(t, 1, numLookupPeers)

	// This REGISTER is accepted and then dropped, so its IDENTIFY fails before
	// lp.Info is written. Attach nsqlookupd only after that failure.
	topic := nsqd.GetTopic(topicName)
	select {
	case <-logger.failed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for REGISTER to fail")
	}

	lopts := nsqlookupd.NewOptions()
	lopts.Logger = test.NewTestLogger(t)
	lopts.BroadcastAddress = "127.0.0.1"
	_, _, lookupd := mustStartNSQLookupd(lopts)
	defer lookupd.Exit()
	proxy.target.Store(lookupd.RealTCPAddr().String())

	client := http_api.NewClient(nil, ConnectTimeout, RequestTimeout)
	endpoint := fmt.Sprintf("http://%s/lookup?topic=%s", lookupd.RealHTTPAddr(), topicName)
	var lr struct {
		Producers []struct {
			BroadcastAddress string `json:"broadcast_address"`
			TCPPort          int    `json:"tcp_port"`
		} `json:"producers"`
	}
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for {
		lastErr = client.GETV1(endpoint, &lr)
		if lastErr == nil && len(lr.Producers) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nsqd did not register %s once the peer reconnected: %v producers: %d",
				topicName, lastErr, len(lr.Producers))
		}
		nsqd.Notify(topic, false)
		time.Sleep(10 * time.Millisecond)
	}
	test.Equal(t, "127.0.0.1", lr.Producers[0].BroadcastAddress)
	test.Equal(t, nsqd.RealTCPAddr().(*net.TCPAddr).Port, lr.Producers[0].TCPPort)
}
