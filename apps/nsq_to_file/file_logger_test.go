package main

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqd"
)

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestReopenAfterCloseWithWorkDir(t *testing.T) {
	opts := NewOptions()
	opts.WorkDir = t.TempDir()
	opts.OutputDir = t.TempDir()

	f := &FileLogger{
		logger:         test.NewTestLogger(t),
		opts:           opts,
		topic:          "test",
		filenameFormat: "test<REV>.log",
	}

	// Close() without exiting is what router() does on SIGHUP
	for _, msg := range []string{"first", "second"} {
		if f.needsRotation() {
			f.updateFile()
		}
		_, err := f.Write([]byte(msg))
		test.Nil(t, err)
		f.Close()
	}
	f.Close() // no open file, must be a no-op

	for name, expected := range map[string]string{
		"test-000000.log": "first",
		"test-000001.log": "second",
	} {
		data, err := os.ReadFile(filepath.Join(opts.OutputDir, name))
		test.Nil(t, err)
		test.Equal(t, expected, string(data))
	}
}

func TestFileLoggerTermBatchesSyncs(t *testing.T) {
	const numMsgs = 500

	nsqdOpts := nsqd.NewOptions()
	nsqdOpts.Logger = test.NewTestLogger(t)
	nsqdOpts.TCPAddress = "127.0.0.1:0"
	nsqdOpts.HTTPAddress = "127.0.0.1:0"
	nsqdOpts.HTTPSAddress = "127.0.0.1:0"
	nsqdOpts.DataPath = t.TempDir()
	n, err := nsqd.New(nsqdOpts)
	test.Nil(t, err)
	go func() {
		if err := n.Main(); err != nil {
			panic(err)
		}
	}()
	defer n.Exit()

	opts := NewOptions()
	opts.NSQDTCPAddrs = []string{n.RealTCPAddr().String()}
	opts.OutputDir = t.TempDir()
	opts.WorkDir = opts.OutputDir
	// more than numMsgs, so that the consumer is never starved
	opts.MaxInFlight = 2 * numMsgs

	topicName := "test_term"
	topic := n.GetTopic(topicName)
	channel := topic.GetChannel(opts.Channel)
	for i := 0; i < numMsgs; i++ {
		msg := nsqd.NewMessage(topic.GenerateID(), []byte(fmt.Sprintf("msg-%d", i)))
		test.Nil(t, topic.PutMessage(msg))
	}

	var syncs int32
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		if strings.Contains(string(p), "syncing records to disk") {
			atomic.AddInt32(&syncs, 1)
		}
		return len(p), nil
	}), nil))

	cfg := nsq.NewConfig()
	cfg.MaxInFlight = opts.MaxInFlight
	fl, err := NewFileLogger(logger, opts, topicName, cfg)
	test.Nil(t, err)

	// wait for every message to be in flight before terminating
	inFlight := func() int {
		return nsqd.NewChannelStats(channel, nil, 0).InFlightCount
	}
	deadline := time.Now().Add(10 * time.Second)
	for inFlight() != numMsgs {
		if time.Now().After(deadline) {
			t.Fatalf("timed out with %d of %d messages in flight", inFlight(), numMsgs)
		}
		time.Sleep(10 * time.Millisecond)
	}

	close(fl.termChan)
	done := make(chan struct{})
	go func() {
		fl.router()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for router to exit")
	}

	files, err := filepath.Glob(filepath.Join(opts.OutputDir, "*.log"))
	test.Nil(t, err)
	lines := 0
	for _, fn := range files {
		data, err := os.ReadFile(fn)
		test.Nil(t, err)
		lines += bytes.Count(data, []byte("\n"))
	}
	test.Equal(t, numMsgs, lines)

	if s := atomic.LoadInt32(&syncs); s > numMsgs/4 {
		t.Fatalf("synced %d times for %d messages", s, numMsgs)
	}
}
