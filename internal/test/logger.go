package test

import (
	"log/slog"
	"strings"
	"sync"
)

type tbLog interface {
	Log(...interface{})
}

type testWriter struct {
	tbLog

	mu   sync.RWMutex
	done bool // the test has ended; t.Log would panic
}

func (tw *testWriter) Write(p []byte) (int, error) {
	tw.mu.RLock()
	defer tw.mu.RUnlock()
	if !tw.done {
		tw.Log(strings.TrimSuffix(string(p), "\n"))
	}
	return len(p), nil
}

// NewTestLogger returns a logger which writes to the log of a test
func NewTestLogger(tbl tbLog) *slog.Logger {
	tw := &testWriter{tbLog: tbl}
	// Goroutines a test starts, such as a client's messagePump, can still log
	// after the test returns, and t.Log then panics with "Log in goroutine
	// after Test... has completed". Stop logging when the test ends: the
	// cleanup waits for a log call in progress, and none starts after it.
	if c, ok := tbl.(interface{ Cleanup(func()) }); ok {
		c.Cleanup(func() {
			tw.mu.Lock()
			tw.done = true
			tw.mu.Unlock()
		})
	}
	return slog.New(slog.NewTextHandler(tw, &slog.HandlerOptions{Level: slog.LevelDebug}))
}
