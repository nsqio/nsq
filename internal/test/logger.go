package test

import "sync"

type Logger interface {
	Output(maxdepth int, s string) error
}

type tbLog interface {
	Log(...interface{})
}

type testLogger struct {
	tbLog

	mu   sync.RWMutex
	done bool // the test has ended; t.Log would panic
}

func (tl *testLogger) Output(maxdepth int, s string) error {
	tl.mu.RLock()
	defer tl.mu.RUnlock()
	if !tl.done {
		tl.Log(s)
	}
	return nil
}

func NewTestLogger(tbl tbLog) Logger {
	tl := &testLogger{tbLog: tbl}
	// Goroutines a test starts, such as a client's messagePump, can still log
	// after the test returns, and t.Log then panics with "Log in goroutine
	// after Test... has completed". Stop logging when the test ends: the
	// cleanup waits for a log call in progress, and none starts after it.
	if c, ok := tbl.(interface{ Cleanup(func()) }); ok {
		c.Cleanup(func() {
			tl.mu.Lock()
			tl.done = true
			tl.mu.Unlock()
		})
	}
	return tl
}
