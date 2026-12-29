package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/test"
)

func TestReopenAfterCloseWithWorkDir(t *testing.T) {
	opts := NewOptions()
	opts.WorkDir = t.TempDir()
	opts.OutputDir = t.TempDir()

	f := &FileLogger{
		logf:           func(lvl lg.LogLevel, format string, args ...interface{}) { t.Logf(format, args...) },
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
