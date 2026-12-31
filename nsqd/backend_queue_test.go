package nsqd

// behavior nsqd depends on from its on-disk BackendQueue (go-diskqueue)

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nsqio/nsq/internal/test"
)

// logBuffer is an io.Writer which can be read while loggers write to it
type logBuffer struct {
	sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.Lock()
	defer b.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.Lock()
	defer b.Unlock()
	return b.buf.String()
}

// diskOnlyOptions sends every message through the on-disk queue
func diskOnlyOptions(t *testing.T) *Options {
	opts := NewOptions()
	opts.Logger = test.NewTestLogger(t)
	opts.DataPath = t.TempDir()
	opts.MemQueueSize = 0
	return opts
}

func startTestNSQD(t *testing.T, opts *Options) *NSQD {
	_, _, nsqd := mustStartNSQD(opts)
	t.Cleanup(nsqd.Exit)
	return nsqd
}

func publish(t *testing.T, topic *Topic, bodies ...string) {
	t.Helper()
	for _, body := range bodies {
		test.Nil(t, topic.PutMessage(NewMessage(topic.GenerateID(), []byte(body))))
	}
}

func receive(t *testing.T, channel *Channel) string {
	t.Helper()
	select {
	case b := <-channel.backend.ReadChan():
		msg, err := decodeMessage(b)
		test.Nil(t, err)
		return string(msg.Body)
	case <-time.After(5 * time.Second):
		t.Fatalf("no message, channel depth %d", channel.Depth())
		return ""
	}
}

func waitForDepth(t *testing.T, channel *Channel, depth int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for channel.Depth() != depth {
		if time.Now().After(deadline) {
			t.Fatalf("channel depth %d, expected %d", channel.Depth(), depth)
		}
		time.Sleep(time.Millisecond)
	}
}

func globDataPath(t *testing.T, opts *Options, pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(opts.DataPath, pattern))
	test.Nil(t, err)
	return files
}

// snapshot copies the data path as a process killed right now would leave it
func snapshot(t *testing.T, dataPath string) string {
	t.Helper()
	dir := t.TempDir()
	entries, err := os.ReadDir(dataPath)
	test.Nil(t, err)
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dataPath, e.Name()))
		if os.IsNotExist(err) { // a temporary file which has since been renamed
			continue
		}
		test.Nil(t, err)
		test.Nil(t, os.WriteFile(filepath.Join(dir, e.Name()), data, 0600))
	}
	return dir
}

// https://github.com/nsqio/go-diskqueue/issues/42
func TestBackendQueueRollBehindConsumer(t *testing.T) {
	var warnings logBuffer
	opts := diskOnlyOptions(t)
	opts.Logger = slog.New(slog.NewTextHandler(&warnings, nil))
	opts.LogLevel = LOG_WARN
	opts.MaxBytesPerFile = 100 // two messages per file
	nsqd := startTestNSQD(t, opts)

	topic := nsqd.GetTopic("test")
	channel := topic.GetChannel("ch")

	// both the topic and the channel queue are read as fast as they are written
	for i := 0; i < 50; i++ {
		body := fmt.Sprintf("%010d", i)
		publish(t, topic, body)
		test.Equal(t, body, receive(t, channel))
	}
	test.Equal(t, int64(0), topic.Depth())
	test.Equal(t, int64(0), channel.Depth())

	test.Equal(t, 0, len(globDataPath(t, opts, "*.bad")))
	// consumed files are removed, leaving at most the current one per queue
	files := globDataPath(t, opts, "*.diskqueue.[0-9]*")
	if len(files) > 2 {
		t.Errorf("consumed files were not removed: %v", files)
	}
	if strings.Contains(warnings.String(), "DISKQUEUE") {
		t.Errorf("unexpected diskqueue warnings:\n%s", warnings.String())
	}
}

// https://github.com/nsqio/nsq/issues/1542
func TestBackendQueueKilledBeforeSync(t *testing.T) {
	// an nsqd which only syncs when it has to
	start := func(t *testing.T, dataPath string) *NSQD {
		opts := diskOnlyOptions(t)
		if dataPath != "" {
			opts.DataPath = dataPath
		}
		opts.SyncEvery = 1 << 30
		opts.SyncTimeout = time.Hour
		return startTestNSQD(t, opts)
	}
	expect := func(t *testing.T, nsqd *NSQD, bodies ...string) {
		t.Helper()
		channel := nsqd.GetTopic("test").GetChannel("ch")
		for _, body := range bodies {
			test.Equal(t, body, receive(t, channel))
		}
	}

	t.Run("new topic", func(t *testing.T) {
		nsqd := start(t, "")
		publish(t, nsqd.GetTopic("test"), "a0", "a1", "a2")

		expect(t, start(t, snapshot(t, nsqd.getOpts().DataPath)), "a0", "a1", "a2")
	})

	t.Run("emptied topic", func(t *testing.T) {
		nsqd := start(t, "")
		topic := nsqd.GetTopic("test")
		publish(t, topic, "discarded")
		test.Nil(t, topic.Empty())
		publish(t, topic, "a0", "a1", "a2")

		expect(t, start(t, snapshot(t, nsqd.getOpts().DataPath)), "a0", "a1", "a2")
	})

	t.Run("killed twice", func(t *testing.T) {
		first := start(t, "")
		publish(t, first.GetTopic("test"), "a0", "a1", "a2")

		second := start(t, snapshot(t, first.getOpts().DataPath))
		publish(t, second.GetTopic("test"), "b0", "b1", "b2")

		expect(t, start(t, snapshot(t, second.getOpts().DataPath)),
			"a0", "a1", "a2", "b0", "b1", "b2")
	})

	t.Run("channel backlog", func(t *testing.T) {
		nsqd := start(t, "")
		topic := nsqd.GetTopic("test")
		channel := topic.GetChannel("ch")
		publish(t, topic, "a0", "a1", "a2")
		waitForDepth(t, channel, 3)

		// the topic queue may deliver these to the channel a second time
		expect(t, start(t, snapshot(t, nsqd.getOpts().DataPath)), "a0", "a1", "a2")
	})
}

func TestBackendQueueDeleteLeavesNoFiles(t *testing.T) {
	// vary where in a file the topic and channel are when they are deleted
	for consumed := 1; consumed <= 4; consumed++ {
		t.Run(fmt.Sprintf("consumed=%d", consumed), func(t *testing.T) {
			opts := diskOnlyOptions(t)
			opts.MaxBytesPerFile = 100 // two messages per file
			nsqd := startTestNSQD(t, opts)
			topic := nsqd.GetTopic("test")
			channel := topic.GetChannel("ch")

			for i := 0; i < consumed; i++ {
				publish(t, topic, "0123456789")
				receive(t, channel)
			}
			publish(t, topic, "0123456789")
			waitForDepth(t, channel, 1)

			test.Nil(t, topic.DeleteExistingChannel("ch"))
			test.Nil(t, nsqd.DeleteExistingTopic("test"))

			files := globDataPath(t, opts, "test*")
			if len(files) > 0 {
				t.Errorf("files left behind: %v", files)
			}
		})
	}
}

// a publish which could be lost by killing nsqd is refused, not acknowledged
func TestBackendQueuePutFailsWithoutMetadata(t *testing.T) {
	nsqd := startTestNSQD(t, diskOnlyOptions(t))
	topic := nsqd.GetTopic("test")

	// a directory in place of the metadata file makes persisting it fail
	metadata := filepath.Join(nsqd.getOpts().DataPath, "test.diskqueue.meta.dat")
	test.Nil(t, os.Mkdir(metadata, 0700))

	err := topic.PutMessage(NewMessage(topic.GenerateID(), []byte("refused")))
	test.NotNil(t, err)
	test.Equal(t, false, nsqd.IsHealthy())
	test.Equal(t, int64(0), topic.Depth())

	test.Nil(t, os.Remove(metadata))
	publish(t, topic, "accepted")
	test.Equal(t, true, nsqd.IsHealthy())
	test.Equal(t, "accepted", receive(t, topic.GetChannel("ch")))
}
