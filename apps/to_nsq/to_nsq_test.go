package main

import (
	"bufio"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqd"
)

func TestReadAndPublish(t *testing.T) {
	opts := nsqd.NewOptions()
	opts.Logger = test.NewTestLogger(t)
	opts.TCPAddress = "127.0.0.1:0"
	opts.HTTPAddress = "127.0.0.1:0"
	opts.HTTPSAddress = "127.0.0.1:0"
	tmpDir, err := os.MkdirTemp("", "nsq-test-")
	test.Nil(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()
	opts.DataPath = tmpDir

	n, err := nsqd.New(opts)
	test.Nil(t, err)
	go func() {
		if err := n.Main(); err != nil {
			panic(err)
		}
	}()
	defer n.Exit()

	producer, err := nsq.NewProducer(n.RealTCPAddr().String(), nsq.NewConfig())
	test.Nil(t, err)
	defer producer.Stop()
	producers := map[string]*nsq.Producer{"nsqd": producer}

	defer func(orig string) { *topic = orig }(*topic)

	tests := []struct {
		name     string
		input    string
		delim    byte
		expected []string
	}{
		{"trailing_delimiter", "abc\ndef\n", '\n', []string{"abc", "def"}},
		{"no_trailing_delimiter", "abc\ndef", '\n', []string{"abc", "def"}},
		{"single_byte", "x", '\n', []string{"x"}},
		{"custom_delimiter", "one,two,three", ',', []string{"one", "two", "three"}},
		{"empty_messages", "\n\nabc\n\n", '\n', []string{"abc"}},
		{"empty_input", "", '\n', nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			*topic = "to_nsq_" + tc.name

			r := bufio.NewReader(strings.NewReader(tc.input))
			var err error
			for err == nil {
				err = readAndPublish(r, tc.delim, producers)
			}
			test.Equal(t, io.EOF, err)
			test.Equal(t, int64(len(tc.expected)), n.GetTopic(*topic).Depth())

			bodies := make(chan string, len(tc.expected))
			consumer, err := nsq.NewConsumer(*topic, "ch", quietConfig())
			test.Nil(t, err)
			consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
				bodies <- string(m.Body)
				return nil
			}))
			test.Nil(t, consumer.ConnectToNSQD(n.RealTCPAddr().String()))
			defer func() {
				consumer.Stop()
				<-consumer.StopChan
			}()

			var actual []string
			for range tc.expected {
				select {
				case body := <-bodies:
					actual = append(actual, body)
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for messages, got %q", actual)
				}
			}
			// nsqd does not guarantee ordering
			sort.Strings(actual)
			sort.Strings(tc.expected)
			test.Equal(t, tc.expected, actual)
		})
	}
}

// quietConfig discards the logging of go-nsq
func quietConfig() *nsq.Config {
	cfg := nsq.NewConfig()
	cfg.Logger = slog.New(slog.DiscardHandler)
	return cfg
}
