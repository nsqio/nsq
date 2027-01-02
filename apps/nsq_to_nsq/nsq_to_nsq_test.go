package main

import (
	"log/slog"
	"testing"
	"time"

	"github.com/bitly/go-hostpool"
	"github.com/bitly/timer_metrics"
	"github.com/nsqio/go-nsq"
	"github.com/nsqio/nsq/internal/app"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqd"
)

func TestJSONFilter(t *testing.T) {
	opts := nsqd.NewOptions()
	opts.Logger = test.NewTestLogger(t)
	opts.TCPAddress = "127.0.0.1:0"
	opts.HTTPAddress = "127.0.0.1:0"
	opts.HTTPSAddress = "127.0.0.1:0"
	opts.DataPath = t.TempDir()

	n, err := nsqd.New(opts)
	test.Nil(t, err)
	go func() {
		if err := n.Main(); err != nil {
			panic(err)
		}
	}()
	defer n.Exit()

	addr := n.RealTCPAddr().String()
	producer, err := nsq.NewProducer(addr, quietConfig())
	test.Nil(t, err)
	defer producer.Stop()

	defer func(fields app.StringArray, field string, value string) {
		whitelistJSONFields, *requireJSONField, *requireJSONValue = fields, field, value
	}(whitelistJSONFields, *requireJSONField, *requireJSONValue)

	tests := []struct {
		name         string
		whitelist    []string
		requireField string
		requireValue string
		input        string
		expected     string // empty when the message is not passed
	}{
		{"no_filter", nil, "", "", `{"id": 1}`, `{"id": 1}`},
		{"whitelist", []string{"b", "a", "x"}, "", "", `{"a": 1, "b": "two", "c": 3}`, `{"a":1,"b":"two"}`},
		{"large_integer", []string{"id"}, "", "", `{"id": 1541815603606036481, "b": 1}`, `{"id":1541815603606036481}`},
		{"nested_large_integer", []string{"user"}, "", "", `{"user": {"ids": [1541815603606036481]}}`, `{"user":{"ids":[1541815603606036481]}}`},
		{"other_types", []string{"a", "b", "c", "d"}, "", "", `{"a": null, "b": true, "c": 1.5, "d": -1000000}`, `{"a":null,"b":true,"c":1.5,"d":-1000000}`},
		{"require_string", nil, "a", "x", `{"a": "x"}`, `{"a": "x"}`},
		{"require_string_mismatch", nil, "a", "x", `{"a": "y"}`, ""},
		{"require_number", nil, "a", "10", `{"a": 10.0}`, `{"a": 10.0}`},
		{"require_number_mismatch", nil, "a", "10", `{"a": 11}`, ""},
		{"require_number_null", nil, "a", "0", `{"a": null}`, ""},
		{"invalid_json", []string{"a"}, "", "", `{"a": 1} x`, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			whitelistJSONFields = tc.whitelist
			*requireJSONField = tc.requireField
			*requireJSONValue = tc.requireValue

			ph := &PublishHandler{
				addresses:        app.StringArray{addr},
				producers:        map[string]*nsq.Producer{addr: producer},
				mode:             ModeHostPool,
				hostPool:         hostpool.New([]string{addr}),
				logger:           test.NewTestLogger(t),
				respChan:         make(chan *nsq.ProducerTransaction, 1),
				perAddressStatus: map[string]*timer_metrics.TimerMetrics{addr: timer_metrics.NewTimerMetrics(0, "")},
				timermetrics:     timer_metrics.NewTimerMetrics(0, ""),
			}

			topicName := "nsq_to_nsq_" + tc.name
			err := ph.HandleMessage(nsq.NewMessage(nsq.MessageID{}, []byte(tc.input)), topicName)
			test.Nil(t, err)
			if tc.expected == "" {
				_, err := n.GetExistingTopic(topicName)
				test.NotNil(t, err)
				return
			}
			trans := <-ph.respChan
			test.Nil(t, trans.Error)

			bodies := make(chan string, 1)
			consumer, err := nsq.NewConsumer(topicName, "ch", quietConfig())
			test.Nil(t, err)
			consumer.AddHandler(nsq.HandlerFunc(func(m *nsq.Message) error {
				bodies <- string(m.Body)
				return nil
			}))
			test.Nil(t, consumer.ConnectToNSQD(addr))
			defer func() {
				consumer.Stop()
				<-consumer.StopChan
			}()

			select {
			case body := <-bodies:
				test.Equal(t, tc.expected, body)
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for the message")
			}
		})
	}
}

// quietConfig discards the logging of go-nsq
func quietConfig() *nsq.Config {
	cfg := nsq.NewConfig()
	cfg.Logger = slog.New(slog.DiscardHandler)
	return cfg
}
