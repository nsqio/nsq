package main

import (
	"testing"

	"github.com/mreiferson/go-options"
	"github.com/nsqio/nsq/internal/lg"
)

func TestIsTopicAllowed(t *testing.T) {
	tests := []struct {
		name           string
		includePattern string
		excludePattern string
		topic          string
		want           bool
	}{
		{"no patterns", "", "", "orders", true},
		{"include matches", "^orders", "", "orders-live", true},
		{"include rejects", "^orders", "", "payments-live", false},
		{"invalid include", "(", "", "orders", false},
		{"exclude matches without include", "", "-test$", "orders-test", false},
		{"exclude does not match without include", "", "-test$", "orders-live", true},
		{"exclude overrides include", "^orders", "-test$", "orders-test", false},
		{"include matches and exclude does not", "^orders", "-test$", "orders-live", true},
		{"include rejects and exclude does not", "^orders", "-test$", "payments-live", false},
		{"invalid exclude", "", "(", "orders", false},
		{"unsupported lookahead", "", "(?!test)", "orders", false},
		{"unsupported backreference", "", `(test)\1`, "testtest", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &TopicDiscoverer{opts: &Options{
				TopicPattern:        tt.includePattern,
				TopicExcludePattern: tt.excludePattern,
			}}
			if got := d.isTopicAllowed(tt.topic); got != tt.want {
				t.Errorf("isTopicAllowed(%q) = %v, want %v", tt.topic, got, tt.want)
			}
		})
	}
}

func TestTopicPatternExcludesInternalAndExternalEvents(t *testing.T) {
	d := &TopicDiscoverer{opts: &Options{
		TopicPattern:        "^[a-z0-9_]+$",
		TopicExcludePattern: "^(external_events(_enriched)?|internal_events(_real_time)?)$",
	}}

	for _, topic := range []string{
		"external_events",
		"external_events_enriched",
		"internal_events",
		"internal_events_real_time",
	} {
		if d.isTopicAllowed(topic) {
			t.Errorf("isTopicAllowed(%q) = true, want false", topic)
		}
	}

	if !d.isTopicAllowed("orders_live") {
		t.Error("isTopicAllowed(\"orders_live\") = false, want true")
	}
	if d.isTopicAllowed("orders-live") {
		t.Error("isTopicAllowed(\"orders-live\") = false, want false for invalid include pattern")
	}
}

func TestTopicExcludePatternFlag(t *testing.T) {
	fs := flagSet()
	if err := fs.Parse([]string{
		"--topic=orders-test",
		"--topic-pattern=^orders",
		"--topic-exclude-pattern=-test$",
	}); err != nil {
		t.Fatal(err)
	}
	opts := NewOptions()
	options.Resolve(opts, fs, nil)
	if opts.TopicExcludePattern != "-test$" {
		t.Fatalf("TopicExcludePattern = %q, want %q", opts.TopicExcludePattern, "-test$")
	}
	d := &TopicDiscoverer{
		opts:   opts,
		topics: make(map[string]*FileLogger),
		logf:   func(lg.LogLevel, string, ...interface{}) {},
	}
	if d.isTopicAllowed("orders-test") || !d.isTopicAllowed("orders-live") {
		t.Fatal("resolved patterns did not filter topics as expected")
	}
	d.updateTopics(opts.Topics)
	if len(d.topics) != 0 {
		t.Fatal("explicitly configured topic should be excluded")
	}
}
