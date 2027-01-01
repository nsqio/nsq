package main

import "testing"

func TestTopicDiscovererIsTopicAllowed(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		topic   string
		want    bool
	}{
		{
			name:  "empty pattern allows topic",
			topic: "orders",
			want:  true,
		},
		{
			name:    "regular expression matches",
			pattern: `^orders-[0-9]+$`,
			topic:   "orders-123",
			want:    true,
		},
		{
			name:    "regular expression rejects",
			pattern: `^orders-[0-9]+$`,
			topic:   "payments-123",
			want:    false,
		},
		{
			name:    "invalid regular expression rejects",
			pattern: `(`,
			topic:   "orders",
			want:    false,
		},
		{
			name:    "negative lookahead excludes matching topic",
			pattern: `^(?!.*-excluded$).*`,
			topic:   "orders-excluded",
			want:    false,
		},
		{
			name:    "negative lookahead allows other topic",
			pattern: `^(?!.*-excluded$).*`,
			topic:   "orders-live",
			want:    true,
		},
		{
			name:    "backreference matches repeated text",
			pattern: `^([a-z]+)-\1$`,
			topic:   "echo-echo",
			want:    true,
		},
		{
			name:    "backreference rejects mismatched text",
			pattern: `^([a-z]+)-\1$`,
			topic:   "echo-eve",
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			discoverer := &TopicDiscoverer{opts: &Options{TopicPattern: tt.pattern}}
			if got := discoverer.isTopicAllowed(tt.topic); got != tt.want {
				t.Errorf("isTopicAllowed(%q) = %v, want %v", tt.topic, got, tt.want)
			}
		})
	}
}
