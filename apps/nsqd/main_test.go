package main

import (
	"crypto/tls"
	"os"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/mreiferson/go-options"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqd"
)

func TestConfigFlagParsing(t *testing.T) {
	opts := nsqd.NewOptions()
	opts.Logger = test.NewTestLogger(t)

	flagSet := nsqdFlagSet(opts)
	flagSet.Parse([]string{})

	var cfg config
	f, err := os.Open("../../contrib/nsqd.cfg.example")
	if err != nil {
		t.Fatalf("%s", err)
	}

	defer f.Close()
	toml.DecodeReader(f, &cfg)
	cfg["log_level"] = "debug"
	cfg.Validate()

	options.Resolve(opts, flagSet, cfg)
	nsqd.New(opts)

	if opts.TLSMinVersion != tls.VersionTLS10 {
		t.Errorf("min %#v not expected %#v", opts.TLSMinVersion, tls.VersionTLS10)
	}
	if opts.LogLevel != lg.DEBUG {
		t.Fatalf("log level: want debug, got %s", opts.LogLevel.String())
	}
}

func TestInitialGracePeriodOptions(t *testing.T) {
	tests := []struct {
		name string
		args []string
		cfg  config
		want time.Duration
	}{
		{"default", nil, nil, 0},
		{"config", nil, config{"initial_grace_period": "12s"}, 12 * time.Second},
		{"flag", []string{"--initial-grace-period=23s"}, nil, 23 * time.Second},
		{"flag overrides config", []string{"--initial-grace-period=23s"}, config{"initial_grace_period": "12s"}, 23 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := nsqd.NewOptions()
			flagSet := nsqdFlagSet(opts)
			if err := flagSet.Parse(tt.args); err != nil {
				t.Fatal(err)
			}
			options.Resolve(opts, flagSet, tt.cfg)
			if opts.InitialGracePeriod != tt.want {
				t.Errorf("InitialGracePeriod = %v, want %v", opts.InitialGracePeriod, tt.want)
			}
		})
	}
}
