package main

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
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
	err := flagSet.Parse([]string{})
	if err != nil {
		t.Fatalf("%s", err)
	}

	var cfg config
	f, err := os.Open("../../contrib/nsqd.cfg.example")
	if err != nil {
		t.Fatalf("%s", err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Fatalf("%s", err)
		}
	}()
	_, err = toml.NewDecoder(f).Decode(&cfg)
	if err != nil {
		t.Fatalf("%s", err)
	}
	cfg["log_level"] = "debug"
	cfg["log_format"] = "json"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("%s", err)
	}

	options.Resolve(opts, flagSet, cfg)
	_, err = nsqd.New(opts)
	if err != nil {
		t.Fatalf("%s", err)
	}

	if opts.TLSMinVersion != tls.VersionTLS12 {
		t.Errorf("min %#v not expected %#v", opts.TLSMinVersion, tls.VersionTLS12)
	}
	if opts.LogLevel != lg.DEBUG {
		t.Fatalf("log level: want debug, got %s", opts.LogLevel.String())
	}
	if opts.LogFormat != lg.FormatJSON {
		t.Fatalf("log format: want json, got %s", opts.LogFormat)
	}
}

func TestMaxDeferTimeoutStartupPrecedence(t *testing.T) {
	tests := []struct {
		name          string
		configuration string
		flags         []string
		want          time.Duration
	}{
		{"legacy_default", "", nil, time.Hour},
		{"legacy_config", "max_req_timeout = \"2h\"\n", nil, 2 * time.Hour},
		{"legacy_flag", "", []string{"--max-req-timeout=3h"}, 3 * time.Hour},
		{"defer_config", "max_defer_timeout = \"4h\"\n", nil, 4 * time.Hour},
		{"explicit_default_config", "max_defer_timeout = \"1h\"\nmax_req_timeout = \"2h\"\n", nil, time.Hour},
		{"defer_config_with_req", "max_defer_timeout = \"4h\"\nmax_req_timeout = \"2h\"\n", nil, 4 * time.Hour},
		{"defer_flag_over_config", "max_defer_timeout = \"4h\"\n", []string{"--max-defer-timeout=3h"}, 3 * time.Hour},
		{"explicit_default_flag", "max_req_timeout = \"2h\"\n", []string{"--max-defer-timeout=1h"}, time.Hour},
		{"explicit_default_over_config", "max_defer_timeout = \"4h\"\nmax_req_timeout = \"2h\"\n", []string{"--max-defer-timeout=1h"}, time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			filename := filepath.Join(dir, "nsqd.cfg")
			if err := os.WriteFile(filename, []byte(tt.configuration), 0600); err != nil {
				t.Fatal(err)
			}
			savedArgs := os.Args
			t.Cleanup(func() { os.Args = savedArgs })
			os.Args = append([]string{"nsqd", "--config=" + filename, "--data-path=" + dir, "--tcp-address=127.0.0.1:0", "--http-address=127.0.0.1:0"}, tt.flags...)
			p := &program{}
			if err := p.Init(nil); err != nil {
				t.Fatal(err)
			}
			// Init binds the listeners; Main must run so Stop can drain and close them.
			if err := p.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := p.Stop(); err != nil {
					t.Error(err)
				}
			})
			client := http.Client{Timeout: 5 * time.Second}
			response, err := client.Get("http://" + p.nsqd.RealHTTPAddr().String() + "/config/max_defer_timeout")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = response.Body.Close() }()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("config status %d", response.StatusCode)
			}
			var got time.Duration
			if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("MaxDeferTimeout=%s, want %s", got, tt.want)
			}
		})
	}
}
