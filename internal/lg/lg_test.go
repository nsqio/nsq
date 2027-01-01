package lg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/nsqio/nsq/internal/test"
)

func logAll(logger *slog.Logger) {
	for lvl := DEBUG; lvl <= FATAL; lvl++ {
		logger.Log(context.Background(), lvl.Level(), "Test")
	}
}

func TestLevelFiltering(t *testing.T) {
	for _, format := range []string{FormatText, FormatJSON} {
		for cfg, expected := range map[LogLevel]int{0: 5, DEBUG: 5, WARN: 3, FATAL: 1} {
			var buf bytes.Buffer
			logger, err := New(&buf, format, "", cfg)
			test.Nil(t, err)
			logAll(logger)
			test.Equal(t, expected, strings.Count(buf.String(), "\n"))
		}
	}
}

func TestWithLevel(t *testing.T) {
	var buf bytes.Buffer
	base, err := New(&buf, FormatText, "", DEBUG)
	test.Nil(t, err)

	level := WARN
	logger := WithLevel(base, LevelFunc(func() slog.Level { return level.Level() })).With("k", "v")
	logAll(logger)
	test.Equal(t, 3, strings.Count(buf.String(), "\n"))

	// the level can change after loggers have been derived
	level = FATAL
	buf.Reset()
	logAll(logger.WithGroup("g"))
	test.Equal(t, 1, strings.Count(buf.String(), "\n"))
}

func TestInvalidFormat(t *testing.T) {
	_, err := New(io.Discard, "xml", "", INFO)
	test.NotNil(t, err)
}

func TestCaptureStdLog(t *testing.T) {
	defer func(w io.Writer, flags int, prefix string) {
		log.SetOutput(w)
		log.SetFlags(flags)
		log.SetPrefix(prefix)
	}(log.Writer(), log.Flags(), log.Prefix())

	var buf bytes.Buffer
	logger, err := New(&buf, FormatJSON, "", INFO)
	test.Nil(t, err)
	CaptureStdLog(logger)
	log.Printf("status %d", 1)

	var r map[string]string
	test.Nil(t, json.Unmarshal(buf.Bytes(), &r))
	test.Equal(t, "INFO", r["level"])
	test.Equal(t, "status 1", r["msg"])
}

func TestFlags(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	Flags(fs, "[test] ")
	test.Nil(t, fs.Parse([]string{"--log-format=json", "--log-level=warn"}))
	test.NotNil(t, fs.Parse([]string{"--log-format=xml"}))
}

func TestTextFormat(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, "", "[nsqd] ", DEBUG)
	test.Nil(t, err)

	const header = `^\[nsqd\] \d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d{6} `
	for _, tc := range []struct {
		log      func()
		expected string
	}{
		{func() { logger.Info("bye") }, `INFO: bye`},
		{func() { logger.Warn("closing", "topic", "events") }, `WARNING: closing topic=events`},
		{
			func() { logger.Error("failed", "error", errors.New("no space"), "level", 1, "msg", "m") },
			`ERROR: failed error="no space" level=1 msg=m`,
		},
		{
			func() { logger.With("topic", "events").WithGroup("g").Debug("x", "k", "a\nb") },
			`DEBUG: x topic=events g.k="a\\nb"`,
		},
		{func() { logger.Log(context.Background(), LevelFatal, "boom") }, `FATAL: boom`},
	} {
		buf.Reset()
		tc.log()
		re := regexp.MustCompile(header + tc.expected + `\n$`)
		if !re.MatchString(buf.String()) {
			t.Errorf("expected %q to match %q", buf.String(), re)
		}
	}
}

func TestAppName(t *testing.T) {
	for prefix, expected := range map[string]string{
		"[nsqd] ":     "nsqd",
		"nsqd-a: ":    "nsqd-a:",
		" [ nsqd ] ":  "nsqd",
		"[a] [b] ":    "[a] [b]",
		"[unclosed ":  "[unclosed",
		"prod [east]": "prod [east]",
		"[] ":         "",
		"":            "",
	} {
		test.Equal(t, expected, appName(prefix))
	}
}

func TestJSONFormat(t *testing.T) {
	var buf bytes.Buffer
	logger, err := New(&buf, FormatJSON, "[nsqd] ", DEBUG)
	test.Nil(t, err)

	for lvl, name := range map[LogLevel]string{
		DEBUG: "DEBUG", INFO: "INFO", WARN: "WARN", ERROR: "ERROR", FATAL: "FATAL",
	} {
		buf.Reset()
		logger.Log(context.Background(), lvl.Level(), "topic created", "topic", "events")

		var r map[string]string
		test.Nil(t, json.Unmarshal(buf.Bytes(), &r))
		test.Equal(t, name, r["level"])
		test.Equal(t, "topic created", r["msg"])
		test.Equal(t, "events", r["topic"])
		test.Equal(t, "nsqd", r["app"])
		test.NotEqual(t, "", r["time"])
	}
}
