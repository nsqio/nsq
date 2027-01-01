// Package lg configures log/slog for nsq
package lg

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
)

const (
	DEBUG = LogLevel(1)
	INFO  = LogLevel(2)
	WARN  = LogLevel(3)
	ERROR = LogLevel(4)
	FATAL = LogLevel(5)
)

// LevelFatal is the slog.Level of FATAL, which sits above slog.LevelError
const LevelFatal = slog.LevelError + 4

// the supported values of --log-format
const (
	FormatText = "text"
	FormatJSON = "json"
)

// PrefixUsage is the help text of --log-prefix
const PrefixUsage = `log message prefix; JSON output records it, without brackets, as "app"`

// LogLevel is the value of --log-level. It implements slog.Leveler.
type LogLevel int

func (l *LogLevel) Get() interface{} { return *l }

func (l *LogLevel) Set(s string) error {
	lvl, err := ParseLogLevel(s)
	if err != nil {
		return err
	}
	*l = lvl
	return nil
}

func (l *LogLevel) String() string {
	switch *l {
	case DEBUG:
		return "DEBUG"
	case INFO:
		return "INFO"
	case WARN:
		return "WARNING"
	case ERROR:
		return "ERROR"
	case FATAL:
		return "FATAL"
	}
	return "invalid"
}

// Level returns the slog.Level equivalent to l. An unset LogLevel is DEBUG.
func (l LogLevel) Level() slog.Level {
	l = max(l, DEBUG)
	return slog.LevelInfo + slog.Level(l-INFO)*4
}

func ParseLogLevel(levelstr string) (LogLevel, error) {
	switch strings.ToLower(levelstr) {
	case "debug":
		return DEBUG, nil
	case "info":
		return INFO, nil
	case "warn":
		return WARN, nil
	case "error":
		return ERROR, nil
	case "fatal":
		return FATAL, nil
	}
	return 0, fmt.Errorf("invalid log level '%s' (debug, info, warn, error, fatal)", levelstr)
}

// New returns a logger which writes records at or above level to w, in format
// "text" (also used when format is empty) or "json".
func New(w io.Writer, format string, prefix string, level slog.Leveler) (*slog.Logger, error) {
	switch format {
	case "", FormatText:
		return NewText(w, prefix, level), nil
	case FormatJSON:
		logger := slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
			Level:       level,
			ReplaceAttr: replaceFatal,
		}))
		if app := appName(prefix); app != "" {
			logger = logger.With("app", app)
		}
		return logger, nil
	}
	return nil, invalidFormat(format)
}

// NewText is New for the text format, which cannot fail
func NewText(w io.Writer, prefix string, level slog.Leveler) *slog.Logger {
	return slog.New(newTextHandler(w, prefix, level))
}

// appName is prefix without the padding and brackets which set it apart in the
// text format, so that "[nsqd] " is "nsqd"
func appName(prefix string) string {
	name := strings.TrimSpace(prefix)
	inner, opened := strings.CutPrefix(name, "[")
	inner, closed := strings.CutSuffix(inner, "]")
	if opened && closed && !strings.ContainsAny(inner, "[]") {
		return strings.TrimSpace(inner)
	}
	return name
}

func invalidFormat(format string) error {
	return fmt.Errorf("invalid log format '%s' (text, json)", format)
}

// CaptureStdLog sends what is written to the standard log package, as some
// dependencies do, to logger at INFO. It is meant for binaries.
func CaptureStdLog(logger *slog.Logger) {
	log.SetFlags(0)
	log.SetPrefix("")
	log.SetOutput(slog.NewLogLogger(logger.Handler(), slog.LevelInfo).Writer())
}

// Flags registers --log-level, --log-prefix and --log-format on fs. Call the
// returned function after parsing fs for a logger writing to stderr, which
// also captures the standard log package.
func Flags(fs *flag.FlagSet, defaultPrefix string) func() *slog.Logger {
	level := INFO
	format := FormatText
	fs.Var(&level, "log-level", "set log verbosity: debug, info, warn, error, or fatal")
	prefix := fs.String("log-prefix", defaultPrefix, PrefixUsage)
	fs.Func("log-format", "log output format: text or json (default text)", func(s string) error {
		if s != FormatText && s != FormatJSON {
			return invalidFormat(s)
		}
		format = s
		return nil
	})
	return func() *slog.Logger {
		logger, err := New(os.Stderr, format, *prefix, level)
		if err != nil {
			panic(err) // the flag only accepts valid formats
		}
		CaptureStdLog(logger)
		return logger
	}
}

// Fatal logs at LevelFatal and exits
func Fatal(logger *slog.Logger, msg string, args ...any) {
	logger.Log(context.Background(), LevelFatal, msg, args...)
	os.Exit(1)
}

// LevelFunc is a slog.Leveler for a level which can change at runtime
type LevelFunc func() slog.Level

func (f LevelFunc) Level() slog.Level { return f() }

// WithLevel returns a logger which discards records below level, in addition
// to any that logger already discards
func WithLevel(logger *slog.Logger, level slog.Leveler) *slog.Logger {
	return slog.New(&levelHandler{level: level, handler: logger.Handler()})
}

type levelHandler struct {
	level   slog.Leveler
	handler slog.Handler
}

func (h *levelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= h.level.Level() && h.handler.Enabled(ctx, level)
}

func (h *levelHandler) Handle(ctx context.Context, r slog.Record) error {
	return h.handler.Handle(ctx, r)
}

func (h *levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &levelHandler{level: h.level, handler: h.handler.WithAttrs(attrs)}
}

func (h *levelHandler) WithGroup(name string) slog.Handler {
	return &levelHandler{level: h.level, handler: h.handler.WithGroup(name)}
}

// replaceFatal renders LevelFatal as "FATAL" rather than "ERROR+4"
func replaceFatal(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.LevelKey {
		if lvl, ok := a.Value.Any().(slog.Level); ok && lvl >= LevelFatal {
			a.Value = slog.StringValue("FATAL")
		}
	}
	return a
}
