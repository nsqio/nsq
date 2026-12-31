package lg

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"sync"
	"time"
)

// textHandler writes records in nsq's traditional format, followed by any
// attributes as key=value pairs:
//
//	[nsqd] 2006/01/02 15:04:05.000000 INFO: topic created topic=events
type textHandler struct {
	out    *textOutput
	prefix string
	level  slog.Leveler
	// attrs is a slog.TextHandler writing to out.buf, which does the quoting
	// and grouping of attributes
	attrs slog.Handler
}

// textOutput is shared by a textHandler and all handlers derived from it
type textOutput struct {
	mu  sync.Mutex
	w   io.Writer
	buf bytes.Buffer
}

func newTextHandler(w io.Writer, prefix string, level slog.Leveler) *textHandler {
	out := &textOutput{w: w}
	return &textHandler{
		out:    out,
		prefix: prefix,
		level:  level,
		attrs:  slog.NewTextHandler(&out.buf, &slog.HandlerOptions{ReplaceAttr: dropHeader}),
	}
}

// dropHeader removes the level and message which slog.TextHandler would write,
// as textHandler writes them itself
func dropHeader(groups []string, a slog.Attr) slog.Attr {
	if len(groups) != 0 {
		return a
	}
	switch a.Key {
	case slog.LevelKey:
		if _, ok := a.Value.Any().(slog.Level); ok {
			return slog.Attr{}
		}
	case slog.MessageKey:
		if a.Value.String() == "" {
			return slog.Attr{}
		}
	}
	return a
}

func (h *textHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

func (h *textHandler) Handle(ctx context.Context, r slog.Record) error {
	// a zero time and empty message, leaving only the attributes to format
	attrs := slog.NewRecord(time.Time{}, r.Level, "", 0)
	r.Attrs(func(a slog.Attr) bool {
		attrs.AddAttrs(a)
		return true
	})

	h.out.mu.Lock()
	defer h.out.mu.Unlock()

	buf := &h.out.buf
	buf.Reset()
	buf.WriteString(h.prefix)
	if !r.Time.IsZero() {
		buf.WriteString(r.Time.Format("2006/01/02 15:04:05.000000 "))
	}
	buf.WriteString(levelName(r.Level))
	buf.WriteString(": ")
	buf.WriteString(r.Message)
	buf.WriteByte(' ')
	start := buf.Len()
	if err := h.attrs.Handle(ctx, attrs); err != nil {
		return err
	}
	// without attributes only a newline was added, drop the space before it
	if buf.Len() == start+1 {
		buf.Truncate(start - 1)
		buf.WriteByte('\n')
	}

	_, err := h.out.w.Write(buf.Bytes())
	return err
}

func (h *textHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := *h
	c.attrs = h.attrs.WithAttrs(attrs)
	return &c
}

func (h *textHandler) WithGroup(name string) slog.Handler {
	c := *h
	c.attrs = h.attrs.WithGroup(name)
	return &c
}

func levelName(level slog.Level) string {
	lvl := DEBUG
	for lvl < FATAL && level >= (lvl+1).Level() {
		lvl++
	}
	return lvl.String()
}
