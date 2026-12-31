package nsqd

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nsqio/go-diskqueue"
	"github.com/nsqio/nsq/internal/lg"
)

// the values of Options.LogLevel
const (
	LOG_DEBUG = lg.DEBUG
	LOG_INFO  = lg.INFO
	LOG_WARN  = lg.WARN
	LOG_ERROR = lg.ERROR
	LOG_FATAL = lg.FATAL
)

// diskQueueLogFunc adapts logger to the printf style logging of go-diskqueue
func diskQueueLogFunc(logger *slog.Logger) diskqueue.AppLogFunc {
	return func(level diskqueue.LogLevel, f string, args ...interface{}) {
		ctx := context.Background()
		lvl := lg.LogLevel(level).Level()
		if !logger.Enabled(ctx, lvl) {
			return
		}
		logger.Log(ctx, lvl, fmt.Sprintf(f, args...))
	}
}
