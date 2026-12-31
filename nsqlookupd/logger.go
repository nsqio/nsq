package nsqlookupd

import (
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
