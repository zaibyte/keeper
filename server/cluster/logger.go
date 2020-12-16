package cluster

import (
	"g.tesamc.com/IT/zaipkg/xlog"
	"github.com/lni/dragonboat/v3/logger"
)

// TODO may support pkgName in future.
func setLogger() {
	logger.SetLoggerFactory(func(pkgName string) logger.ILogger {
		return &iLogger{xlog.GetLogger()}
	})
}

type iLogger struct {
	*xlog.ErrorLogger
}

func (l *iLogger) SetLevel(level logger.LogLevel) {
	switch level {
	case logger.CRITICAL:
		_ = xlog.SetLevel("panic")
	case logger.DEBUG:
		_ = xlog.SetLevel("debug")
	case logger.ERROR:
		_ = xlog.SetLevel("error")
	case logger.INFO:
		_ = xlog.SetLevel("info")
	case logger.WARNING:
		_ = xlog.SetLevel("warn")
	}
}

func (l *iLogger) Debugf(format string, args ...interface{}) {
	xlog.Debugf(format, args)
}

func (l *iLogger) Infof(format string, args ...interface{}) {
	xlog.Infof(format, args)
}

func (l *iLogger) Warningf(format string, args ...interface{}) {
	xlog.Warnf(format, args)
}

func (l *iLogger) Errorf(format string, args ...interface{}) {
	xlog.Errorf(format, args)
}

func (l *iLogger) Panicf(format string, args ...interface{}) {
	xlog.Panicf(format, args)
}
