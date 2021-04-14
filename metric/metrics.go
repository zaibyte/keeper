package metric

import (
	"github.com/VictoriaMetrics/metrics"
)

var (
	TimeJumpBackCounter = metrics.NewCounter(`keeper_monitor_time_jump_back_total`)
)
