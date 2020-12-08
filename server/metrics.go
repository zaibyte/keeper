package server

import (
	"fmt"

	"github.com/VictoriaMetrics/metrics"
)

func getZBufHeartbeatHandleDuration(addr, instanceID string) *metrics.Histogram {
	name := fmt.Sprintf(`keeper_handle_zbuf_heartbeat_duration_seconds{address="%s",instance_id="%s"}`,
		addr, instanceID)
	return metrics.GetOrCreateHistogram(name)
}
