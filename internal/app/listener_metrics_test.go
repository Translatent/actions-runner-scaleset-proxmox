package app

import (
	"testing"

	"github.com/actions/scaleset"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/jeffresc/actions-runner-scaleset-proxmox/internal/observability"
)

func TestListenerMetricsRecordStatistics(t *testing.T) {
	t.Parallel()
	m := observability.NewMetrics(prometheus.NewRegistry())
	rec := listenerMetrics{metrics: m, scaleSet: "s"}

	rec.RecordStatistics(&scaleset.RunnerScaleSetStatistic{
		TotalAvailableJobs: 1, TotalAcquiredJobs: 2, TotalAssignedJobs: 3, TotalRunningJobs: 4,
		TotalRegisteredRunners: 5, TotalBusyRunners: 6, TotalIdleRunners: 7,
	})
	for state, want := range map[string]float64{"available": 1, "acquired": 2, "assigned": 3, "running": 4} {
		require.Equal(t, want, testutil.ToFloat64(m.GitHubJobs.WithLabelValues("s", state)), state)
	}
	for state, want := range map[string]float64{"registered": 5, "busy": 6, "idle": 7} {
		require.Equal(t, want, testutil.ToFloat64(m.GitHubRunners.WithLabelValues("s", state)), state)
	}

	rec.RecordStatistics(nil)
	require.Equal(t, 3.0, testutil.ToFloat64(m.GitHubJobs.WithLabelValues("s", "assigned")), "nil statistics keep the last values")
}
