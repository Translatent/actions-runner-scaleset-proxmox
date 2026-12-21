package app

import (
	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"

	"github.com/jeffresc/actions-runner-scaleset-proxmox/internal/observability"
)

// listenerMetrics is the listener's MetricsRecorder: it publishes the scale
// set's statistics GitHub sends with every message. Job starts and
// completions are already counted by the scaler's own handlers, and the
// listener's desired-runner hook receives the number of runners the scaler
// provisioned, not the desired count, so those hooks record nothing.
var _ listener.MetricsRecorder = listenerMetrics{}

type listenerMetrics struct {
	metrics  *observability.Metrics
	scaleSet string
}

func (l listenerMetrics) RecordStatistics(s *scaleset.RunnerScaleSetStatistic) {
	if s == nil {
		return
	}
	for state, n := range map[string]int{
		"available": s.TotalAvailableJobs,
		"acquired":  s.TotalAcquiredJobs,
		"assigned":  s.TotalAssignedJobs,
		"running":   s.TotalRunningJobs,
	} {
		l.metrics.GitHubJobs.WithLabelValues(l.scaleSet, state).Set(float64(n))
	}
	for state, n := range map[string]int{
		"registered": s.TotalRegisteredRunners,
		"busy":       s.TotalBusyRunners,
		"idle":       s.TotalIdleRunners,
	} {
		l.metrics.GitHubRunners.WithLabelValues(l.scaleSet, state).Set(float64(n))
	}
}

func (listenerMetrics) RecordJobStarted(*scaleset.JobStarted)     {}
func (listenerMetrics) RecordJobCompleted(*scaleset.JobCompleted) {}
func (listenerMetrics) RecordDesiredRunners(int)                  {}
