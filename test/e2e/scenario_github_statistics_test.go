//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/jeffresc/actions-runner-scaleset-proxmox/internal/testutil/fakegithub"
)

// A job GitHub reports as available but never assigns to the scale set
// leaves the desired count at zero, so the pool never acts on it. The
// scale set's statistics are the only place that job is visible.
func TestE2E_GitHubStatisticsExported(t *testing.T) {
	t.Parallel()
	const name = "stats-set"
	gh := fakegithub.New(t, fakegithub.Options{
		ScaleSet: fakegithub.ScaleSetOptions{Name: name},
	})
	gh.SetStatistics(fakegithub.Statistics{
		TotalAvailableJobs:     1,
		TotalRegisteredRunners: 2,
		TotalIdleRunners:       2,
	})

	h := Start(t, Options{
		HotSize:              1,
		MaxConcurrentRunners: 2,
		ScaleSetName:         name,
		FakeGitHub:           gh,
	})

	jobs := func(state string) float64 {
		return h.MetricValue(t, "scaleset_github_jobs", formatLabel("scaleset", name), formatLabel("state", state))
	}
	runners := func(state string) float64 {
		return h.MetricValue(t, "scaleset_github_runners", formatLabel("scaleset", name), formatLabel("state", state))
	}
	deadline := time.Now().Add(30 * time.Second)
	for jobs("available") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("scaleset_github_jobs{state=\"available\"} never reached 1")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if got := jobs("assigned"); got != 0 {
		t.Fatalf("assigned jobs = %v, want 0", got)
	}
	if got := runners("registered"); got != 2 {
		t.Fatalf("registered runners = %v, want 2", got)
	}
	if got := runners("idle"); got != 2 {
		t.Fatalf("idle runners = %v, want 2", got)
	}
}
