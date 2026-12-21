package app

import (
	"net"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRun_ClosesHandedListenersOnEarlyReturn: Run closes the listeners it
// is handed even when it fails before serving on them.
func TestRun_ClosesHandedListenersOnEarlyReturn(t *testing.T) {
	t.Parallel()
	obs, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	admin, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	err = Run(t.Context(), Options{
		ConfigPath:            filepath.Join(t.TempDir(), "missing.yaml"),
		ObservabilityListener: obs,
		AdminListener:         admin,
	})
	require.Error(t, err)
	require.ErrorIs(t, obs.Close(), net.ErrClosed)
	require.ErrorIs(t, admin.Close(), net.ErrClosed)
}
