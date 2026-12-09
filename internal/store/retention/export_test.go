package retention

import (
	"testing"
	"time"
)

// SetBridgedPurgeLockTimeout shortens the per-event lock wait for a test
// that holds a row on purpose.
func SetBridgedPurgeLockTimeout(t testing.TB, d time.Duration) {
	t.Helper()
	old := bridgedPurgeLockTimeout
	bridgedPurgeLockTimeout = d
	t.Cleanup(func() { bridgedPurgeLockTimeout = old })
}

const BridgedPurgeMaxSkips = bridgedPurgeMaxSkips
