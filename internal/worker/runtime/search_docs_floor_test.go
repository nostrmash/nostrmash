package runtime

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

// Config rejects a trim length the store would refuse, so the worker fails
// at boot and not on the first trim.
func TestSearchDocsTrimFloorMatchesBetweenConfigAndStore(t *testing.T) {
	if config.SearchDocsBodyMinChars != retention.SearchDocsTrimMinBodyChars {
		t.Fatalf("config floor %d differs from store floor %d", config.SearchDocsBodyMinChars, retention.SearchDocsTrimMinBodyChars)
	}
}
