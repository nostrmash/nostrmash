package appapi

import (
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The insertion sample uses even hashes. Keep pressure observations disjoint
// and separately bounded so they cannot evict an acknowledged insertion.
func newPressureCohort(insertions *returnCohort) (*returnCohort, error) {
	c, err := newReturnCohort(4096, 16)
	if err != nil {
		return nil, err
	}
	c.seed = insertions.seed
	c.sampleOffset = 1
	return c, nil
}

// These three refusals occur before the writer starts. Timeouts, transport
// failures and ambiguous commits are deliberately not comparison cases.
func pressureRefusal(reason string) bool {
	switch reason {
	case "caller_busy", "writer_busy", "rate_limited":
		return true
	}
	return false
}

// Only the exhausted branch calls this, after both retry visibility reads.
// The payload length is an opportunity size, never evidence of a write.
func (c *returnCohort) observePressure(task noteRecoveryTask) {
	if len(task.note.ID) != 64 || len(task.receipts) == 0 || len(task.receipts[0].RawJSON) == 0 {
		return
	}
	c.enroll(task.note.ID, "note_pressure", task.note.Pubkey, 0, 0, len(task.receipts[0].RawJSON))
}

// Measure the first natural summary read without a new lookup or policy
// probe. Neither a miss nor a hit establishes eligibility for persistence.
func (c *returnCohort) observeReturn(id string, started time.Time, err error) {
	entry, _, ok := c.take(id, started)
	if !ok {
		return
	}
	result := "local_error"
	switch {
	case err == nil:
		result = "observed_local_hit"
	case errors.Is(err, readmodel.ErrNotFound):
		result = "observed_local_miss"
	}
	c.finish(entry, result, c.now())
}
