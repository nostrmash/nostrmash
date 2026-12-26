package lifecycle

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// AuthorRecentCapTouchWindow limits cap pruning to recently touched authors.
// The age pass also covers cold authors.
const AuthorRecentCapTouchWindow = 7 * 24 * time.Hour

// ErrRetentionDeleteBusy reports a conflicting retention transaction. The
// scheduler may defer its batch without holding a database lock.
var ErrRetentionDeleteBusy = errors.New("retention delete domain busy")

// ErrRetentionDeadlockRetries reports that the transaction retry budget ended
// without a successful delete.
var ErrRetentionDeadlockRetries = errors.New("retention deadlock retry budget exhausted")

func days(n int) Horizon { return Horizon{Mode: Finite, Days: &n} }

func retentionPolicy(m Manifest) (map[Family]Horizon, error) {
	h := make(map[Family]Horizon, len(families))
	for _, family := range families {
		h[family] = Horizon{Mode: Inherited}
	}
	h[Winners] = Horizon{Mode: NotApplicable}
	h[Protected] = Horizon{Mode: NotApplicable}
	if m.Preset != Legacy {
		h[Canonical] = days(90)
		h[Interaction] = days(30)
		h[Provenance] = days(30)
		h[Search] = days(14)
		h[Discovery] = days(30)
		h[History] = days(120)
		h[Creator] = days(120)
		if m.Preset == Compact {
			h[Canonical] = days(30)
		}
		if m.Preset == Archive {
			h[Canonical] = Horizon{Mode: Unlimited}
			if m.Version == StateConfigVersion {
				h[Superseded] = Horizon{Mode: Unlimited}
			}
		}
	}
	for family, horizon := range m.Retention {
		if !slices.Contains(families, family) {
			return nil, fmt.Errorf("unknown retention family %q", family)
		}
		if horizon.Mode != Finite && horizon.Days != nil {
			return nil, fmt.Errorf("%s: days applies only to finite retention", family)
		}
		switch horizon.Mode {
		case Finite:
			if family == Winners || family == Protected || horizon.Days == nil || *horizon.Days < 1 || *horizon.Days > 36525 {
				return nil, fmt.Errorf("%s: finite retention requires a discretionary family and 1–36525 days", family)
			}
			if family == Creator && *horizon.Days < 120 {
				return nil, fmt.Errorf("%s: existing creator corrections require at least 120 days", family)
			}
		case Unlimited:
			if family != Canonical && family != Superseded {
				return nil, fmt.Errorf("%s: unlimited retention is supported only for signed history", family)
			}
		case Inherited:
			// Explicit inherit leaves the owner on its prior retention, even
			// when the selected preset supplies a finite recommendation.
			if family == Winners || family == Protected {
				return nil, fmt.Errorf("%s: expiry is inapplicable to this family", family)
			}
		case NotApplicable:
			if family != Winners && family != Protected {
				return nil, fmt.Errorf("%s: retention is applicable to this family", family)
			}
		default:
			return nil, fmt.Errorf("%s: unknown retention mode %q", family, horizon.Mode)
		}
		h[family] = horizon
	}
	return h, nil
}
