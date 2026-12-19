package retention

import (
	_ "embed"
	"strings"
)

//go:embed lifecycle_kind1_expiry.sql
var kind1ExpirySQL string

// Kind1ExpiryInstallSQL renders the DBA operation with the same dependency
// checks used by the read-only preview. Rendering does not install or run it.
func Kind1ExpiryInstallSQL() string {
	return strings.Replace(kind1ExpirySQL, "/* KIND1_SHARED_DEPENDENCIES */", lifecyclePreviewChecksSQL, 1)
}
