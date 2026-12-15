// Package statdelta encodes keys for the compact statistics claim ledger.
package statdelta

import "encoding/hex"

// ProjectionCode returns a code explicitly registered by migration 176.
// Codes are immutable. Later or imported names can use the database registry.
func ProjectionCode(name string) (int16, bool) {
	code, ok := projectionCodes[name]
	return code, ok
}

var projectionCodes = map[string]int16{
	"profile_public_stats":   1,
	"author_activity_daily":  2,
	"author_hashtag_daily":   3,
	"author_media_daily":     4,
	"author_hourly_activity": 5,
	"report_daily":           6,
	"deletion_daily":         7,
	"content_fingerprint":    8,
	"zap_goal_progress":      9,
	"tag_enrichment":         10,
	"event_attribute_daily":  11,
	"kind_activity":          12,
	"dm_volume":              13,
	"nutzap_economics":       14,
	"zap_economics":          15,
	"reaction_daily":         16,
	"group_message":          17,
	"live_chat":              18,
	"poll_vote":              19,
	"badge_award":            20,
	"media_host":             21,
}

// EncodeEventKey matches the PostgreSQL migration, including the separate
// domain for legacy mixed-case, non-hex, empty or non-64-byte identifiers.
func EncodeEventKey(eventID string) []byte {
	const hexWidth = 64
	if len(eventID) == hexWidth && isLowercaseHex(eventID) {
		key := make([]byte, hexWidth/2)
		_, _ = hex.Decode(key, []byte(eventID)) // The lower-hex input was validated above.
		return key
	}
	key := make([]byte, hexWidth/2+1+len(eventID))
	copy(key[hexWidth/2+1:], eventID)
	return key
}

func isLowercaseHex(value string) bool {
	for i := 0; i < len(value); i++ {
		b := value[i]
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}
