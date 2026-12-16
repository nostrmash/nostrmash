// Package statdelta defines stable codes for statistics projections.
package statdelta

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
