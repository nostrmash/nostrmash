package read

import (
	"encoding/hex"
	"strings"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func binaryGraphArgument(raw string) ([]byte, bool) {
	key, err := hex.DecodeString(raw)
	return key, err == nil && len(key) == 32 && hex.EncodeToString(key) == raw
}

func binaryFollowersPageQuery(target string, count int, cursor *readmodel.FollowerCursor) (string, []any, bool) {
	targetKey, ok := binaryGraphArgument(target)
	if !ok {
		return "", nil, false
	}
	const output = `SELECT json_build_object(
	    'follower_pubkey', encode(follower,'hex'), 'source_event_id', encode(source,'hex'),
	    'contact_list_created_at', contact_list_created_at)::text,
	    contact_list_created_at, encode(source,'hex'), encode(follower,'hex')`
	const order = " ORDER BY contact_list_created_at DESC, source DESC, follower"
	if cursor == nil || strings.TrimSpace(cursor.FollowerPubkey) == "" || strings.TrimSpace(cursor.SourceEventID) == "" {
		return output + " FROM follower_edges_binary WHERE followed=$1" + order + " LIMIT $2",
			[]any{targetKey, count}, true
	}
	source, sourceOK := binaryGraphArgument(strings.TrimSpace(cursor.SourceEventID))
	follower, followerOK := binaryGraphArgument(strings.TrimSpace(cursor.FollowerPubkey))
	if !sourceOK || !followerOK {
		return "", nil, false
	}

	// Separate the equality branch so PostgreSQL can seek on all four
	// index keys. The strict pair branch skips the entire tied source.
	// Each branch caps its candidates at one page.
	const innerFields = "SELECT follower,source,contact_list_created_at FROM follower_edges_binary WHERE followed=$1"
	query := output + " FROM ((" +
		innerFields + " AND contact_list_created_at=$2 AND source=$3 AND follower>$4" + order + " LIMIT $5) UNION ALL (" +
		innerFields + " AND (contact_list_created_at, source)<($2,$3)" + order + " LIMIT $5)) candidates" +
		order + " LIMIT $5"
	return query, []any{targetKey, cursor.ContactListCreatedAt, source, follower, count}, true
}
