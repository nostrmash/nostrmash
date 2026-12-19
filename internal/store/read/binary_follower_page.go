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

	// Each strict prefix follows the preceding one in cursor order. Fetch
	// only the remaining page from each prefix so a hot equal-timestamp
	// page never pulls older index pages into a cold cache.
	const innerFields = "SELECT follower,source,contact_list_created_at FROM follower_edges_binary WHERE followed=$1"
	query := "WITH same_source AS MATERIALIZED (" + innerFields +
		" AND contact_list_created_at=$2 AND source=$3 AND follower>$4" + order + " LIMIT $5), " +
		"same_time AS MATERIALIZED (" + innerFields +
		" AND contact_list_created_at=$2 AND source<$3" + order + " LIMIT ($5-(SELECT count(*) FROM same_source))), " +
		"older_time AS MATERIALIZED (" + innerFields + " AND contact_list_created_at<$2" + order +
		" LIMIT ($5-(SELECT count(*) FROM same_source)-(SELECT count(*) FROM same_time))) " +
		output + " FROM (SELECT * FROM same_source UNION ALL SELECT * FROM same_time UNION ALL SELECT * FROM older_time) candidates" + order
	return query, []any{targetKey, cursor.ContactListCreatedAt, source, follower, count}, true
}
