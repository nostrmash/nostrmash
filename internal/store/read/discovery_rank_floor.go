package read

import (
	"strconv"
	"time"
)

func parseRankFloor(value string) int64 {
	date, err := time.Parse(time.DateOnly, value)
	if err != nil || date.Unix() <= 0 {
		return 0
	}
	return date.Unix()
}

// rankFloorClause only exposes an equivalent redundant predicate. Literal
// form lets generic plans prove the implication for the partial indexes.
// Historic or missing-generation requests retain the existing plan.
func (s *Read) rankFloorClause(minCreatedAt int64) string {
	if s.rankFloor == 0 || minCreatedAt < s.rankFloor {
		return ""
	}
	return " AND s.created_at >= " + strconv.FormatInt(s.rankFloor, 10)
}
