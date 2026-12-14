package api

import "context"

type acrossCreatorSeries struct {
	PriorTopic    string `json:"prior_topic"`
	Status        string `json:"status"`
	PriorAccounts *int64 `json:"prior_accounts"`
	Accounts      *int64 `json:"accounts"`
	Returning     *int64 `json:"returning"`
}

func (h Handlers) readAcrossCreatorSeries(ctx context.Context, pubkey, current, prior string, period seriesWindow, retained, settled int64, windows string) *acrossCreatorSeries {
	out := acrossCreatorSeries{PriorTopic: prior}
	var accounts, earlier, returning int64
	err := h.pool.QueryRow(ctx, creatorAcrossSeriesSQL, pubkey, current, prior, period.LookbackStart, period.Start, period.End,
		retained, settled, seriesProjectionJobs, seriesReplyLimit, windows).Scan(&out.Status, &accounts, &earlier, &returning)
	if err != nil {
		return nil
	}
	if out.Status != "covered" {
		return &out
	}
	if !seriesSplitAllowed(accounts, accounts) || !seriesSplitAllowed(earlier, earlier) {
		out.Status = "suppressed"
		return &out
	}
	out.Accounts, out.PriorAccounts = &accounts, &earlier
	if seriesSplitAllowed(accounts, returning) && seriesSplitAllowed(earlier, returning) {
		out.Returning = &returning
	} else {
		out.Status = "split_withheld"
	}
	return &out
}

// The two cohorts must have verified reply coverage. A note that carries
// both tags cannot establish that an account participated in a different series.
const creatorAcrossSeriesSQL = `
WITH bounds AS MATERIALIZED (
  SELECT CASE WHEN $4::bigint < $7::bigint THEN 'unavailable'
    WHEN $6::bigint > $8::bigint OR NOT ($11::int8multirange @> int8range($4,$6,'[)')) OR EXISTS (
      SELECT 1 FROM jobs WHERE status IN ('pending','running','dead') AND created_at>=to_timestamp($4)
        AND created_at<to_timestamp($6) AND job_type=ANY($9::text[])
    ) THEN 'unconfirmed' ELSE 'covered' END AS status
), windows(side, topic, other_topic, start_at, end_at) AS (
  VALUES ('current',$2::text,$3::text,$5::bigint,$6::bigint), ('prior',$3::text,$2::text,$4::bigint,$5::bigint)
), contributions AS MATERIALIZED (
  SELECT w.side, eligible.actor
  FROM (SELECT * FROM windows WHERE EXISTS (SELECT 1 FROM bounds WHERE status='covered')) w
  CROSS JOIN LATERAL (
    SELECT c.source_pubkey AS actor
    FROM reply_count_contributions c
    JOIN events reply ON reply.id=c.source_event_id AND reply.kind=1 AND NOT reply.compact_reply
    JOIN events parent ON parent.id=c.target_event_id AND parent.pubkey=$1 AND parent.kind=1 AND NOT parent.compact_reply
    WHERE c.target_pubkey=$1 AND c.source_pubkey<>$1 AND c.source_created_at>=w.start_at AND c.source_created_at<w.end_at
      AND EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=reply.id AND t.parent_event_id=parent.id)
      AND NOT EXISTS (SELECT 1 FROM thread_edges t WHERE t.child_event_id=parent.id)
      AND EXISTS (SELECT 1 FROM event_hashtags t WHERE t.event_id=parent.id AND t.author_pubkey=$1 AND t.hashtag=w.topic)
      AND NOT EXISTS (SELECT 1 FROM event_hashtags t WHERE t.event_id=parent.id AND t.author_pubkey=$1 AND t.hashtag=w.other_topic)
    LIMIT ($10::int+1)
  ) eligible
), sizes AS (
  SELECT side,count(*) AS raw,count(DISTINCT actor) AS accounts FROM contributions GROUP BY side
), overlap AS (
  SELECT count(DISTINCT c.actor) AS accounts FROM contributions c
  WHERE c.side='current' AND EXISTS (SELECT 1 FROM contributions p WHERE p.side='prior' AND p.actor=c.actor)
)
SELECT CASE WHEN b.status='covered' AND greatest(coalesce(c.raw,0),coalesce(p.raw,0))>$10::int THEN 'limited' ELSE b.status END AS status,
  coalesce(c.accounts,0) AS current_accounts,coalesce(p.accounts,0) AS prior_accounts,o.accounts AS returning
FROM bounds b CROSS JOIN overlap o LEFT JOIN sizes c ON c.side='current' LEFT JOIN sizes p ON p.side='prior'
`
