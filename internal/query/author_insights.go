package query

import (
	"context"

	"golang.org/x/sync/errgroup"
)

// AuthorInsights contains the sections displayed on a profile over the last 30 days.
type AuthorInsights struct {
	Pubkey         string                       `json:"pubkey"`
	Window         string                       `json:"window"`
	ByHour         []AuthorHourlyPostingPattern `json:"by_hour"`
	ByDay          []AuthorDailyPostingPattern  `json:"by_day"`
	Topics         []AuthorTopicStat            `json:"topics"`
	TopNotes       []AuthorTopNote              `json:"top_notes"`
	NoteCount      *int64                       `json:"note_count"`
	NoteCountDelta *int64                       `json:"note_count_delta"`
	MediaMix       *AuthorAnalyticsMediaMix     `json:"media_mix"`
	Partial        bool                         `json:"partial"`
}

func (s Service) GetAuthorInsights(ctx context.Context, pubkey string) (AuthorInsights, error) {
	const days = 30
	out := AuthorInsights{Pubkey: pubkey, Window: "30d"}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		patterns, err := s.reader.GetAuthorPostingPatterns(ctx, pubkey, days)
		out.ByHour, out.ByDay = patterns.ByHour, patterns.ByDay
		return err
	})
	// Optional sections can fail independently. Empty successful lists remain
	// distinguishable from unavailable sections in the response.
	g.Go(func() error {
		topics, err := s.reader.GetAuthorTopicStats(ctx, pubkey, days, 8)
		if err == nil {
			out.Topics = append([]AuthorTopicStat{}, topics...)
		}
		return nil
	})
	g.Go(func() error {
		notes, err := s.reader.GetAuthorTopNotes(ctx, pubkey, days, 3)
		if err == nil {
			out.TopNotes = append([]AuthorTopNote{}, notes...)
		}
		return nil
	})
	g.Go(func() error {
		media, err := s.reader.GetAuthorMediaMixStats(ctx, pubkey, days)
		if err == nil {
			out.MediaMix = &media
		}
		return nil
	})
	g.Go(func() error {
		if reader := s.capabilities.curated.authorNoteCounts; reader != nil {
			current, previous, err := reader.GetAuthorNoteCounts(ctx, pubkey, days)
			if err == nil {
				delta := current - previous
				out.NoteCount, out.NoteCountDelta = &current, &delta
			}
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return AuthorInsights{}, err
	}
	out.Partial = out.Topics == nil || out.TopNotes == nil || out.MediaMix == nil || out.NoteCount == nil
	return out, nil
}
