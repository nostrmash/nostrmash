package query

import (
	"context"
	"encoding/json"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Curated capability interfaces are readmodel-shaped: they describe exactly what
// the production store returns. The Service maps these readmodel projections to
// query DTOs at the response edge via the mappers_*.go helpers. There is a
// single interface family (no native/readmodel twins) and no wrapper adapters.

type networkStatsCapability interface {
	GetNetworkStats(ctx context.Context) (readmodel.NetworkStats, error)
}

type publicDiscoveryNetworkStatsCapability interface {
	GetPublicDiscoveryNetworkStats(ctx context.Context, hashtagLimit int, lang string) (readmodel.PublicDiscoveryNetworkStats, error)
}

type discoveryStatsSeriesCapability interface {
	GetDiscoveryStatsSeries(ctx context.Context, metric string, window time.Duration) (readmodel.DiscoveryStatsSeries, error)
}

type curatedValuesCapability interface {
	GetCuratedValues(ctx context.Context, tableName string, valueColumn string, limit int) ([]string, error)
}

type curatedRecommendedReadsCapability interface {
	GetCuratedRecommendedReads(ctx context.Context, limit int) ([]readmodel.CuratedRecommendedRead, error)
}

type curatedReadsTopicsCapability interface {
	GetCuratedReadsTopics(ctx context.Context, limit int) ([]readmodel.CuratedReadsTopic, error)
}

type trendingHashtagsCapability interface {
	GetTrendingHashtags(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingHashtag, error)
}

// homeTrendingHashtagsCapability serves the fixed (24h/7d) trending-hashtags
// list from the same snapshot the homepage overview uses.
type homeTrendingHashtagsCapability interface {
	GetHomeTrendingHashtags(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingHashtag, error)
}

type hashtagSummaryCapability interface {
	GetHashtagSummary(ctx context.Context, hashtag string) (readmodel.HashtagSummary, error)
}

type hashtagNotesCapability interface {
	GetHashtagNotes(ctx context.Context, hashtag string, sort string, window string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type relatedHashtagsCapability interface {
	GetRelatedHashtags(ctx context.Context, hashtag string, limit int) ([]readmodel.RelatedHashtag, error)
}

type eventLinkedDomainsCapability interface {
	GetEventLinkedDomains(ctx context.Context, eventID string, limit int) ([]readmodel.EventDomainLinkProjection, error)
}

type topDomainsCapability interface {
	GetTopDomains(ctx context.Context, window time.Duration, limit int, offset int) ([]readmodel.DomainStatProjection, error)
}

type topDomainsByAuthorCapability interface {
	GetTopDomainsByAuthor(ctx context.Context, pubkey string, window time.Duration, limit int, offset int) ([]readmodel.DomainStatProjection, error)
}

type trendingDomainsCapability interface {
	GetTrendingDomains(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.DomainSummaryProjection, error)
}

// homeTrendingDomainsCapability serves the homepage's fixed (24h/7d, top-N)
// trending-domains shape from a precomputed snapshot instead of running the
// live COUNT(DISTINCT) aggregate behind trendingDomainsCapability on every
// request. See internal/derivation/projection_relay_window_snapshots.go and
// internal/store/read/parity_domains.go for the snapshot writer/reader.
type homeTrendingDomainsCapability interface {
	GetHomeTrendingDomains(ctx context.Context, window time.Duration, lang string, limit int) ([]readmodel.DomainSummaryProjection, error)
}

type domainSummaryCapability interface {
	GetDomainSummary(ctx context.Context, domain string, recentLimit int, topLimit int) (readmodel.DomainSummaryProjection, error)
}

type domainNotesCapability interface {
	GetDomainNotes(ctx context.Context, domain string, sort string, window string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type trendingNotesCapability interface {
	GetTrendingNotes(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type trendingLongFormCapability interface {
	GetTrendingLongForm(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type trendingMediaCapability interface {
	GetTrendingMedia(ctx context.Context, format string, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type hotConversationsCapability interface {
	GetHotConversations(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.HotConversation, error)
}

type bookmarkedNotesCapability interface {
	GetBookmarkedNotes(ctx context.Context, lang string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type mostZappedNotesCapability interface {
	GetMostZappedNotes(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingNote, error)
}

type mostFollowedProfilesCapability interface {
	GetMostFollowedProfiles(ctx context.Context, limit int, offset int) ([]readmodel.TrendingProfile, error)
}

type mostSupportedProfilesCapability interface {
	GetMostSupportedProfiles(ctx context.Context, window time.Duration, limit int, offset int) ([]readmodel.TrendingProfile, error)
}

type trustQualifiedTrendingNotesCapability interface {
	GetTrustQualifiedTrendingNotes(
		ctx context.Context,
		window time.Duration,
		lang string,
		limit int,
		offset int,
		mode string,
		policy readmodel.TrustQualificationPolicy,
		maxStaleness time.Duration,
	) ([]readmodel.TrustQualifiedTrendingNote, bool, error)
}

type trendingProfilesCapability interface {
	GetTrendingProfiles(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingProfile, error)
}

type relatedProfilesCapability interface {
	GetRelatedProfiles(ctx context.Context, pubkey string, limit int) ([]readmodel.RelatedProfile, error)
}

type trustQualifiedTrendingProfilesCapability interface {
	GetTrustQualifiedTrendingProfiles(
		ctx context.Context,
		window time.Duration,
		lang string,
		limit int,
		offset int,
		rising bool,
		mode string,
		policy readmodel.TrustQualificationPolicy,
		maxStaleness time.Duration,
	) ([]readmodel.TrustQualifiedTrendingProfile, bool, error)
}

type risingProfilesCapability interface {
	GetRisingProfiles(ctx context.Context, window time.Duration, lang string, limit int, offset int) ([]readmodel.TrendingProfile, error)
}

type curatedFeaturedAuthorsCapability interface {
	GetCuratedFeaturedAuthors(ctx context.Context, limit int) ([]readmodel.CuratedFeaturedAuthor, error)
}

type creatorPaidTiersCapability interface {
	GetCreatorPaidTiers(ctx context.Context, pubkey string) ([]json.RawMessage, error)
}

type pubkeyByLNAddressCapability interface {
	GetPubkeyByLNAddress(ctx context.Context, lnAddress string) (string, error)
}

type authorNoteCountsCapability interface {
	GetAuthorNoteCounts(ctx context.Context, pubkey string, windowDays int) (current, previous int64, err error)
}

type groupedNoteAnalyticsCapability interface {
	GetGroupedNoteAnalytics(ctx context.Context, req readmodel.GroupedNoteAnalyticsQuery) (readmodel.GroupedNoteAnalyticsProjection, error)
}

// followedPubkeysCapability lists the accounts one pubkey follows, most
// trusted first, so a truncated cohort keeps the strongest follows.
type followedPubkeysCapability interface {
	ListFollowedPubkeys(ctx context.Context, viewer string, limit int) ([]string, error)
}

// personalizedCohortCapability aggregates engagement from one follow list.
// A reader implements the whole surface or none of it.
type personalizedCohortCapability interface {
	GetCohortTrendingNotes(ctx context.Context, follows []string, kinds []int, window time.Duration, lang string, limit int) ([]readmodel.CohortNote, error)
	GetCohortHotConversations(ctx context.Context, follows []string, window time.Duration, lang string, limit int) ([]readmodel.CohortConversation, error)
	GetCohortZappedNotes(ctx context.Context, follows []string, window time.Duration, lang string, limit int) ([]readmodel.CohortNote, error)
	GetCohortBookmarkedNotes(ctx context.Context, follows []string, lang string, limit int) ([]readmodel.CohortNote, error)
	GetCohortFollowedProfiles(ctx context.Context, viewer string, follows []string, limit int) ([]readmodel.CohortProfile, error)
	GetCohortSupportedProfiles(ctx context.Context, follows []string, window time.Duration, senderCap int64, limit int) ([]readmodel.CohortProfile, error)
	GetCohortTrendingProfiles(ctx context.Context, follows []string, window time.Duration, lang string, limit int) ([]readmodel.CohortProfile, error)
	GetCohortRisingProfiles(ctx context.Context, viewer string, follows []string, window time.Duration, lang string, limit int) ([]readmodel.CohortProfile, error)
	GetCohortTrendingHashtags(ctx context.Context, follows []string, window time.Duration, lang string, limit int) ([]readmodel.TrendingHashtag, error)
	GetCohortTrendingDomains(ctx context.Context, follows []string, window time.Duration, lang string, limit int) ([]readmodel.CohortDomain, error)
}
