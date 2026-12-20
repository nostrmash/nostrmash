package query

import (
	"encoding/json"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// ThreadRequest captures transport-agnostic inputs for assembling one thread view.
type ThreadRequest struct {
	EventID          string
	Limit            int
	MaxDepth         int
	Cursor           *EventCursor
	HydrateFirstPage bool
}

// ThreadWindowRequest captures transport-agnostic inputs for descending-window thread lookups.
type ThreadWindowRequest struct {
	EventID          string
	Limit            int
	MaxDepth         int
	Cursor           *EventCursor
	Offset           int
	HydrateFirstPage bool
}

type EventCursor struct {
	CreatedAt int64
	ID        string
}

type ThreadView struct {
	Event               json.RawMessage
	Ancestors           []json.RawMessage
	MissingAncestorIDs  []string
	ReadThroughEventIDs []string
	Replies             []json.RawMessage
	NextCursor          *EventCursor
	Consistency         string
}

type ThreadVelocityHints struct {
	Replies24h int64
	Replies7d  int64
	Replies30d int64
}

type ThreadSummary struct {
	RootEventID      string
	ReplyCount       int64
	ParticipantCount int
	MaxDepth         int
	LastActivityAt   int64
	Velocity         ThreadVelocityHints
	Consistency      string
}

type ActionCounts struct {
	EventID       string `json:"event_id"`
	ReplyCount    int64  `json:"reply_count"`
	ReactionCount int64  `json:"reaction_count"`
	RepostCount   int64  `json:"repost_count"`
	ZapCount      int64  `json:"zap_count"`
	ZapMSats      int64  `json:"zap_msats"`
	QuoteCount    int64  `json:"quote_count,omitempty"`
	Consistency   string `json:"consistency"`
}

type UserInfosResult struct {
	Profiles       []Profile
	MissingPubkeys []string
}

type SearchResult struct {
	ExactHex     bool                `json:"-"`
	Events       []json.RawMessage   `json:"events"`
	Profiles     []Profile           `json:"profiles"`
	Hashtags     []HashtagSuggestion `json:"hashtags,omitempty"`
	Relays       []string            `json:"relays,omitempty"`
	Identities   []string            `json:"identities,omitempty"`
	Highlights   map[string]any      `json:"highlights,omitempty"`
	SearchEngine string              `json:"search_engine,omitempty"`
}

type SearchSuggestionsResult struct {
	Profiles          []Profile           `json:"profiles"`
	Hashtags          []HashtagSuggestion `json:"hashtags"`
	Notes             []json.RawMessage   `json:"notes,omitempty"`
	CorrectedQuery    string              `json:"corrected_query,omitempty"`
	CorrectionApplied bool                `json:"correction_applied,omitempty"`
}

// GlobalSearchParams is the shared input for GET /api/v1/search.
type GlobalSearchParams struct {
	IncludeSuggestions bool
	Query              string
	Limit              int
	Sort               string
	Language           string
	Window             *time.Duration
}

// SuggestionParams is the shared input for GET /api/v1/search/suggest.
type SuggestionParams struct {
	Query     string
	Limit     int
	Sort      string
	Language  string
	Window    *time.Duration
	SkipNotes bool
}

// HashtagSuggestion is re-exported from the neutral readmodel package.
type HashtagSuggestion = readmodel.HashtagSuggestion

type NotesSearchParams struct {
	Query    string
	Limit    int
	Offset   int
	Sort     string
	Language string
	Window   *time.Duration
	// BeforeCreatedAt/BeforeID form an optional keyset position for
	// sort=latest pagination: only rows strictly older than this
	// (created_at, id) pair are returned. Ignored for sort=relevant.
	// When set alongside Offset, keyset-capable readers prefer the keyset
	// and offset-only readers (e.g. Meilisearch) use Offset.
	BeforeCreatedAt int64
	BeforeID        string
}

type ProfileSearchParams struct {
	Query    string
	Limit    int
	Offset   int
	Sort     string
	Language string
	Window   *time.Duration

	projectedMatches bool
}

// SearchDocument is re-exported from the neutral readmodel package.
type SearchDocument = readmodel.SearchDocument

type TrustModeMetadata struct {
	TrustMode    string `json:"trust_mode"`
	TrustApplied bool   `json:"trust_applied"`
	ResultScope  string `json:"result_scope"`
}

type EventRepliesResult struct {
	EventID     string
	Replies     []json.RawMessage
	NextCursor  *EventCursor
	Consistency string
}

type EventAncestorsResult struct {
	EventID            string
	Ancestors          []json.RawMessage
	MissingAncestorIDs []string
	Consistency        string
}

type EventWithProvenanceResult struct {
	Event       json.RawMessage
	Relays      []model.EventRelay
	Consistency string
}

type EventWithProvenance struct {
	Event  json.RawMessage
	Relays []model.EventRelay
}

type EventCounts struct {
	EventID       string
	ReplyCount    int64
	ReactionCount int64
	RepostCount   int64
	ZapCount      int64
	ZapMSats      int64
	QuoteCount    int64
	Consistency   string
}

type EventSeenOnResult struct {
	EventID string
	SeenOn  []model.EventRelay
}

type NoteEngagementCounts struct {
	TrustedEngagementShare *float64 `json:"-"`
	NoReactionBreakdown    bool     `json:"-"`
	ReplyCount             int64    `json:"reply_count"`
	ReactionCount          int64    `json:"reaction_count"`
	RepostCount            int64    `json:"repost_count"`
	ZapCount               int64    `json:"zap_count"`
	ZapMSats               int64    `json:"zap_msats"`
	QuoteCount             int64    `json:"quote_count,omitempty"`
}

type NoteMediaFlags struct {
	HasImage        bool `json:"has_image"`
	HasVideo        bool `json:"has_video"`
	HasLink         bool `json:"has_link"`
	HasArticle      bool `json:"has_article"`
	AttachmentCount int  `json:"attachment_count"`
}

type NoteConversationActivity struct {
	Replies24h int64 `json:"replies_24h"`
	Replies7d  int64 `json:"replies_7d"`
	Replies30d int64 `json:"replies_30d"`
}

type NoteSummary struct {
	EventID              string
	Event                json.RawMessage
	Author               ProfilePublicSummary
	Counts               NoteEngagementCounts
	Media                NoteMediaFlags
	RootEventID          *string
	ParentEventID        *string
	MissingAncestorIDs   []string
	ReferenceEventID     *string
	ReferenceEvent       json.RawMessage
	QuoteRepostLinkage   *NoteQuoteRepostLinkageSummary
	ConversationActivity *NoteConversationActivity
	Consistency          string
	// Partial is true when enrichment (counts, author, ancestors, activity)
	// failed for a reason other than not-found.
	Partial bool
}

type NoteQuoteRepostLinkageSummary struct {
	EventID        string                `json:"event_id"`
	QuoteCount     int64                 `json:"quote_count"`
	RepostCount    int64                 `json:"repost_count"`
	RecentActivity []QuoteRepostActivity `json:"recent_activity"`
}

type RelatedNote struct {
	EventID      string
	AuthorPubkey string
	CreatedAt    int64
	Content      string
	Event        json.RawMessage
	Counts       NoteEngagementCounts
	Reasons      []string
	Score        int64
}
