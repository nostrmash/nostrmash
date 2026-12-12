package api

import "net/http"

const (
	analyticsMetricDictionaryVersion = "1"
	noteCountsProjectionVersion      = "note-counts-v1"
	weeklyEvidenceProjectionVersion  = "weekly-v3"
)

type analyticsMeasurement struct {
	Source            string `json:"source"`
	DictionaryVersion string `json:"dictionary_version"`
	ProjectionVersion string `json:"projection_version"`
}

func metricMeasurement(projection string) analyticsMeasurement {
	return analyticsMeasurement{
		Source: "nostrmash", DictionaryVersion: analyticsMetricDictionaryVersion, ProjectionVersion: projection,
	}
}

type metricDefinition struct {
	ID         string `json:"id"`
	Label      string `json:"label"`
	Subject    string `json:"subject"`
	Unit       string `json:"unit"`
	TimeBasis  string `json:"time_basis"`
	Definition string `json:"definition"`
	Policy     string `json:"policy"`
}

var analyticsMetrics = []metricDefinition{
	{
		ID: "note-reactions", Label: "Reactions", Subject: "Note or article", Unit: "events", TimeBasis: "lifetime",
		Definition: "Indexed kind-7 reactions that reference the event. Positive reactions, negative reactions, and custom emoji all count.",
		Policy:     "One count per signed reaction and target event. Several reactions from the same public key can count. Self-reactions are eligible. The reaction breakdown groups normalized content.",
	},
	{
		ID: "note-replies", Label: "Replies on a note", Subject: "Note or article", Unit: "events", TimeBasis: "lifetime",
		Definition: "Uses all descendants when a root thread summary is available, or replies to the selected event otherwise. Eligible NIP-22 comments are included.",
		Policy:     "Kind-1 replies follow the resolved parent or thread root. An author's own replies can contribute to the lifetime total. An address-linked comment can follow the current article edition.",
	},
	{
		ID: "note-reposts", Label: "Reposts", Subject: "Note or article", Unit: "events", TimeBasis: "lifetime",
		Definition: "Indexed kind-6 and kind-16 reposts by event reference or supported address reference.",
		Policy:     "A repost matching both the event and the current edition's address counts once. Self-reposts are eligible. Kind-1 quotes are counted separately.",
	},
	{
		ID: "note-quotes", Label: "Quotes", Subject: "Note or article", Unit: "events", TimeBasis: "lifetime",
		Definition: "Indexed kind-1 notes with a quote reference to the event or the current edition's address.",
		Policy:     "A quote matching both routes counts once by signed event ID. A kind-6 quote repost belongs to reposts.",
	},
	{
		ID: "note-zap-receipts", Label: "Zaps to a note", Subject: "Note or article", Unit: "receipts", TimeBasis: "lifetime",
		Definition: "Indexed valid Lightning zap receipts naming the event or the current edition's address.",
		Policy:     "A single receipt matching both routes counts once. Anonymous receipts are eligible. Profile-only zaps and Cashu nutzaps belong to separate measurements.",
	},
	{
		ID: "note-zap-amount", Label: "Sats on a note", Subject: "Note or article", Unit: "millisatoshis", TimeBasis: "lifetime",
		Definition: "Total of the same receipts that contribute to the note's zap count. The API returns millisatoshis. One sat equals 1,000 millisatoshis.",
		Policy:     "The projection stores whole-sat receipt amounts. Equal amounts from different receipts count separately.",
	},
	{
		ID: "thread-replies", Label: "Thread replies", Subject: "Conversation root", Unit: "events", TimeBasis: "lifetime",
		Definition: "Indexed replies at any depth under the conversation root in the thread projection.",
		Policy:     "A branch can contain several replies to the same parent. The root post itself does not count as a reply.",
	},
	{
		ID: "thread-participants", Label: "Thread participants", Subject: "Conversation root", Unit: "public accounts", TimeBasis: "lifetime",
		Definition: "Distinct public keys participating in the indexed thread.",
		Policy:     "One key counts once per thread. One person can use several public keys.",
	},
	{
		ID: "weekly-direct-replies", Label: "Weekly direct replies", Subject: "Creator account", Unit: "events", TimeBasis: "activity window",
		Definition: "Indexed kind-1 direct replies to the creator's notes or articles during the selected local week, including older work.",
		Policy:     "Uses signed reply time and the resolved parent. Self-replies and compact replies are excluded. Several replies from one account can count.",
	},
	{
		ID: "weekly-zap-receipts", Label: "Weekly zap receipts", Subject: "Creator account", Unit: "receipts", TimeBasis: "activity window",
		Definition: "Indexed positive-amount zap receipts received in the selected local week. Support may target a work, the profile, or an unknown target.",
		Policy:     "Counts each receipt ID once. Anonymous receipts contribute. The sender is attributed only when the signed public request can be validated for this recipient.",
	},
	{
		ID: "weekly-zap-sats", Label: "Weekly sats", Subject: "Creator account", Unit: "satoshis", TimeBasis: "activity window",
		Definition: "Whole sats reported by the same set of receipts counted in weekly zap receipts.",
		Policy:     "Profile and content amounts stay separate where the target is known. A receipt can contribute without an identifiable public sender.",
	},
	{
		ID: "series-participants", Label: "Series participation", Subject: "Creator's hashtag series", Unit: "public accounts", TimeBasis: "activity window",
		Definition: "Distinct public keys that sent a kind-1 direct reply to an original note in the selected hashtag series during the measured week.",
		Policy:     "Self-replies are excluded. Returning accounts also replied in the preceding 14 local days. Both periods need confirmed indexed coverage for that comparison. Small groups and their complements are withheld.",
	},
}

const analyticsMetricNotes = "Indexed totals describe events available to NostrMash. Duplicate deliveries of one signed event count once. Deletion or reprocessing can correct a total. A reference to an event ID stays with that edition; supported address references can follow the current edition."

func (h Handlers) GetAnalyticsMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Cache-Control", "public, max-age=300")
	writeJSON(w, http.StatusOK, map[string]any{
		"version": analyticsMetricDictionaryVersion,
		"source":  "nostrmash",
		"notes":   analyticsMetricNotes,
		"metrics": analyticsMetrics,
	})
}
