package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

type threadService struct {
	reader  ThreadReader
	hydrate func(context.Context, string) (json.RawMessage, error)
}

type descendingThreadWindowReader interface {
	GetEventRepliesDescending(ctx context.Context, eventID string, limit int, cursor *EventCursor, offset int) ([]json.RawMessage, *EventCursor, error)
}

// NewThreadService constructs a thread-only orchestration service from a narrow dependency.
func NewThreadService(reader ThreadReader) ThreadService {
	return threadService{reader: reader}
}

func (s Service) GetThread(ctx context.Context, req ThreadRequest) (out ThreadView, err error) {
	return s.threadReader(req.HydrateFirstPage && req.Cursor == nil).GetThread(ctx, req)
}

func (s Service) threadReader(hydrate bool) threadService {
	thread := threadService{reader: s.reader}
	if hydrate && s.threadAdmissionEnabled && s.guardedEventLookup != nil {
		policy := s.fallbackPolicy()
		if allowed, strict := policy.eventAdmission(fallbackLookupThreadCompletion); allowed {
			_, budget := policy.executionBounds(strict)
			thread.hydrate = func(ctx context.Context, id string) (json.RawMessage, error) {
				ctx, cancel := withFallbackTimeBudget(ctx, budget)
				defer cancel()
				return s.guardedEventLookup(ctx, id)
			}
		}
	}
	return thread
}

func (s threadService) loadHead(ctx context.Context, id string, maxDepth int) (ThreadView, error) {
	view := ThreadView{Consistency: "eventual"}
	raw, err := s.reader.GetEventRawByID(ctx, id)
	focusMiss := errors.Is(err, readmodel.ErrNotFound)
	if focusMiss && s.hydrate != nil {
		focusCtx := readmodel.WithFallbackSurface(ctx, readmodel.FallbackThreadFocus)
		observed, observationErr := s.hydrate(focusCtx, id)
		raw, err = s.reader.GetEventRawByID(ctx, id)
		if errors.Is(err, readmodel.ErrNotFound) && threadReadThrough(id, observed, observationErr) {
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "read_through")
			view.Event = observed
			view.ReadThroughEventIDs = []string{id}
			if _, parent := threadEventReference(observed); parent != "" && parent != id {
				view.MissingAncestorIDs = []string{parent}
			}
			return view, nil
		}
		switch {
		case err == nil:
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "recovered_local")
		case !errors.Is(err, readmodel.ErrNotFound):
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "local_error")
		case errors.Is(observationErr, readmodel.ErrEventWithheld):
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "policy_miss")
		case observationErr != nil:
			// A concurrent local insert wins above. Only an unresolved infrastructure
			// failure may change the native status. Never expose a policy refusal.
			if readmodel.NativeThreadFocus(focusCtx) &&
				!errors.Is(observationErr, readmodel.ErrLookupReadThrough) &&
				!errors.Is(observationErr, readmodel.ErrLookupTrustExcluded) &&
				!errors.Is(observationErr, readmodel.ErrLookupOutsideRetention) {
				observeNativeThreadFailure(observationErr)
				return view, readmodel.ErrDirectLookupUnavailable
			}
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, fallbackFailureResult(observationErr))
		default:
			observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "relay_unconfirmed")
		}
	} else if err == nil {
		observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "local_hit")
	} else if focusMiss {
		observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "local_miss")
	} else {
		observePrimalLookup(ctx, readmodel.FallbackThreadFocus, "local_error")
	}
	if err != nil {
		return view, err
	}
	view.Event = raw
	view.Ancestors, view.MissingAncestorIDs, err = s.reader.GetEventAncestors(ctx, id, maxDepth)
	if err != nil || s.hydrate == nil {
		return view, err
	}
	view.reconcileSignedAncestors(maxDepth)
	if focusMiss || len(view.MissingAncestorIDs) == 0 {
		return view, nil
	}
	parent, _ := nearestMissingThreadParent(raw, view.Ancestors, view.MissingAncestorIDs)
	if parent == "" {
		return view, nil
	}
	observed, observationErr := s.hydrate(readmodel.WithFallbackSurface(ctx, readmodel.FallbackThreadAncestors), parent)
	view.Ancestors, view.MissingAncestorIDs, err = s.reader.GetEventAncestors(ctx, id, maxDepth)
	if err != nil {
		return view, err
	}
	if refreshed, position := nearestMissingThreadParent(raw, view.Ancestors, view.MissingAncestorIDs); refreshed == parent && threadReadThrough(parent, observed, observationErr) {
		view.Ancestors = slices.Insert(slices.Clone(view.Ancestors), position, observed)
		view.ReadThroughEventIDs = []string{parent}
		view.MissingAncestorIDs = slices.DeleteFunc(slices.Clone(view.MissingAncestorIDs), func(id string) bool { return id == parent })
	}
	view.reconcileSignedAncestors(maxDepth)
	return view, nil
}

// An admitted source may become readable before its thread projection.
// Carry its signed parent reference as an explicit gap without another fetch.
func (view *ThreadView) reconcileSignedAncestors(maxDepth int) {
	if maxDepth > 0 && len(view.Ancestors) >= maxDepth {
		return
	}
	visible := make(map[string]bool, len(view.Ancestors)+1)
	farther := make([]string, 0, len(view.Ancestors)+1)
	record := func(raw json.RawMessage) {
		id, parent := threadEventReference(raw)
		if id == "" {
			return
		}
		visible[id] = true
		if parent != "" {
			farther = append(farther, parent)
		}
	}
	record(view.Event)
	for _, raw := range view.Ancestors {
		record(raw)
	}
	for _, parent := range farther {
		if !visible[parent] && !slices.Contains(view.MissingAncestorIDs, parent) {
			view.MissingAncestorIDs = append(view.MissingAncestorIDs, parent)
		}
	}
	slices.Sort(view.MissingAncestorIDs)
}

func threadReadThrough(id string, raw json.RawMessage, err error) bool {
	observedID, _ := threadEventReference(raw)
	return errors.Is(err, readmodel.ErrLookupReadThrough) && observedID == id
}

func threadEventReference(raw json.RawMessage) (id, parent string) {
	var event struct {
		ID   string     `json:"id"`
		Kind int        `json:"kind"`
		Tags [][]string `json:"tags"`
	}
	if json.Unmarshal(raw, &event) != nil || event.Kind != 1 {
		return "", ""
	}
	refs := nostr.DeriveETagReferences(event.Tags)
	parent = nostr.FirstETagByRelation(refs, "reply")
	if parent == "" {
		parent = nostr.FirstETagByRelation(refs, "root")
	}
	return event.ID, parent
}

func nearestMissingThreadParent(focus json.RawMessage, ancestors []json.RawMessage, missing []string) (string, int) {
	// Available ancestors arrive in root-to-parent order. Check the focus,
	// then work back from the nearest available ancestor. Only request an
	// ID corroborated by the local reader's missing-edge result.
	for i := len(ancestors); i >= 0; i-- {
		raw := focus
		if i < len(ancestors) {
			raw = ancestors[i]
		}
		_, parent := threadEventReference(raw)
		if parent != "" && slices.Contains(missing, parent) {
			return parent, i
		}
	}
	return "", 0
}

func (s threadService) GetThread(ctx context.Context, req ThreadRequest) (out ThreadView, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_thread")
	defer func() { span.End(err) }()
	out = ThreadView{Consistency: "eventual"}
	eventID := strings.TrimSpace(req.EventID)
	if eventID == "" {
		return out, fmt.Errorf("event id is required")
	}
	out, err = s.loadHead(ctx, eventID, req.MaxDepth)
	if err != nil {
		if len(out.Event) == 0 && errors.Is(err, readmodel.ErrNotFound) {
			return out, ErrThreadEventNotFound
		}
		return out, err
	}
	if slices.Contains(out.ReadThroughEventIDs, eventID) {
		return out, nil
	}
	replies, next, err := s.reader.GetEventReplies(ctx, eventID, req.Limit, req.Cursor)
	if err != nil {
		return out, err
	}
	if req.Cursor == nil {
		replies, err = appendCommentEvents(ctx, s.reader, eventID, replies)
		if err != nil {
			return out, err
		}
	}
	out.Replies = replies
	out.NextCursor = next
	return out, nil
}

func (s Service) GetThreadSummary(ctx context.Context, rootEventID string) (out ThreadSummary, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_thread_summary")
	defer func() { span.End(err) }()
	rootEventID = strings.TrimSpace(rootEventID)
	if rootEventID == "" {
		return ThreadSummary{}, fmt.Errorf("root event id is required")
	}
	cap := s.capabilities.thread.summary
	if cap == nil {
		return ThreadSummary{}, unsupportedCapabilityError("thread summary")
	}
	row, err := cap.GetThreadSummary(ctx, rootEventID)
	if err != nil {
		return ThreadSummary{}, err
	}
	return threadSummaryFromStore(row), nil
}

func (s Service) GetThreadWindow(ctx context.Context, req ThreadWindowRequest) (out ThreadView, err error) {
	return s.threadReader(req.HydrateFirstPage && req.Cursor == nil && req.Offset == 0).GetThreadWindow(ctx, req)
}

func (s threadService) GetThreadWindow(ctx context.Context, req ThreadWindowRequest) (out ThreadView, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_thread_window")
	defer func() { span.End(err) }()
	const fetchPageSize = 100
	eventID := strings.TrimSpace(req.EventID)
	if eventID == "" {
		return ThreadView{}, fmt.Errorf("event id is required")
	}
	out, err = s.loadHead(ctx, eventID, req.MaxDepth)
	if err != nil {
		if len(out.Event) == 0 && errors.Is(err, readmodel.ErrNotFound) {
			return ThreadView{}, ErrThreadEventNotFound
		}
		return ThreadView{}, err
	}

	if slices.Contains(out.ReadThroughEventIDs, eventID) {
		return out, nil
	}

	if descendingReader, ok := s.reader.(descendingThreadWindowReader); ok {
		replies, next, err := descendingReader.GetEventRepliesDescending(ctx, eventID, req.Limit, req.Cursor, req.Offset)
		if err == nil {
			if req.Cursor == nil && req.Offset == 0 {
				replies, err = appendCommentEvents(ctx, s.reader, eventID, replies)
				if err != nil {
					return ThreadView{}, err
				}
			}
			out.Replies = replies
			out.NextCursor = next
			return out, nil
		}
		if !IsUnsupportedCapability(err) {
			return ThreadView{}, err
		}
	}

	window, next, err := s.getThreadWindowFromAscendingScan(ctx, eventID, req, fetchPageSize)
	if err != nil {
		return ThreadView{}, err
	}
	if req.Cursor == nil && req.Offset == 0 {
		window, err = appendCommentEvents(ctx, s.reader, eventID, window)
		if err != nil {
			return ThreadView{}, err
		}
	}
	out.Replies = window
	out.NextCursor = next
	return out, nil
}

func (s threadService) getThreadWindowFromAscendingScan(
	ctx context.Context,
	eventID string,
	req ThreadWindowRequest,
	fetchPageSize int,
) ([]json.RawMessage, *EventCursor, error) {
	var ascCursor *EventCursor
	seenCursors := map[string]struct{}{}
	capacity := descendingScanCapacity(req)
	collected := make([]json.RawMessage, 0, capacity)
	for {
		replies, nextCursor, err := s.reader.GetEventReplies(ctx, eventID, fetchPageSize, ascCursor)
		if err != nil {
			return nil, nil, err
		}
		if req.Cursor == nil {
			collected = appendTailReplies(collected, replies, capacity)
		} else {
			for _, reply := range replies {
				meta, ok := parseReplyMeta(reply)
				if !ok {
					continue
				}
				if meta.id == req.Cursor.ID && meta.createdAt == req.Cursor.CreatedAt {
					window, next := WindowDescendingReplies(collected, nil, req.Limit, nil, 0)
					return window, next, nil
				}
				collected = appendTailReply(collected, reply, capacity)
			}
		}
		if nextCursor == nil || len(replies) == 0 {
			break
		}
		key := cursorKey(*nextCursor)
		if _, seen := seenCursors[key]; seen {
			break
		}
		seenCursors[key] = struct{}{}
		ascCursor = nextCursor
	}
	if req.Cursor != nil {
		return []json.RawMessage{}, nil, nil
	}
	window, next := WindowDescendingReplies(collected, nil, req.Limit, nil, req.Offset)
	return window, next, nil
}

func descendingScanCapacity(req ThreadWindowRequest) int {
	if req.Limit <= 0 {
		return 1
	}
	if req.Cursor != nil {
		return req.Limit + 1
	}
	offset := req.Offset
	if offset < 0 {
		offset = 0
	}
	return req.Limit + offset + 1
}

func cursorKey(cur EventCursor) string {
	return fmt.Sprintf("%d/%s", cur.CreatedAt, strings.TrimSpace(cur.ID))
}

type replyMeta struct {
	createdAt int64
	id        string
}

func parseReplyMeta(raw json.RawMessage) (replyMeta, bool) {
	var payload struct {
		ID        string `json:"id"`
		CreatedAt int64  `json:"created_at"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return replyMeta{}, false
	}
	payload.ID = strings.TrimSpace(payload.ID)
	if payload.ID == "" {
		return replyMeta{}, false
	}
	return replyMeta{createdAt: payload.CreatedAt, id: payload.ID}, true
}

func appendTailReplies(dst []json.RawMessage, batch []json.RawMessage, limit int) []json.RawMessage {
	if limit <= 0 {
		return dst[:0]
	}
	if len(batch) >= limit {
		tail := batch[len(batch)-limit:]
		out := make([]json.RawMessage, 0, limit)
		out = append(out, tail...)
		return out
	}
	needDrop := len(dst) + len(batch) - limit
	if needDrop > 0 {
		dst = append(dst[:0], dst[needDrop:]...)
	}
	dst = append(dst, batch...)
	return dst
}

func appendTailReply(dst []json.RawMessage, value json.RawMessage, limit int) []json.RawMessage {
	if limit <= 0 {
		return dst[:0]
	}
	if len(dst) >= limit {
		copy(dst, dst[1:])
		dst = dst[:limit-1]
	}
	return append(dst, value)
}

func (s Service) GetThreadView(
	ctx context.Context,
	eventID string,
	limit int,
	maxDepth int,
	cursor *EventCursor,
) (ThreadView, error) {
	return s.getThreadView(ctx, eventID, limit, maxDepth, cursor, false)
}

// GetDirectThreadView is used for explicitly requested ascending threads.
func (s Service) GetDirectThreadView(ctx context.Context, eventID string, limit, maxDepth int, cursor *EventCursor) (ThreadView, error) {
	return s.getThreadView(ctx, eventID, limit, maxDepth, cursor, cursor == nil)
}

func (s Service) getThreadView(
	ctx context.Context,
	eventID string,
	limit int,
	maxDepth int,
	cursor *EventCursor,
	hydrate bool,
) (out ThreadView, err error) {
	ctx, span := traceutil.StartSpan(ctx, "query.get_thread_view")
	defer func() { span.End(err) }()
	out = ThreadView{Consistency: "eventual"}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return out, fmt.Errorf("event id is required")
	}
	out, err = s.threadReader(hydrate).loadHead(ctx, eventID, maxDepth)
	if err != nil {
		return out, err
	}
	if slices.Contains(out.ReadThroughEventIDs, eventID) {
		return out, nil
	}
	replies, next, err := s.reader.GetEventReplies(ctx, eventID, limit, cursor)
	if err != nil {
		return out, err
	}
	if cursor == nil {
		replies, err = appendCommentEvents(ctx, s.reader, eventID, replies)
		if err != nil {
			return out, err
		}
	}
	out.Replies = replies
	out.NextCursor = next
	return out, nil
}

func appendCommentEvents(ctx context.Context, reader any, eventID string, replies []json.RawMessage) ([]json.RawMessage, error) {
	commenter, ok := reader.(interface {
		GetEventComments(context.Context, string, int) ([]json.RawMessage, error)
	})
	if !ok {
		return replies, nil
	}
	comments, err := commenter.GetEventComments(ctx, eventID, 100)
	if err != nil {
		if IsUnsupportedCapability(err) {
			return replies, nil
		}
		return nil, err
	}
	if len(comments) == 0 {
		return replies, nil
	}
	return append(replies, comments...), nil
}
