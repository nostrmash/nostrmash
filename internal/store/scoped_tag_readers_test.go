package store_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/read"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestScopedTagValuesKeepApplicationReadersAndSignedTags(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "scoped tag readers"), "scoped_tag_readers")
	derivationbootstrap.MustMigrate(t, ctx, pool, "scoped-tag-readers")
	writer := store.NewPostgresStore(pool)
	reader := read.New(pool)
	derive := derivation.NewHandlers(pool)
	private, public := btcec.PrivKeyFromBytes([]byte("disposable scoped tag test key"))
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(public))
	timeObserved := time.Now().UTC()
	target := strings.Repeat("a", 64)
	hint := strings.Repeat("b", 64)
	address := "30023:" + pubkey + ":story"

	insert := func(t *testing.T, kind int, tags [][]string) string {
		t.Helper()
		const content = "synthetic event"
		created := timeObserved.Unix()
		canonical, err := json.Marshal([]any{0, pubkey, created, kind, tags, content})
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(canonical)
		signature, err := schnorr.Sign(private, digest[:])
		if err != nil {
			t.Fatal(err)
		}
		id, sig := hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
		raw, err := json.Marshal(map[string]any{
			"id": id, "pubkey": pubkey, "sig": sig, "kind": kind, "created_at": created, "tags": tags, "content": content,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.InsertCanonicalEvent(ctx, model.Event{
			ID: id, Pubkey: pubkey, Sig: sig, Kind: kind, CreatedAt: created,
			Content: content, RawJSON: raw, FirstSeenAt: timeObserved,
		}, tags, "wss://fixture.invalid", timeObserved); err != nil {
			t.Fatal(err)
		}
		return id
	}
	checkSignedTags := func(t *testing.T, raw json.RawMessage, id string, tags [][]string) {
		t.Helper()
		event := nostr.ParseAndValidate(raw, nostr.Options{})
		if !event.Valid() || event.Event.ID != id || !reflect.DeepEqual(event.Event.Tags, tags) {
			t.Fatalf("canonical reader changed valid signed tags for %s: %v", id, event.Err)
		}
	}

	t.Run("ordered pins", func(t *testing.T) {
		tags := [][]string{{"e", target, "", target}, {"a", address}, {"e", target}}
		id := insert(t, 10001, tags)
		if err := derive.UpdateReplaceableState(ctx, id); err != nil {
			t.Fatal(err)
		}
		items, err := reader.GetAuthorPins(ctx, pubkey)
		want := []readmodel.PinItem{
			{Tag: "e", Value: target}, {Tag: "e", Value: target}, {Tag: "a", Value: address}, {Tag: "e", Value: target},
		}
		if err != nil || !slices.Equal(items, want) {
			t.Fatalf("ordered pins=%+v err=%v", items, err)
		}
		raw, err := writer.GetEventRawByID(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		checkSignedTags(t, raw, id, tags)
	})
	t.Run("recipient and highlight queries only match leading values", func(t *testing.T) {
		dmTags := [][]string{{"p", target, hint}}
		dm := insert(t, 4, dmTags)
		messages, err := reader.GetDirectMessages(ctx, target, pubkey, 10)
		if err != nil || len(messages) != 1 {
			t.Fatalf("expected one direct message, returned %d: %v", len(messages), err)
		}
		checkSignedTags(t, messages[0], dm, dmTags)
		if rows, err := reader.GetDirectMessages(ctx, hint, pubkey, 10); err != nil || len(rows) != 0 {
			t.Fatalf("tag hint was returned as a direct message recipient: count=%d err=%v", len(rows), err)
		}
		highlightTags := [][]string{{"e", target, hint}}
		highlight := insert(t, 9802, highlightTags)
		rows, err := reader.GetHighlightsByEventID(ctx, target, 10)
		if err != nil || len(rows) != 1 {
			t.Fatalf("expected one highlight, returned %d: %v", len(rows), err)
		}
		checkSignedTags(t, rows[0], highlight, highlightTags)
	})
	t.Run("address uses the first d tag and its first value", func(t *testing.T) {
		tags := [][]string{{"d", "story", "hint"}, {"d", "other"}}
		id := insert(t, 30023, tags)
		if err := derive.UpdateReplaceableState(ctx, id); err != nil {
			t.Fatal(err)
		}
		raw, err := reader.GetParameterizedReplaceableEvent(ctx, pubkey, 30023, "story")
		if err != nil {
			t.Fatal(err)
		}
		checkSignedTags(t, raw, id, tags)
	})
	t.Run("grouped note analytics can match a secondary value", func(t *testing.T) {
		tags := [][]string{{"p", target, hint}}
		id := insert(t, 1, tags)
		group, err := reader.GetGroupedNoteAnalytics(ctx, readmodel.GroupedNoteAnalyticsQuery{
			Pubkey: pubkey, GroupKind: "metadata", MetadataTag: "p", GroupKey: hint,
		})
		if err != nil || group.NoteCount != 1 || len(group.TopNotes) != 1 || group.TopNotes[0].EventID != id {
			t.Fatalf("grouped note lookup did not match the secondary value: %+v, %v", group, err)
		}
	})
	t.Run("moderation retains primary entries and the complete signed event", func(t *testing.T) {
		tags := [][]string{{"p", target, hint}, {"e", target, hint}, {"word", "blocked topic"}}
		id := insert(t, 10000, tags)
		if err := derive.UpdateReplaceableState(ctx, id); err != nil {
			t.Fatal(err)
		}
		entries, raw, err := reader.GetModerationListTags(ctx, pubkey, 10000)
		want := []readmodel.ModerationTag{{Name: "p", Value: target}, {Name: "e", Value: target}, {Name: "word", Value: "blocked topic"}}
		if err != nil || !slices.Equal(entries, want) {
			t.Fatalf("moderation entries=%+v err=%v", entries, err)
		}
		checkSignedTags(t, raw, id, tags)
	})
}
