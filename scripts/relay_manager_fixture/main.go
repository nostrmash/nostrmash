// Command relay_manager_fixture seeds synthetic accounts for the disposable
// browser integration database. It is invoked by relay_manager_integration.sh.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/store"
)

var fixtureTime = time.Unix(1700000000, 0).UTC()

type accountFixture struct {
	Pubkey     string            `json:"pubkey"`
	Synthetic  string            `json:"synthetic_test_key"`
	Events     []json.RawMessage `json:"events"`
	NewerEvent json.RawMessage   `json:"newer_event,omitempty"`
}

type fixtureEvent struct {
	ID        string     `json:"id"`
	Pubkey    string     `json:"pubkey"`
	CreatedAt int64      `json:"created_at"`
	Kind      int        `json:"kind"`
	Tags      [][]string `json:"tags"`
	Content   string     `json:"content"`
	Sig       string     `json:"sig"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "expected the synthetic fixture output path")
		os.Exit(2)
	}
	if err := seed(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "seed synthetic Relay Manager fixtures:", err)
		os.Exit(1)
	}
}

func seed(path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("invalid fixture database URL")
	}
	db := cfg.ConnConfig
	if db.Host != "127.0.0.1" || db.User != "relay_manager_fixture" || db.Database != "relay_manager_fixture" || len(db.Config.Fallbacks) != 0 {
		return fmt.Errorf("expected the dedicated loopback relay_manager_fixture database")
	}
	pool, err := store.OpenPool(ctx, os.Getenv("DATABASE_URL"), 2, "relay-manager-fixtures")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		return err
	}
	dbStore, projector := store.NewPostgresStore(pool), derivation.NewHandlers(pool)
	fixtures := map[string]accountFixture{}
	for _, name := range []string{"legacy", "missing", "recreation", "replacement", "empty", "deleted-blocklist", "independent", "surviving", "conflict"} {
		// These public, deterministic fixture keys have no production use.
		hash := sha256.Sum256([]byte("nostrmash/relay-manager-fixture/v1/" + name))
		key, pub := btcec.PrivKeyFromBytes(hash[:])
		fixture := accountFixture{
			Pubkey:    hex.EncodeToString(schnorr.SerializePubKey(pub)),
			Synthetic: hex.EncodeToString(key.Serialize()), Events: []json.RawMessage{},
		}
		if err := seedAccount(ctx, dbStore, projector, name, key, &fixture); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		fixtures[name] = fixture
	}
	if err := seedAdoption(ctx, pool); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(fixtures, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0600)
}

func seedAccount(ctx context.Context, db *store.PostgresStore, projector *derivation.Handlers, name string, key *btcec.PrivateKey, fixture *accountFixture) error {
	public := relayintel.KindPublicRelayList
	blocklist := relayintel.KindBlockedRelays
	baseTags := [][]string{{"r", "wss://in.example", "read"}, {"r", "wss://out.example", "write"}, {"client", "fixture"}}
	publish := func(kind int, offset int64, content string, tags ...[]string) (string, error) {
		event, raw, err := sign(key, fixture.Pubkey, kind, offset, content, tags)
		if err != nil {
			return "", err
		}
		row := model.Event{
			ID: event.ID, Pubkey: event.Pubkey, CreatedAt: event.CreatedAt, Kind: event.Kind, Sig: event.Sig,
			Content: event.Content, RawJSON: raw, FirstSeenAt: fixtureTime, InsertedAt: fixtureTime,
		}
		if err := db.InsertCanonicalEvent(ctx, row, event.Tags, "wss://index.example", fixtureTime); err != nil {
			return "", err
		}
		if err := projector.DeriveEventBundle(ctx, event.ID); err != nil {
			return "", err
		}
		fixture.Events = append(fixture.Events, raw)
		return event.ID, nil
	}
	switch name {
	case "missing":
		return nil
	case "legacy":
		_, err := publish(relayintel.KindLegacyContact, -600, `{"wss://in.example":{"read":true},"wss://out.example":{"write":true}}`)
		return err
	case "empty":
		_, err := publish(public, -600, "")
		return err
	case "recreation":
		id, err := publish(public, -600, "", []string{"r", "wss://deleted.example"})
		if err != nil {
			return err
		}
		_, err = publish(5, -300, "", []string{"a", fmt.Sprintf("%d:%s:", public, fixture.Pubkey)}, []string{"e", id}, []string{"k", "10002"})
		return err
	}
	if _, err := publish(public, -600, "", baseTags...); err != nil {
		return err
	}
	switch name {
	case "replacement":
		return nil
	case "deleted-blocklist":
		id, err := publish(blocklist, -500, "", []string{"relay", "wss://retired-block.example"})
		if err != nil {
			return err
		}
		_, err = publish(5, -300, "", []string{"e", id}, []string{"k", "10006"})
		return err
	case "independent":
		var tags [][]string
		for i := 1; i <= 6; i++ {
			tags = append(tags, []string{"relay", fmt.Sprintf("wss://search-%d.example", i)})
		}
		_, err := publish(blocklist, -500, "", tags...)
		return err
	case "surviving":
		id, err := publish(public, -450, "", []string{"r", "wss://deleted-winner.example"})
		if err != nil {
			return err
		}
		_, err = publish(5, -300, "", []string{"e", id}, []string{"k", "10002"})
		return err
	case "conflict":
		_, raw, err := sign(key, fixture.Pubkey, public, -200, "", [][]string{{"r", "wss://newer.example"}})
		fixture.NewerEvent = raw
		return err
	default:
		return fmt.Errorf("unknown fixture account")
	}
}

func sign(key *btcec.PrivateKey, pubkey string, kind int, offset int64, content string, tags [][]string) (fixtureEvent, json.RawMessage, error) {
	event := fixtureEvent{
		Pubkey: pubkey, CreatedAt: fixtureTime.Unix() + offset, Kind: kind, Content: content,
		Tags: append([][]string{}, tags...),
	}
	payload, err := json.Marshal([]any{0, event.Pubkey, event.CreatedAt, event.Kind, event.Tags, event.Content})
	if err != nil {
		return event, nil, err
	}
	digest := sha256.Sum256(payload)
	signature, err := schnorr.Sign(key, digest[:])
	if err != nil {
		return event, nil, err
	}
	event.ID, event.Sig = hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(event)
	return event, raw, err
}

func seedAdoption(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO relay_role_stats (
			url_key, role, endpoint_url, endpoint_type, distinct_users, trust_weighted,
			active_users, modern_users, legacy_users, net_user_delta_7d, computed_at
		)
		SELECT left(encode(sha256(convert_to(url, 'UTF8')), 'hex'), 32), role, url, 'nostr_relay',
		       120 - n, 80 - n, 100 - n, 105 - n, 15, 2, now()
		FROM generate_series(1, 6) AS n
		CROSS JOIN unnest(ARRAY['public_inbox', 'public_outbox', 'dm_inbox', 'search']) AS roles(role)
		CROSS JOIN LATERAL (SELECT 'wss://' || CASE WHEN role = 'search' THEN 'search-' ELSE 'fixture-' END || n || '.example' AS url) AS endpoints
		ON CONFLICT (url_key, role) DO UPDATE SET computed_at = excluded.computed_at;
		INSERT INTO relay_intel_snapshot (id, computed_at)
		VALUES (true, now())
		ON CONFLICT (id) DO UPDATE SET computed_at = excluded.computed_at;
	`)
	return err
}
