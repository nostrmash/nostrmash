package api

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestSignedRelationshipWireWithSmartFlowSocial(t *testing.T) {
	sfs := os.Getenv("SGI_SFS_LOOPBACK_CHECKOUT")
	if sfs == "" {
		t.Skip("set SGI_SFS_LOOPBACK_CHECKOUT to the isolated SmartFlowSocial checkout")
	}
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("TEST_DATABASE_URL must point to the disposable fixture database")
	}
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "signed SFS witness wire"), "sfswitnesswire")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	reader := store.NewPostgresStore(pool)
	projector := derivation.NewHandlers(pool)
	ingest, err := live.NewProcessor(nil, reader, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	const token = "loopback-signed-witness-fixture"
	h, err := NewHandlersWithOptions(reader, HandlersOptions{Pool: pool, RelationshipWitnessToken: token})
	if err != nil {
		t.Fatal(err)
	}

	owner := sfsWirePubkey(101)
	present := sfsWirePubkey(102)
	absent := sfsWirePubkey(103)
	missing := sfsWirePubkey(104)
	oldTime := time.Now().Add(-30 * 24 * time.Hour).Unix()
	old := []sfsSignedWireEvent{
		signSFSWireEvent(t, 102, oldTime, [][]string{{"p", owner}}),
		signSFSWireEvent(t, 103, oldTime, [][]string{}),
	}
	large := []string{present, absent}
	const candidateCount = 2001
	followers := 1 // The first case changes exactly one of present/absent.
	for seed := uint16(1); len(large) < candidateCount; seed++ {
		if seed >= 101 && seed <= 104 {
			continue
		}
		tags := [][]string{}
		if seed%5 == 0 {
			tags = [][]string{{"p", owner}}
			followers++
		}
		large = append(large, sfsWirePubkey(seed))
		old = append(old, signSFSWireEvent(t, seed, oldTime, tags))
	}
	next := []sfsSignedWireEvent{
		signSFSWireEvent(t, 102, oldTime+1, [][]string{}),
		signSFSWireEvent(t, 103, oldTime+1, [][]string{{"p", owner}}),
	}
	for _, event := range old {
		if err := ingest.Handle(ctx, "wss://fixture.example", event.raw); err != nil {
			t.Fatal(err)
		}
		if err := projector.DeriveEventBundle(ctx, event.id); err != nil {
			t.Fatal(err)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/relationships/batch", h.BatchGetRelationships)
	mux.Handle("POST /api/v1/relationships/witnesses/revalidate", h.RelationshipWitnessHandler())
	mux.HandleFunc("POST /fixture/accept", func(w http.ResponseWriter, r *http.Request) {
		for _, event := range next {
			if err := ingest.Handle(r.Context(), "wss://fixture.example", event.raw); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			var accepted bool
			if err := pool.QueryRow(r.Context(), "SELECT EXISTS(SELECT 1 FROM events WHERE id=$1)", event.id).Scan(&accepted); err != nil || !accepted {
				http.Error(w, "event was not accepted", http.StatusInternalServerError)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /fixture/derive", func(w http.ResponseWriter, r *http.Request) {
		for _, event := range next {
			if err := projector.DeriveEventBundle(r.Context(), event.id); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	cmd := exec.CommandContext(ctx, "pnpm", "exec", "vitest", "run",
		"tests/integration/sgi-witness-signed-loopback.test.ts", "--maxWorkers=1")
	cmd.Dir = sfs
	cmd.Env = append(os.Environ(),
		"SGI_SFS_WIRE_URL="+server.URL,
		"SGI_SFS_WIRE_OWNER="+owner,
		"SGI_SFS_WIRE_PRESENT="+present,
		"SGI_SFS_WIRE_ABSENT="+absent,
		"SGI_SFS_WIRE_MISSING="+missing,
		"SGI_SFS_WIRE_TOKEN="+token,
		"SGI_SFS_WIRE_LARGE="+strings.Join(large, ","),
		"SGI_SFS_WIRE_FOLLOWERS="+strconv.Itoa(followers),
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("SmartFlowSocial transport suite: %v", err)
	}
}

type sfsSignedWireEvent struct {
	id  string
	raw []byte
}

func sfsWireKey(seed uint16) *btcec.PrivateKey {
	var input [2]byte
	binary.BigEndian.PutUint16(input[:], seed)
	key, _ := btcec.PrivKeyFromBytes(input[:])
	return key
}

func sfsWirePubkey(seed uint16) string {
	key := sfsWireKey(seed)
	return hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
}

func signSFSWireEvent(t *testing.T, seed uint16, timestamp int64, tags [][]string) sfsSignedWireEvent {
	t.Helper()
	key := sfsWireKey(seed)
	pubkey := sfsWirePubkey(seed)
	event := relationshipSignedFixture{
		Pubkey: pubkey, CreatedAt: timestamp, Kind: 3, Tags: tags,
	}
	preimage, err := json.Marshal([]any{0, pubkey, timestamp, 3, tags, ""})
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(preimage)
	signature, err := schnorr.Sign(key, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	event.ID = hex.EncodeToString(hash[:])
	event.Sig = hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return sfsSignedWireEvent{id: event.ID, raw: raw}
}
