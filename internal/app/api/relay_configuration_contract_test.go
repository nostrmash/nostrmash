package appapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/api_primal"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

const relayOptimizePath = "/api/v1/relays/optimize"

func TestRelayConfigurationContract(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relay configuration contract"), "relaycontract")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	pgStore := store.NewPostgresStore(pool)
	projector := derivation.NewHandlers(pool)
	handlers, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
		Pool: pool, RelayIntel: config.RelayIntelConfig{Enabled: true, OptimizeConcurrency: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerDeclaredRoutes(mux, http.NewServeMux(), buildRouteDefinitions(pool, handlers, api_primal.Handlers{}, api_primal.WSGateway{}, api_primal.WSGateway{}, true, api.AdminHandlers{}))
	doc := openapitest.Document(t)
	request := func(t *testing.T, method, path, template string, body any, status int) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s: %d != %d: %s", method, path, rec.Code, status, rec.Body.String())
		}
		if method == http.MethodPost && rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("relay manager POST lost no-store")
		}
		var payload map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if status == http.StatusOK {
			openapitest.ValidateResponse(t, doc, strings.ToLower(method), template, payload)
		}
		return payload
	}
	optimize := func(t *testing.T, body map[string]any) map[string]any {
		t.Helper()
		return request(t, http.MethodPost, relayOptimizePath, relayOptimizePath, body, http.StatusOK)
	}
	getProfile := func(t *testing.T, pub, route string) map[string]any {
		t.Helper()
		return request(t, http.MethodGet, "/api/v1/profiles/"+pub+"/"+route, "/api/v1/profiles/{pubkey}/"+route, nil, http.StatusOK)
	}
	now := time.Now().Add(-time.Minute).UTC()
	persist := func(t *testing.T, signed relaySignedFixture) {
		t.Helper()
		raw, err := json.Marshal(signed)
		if err != nil {
			t.Fatal(err)
		}
		row := model.Event{ID: signed.ID, Pubkey: signed.PubKey, CreatedAt: signed.CreatedAt, Kind: signed.Kind,
			Sig: signed.Sig, Content: signed.Content, RawJSON: raw, FirstSeenAt: now, InsertedAt: now}
		if err := pgStore.InsertCanonicalEvent(ctx, row, signed.Tags, "wss://index.example", now); err != nil {
			t.Fatal(err)
		}
	}
	publish := func(t *testing.T, signed relaySignedFixture) {
		t.Helper()
		persist(t, signed)
		if err := projector.DeriveEventBundle(ctx, signed.ID); err != nil {
			t.Fatal(err)
		}
	}
	signed := func(t *testing.T, key *btcec.PrivateKey, kind int, offset int64, content string, tags ...[]string) relaySignedFixture {
		t.Helper()
		event := relaySignedFixture{Kind: kind, CreatedAt: now.Unix() + offset, Content: content, Tags: append([][]string{}, tags...),
			PubKey: hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))}
		raw, err := json.Marshal([]any{0, event.PubKey, event.CreatedAt, event.Kind, event.Tags, event.Content})
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(raw)
		event.ID = hex.EncodeToString(hash[:])
		sig, err := schnorr.Sign(key, hash[:])
		if err != nil {
			t.Fatal(err)
		}
		event.Sig = hex.EncodeToString(sig.Serialize())
		return event
	}
	wantScope := func(t *testing.T, plan map[string]any, valid bool) {
		t.Helper()
		prop := plan["proposal"].(map[string]any)
		if prop["application_contract"] != "relay-config-v1" || prop["scope_validated"] != valid {
			t.Fatalf("scope_validated: %#v", prop)
		}
	}
	publicKind := relayintel.KindPublicRelayList

	t.Run("signed legacy migration", func(t *testing.T) {
		key := configurationFixtureKey(t)
		legacy := signed(t, key, 3, -300, `{"wss://in.example":{"read":true},"wss://out.example":{"write":true},"wss://shared.example":{"read":true,"write":true}}`, []string{"p", strings.Repeat("a", 64)})
		publish(t, legacy)
		account := getProfile(t, legacy.PubKey, "relay-config")["account"].(map[string]any)
		cfg := account["public_configuration"].(map[string]any)
		if cfg["effective_source"] != "legacy" || cfg["migration"] != "recommended" || cfg["next_operation"] != "creation" {
			t.Fatalf("legacy state: %#v", cfg)
		}
		members := map[string][]string{}
		for _, raw := range account["roles"].([]any) {
			role := raw.(map[string]any)
			for _, row := range role["relays"].([]any) {
				members[role["role"].(string)] = append(members[role["role"].(string)], row.(map[string]any)["url"].(string))
			}
		}
		if !slices.Equal(members["public_inbox"], []string{"wss://in.example", "wss://shared.example"}) ||
			!slices.Equal(members["public_outbox"], []string{"wss://out.example", "wss://shared.example"}) {
			t.Fatalf("kind 3 role projection: %#v", members)
		}
		fresh := signed(t, key, 3, -250, `{"wss://new-in.example":{"read":true},"wss://out.example":{"write":true}}`)
		body := map[string]any{
			"pubkey": legacy.PubKey, "allow_create": true, "source_events": []relaySignedFixture{fresh},
			"desired_relays": map[string][]string{"public_outbox": {"wss://custom-out.example"}},
		}
		plan := optimize(t, body)
		wantScope(t, plan, true)
		group := expectGroup(t, plan, publicKind, "owner_review_required", "creation", "confirm_creation")
		wantRelayMemberships(t, group, []string{"wss://new-in.example"}, []string{"wss://custom-out.example"})
		if group["event"].(map[string]any)["based_on_event_id"] != nil {
			t.Fatal("migration tried to replace kind 3")
		}
		var original, requestOnly int
		if err := pool.QueryRow(ctx, "SELECT count(*) FILTER (WHERE id = $1 AND content = $3), count(*) FILTER (WHERE id = $2) FROM events WHERE pubkey = $4", legacy.ID, fresh.ID, legacy.Content, legacy.PubKey).Scan(&original, &requestOnly); err != nil {
			t.Fatal(err)
		}
		if original != 1 || requestOnly != 0 {
			t.Fatalf("legacy source changed or request-local source persisted: %d, %d", original, requestOnly)
		}
		logContractExample(t, "legacy-creation", plan)
	})

	t.Run("missing and explicitly empty modern source", func(t *testing.T) {
		key := configurationFixtureKey(t)
		legacy := signed(t, key, 3, -300, `{"wss://legacy.example":{"read":true,"write":true}}`)
		body := map[string]any{"pubkey": legacy.PubKey, "allow_create": true,
			"desired_relays": map[string][]string{"public_outbox": {"wss://edit.example"}}}
		missing := optimize(t, body)
		assertModernState(t, missing, "missing")
		expectGroup(t, missing, publicKind, "owner_review_required", "creation", "confirm_creation")

		publish(t, legacy)
		empty := signed(t, key, publicKind, -100, "", []string{"client", "keep"})
		publish(t, empty)
		plan := optimize(t, body)
		assertModernState(t, plan, "empty")
		group := expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		wantRelayMemberships(t, group, nil, []string{"wss://edit.example"})
		if group["event"].(map[string]any)["based_on_event_id"] != empty.ID {
			t.Fatal("explicit empty source did not win")
		}

		other := signed(t, configurationFixtureKey(t), publicKind, -50, "", []string{"r", "wss://new.example"})
		body["pubkey"], body["source_events"] = other.PubKey, []relaySignedFixture{other}
		plan = optimize(t, body)
		group = expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		if group["event"].(map[string]any)["based_on_event_id"] != other.ID {
			t.Fatal("a fresh modern source still produced a creation")
		}
	})

	t.Run("deletion and recreation", func(t *testing.T) {
		key := configurationFixtureKey(t)
		old := signed(t, key, publicKind, -100, "deleted-source-content", []string{"r", "wss://deleted.example"})
		publish(t, old)
		deletion := signed(t, key, 5, -50, "", []string{"a", fmt.Sprintf("%d:%s:", publicKind, old.PubKey)})
		body := map[string]any{
			"pubkey": old.PubKey, "allow_create": true, "source_events": []relaySignedFixture{old},
			"deletion_events": []relaySignedFixture{deletion}, "desired_relays": map[string][]string{"public_outbox": {"wss://recreated.example"}},
		}
		refused := optimize(t, body)
		assertModernState(t, refused, "deleted")
		group := expectGroup(t, refused, publicKind, "source_refresh_required", "none", "refresh_configuration_sources")
		wantReason(t, group, "source_deleted")
		if group["event"] != nil {
			t.Fatal("ordinary creation replaced a tombstone")
		}
		publish(t, deletion)
		delete(body, "deletion_events")
		body["allow_recreate"] = true
		plan := optimize(t, body)
		wantScope(t, plan, true)
		group = expectGroup(t, plan, publicKind, "owner_review_required", "recreation", "confirm_recreation")
		wantRelayMemberships(t, group, nil, []string{"wss://recreated.example"})
		if group["minimum_created_at"] != float64(deletion.CreatedAt+1) ||
			group["deletion"].(map[string]any)["coordinate_deleted_at"] != float64(deletion.CreatedAt) ||
			group["event"].(map[string]any)["content"] != "" {
			t.Fatalf("recreation lost deletion floor or used deleted content: %#v", group)
		}
		logContractExample(t, "recreation", plan)

		live := signed(t, key, publicKind, -20, "new-version", []string{"r", "wss://live.example", "read"})
		body["source_events"] = []relaySignedFixture{live}
		group = expectGroup(t, optimize(t, body), publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		if group["event"].(map[string]any)["based_on_event_id"] != live.ID {
			t.Fatal("newer signed version did not supersede tombstone")
		}

		idKey := configurationFixtureKey(t)
		target := signed(t, idKey, publicKind, -100, "", []string{"r", "wss://id-deleted.example"})
		idDeletion := signed(t, idKey, 5, -60, "", []string{"e", target.ID})
		body["pubkey"], body["source_events"], body["deletion_events"] = target.PubKey, []relaySignedFixture{target}, []relaySignedFixture{idDeletion}
		group = expectGroup(t, optimize(t, body), publicKind, "owner_review_required", "recreation", "confirm_recreation")
		if group["minimum_created_at"] != float64(idDeletion.CreatedAt+1) || group["deletion"].(map[string]any)["target_event_id"] != target.ID {
			t.Fatalf("known ID deletion: %#v", group)
		}
	})

	t.Run("individually deleted winner preserves surviving canonical source", func(t *testing.T) {
		key := configurationFixtureKey(t)
		first := signed(t, key, publicKind, -300, "", []string{"r", "wss://first.example", "read"})
		survivor := signed(t, key, publicKind, -200, "keep", []string{"r", "wss://survivor.example", "read"})
		newest := signed(t, key, publicKind, -100, "", []string{"r", "wss://gone.example", "read"})
		for _, event := range []relaySignedFixture{first, survivor, newest} {
			publish(t, event)
		}
		deletion := signed(t, key, 5, -50, "", []string{"e", newest.ID})
		publish(t, deletion)

		for _, route := range []string{"relay-config", "relay-diagnostics", "relay-recommendations"} {
			response := getProfile(t, survivor.PubKey, route)
			for _, row := range response["sources"].([]any) {
				source := row.(map[string]any)
				if source["kind"] == float64(publicKind) && source["canonical_event_id"] != survivor.ID {
					t.Fatalf("%s chose a different surviving event: %#v", route, source)
				}
			}
		}

		body := map[string]any{
			"pubkey": survivor.PubKey, "allow_create": true, "allow_recreate": true,
			"source_events":  []relaySignedFixture{first, newest, survivor},
			"desired_relays": map[string][]string{"public_outbox": {"wss://new-out.example"}},
		}
		plan := optimize(t, body)
		wantScope(t, plan, true)
		group := expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		if event := group["event"].(map[string]any); event["based_on_event_id"] != survivor.ID || event["content"] != survivor.Content {
			t.Fatalf("wrong surviving base: %#v", group)
		}
		proof := group["deletion"].(map[string]any)
		if proof["target_event_id"] != newest.ID || proof["coordinate_deleted_at"] != nil {
			t.Fatalf("an ID deletion lost its exact target or became an address cutoff: %#v", proof)
		}
		logContractExample(t, "surviving-replacement", plan)

		body["source_events"] = []relaySignedFixture{newest, first}
		group = expectGroup(t, optimize(t, body), publicKind, "source_refresh_required", "replacement", "refresh_configuration_sources")
		wantReason(t, group, "stale_source")
		body["source_events"] = []relaySignedFixture{newest}
		group = expectGroup(t, optimize(t, body), publicKind, "source_refresh_required", "replacement", "refresh_configuration_sources")
		wantReason(t, group, "stale_source")

		cutoff := signed(t, key, 5, -40, "", []string{"a", fmt.Sprintf("%d:%s:", publicKind, survivor.PubKey)})
		body["source_events"] = []relaySignedFixture{first, survivor, newest}
		body["deletion_events"] = []relaySignedFixture{cutoff}
		group = expectGroup(t, optimize(t, body), publicKind, "owner_review_required", "recreation", "confirm_recreation")
		if group["minimum_created_at"] != float64(cutoff.CreatedAt+1) {
			t.Fatalf("coordinate deletion floor lost: %#v", group)
		}
		later := signed(t, key, publicKind, -20, "", []string{"r", "wss://later.example", "read"})
		persist(t, later)
		// Ingestion can retain a valid later version while the indexed
		// head still points to a deleted version awaiting repair.
		plan = optimize(t, body)
		assertModernState(t, plan, "present")
		group = expectGroup(t, plan, publicKind, "source_refresh_required", "replacement", "refresh_configuration_sources")
		wantReason(t, group, "stale_source")
		if plan["public_configuration"].(map[string]any)["modern"].(map[string]any)["event_id"] != later.ID {
			t.Fatal("repair-pending authority ignored a retained event after the address cutoff")
		}

		body["source_events"] = []relaySignedFixture{survivor, first, later, newest}
		group = expectGroup(t, optimize(t, body), publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		if group["event"].(map[string]any)["based_on_event_id"] != later.ID {
			t.Fatalf("address deletion suppressed its later survivor: %#v", group)
		}
	})

	t.Run("blocklist source authority", func(t *testing.T) {
		for _, state := range []string{"missing", "empty", "present", "id-deleted", "coordinate-deleted", "later", "unreadable", "incomplete", "stale"} {
			t.Run(state, func(t *testing.T) {
				key := configurationFixtureKey(t)
				source := signed(t, key, publicKind, -300, "", []string{"r", "wss://blocked.example", "read"})
				publish(t, source)
				block := signed(t, key, relayintel.KindBlockedRelays, -200, "", []string{"relay", "wss://BLOCKED.example/"})
				body := map[string]any{"pubkey": source.PubKey, "desired_relays": map[string][]string{"public_outbox": {"wss://new.example"}}}
				wantState, refresh, mustBlock := state, false, false
				switch state {
				case "empty":
					publish(t, signed(t, key, relayintel.KindBlockedRelays, -200, ""))
				case "present":
					// Request-local blocks apply to a role carried over untouched.
					body["source_events"] = []relaySignedFixture{block}
					mustBlock = true
				case "id-deleted", "coordinate-deleted", "later":
					publish(t, block)
					tag := []string{"e", block.ID}
					if state != "id-deleted" {
						tag = []string{"a", fmt.Sprintf("%d:%s:", relayintel.KindBlockedRelays, source.PubKey)}
					}
					tombstone := signed(t, key, 5, -100, "", tag)
					publish(t, tombstone)
					wantState = "deleted"
					if state == "later" {
						live := signed(t, key, relayintel.KindBlockedRelays, -50, "", []string{"relay", "wss://unrelated.example"})
						body["source_events"], body["deletion_events"] = []relaySignedFixture{block, live}, []relaySignedFixture{tombstone}
						wantState = "present"
					}
				case "unreadable":
					publish(t, block)
					if _, err := pool.Exec(ctx, "UPDATE events SET raw_json = '{}'::jsonb WHERE id = $1", block.ID); err != nil {
						t.Fatal(err)
					}
					refresh = true
				case "incomplete":
					tags := make([][]string, 81)
					for i := range tags {
						tags[i] = []string{"relay", fmt.Sprintf("wss://incomplete-%d.example", i)}
					}
					body["source_events"] = []relaySignedFixture{signed(t, key, relayintel.KindBlockedRelays, -200, "", tags...)}
					refresh = true
				case "stale":
					publish(t, block)
					body["source_events"] = []relaySignedFixture{signed(t, key, relayintel.KindBlockedRelays, -250, "")}
					wantState, refresh = "present", true
				}
				plan := optimize(t, body)
				blocklist := plan["blocklist"].(map[string]any)
				if blocklist["state"] != wantState || blocklist["requires_refresh"] != refresh {
					t.Fatalf("blocklist: %#v, want %s and refresh %t", blocklist, wantState, refresh)
				}
				if refresh || mustBlock {
					wantScope(t, plan, false)
					group := groupOf(t, plan, publicKind)
					reason := "blocked_by_account"
					if refresh {
						reason = blocklist["reason_code"].(string)
					}
					wantReason(t, group, reason)
					if group["event"] != nil {
						t.Fatalf("blocklist protection exposed a publishable event: %#v", group)
					}
				} else {
					wantScope(t, plan, true)
					expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
				}
				if wantState == "deleted" {
					cfg := getProfile(t, source.PubKey, "relay-config")
					if cfg["blocklist"].(map[string]any)["state"] != "deleted" || blocklist["deletion"] == nil {
						t.Fatalf("deleted blocklist was not established: %#v", cfg["blocklist"])
					}
					logContractExample(t, state+"-blocklist", plan)
				}
				if state == "stale" {
					logContractExample(t, "stale-blocklist", plan)
				}
			})
		}
	})

	t.Run("targeted deletion evidence bounds and legacy precedence", func(t *testing.T) {
		key := configurationFixtureKey(t)
		legacy := signed(t, key, 3, -300, `{"wss://legacy.example":`)
		publish(t, legacy)
		body := map[string]any{"pubkey": legacy.PubKey, "allow_create": true, "desired_relays": map[string][]string{"public_outbox": {"wss://edit.example"}}}
		plan := optimize(t, body)
		if plan["public_configuration"].(map[string]any)["next_operation"] != "refresh" {
			t.Fatalf("unreadable legacy source did not gate migration: %#v", plan)
		}
		modern := signed(t, key, publicKind, -200, "", []string{"r", "wss://modern.example", "read"})
		publish(t, modern)
		plan = optimize(t, body)
		wantScope(t, plan, true)
		assertModernState(t, plan, "present")
		expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		findings := getProfile(t, legacy.PubKey, "relay-diagnostics")["findings"].([]any)
		found := false
		for _, value := range findings {
			item := value.(map[string]any)
			found = found || item["code"] == "legacy_source_unreadable" && item["severity"] == "info"
		}
		if !found {
			t.Fatalf("missing secondary historical warning: %#v", findings)
		}

		for i := range 81 {
			publish(t, signed(t, key, 5, -140+int64(i), "", []string{"e", fmt.Sprintf("%064x", i+1)}))
		}
		// Targeted requests need only applicable signed proofs, even when
		// there are many unrelated events in the durable deletion ledger.
		older := signed(t, key, publicKind, -250, "", []string{"r", "wss://older.example"})
		idDeletion := signed(t, key, 5, -50, "", []string{"e", modern.ID})
		oldCutoff := signed(t, key, 5, -275, "", []string{"a", fmt.Sprintf("%d:%s:", publicKind, legacy.PubKey)})
		body["source_events"], body["deletion_events"] = []relaySignedFixture{modern, older}, []relaySignedFixture{idDeletion, oldCutoff}
		group := expectGroup(t, optimize(t, body), publicKind, "ready_for_source_check", "replacement", "")
		if group["event"].(map[string]any)["based_on_event_id"] != older.ID {
			t.Fatalf("targeted deletion selected the wrong source: %#v", group)
		}
		body["source_events"] = []relaySignedFixture{modern, older,
			signed(t, key, publicKind, -251, ""), signed(t, key, publicKind, -252, ""), signed(t, key, publicKind, -253, "")}
		overflow := request(t, http.MethodPost, relayOptimizePath, relayOptimizePath, body, http.StatusBadRequest)
		if overflow["error"].(map[string]any)["code"] != "source_evidence_limit" {
			t.Fatalf("candidate overflow did not report stable code: %#v", overflow)
		}
		body["source_events"] = []relaySignedFixture{modern, older}
		proofs := make([]relaySignedFixture, 9)
		for i := range proofs {
			proofs[i] = idDeletion
		}
		body["deletion_events"] = proofs
		overflow = request(t, http.MethodPost, relayOptimizePath, relayOptimizePath, body, http.StatusBadRequest)
		if overflow["error"].(map[string]any)["code"] != "source_evidence_limit" {
			t.Fatalf("deletion overflow did not report stable code: %#v", overflow)
		}
	})

	t.Run("canonical source precedence and invalid source evidence", func(t *testing.T) {
		key := configurationFixtureKey(t)
		a := signed(t, key, publicKind, -200, "", []string{"r", "wss://a.example", "read"})
		b := signed(t, key, publicKind, -200, "", []string{"r", "wss://b.example", "read"})
		if a.ID > b.ID {
			a, b = b, a
		}
		publish(t, b)
		body := map[string]any{"pubkey": a.PubKey, "source_events": []relaySignedFixture{a},
			"desired_relays": map[string][]string{"public_outbox": {"wss://edit.example"}}}
		plan := optimize(t, body)
		group := expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "check_latest_source")
		if group["event"].(map[string]any)["based_on_event_id"] != a.ID {
			t.Fatal("same-timestamp lower ID did not win")
		}
		newer := signed(t, key, publicKind, -100, "", []string{"r", "wss://newer.example", "read"})
		publish(t, newer)
		group = expectGroup(t, optimize(t, body), publicKind, "source_refresh_required", "replacement", "refresh_configuration_sources")
		wantReason(t, group, "stale_source")
		body["source_events"] = []relaySignedFixture{newer}
		expectGroup(t, optimize(t, body), publicKind, "ready_for_source_check", "replacement", "check_latest_source")

		if _, err := pool.Exec(ctx, "UPDATE events SET raw_json = '{}'::jsonb WHERE id = $1", newer.ID); err != nil {
			t.Fatal(err)
		}
		delete(body, "source_events")
		plan = optimize(t, body)
		assertModernState(t, plan, "unreadable")
		wantReason(t, expectGroup(t, plan, publicKind, "source_refresh_required", "none", ""), "source_unreadable")
		body["source_events"] = []relaySignedFixture{newer}
		expectGroup(t, optimize(t, body), publicKind, "ready_for_source_check", "replacement", "check_latest_source")

		for _, bad := range []relaySignedFixture{
			{ID: newer.ID, PubKey: newer.PubKey, CreatedAt: newer.CreatedAt, Kind: newer.Kind, Tags: newer.Tags, Content: newer.Content, Sig: strings.Repeat("0", 128)},
			signed(t, configurationFixtureKey(t), publicKind, -50, ""),
		} {
			body["source_events"] = []relaySignedFixture{bad}
			request(t, http.MethodPost, relayOptimizePath, relayOptimizePath, body, http.StatusBadRequest)
		}
		body["source_events"] = []relaySignedFixture{newer}
		body["deletion_events"] = []relaySignedFixture{signed(t, configurationFixtureKey(t), 5, -1, "", []string{"e", newer.ID})}
		request(t, http.MethodPost, relayOptimizePath, relayOptimizePath, body, http.StatusBadRequest)

		tags := make([][]string, 81)
		for i := range tags {
			tags[i] = []string{"r", fmt.Sprintf("wss://relay-%d.example", i)}
		}
		large := signed(t, key, publicKind, -10, "", tags...)
		delete(body, "deletion_events")
		body["source_events"] = []relaySignedFixture{large}
		plan = optimize(t, body)
		assertModernState(t, plan, "incomplete")
		group = expectGroup(t, plan, publicKind, "source_refresh_required", "none", "refresh_configuration_sources")
		wantReason(t, group, "source_truncated")
	})

	t.Run("exact edit and scoped revalidation", func(t *testing.T) {
		key := configurationFixtureKey(t)
		source := signed(t, key, publicKind, -200, "opaque-content",
			[]string{"r", "wss://old-in.example", "read"}, []string{"r", "wss://old-out.example", "write"},
			[]string{"r", "wss://shared.example"}, []string{"r", "wss://unknown.example", "custom", "data"},
			[]string{"client", "preserve"}, []string{"unknown"})
		publish(t, source)
		publish(t, signed(t, key, relayintel.KindBlockedRelays, -190, "", []string{"relay", "wss://blocked.example"}))
		outbox := []string{"wss://old-in.example", "wss://shared.example", "wss://blastr.smartflowsocial.com"}
		body := map[string]any{"pubkey": source.PubKey, "desired_relays": map[string][]string{"public_outbox": outbox, "private_storage": {}}}
		multi := optimize(t, body)
		wantScope(t, multi, false)
		group := expectGroup(t, multi, publicKind, "ready_for_source_check", "replacement", "review_shared_configuration")
		if group["requires_scoped_revalidation"] != true {
			t.Fatalf("partial request allowed without revalidation: %#v", group)
		}
		expectGroup(t, multi, relayintel.KindPrivateRelays, "unsafe", "none", "")
		logContractExample(t, "independent-preview", multi)

		body["desired_relays"] = map[string][]string{"public_outbox": outbox}
		isolated := optimize(t, body)
		wantScope(t, isolated, true)
		group = expectGroup(t, isolated, publicKind, "ready_for_source_check", "replacement", "signer_approval")
		wantRelayMemberships(t, group, []string{"wss://old-in.example", "wss://shared.example"}, outbox)
		if group["requires_scoped_revalidation"] != false || group["event"].(map[string]any)["content"] != "opaque-content" {
			t.Fatalf("scoped replacement: %#v", group)
		}
		tags := decodeEventTags(t, group)
		for _, keep := range [][]string{{"client", "preserve"}, {"r", "wss://unknown.example", "custom", "data"}, {"unknown"}} {
			if !slices.ContainsFunc(tags, func(tag []string) bool { return reflect.DeepEqual(tag, keep) }) {
				t.Fatalf("lost unrelated tag %v in %v", keep, tags)
			}
		}
		logContractExample(t, "replacement", isolated)

		body["desired_relays"] = map[string][]string{"public_outbox": {"wss://old-out.example", "wss://shared.example"}}
		expectGroup(t, optimize(t, body), publicKind, "unchanged", "unchanged", "")

		for _, tc := range []struct {
			name, url, code string
			constraints     map[string]any
		}{
			{"blocklist", "wss://blocked.example", "blocked_by_account", nil},
			{"excluded", "wss://blocked-by-request.example", "excluded", map[string]any{"excluded": []string{"wss://blocked-by-request.example"}}},
			{"private", "wss://127.0.0.1", "private_rejected", nil},
			{"scheme", "https://media.example", "endpoint_role_mismatch", nil},
			{"mandatory unknown capability", "wss://unknown-cap.example", "min_capability_confidence", map[string]any{"min_capability_confidence": 0.99}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				scoped := map[string]any{"pubkey": source.PubKey, "desired_relays": map[string][]string{"public_outbox": {tc.url}}, "constraints": tc.constraints}
				plan := optimize(t, scoped)
				wantScope(t, plan, false)
				group := groupOf(t, plan, publicKind)
				wantReason(t, group, tc.code)
				if group["event"] != nil {
					t.Fatalf("blocked manual edit exposed an applicable event: %#v", group)
				}
				if tc.name == "excluded" {
					logContractExample(t, "blocked", plan)
				}
			})
		}
		body["desired_relays"] = map[string][]string{"public_outbox": {"wss://same.example", "wss://SAME.example/"}}
		wantReason(t, groupOf(t, optimize(t, body), publicKind), "duplicate_endpoint")

		body["desired_relays"] = map[string][]string{"public_outbox": outbox, "search": {"wss://other.example"}}
		plan := optimize(t, body)
		wantScope(t, plan, false)
		expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "")
		expectGroup(t, plan, relayintel.KindSearchRelays, "source_refresh_required", "none", "")
		publish(t, signed(t, key, relayintel.KindDMRelays, -190, "opaque-dm-content", []string{"relay", "wss://old-dm.example"}))
		dm := optimize(t, map[string]any{
			"pubkey": source.PubKey, "desired_relays": map[string][]string{"dm_inbox": {"wss://new-dm.example"}},
		})
		wantScope(t, dm, true)
		dmGroup := expectGroup(t, dm, relayintel.KindDMRelays, "ready_for_source_check", "replacement", "signer_approval")
		if dmGroup["event"].(map[string]any)["content"] != "opaque-dm-content" {
			t.Fatal("DM list replacement changed opaque content")
		}
		getProfile(t, source.PubKey, "relay-recommendations")

		body["constraints"] = map[string]any{"global": map[string]any{"pinned": []string{outbox[0]}}}
		plan = optimize(t, body)
		wantScope(t, plan, false)
		expectGroup(t, plan, publicKind, "ready_for_source_check", "replacement", "")
		wantReason(t, groupOf(t, plan, relayintel.KindSearchRelays), "pin_missing")
		body["desired_relays"] = map[string][]string{"public_outbox": outbox}
		wantScope(t, optimize(t, body), true)

		body["desired_relays"] = map[string][]string{"public_inbox": {"wss://new-in.example"}}
		body["constraints"] = map[string]any{"min": map[string]int{"keypackage": 3}}
		plan = optimize(t, body)
		wantScope(t, plan, false)
		wantReason(t, groupOf(t, plan, publicKind), "minimum_count_unmet")
		body["desired_relays"] = map[string][]string{"public_outbox": outbox, "keypackage": outbox}
		plan = optimize(t, body)
		wantScope(t, plan, true)
		if len(plan["proposal"].(map[string]any)["event_groups"].([]any)) != 1 {
			t.Fatalf("shared roles produced separate groups: %#v", plan["proposal"])
		}
	})

	t.Run("unsafe metadata and exact Blossom order", func(t *testing.T) {
		key := configurationFixtureKey(t)
		source := signed(t, key, publicKind, -200, "",
			[]string{"r", "wss://conflict.example", "write", "one"}, []string{"r", "wss://conflict.example", "read", "two"})
		publish(t, source)
		plan := optimize(t, map[string]any{"pubkey": source.PubKey, "desired_relays": map[string][]string{"public_outbox": {"wss://new.example"}}})
		group := expectGroup(t, plan, publicKind, "unsafe", "none", "")
		wantReason(t, group, "ambiguous_relay_metadata")
		if group["structurally_valid"] != false {
			t.Fatal("ambiguous metadata was considered structurally valid")
		}

		publish(t, signed(t, key, relayintel.KindBlossomServers, -180, "opaque-media-content",
			[]string{"server", "https://one.example", "alpha"}, []string{"server", "https://two.example", "beta"}, []string{"client", "keep"}))
		plan = optimize(t, map[string]any{"pubkey": source.PubKey, "desired_relays": map[string][]string{"blossom": {"https://two.example", "https://one.example"}}})
		group = expectGroup(t, plan, relayintel.KindBlossomServers, "ready_for_source_check", "replacement", "")
		tags := decodeEventTags(t, group)
		want := [][]string{{"client", "keep"}, {"server", "https://two.example", "beta"}, {"server", "https://one.example", "alpha"}}
		if !reflect.DeepEqual(tags, want) {
			t.Fatalf("Blossom exact order and metadata: %#v", tags)
		}
	})

	t.Run("all registered read contracts and verification", func(t *testing.T) {
		for _, path := range []string{"/api/v1/relays/roles", "/api/v1/relays/rankings?role=public_outbox", "/api/v1/relays/capabilities?relay_url=wss://thin.example"} {
			payload := request(t, http.MethodGet, path, strings.SplitN(path, "?", 2)[0], nil, http.StatusOK)
			if privacy, ok := payload["privacy"].(map[string]any); ok {
				value, exists := privacy["recipient_retrieval_verified"]
				if !exists || value != nil {
					t.Fatalf("unknown privacy lost null evidence: %#v", privacy)
				}
			}
		}
		event := signed(t, configurationFixtureKey(t), publicKind, -10, "")
		getProfile(t, event.PubKey, "relay-config")
		getProfile(t, event.PubKey, "relay-diagnostics")
		getProfile(t, event.PubKey, "relay-recommendations")
		const verify = "/api/v1/relays/verify"
		body := map[string]any{"event": event, "relays": []string{"wss://127.0.0.1"}}
		result := request(t, http.MethodPost, verify, verify, body, http.StatusOK)
		if result["signature_valid"] != true || result["latest_agreement"] != false {
			t.Fatalf("structured signed verification: %#v", result)
		}
		event.Sig = strings.Repeat("0", 128)
		body["event"] = event
		result = request(t, http.MethodPost, verify, verify, body, http.StatusOK)
		if result["signature_valid"] != false || result["reason"] != "signature_invalid" ||
			result["relays"].([]any)[0].(map[string]any)["outcome"] != "not_queried" {
			t.Fatalf("invalid signature was not rejected before dialing: %#v", result)
		}
		logContractExample(t, "verification", result)
	})
}

type relaySignedFixture struct {
	ID        string     `json:"id"`
	PubKey    string     `json:"pubkey"`
	CreatedAt int64      `json:"created_at"`
	Kind      int        `json:"kind"`
	Tags      [][]string `json:"tags"`
	Content   string     `json:"content"`
	Sig       string     `json:"sig"`
}

func configurationFixtureKey(t *testing.T) *btcec.PrivateKey {
	t.Helper()
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func expectGroup(t *testing.T, plan map[string]any, kind int, status, operation, action string) map[string]any {
	t.Helper()
	group := groupOf(t, plan, kind)
	if group["status"] != status || group["operation"] != operation ||
		action != "" && !slices.Contains(group["required_actions"].([]any), any(action)) {
		t.Fatalf("group %d: expected %s/%s with action %q, got %#v", kind, status, operation, action, group)
	}
	return group
}

func groupOf(t *testing.T, plan map[string]any, kind int) map[string]any {
	t.Helper()
	for _, raw := range plan["proposal"].(map[string]any)["event_groups"].([]any) {
		group := raw.(map[string]any)
		if group["coordinate"].(map[string]any)["kind"] == float64(kind) {
			return group
		}
	}
	t.Fatalf("group %d missing from %#v", kind, plan["proposal"])
	return nil
}

func assertModernState(t *testing.T, plan map[string]any, state string) {
	t.Helper()
	source := plan["public_configuration"].(map[string]any)["modern"].(map[string]any)
	if source["state"] != state {
		t.Fatalf("modern state: %#v, want %s", source, state)
	}
}

func wantReason(t *testing.T, group map[string]any, code string) {
	t.Helper()
	reasons, _ := group["blocking_reasons"].([]any)
	for _, reason := range reasons {
		if reason.(map[string]any)["code"] == code {
			return
		}
	}
	t.Fatalf("missing reason %s: %#v", code, group)
}

func decodeEventTags(t *testing.T, group map[string]any) [][]string {
	t.Helper()
	raw, err := json.Marshal(group["event"].(map[string]any)["tags"])
	if err != nil {
		t.Fatal(err)
	}
	var tags [][]string
	if err := json.Unmarshal(raw, &tags); err != nil {
		t.Fatal(err)
	}
	return tags
}

func wantRelayMemberships(t *testing.T, group map[string]any, inbox, outbox []string) {
	t.Helper()
	event := group["event"].(map[string]any)
	parsed, err := relayintel.Parse(relayintel.EventInput{
		Pubkey: event["pubkey"].(string), EventID: "preview", Kind: relayintel.KindPublicRelayList,
		Content: event["content"].(string), Tags: decodeEventTags(t, group), EndpointLimit: 80,
	})
	if err != nil || parsed.Head.Truncated {
		t.Fatalf("could not reparse preview: %v", err)
	}
	for role, expected := range map[string][]string{"public_inbox": inbox, "public_outbox": outbox} {
		var got []string
		for _, member := range parsed.Members {
			if member.Role == role {
				got = append(got, member.EndpointURL)
			}
		}
		slices.Sort(got)
		expected = slices.Clone(expected)
		slices.Sort(expected)
		if !slices.Equal(got, expected) {
			t.Fatalf("%s effective memberships = %v, want %v", role, got, expected)
		}
	}
}

func logContractExample(t *testing.T, name string, payload map[string]any) {
	t.Helper()
	if !testing.Verbose() {
		return
	}
	if proposal, exists := payload["proposal"]; exists {
		p := proposal.(map[string]any)
		payload = map[string]any{
			"public_configuration": payload["public_configuration"],
			"blocklist":            payload["blocklist"],
			"application_contract": p["application_contract"], "scope_validated": p["scope_validated"],
			"ready_to_sign": p["ready_to_sign"], "event_groups": p["event_groups"],
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("relay-example %s %s", name, raw)
}
