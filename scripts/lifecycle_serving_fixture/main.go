// Command lifecycle_serving_fixture provides a loopback Nostr relay and
// sends a real Primal publication request from the hosted lifecycle rehearsal.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/gorilla/websocket"
)

type event struct {
	ID        string     `json:"id"`
	Pubkey    string     `json:"pubkey"`
	CreatedAt int64      `json:"created_at"`
	Kind      int        `json:"kind"`
	Content   string     `json:"content"`
	Tags      [][]string `json:"tags"`
	Sig       string     `json:"sig"`
}

type fixture struct {
	Relay       string  `json:"relay"`
	Note        event   `json:"note"`
	Contact     event   `json:"contact"`
	Census      event   `json:"census"`
	Publication event   `json:"publication"`
	Legacy      event   `json:"legacy"`
	Overlap     event   `json:"overlap"`
	CensusOlder event   `json:"census_older"`
	Profile     event   `json:"profile"`
	Exact       event   `json:"exact"`
	Ancestor    event   `json:"ancestor"`
	Reply       event   `json:"reply"`
	Closed      event   `json:"closed"`
	Rejected    event   `json:"rejected"`
	Crawl       []event `json:"crawl"`
}

func main() {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" {
		log.Fatal("run only in the isolated hosted rehearsal")
	}
	switch {
	case len(os.Args) == 2:
		log.Fatal(serve(os.Args[1]))
	case len(os.Args) == 3 && strings.HasPrefix(os.Args[2], "ws://127.0.0.1:"):
		if err := broadcast(os.Args[1], os.Args[2]); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("expected fixture path and optional loopback Primal websocket")
	}
}

func signed(key *btcec.PrivateKey, authored int64, kind int, content string, tags [][]string) event {
	e := event{Pubkey: hex.EncodeToString(schnorr.SerializePubKey(key.PubKey())), CreatedAt: authored,
		Kind: kind, Content: content, Tags: tags}
	preimage, err := json.Marshal([]any{0, e.Pubkey, e.CreatedAt, e.Kind, e.Tags, e.Content})
	if err != nil {
		log.Fatal(err)
	}
	hash := sha256.Sum256(preimage)
	sig, err := schnorr.Sign(key, hash[:])
	if err != nil {
		log.Fatal(err)
	}
	e.ID, e.Sig = hex.EncodeToString(hash[:]), hex.EncodeToString(sig.Serialize())
	return e
}

func serve(path string) error {
	address := os.Getenv("LIFECYCLE_FIXTURE_ADDRESS")
	listener, err := net.Listen("tcp", net.JoinHostPort(address, "0"))
	if err != nil {
		return err
	}
	defer listener.Close()
	key, err := btcec.NewPrivateKey()
	if err != nil {
		return err
	}
	destination, err := btcec.NewPrivateKey()
	if err != nil {
		return err
	}
	pub, now := hex.EncodeToString(schnorr.SerializePubKey(destination.PubKey())), time.Now().Unix()
	f := fixture{
		Relay:       "wss://" + listener.Addr().String(),
		Note:        signed(key, now, 1, "balanced configured relay note", [][]string{{"t", "lifecyclefixture"}}),
		Contact:     signed(key, now, 3, "", [][]string{{"p", pub}}),
		Census:      signed(key, now, 1244, "bounded census", [][]string{}),
		Publication: signed(key, now, 1, "balanced Primal publication", [][]string{}),
		Legacy:      signed(key, now, 1, "legacy mixed cursor ahead of overlap", [][]string{}),
		Overlap:     signed(key, now-120, 1, "first cut primary overlap", [][]string{}),
		CensusOlder: signed(key, now-180, 1244, "first cut census overlap", [][]string{}),
		Profile:     signed(key, now, 0, `{"name":"guarded profile"}`, [][]string{}),
		Exact:       signed(key, now, 1, "guarded exact note", [][]string{}),
		Ancestor:    signed(key, now-120, 1, "guarded ancestor", [][]string{{"e", strings.Repeat("2", 64), "", "root"}}),
		Closed:      signed(key, now-95*86400, 1, "verified closed-window read through", [][]string{{"e", strings.Repeat("3", 64), "", "root"}}),
		Rejected:    signed(key, now-60, 1, "expired through lookup", [][]string{{"expiration", fmt.Sprint(now - 1)}}),
	}
	f.Reply = signed(key, now, 1, "thread with missing ancestry", [][]string{
		{"e", strings.Repeat("2", 64), "", "root"}, {"e", f.Ancestor.ID, "", "reply"},
	})
	for i := 0; i < 3; i++ {
		author, err := btcec.NewPrivateKey()
		if err != nil {
			return err
		}
		target, err := btcec.NewPrivateKey()
		if err != nil {
			return err
		}
		f.Crawl = append(f.Crawl, signed(author, now, 3, "", [][]string{{"p", hex.EncodeToString(schnorr.SerializePubKey(target.PubKey()))}}))
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", raw, 0600); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	mux := http.NewServeMux()
	cut := filepath.Join(filepath.Dir(path), "balanced-cut")
	var firstStoredPrimary atomic.Bool
	mux.HandleFunc("/configured", relay([]event{f.Legacy}, []event{f.Note, f.Overlap, f.Reply}, f.Crawl,
		[]event{f.Exact, f.Ancestor, f.Rejected, f.Closed}, cut, &firstStoredPrimary))
	mux.HandleFunc("/dynamic", relay(nil, []event{f.Contact, f.Census, f.CensusOlder}, nil, nil, cut, nil))
	mux.HandleFunc("/publish", publicationRelay)
	mux.HandleFunc("/lookup", relay(nil, nil, []event{f.Profile}, nil, "", nil))
	server := http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second}
	return server.ServeTLS(listener, os.Getenv("LIFECYCLE_FIXTURE_CERT"), os.Getenv("LIFECYCLE_FIXTURE_KEY"))
}

func relay(legacy, active, authors, exact []event, cut string, disconnect *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var upgrader websocket.Upgrader
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		ws.SetReadLimit(64 << 10)
		for {
			var request []json.RawMessage
			if err := ws.ReadJSON(&request); err != nil {
				return
			}
			if len(request) < 3 || string(request[0]) != `"REQ"` {
				continue
			}
			var sub string
			var filter struct {
				Kinds   []int
				Authors []string
				IDs     []string
				Since   int64
			}
			if json.Unmarshal(request[1], &sub) != nil || json.Unmarshal(request[2], &filter) != nil {
				return
			}
			_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_, cutErr := os.Stat(cut)
			selected := legacy
			split := cutErr == nil
			if split {
				selected = active
			}
			switch {
			case len(filter.Authors) != 0:
				selected = authors
			case len(filter.IDs) != 0:
				selected = exact
			}
			interrupted := split && disconnect != nil && len(filter.Authors) == 0 && len(filter.IDs) == 0 &&
				!strings.HasSuffix(sub, "-census") && disconnect.CompareAndSwap(false, true)
			for _, event := range selected {
				if (len(filter.Kinds) == 0 || slices.Contains(filter.Kinds, event.Kind)) &&
					(len(filter.IDs) == 0 || slices.Contains(filter.IDs, event.ID)) &&
					(len(filter.Authors) == 0 || slices.Contains(filter.Authors, event.Pubkey)) &&
					event.CreatedAt >= filter.Since {
					if err := ws.WriteJSON([]any{"EVENT", sub, event}); err != nil {
						return
					}
					if interrupted {
						return
					}
				}
			}
			if err := ws.WriteJSON([]any{"EOSE", sub}); err != nil {
				return
			}
		}
	}
}

func publicationRelay(w http.ResponseWriter, r *http.Request) {
	var upgrader websocket.Upgrader
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	ws.SetReadLimit(64 << 10)
	_, payload, err := ws.ReadMessage()
	if err != nil {
		return
	}
	var request []json.RawMessage
	var signedEvent event
	if json.Unmarshal(payload, &request) != nil || len(request) != 2 || string(request[0]) != `"EVENT"` ||
		json.Unmarshal(request[1], &signedEvent) != nil {
		return
	}
	for _, ack := range [][]any{{"OK", "", true, "no ID"}, {"OK", "wrong", true, "different ID"},
		{"OK", signedEvent.ID, true, "exact remote receipt"}} {
		if err := ws.WriteJSON(ack); err != nil {
			return
		}
	}
}

func broadcast(path, url string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var f fixture
	if err := json.Unmarshal(raw, &f); err != nil {
		return err
	}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	ws, resp, err := dialer.Dial(url, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return err
	}
	defer ws.Close()
	_ = ws.SetReadDeadline(time.Now().Add(8 * time.Second))
	target := f.Relay + "/publish"
	if err := ws.WriteJSON([]any{"REQ", "publication", map[string]any{"cache": []any{
		"broadcast_events", map[string]any{"event": f.Publication, "relays": []string{target}},
	}}}); err != nil {
		return err
	}
	var result []json.RawMessage
	if err := ws.ReadJSON(&result); err != nil || len(result) != 3 || string(result[0]) != `"EVENT"` {
		return fmt.Errorf("Primal publication response: %s (%v)", result, err)
	}
	var frame event
	if err := json.Unmarshal(result[2], &frame); err != nil || frame.Kind != 10000149 {
		return fmt.Errorf("invalid Primal publication acknowledgement: %s", result[2])
	}
	var replies []struct {
		EventID   string              `json:"event_id"`
		Responses [][]json.RawMessage `json:"responses"`
	}
	if err := json.Unmarshal([]byte(frame.Content), &replies); err != nil || len(replies) != 1 ||
		replies[0].EventID != f.Publication.ID || len(replies[0].Responses) != 2 || len(replies[0].Responses[0]) != 2 || len(replies[0].Responses[1]) != 2 {
		return fmt.Errorf("invalid local acknowledgement: %s", frame.Content)
	}
	var ack []any
	if err := json.Unmarshal(replies[0].Responses[0][1], &ack); err != nil || len(ack) != 4 || ack[0] != "OK" ||
		ack[1] != f.Publication.ID || ack[2] != true || string(replies[0].Responses[0][0]) != `"wss://local.nostrmash"` {
		return fmt.Errorf("local publication did not commit: %s", frame.Content)
	}
	var relayURL string
	if err := json.Unmarshal(replies[0].Responses[1][0], &relayURL); err != nil || relayURL != target {
		return fmt.Errorf("unexpected publication relay: %s", frame.Content)
	}
	if err := json.Unmarshal(replies[0].Responses[1][1], &ack); err != nil || len(ack) != 4 || ack[0] != "OK" ||
		ack[1] != f.Publication.ID || ack[2] != true || ack[3] != "exact remote receipt" {
		return fmt.Errorf("remote publication receipt did not match: %s", frame.Content)
	}
	return nil
}
