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
	"slices"
	"strings"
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
	listener, err := net.Listen("tcp", "127.0.0.1:0")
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
		Relay:       "ws://" + listener.Addr().String(),
		Note:        signed(key, now, 1, "balanced configured relay note", [][]string{{"t", "lifecyclefixture"}}),
		Contact:     signed(key, now, 3, "", [][]string{{"p", pub}}),
		Census:      signed(key, now, 1244, "bounded census", [][]string{}),
		Publication: signed(key, now, 1, "balanced Primal publication", [][]string{}),
	}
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
	mux.HandleFunc("/configured", relay([]event{f.Note}, f.Crawl))
	mux.HandleFunc("/dynamic", relay([]event{f.Contact, f.Census}, nil))
	server := http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	return server.Serve(listener)
}

func relay(events, crawl []event) http.HandlerFunc {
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
			}
			if json.Unmarshal(request[1], &sub) != nil || json.Unmarshal(request[2], &filter) != nil {
				return
			}
			_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
			selected := events
			if len(filter.Authors) != 0 {
				selected = make([]event, 0, len(crawl))
				for _, candidate := range crawl {
					if slices.Contains(filter.Authors, candidate.Pubkey) {
						selected = append(selected, candidate)
					}
				}
			}
			for _, event := range selected {
				if slices.Contains(filter.Kinds, event.Kind) {
					if err := ws.WriteJSON([]any{"EVENT", sub, event}); err != nil {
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
	ws, _, err := dialer.Dial(url, nil)
	if err != nil {
		return err
	}
	defer ws.Close()
	_ = ws.SetReadDeadline(time.Now().Add(8 * time.Second))
	if err := ws.WriteJSON([]any{"REQ", "publication", map[string]any{"cache": []any{
		"broadcast_events", map[string]any{"event": f.Publication},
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
		replies[0].EventID != f.Publication.ID || len(replies[0].Responses) != 1 || len(replies[0].Responses[0]) != 2 {
		return fmt.Errorf("invalid local acknowledgement: %s", frame.Content)
	}
	var ack []any
	if err := json.Unmarshal(replies[0].Responses[0][1], &ack); err != nil || len(ack) != 4 || ack[0] != "OK" ||
		ack[1] != f.Publication.ID || ack[2] != true {
		return fmt.Errorf("local publication did not commit: %s", frame.Content)
	}
	return nil
}
