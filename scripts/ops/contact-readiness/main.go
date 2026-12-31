// Command contact-readiness compares a bounded, trusted seed snapshot on stdin
// with actual uncompressed Primal responses. It never outputs event material.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

type seed struct {
	Label, Pubkey, ID string
	Created           int64
	Contacts          []string
	Cohort            int
	Head              json.RawMessage
	Aligned           bool
}

func check(c *websocket.Conn, sub string, s seed) string {
	if !contactlist.ValidPubkey(s.Pubkey) {
		return "invalid_input"
	}
	deadline := time.Now().Add(4 * time.Second)
	if c.SetReadDeadline(deadline) != nil || c.SetWriteDeadline(deadline) != nil {
		return "deadline_error"
	}
	if err := c.WriteJSON([]any{"REQ", sub, map[string]any{"cache": []any{"contact_list", map[string]any{"pubkey": s.Pubkey, "extended_response": false}}}}); err != nil {
		return "send_error"
	}
	var returned *nostr.Event
	for range 4 {
		var msg []json.RawMessage
		typ, payload, err := c.ReadMessage()
		if err != nil || typ != websocket.TextMessage || json.Unmarshal(payload, &msg) != nil {
			return "incomplete"
		}
		var kind, id string
		if len(msg) < 2 || json.Unmarshal(msg[0], &kind) != nil || json.Unmarshal(msg[1], &id) != nil || id != sub {
			return "unexpected_frame"
		}
		if kind == "EOSE" && len(msg) == 2 {
			if returned == nil {
				return "no_list"
			}
			head := nostr.ValidateContactList(s.Head, nostr.Options{})
			targets := contactlist.Targets(s.Pubkey, returned.Tags)
			if returned.ID != s.ID || returned.CreatedAt != s.Created || s.Contacts == nil || !slices.Equal(targets, s.Contacts) || nostr.ParseEventAttributes(returned.ID, returned.Tags).Expired(time.Now().Unix()) || !s.Aligned || !head.Valid() || !reflect.DeepEqual(returned, head.Event) {
				return "unconfirmed_head"
			}
			return fmt.Sprintf("verified targets=%d tags=%d", len(targets), len(returned.Tags))
		}
		if kind != "EVENT" || len(msg) != 3 || returned != nil {
			return "unexpected_result"
		}
		result := nostr.ValidateContactList(msg[2], nostr.Options{})
		if !result.Valid() || result.Event.Kind != 3 || result.Event.Pubkey != s.Pubkey {
			return "invalid_event"
		}
		returned = result.Event
	}
	return "frame_limit"
}

func main() {
	dial := websocket.Dialer{HandshakeTimeout: 4 * time.Second}
	endpoint := "wss://api.nostrmash.com/primal/ws/v1"
	if len(os.Args) == 2 {
		endpoint = os.Args[1]
	}
	c, _, err := dial.Dial(endpoint, nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot connect")
		os.Exit(1)
	}
	defer c.Close()
	c.SetReadLimit(2*nostr.ContactListWireBytes + 1024)
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(nil, 4*nostr.ContactListWireBytes)
	total, ready, expected := 0, 0, 0
	for scan.Scan() {
		var s seed
		if total >= 50 || json.Unmarshal(scan.Bytes(), &s) != nil {
			panic("seed input outside probe budget")
		}
		if total == 0 {
			expected = s.Cohort
		}
		if s.Cohort != expected || expected > 50 {
			panic("invalid cohort size")
		}
		total++
		switch s.Label {
		case "MemeBay_candidate", "SFS_candidate":
		default:
			s.Label = "other"
		}
		result := check(c, fmt.Sprintf("ready%d", total), s)
		fmt.Println(s.Label, result)
		if strings.HasPrefix(result, "verified ") {
			ready++
		}
		if result == "incomplete" || result == "send_error" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	fmt.Printf("checked=%d verified=%d input_error=%t\n", total, ready, scan.Err() != nil)
	if total != expected || total == 0 || ready != total || scan.Err() != nil {
		os.Exit(1)
	}
}
