package nostr

import (
	"encoding/hex"
	"strings"
)

// SingleDeletionTarget accepts the narrow exact-ID request shape. The
// signature and target authority must still be checked by the caller.
func SingleDeletionTarget(kind int, tags [][]string) string {
	if kind != 5 {
		return ""
	}
	var target string
	for _, tag := range tags {
		if len(tag) == 0 {
			continue
		}
		switch tag[0] {
		case "a", "A", "E":
			return ""
		case "e":
			if target != "" || len(tag) < 2 || len(tag[1]) != 64 || strings.ToLower(tag[1]) != tag[1] {
				return ""
			}
			if _, err := hex.DecodeString(tag[1]); err != nil {
				return ""
			}
			target = tag[1]
		}
	}
	return target
}
