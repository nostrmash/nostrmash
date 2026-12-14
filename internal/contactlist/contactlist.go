// Package contactlist defines how signed kind-3 tags become graph targets.
package contactlist

import "slices"

// ValidPubkey reports whether value is an exact lowercase 32-byte hex key.
func ValidPubkey(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := range len(value) {
		b := value[i]
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

// Targets returns the distinct valid non-self targets in canonical order.
// It never changes the signed event or its tags.
func Targets(author string, tags [][]string) []string {
	targets := make([]string, 0)
	seen := make(map[string]struct{})
	for _, tag := range tags {
		if len(tag) < 2 || tag[0] != "p" || tag[1] == author || !ValidPubkey(tag[1]) {
			continue
		}
		if _, exists := seen[tag[1]]; exists {
			continue
		}
		seen[tag[1]] = struct{}{}
		targets = append(targets, tag[1])
	}
	slices.Sort(targets)
	return targets
}
