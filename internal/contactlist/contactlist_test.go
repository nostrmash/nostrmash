package contactlist

import (
	"slices"
	"strings"
	"testing"
)

func TestTargets(t *testing.T) {
	author := strings.Repeat("a", 64)
	first := strings.Repeat("b", 64)
	second := strings.Repeat("c", 64)
	tags := [][]string{
		{"p", second}, {"p", first, "wss://hint.invalid"},
		{"p", second, "wss://other.invalid"}, {"p", author},
		{"p", strings.ToUpper(first)}, {"p", " " + first},
		{"p", strings.Repeat("z", 64)}, {"p", first[:63]}, {"P", strings.Repeat("d", 64)},
		{"p"}, {},
	}
	if got := Targets(author, tags); !slices.Equal(got, []string{first, second}) {
		t.Fatalf("Targets = %v, want %v", got, []string{first, second})
	}
	if got := Targets(author, nil); got == nil || len(got) != 0 {
		t.Fatalf("Targets of an empty list = %#v, want an empty array", got)
	}
}
