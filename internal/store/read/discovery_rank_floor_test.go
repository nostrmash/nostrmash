package read

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryRankFloorKeepsPriorQueryDomain(t *testing.T) {
	day, err := time.Parse(time.DateOnly, "2026-10-01")
	if err != nil {
		t.Fatal(err)
	}
	floor := parseRankFloor(day.Format(time.DateOnly))
	for _, generation := range []int64{0, floor, floor + 86400} {
		read := &Read{rankFloor: generation}
		for _, minimum := range []int64{0, floor - 1, floor, floor + 86400} {
			predicate := read.rankFloorClause(minimum)
			want := generation != 0 && minimum >= generation
			if want != (predicate != "") {
				t.Fatalf("generation %d, minimum %d: unexpected %q", generation, minimum, predicate)
			}
			if want && !strings.Contains(predicate, strconv.FormatInt(generation, 10)) {
				t.Fatalf("expected a literal floor in %q", predicate)
			}
		}
	}
	for _, reserved := range []string{"und", "und-uncertain"} {
		if got := rankedNoteLanguageClause(reserved); got != noteLanguageClause("s", "$5::text", reserved) {
			t.Fatalf("reserved language %q changed predicate: %s", reserved, got)
		}
	}
}
