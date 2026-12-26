package meili

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestProfileDocumentNIP05VerificationMatchesCurrentIdentifier(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "NIP-05 indexed identifier"), "search_identifier")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES ('winner','author',1,0,'','','{}');
		INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,derivation_version,name,nip05)
			VALUES ('author','winner',1,1,'Author','new@fixture.invalid');
		INSERT INTO nip05_verifications(pubkey,nip05,domain,status)
			VALUES ('author','old@fixture.invalid','fixture.invalid','verified');`); err != nil {
		t.Fatal(err)
	}
	check := func(want int) {
		t.Helper()
		docs, err := loadProfileDocumentsByPubkeys(ctx, pool, []string{"author"})
		if err != nil || len(docs) != 1 || docs[0].NIP05Verified != want {
			t.Fatalf("profile documents=%+v, err=%v; want one document with nip05_verified=%d", docs, err, want)
		}
	}
	check(0)
	if _, err := pool.Exec(ctx, "UPDATE nip05_verifications SET nip05='new@fixture.invalid'"); err != nil {
		t.Fatal(err)
	}
	check(1)
}
