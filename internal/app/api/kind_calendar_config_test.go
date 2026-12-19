package appapi

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
)

func TestReserveCalendarConnection(t *testing.T) {
	const base = "postgres://test@localhost/test?"
	cases := []struct {
		name string
		dsn  string
		max  int32
		want int32
	}{
		{name: "explicit budget", dsn: base + "pool_max_conns=6", max: 10, want: 9},
		{name: "DSN budget", dsn: base + "pool_max_conns=6", want: 5},
		{name: "smallest usable", dsn: base + "pool_max_conns=4", want: 3},
		{name: "unfunded", dsn: base + "pool_max_conns=3"},
		{name: "foreground minimum", dsn: base + "pool_max_conns=4&pool_min_conns=4"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got, err := reserveCalendarConnection(config.DatabaseConfig{URL: tt.dsn, MaxConns: tt.max})
			if (err != nil) != (tt.want == 0) || err == nil && got.MaxConns != tt.want {
				t.Fatalf("remaining foreground budget = %d, err = %v, want %d", got.MaxConns, err, tt.want)
			}
		})
	}
}

func TestCalendarPoolRetainsServingConnectionPolicy(t *testing.T) {
	source, err := pgxpool.ParseConfig("postgres://api:fake@localhost/test?sslmode=require&pool_min_conns=2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := calendarPoolConfig(source.Copy(), "postgres://calendar:fake@other/test"); err == nil {
		t.Fatal("foreign database address was accepted")
	}
	got, err := calendarPoolConfig(source.Copy(), "postgres://calendar:fake@localhost/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if got.ConnConfig.User != "calendar" || got.ConnConfig.TLSConfig == nil ||
		got.MaxConns != 1 || got.MinConns != 0 || got.MinIdleConns != 0 {
		t.Fatal("calendar pool failed to inherit serving transport policy or apply its resource bound")
	}
}
