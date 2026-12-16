package canonicalcodec_test

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func compareDiskColdHydration(t *testing.T, ctx context.Context, pool *pgxpool.Pool, cohorts [][]agedEvent) {
	t.Helper()
	container := os.Getenv("CANONICAL_COLD_POSTGRES_CONTAINER")
	if container == "" {
		t.Log("disk-cold reads require the dedicated hosted PostgreSQL service")
		return
	}
	if os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" ||
		pool.Config().ConnConfig.Host != "localhost" ||
		!regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(container) {
		t.Fatal("disk-cold reads are limited to the dedicated ephemeral hosted service")
	}
	defer func() {
		recovery, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if output, err := exec.CommandContext(recovery, "docker", "start", container).CombinedOutput(); err != nil {
			t.Errorf("restore hosted PostgreSQL after the cold probe: %v: %s", err, output)
		}
	}()

	layouts := [...]hydrationLayout{hydrationOriginal, hydrationChecked, hydrationText}
	var timings [len(layouts)][2][]time.Duration
	for trial := range 3 {
		for offset := range layouts {
			i := (trial + offset) % len(layouts)
			layout := layouts[i]
			ids := make([]string, 32)
			for j := range ids {
				active := cohorts[len(cohorts)-1-j%4]
				ids[j] = active[(trial*47+j*11)%len(active)].event.ID
			}
			for step := range timings[i] {
				mode := (trial + step) % len(timings[i])
				restartColdDatabase(t, ctx, pool, container)
				started := time.Now()
				if mode == 0 {
					raw, err := hydratePoint(ctx, pool, ids[0], layout, pgx.QueryExecModeExec)
					if err != nil || len(raw) == 0 {
						t.Fatalf("disk-cold %s point read failed: %v", layoutNames[layout], err)
					}
				} else {
					got, err := hydrateBatch(ctx, pool, ids, layout)
					if err != nil || !slices.Equal(got, ids) {
						t.Fatalf("disk-cold %s batch read failed: %v", layoutNames[layout], err)
					}
				}
				timings[i][mode] = append(timings[i][mode], time.Since(started))
			}
		}
	}
	for i, layout := range layouts {
		t.Logf("%s disk-cold point=%v batch=32 %v (three independent restarts per case)",
			layoutNames[layout], timings[i][0], timings[i][1])
	}
}

func restartColdDatabase(t *testing.T, ctx context.Context, pool *pgxpool.Pool, container string) {
	t.Helper()
	pool.Reset()
	for _, command := range []*exec.Cmd{
		exec.CommandContext(ctx, "docker", "stop", "-t", "5", container),
		exec.CommandContext(ctx, "sudo", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"),
		exec.CommandContext(ctx, "docker", "start", container),
	} {
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("prepare hosted disk-cold PostgreSQL: %v: %s", err, output)
		}
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for err := pool.Ping(startup); err != nil; err = pool.Ping(startup) {
		if startup.Err() != nil {
			t.Fatalf("hosted PostgreSQL recovery: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
