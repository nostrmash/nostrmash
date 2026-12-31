package apptrustworker

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/trust"
)

const shadowHeartbeatTimeout = 10 * time.Second

// RunQualifiedAudienceShadow is the operator entry point. The caller must
// stream fresh pressure observations on stdin for the entire invocation.
func RunQualifiedAudienceShadow(ctx context.Context, log *slog.Logger, pressure io.Reader) error {
	return runQualification(ctx, log, pressure, false, 0, "")
}

// RunPublicQualification advances a single supervised slice. The usual worker
// startup and the one-shot shadow never opt in to public publication.
func RunPublicQualification(ctx context.Context, log *slog.Logger, pressure io.Reader) error {
	return runQualification(ctx, log, pressure, true, 0, "")
}

// RunPublicRepair requires the same pressure and lifecycle checks as publication.
func RunPublicRepair(ctx context.Context, log *slog.Logger, pressure io.Reader, generation int64, mode trust.QualificationRepairMode) error {
	if generation <= 0 {
		return fmt.Errorf("invalid generation")
	}
	return runQualification(ctx, log, pressure, true, generation, mode)
}

func runQualification(ctx context.Context, log *slog.Logger, pressure io.Reader, publish bool, repair int64, mode trust.QualificationRepairMode) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	ready := make(chan struct{})
	go superviseQualificationPressure(ctx, cancel, pressure, ready)
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-ready:
	}

	cfg, err := config.LoadTrustWorker()
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if cfg.Shared.TrustPolicy.MaxHops < 3 {
		return fmt.Errorf("qualification shadow requires at least three genuine hops")
	}
	connect, done := context.WithTimeout(ctx, 5*time.Second)
	pool, err := store.OpenPool(connect, cfg.Shared.Database.URL, 1, "nostrmash-qualification-shadow")
	done()
	if err != nil {
		return fmt.Errorf("connect qualification shadow: %w", err)
	}
	defer pool.Close()
	started := time.Now()
	if publish {
		if cfg.Shared.LifecyclePin == "" || cfg.Shared.LifecyclePin != cfg.Shared.Lifecycle.Digest || cfg.Shared.Lifecycle.Generation == 0 {
			return fmt.Errorf("public qualification requires the configured lifecycle pin")
		}
		if _, err := store.EnsureServingSchemaReady(ctx, pool, "qualification", false, cfg.Shared.Lifecycle, cfg.Shared.LifecyclePin); err != nil {
			return err
		}
		if repair > 0 {
			p, err := trust.New(pool).RepairPublicQualification(ctx, cfg.Shared.LifecyclePin, repair, mode)
			if err != nil {
				return err
			}
			log.Info("qualified_audience_repair", "generation", p.Generation, "phase", p.Phase, "dirty_before", p.DirtyBefore, "reconciled", p.Reconciled)
			return context.Cause(ctx)
		}
		p, err := trust.New(pool).AdvancePublicQualification(ctx, cfg.Shared.LifecyclePin)
		if err != nil {
			return err
		}
		log.Info("qualified_audience_publication", "phase", p.Phase, "generation", p.Generation,
			"elapsed_ms", time.Since(started).Milliseconds(), "reconciled", p.Reconciled, "voters", p.Voters, "targets", p.Targets, "dirty_before", p.DirtyBefore)
		return context.Cause(ctx)
	}
	_, err = trust.New(pool).RunQualifiedAudienceShadow(ctx, func(p trust.QualifiedAudienceProgress) error {
		log.Info("qualified_audience_shadow_advanced", "phase", p.Phase, "generation", p.Generation,
			"elapsed_ms", time.Since(started).Milliseconds(), "electorate_ms", p.Electorate.Milliseconds(),
			"aggregation_ms", p.Aggregation.Milliseconds(), "repair_ms", p.Repair.Milliseconds(),
			"reconciled", p.Reconciled, "voters", p.Voters, "targets", p.Targets, "dirty_before", p.DirtyBefore)
		return context.Cause(ctx)
	})
	if err != nil {
		return err
	}
	log.Info("qualified_audience_shadow_withheld")
	return nil
}

func superviseQualificationPressure(ctx context.Context, cancel context.CancelCauseFunc, input io.Reader, ready chan<- struct{}) {
	pulses := make(chan int64)
	go func() {
		defer close(pulses)
		s := bufio.NewScanner(input)
		s.Buffer(make([]byte, 32), 32)
		for s.Scan() {
			select {
			case pulses <- qualificationPressureTimestamp(s.Text()):
			case <-ctx.Done():
				return
			}
		}
	}()
	timer := time.NewTimer(shadowHeartbeatTimeout)
	defer timer.Stop()
	var previous int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			cancel(fmt.Errorf("qualification shadow pressure heartbeat expired"))
			return
		case observed := <-pulses:
			age := time.Since(time.UnixMilli(observed))
			if observed <= previous || age < 0 || age > shadowHeartbeatTimeout {
				cancel(fmt.Errorf("qualification shadow pressure stopped or unavailable"))
				return
			}
			if previous == 0 {
				close(ready)
			}
			previous = observed
			timer.Reset(shadowHeartbeatTimeout - age)
		}
	}
}

func qualificationPressureTimestamp(line string) int64 {
	value, ok := strings.CutPrefix(line, "ready ")
	if !ok {
		return 0
	}
	stamp, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0
	}
	return stamp
}
