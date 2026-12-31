package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	apptrustworker "github.com/nostrmash/nostrmash/internal/app/trustworker"
	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/store/trust"
)

var (
	buildVersion = ""
	buildCommit  = "unknown"
	buildTime    = "unknown"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log := logging.New("trust_worker")
	slog.SetDefault(log)

	var err error
	switch {
	case len(os.Args) == 1:
		err = apptrustworker.Run(ctx, log, apptrustworker.BuildInfo{
			Version: buildVersion,
			Commit:  buildCommit,
			Time:    buildTime,
		})
	case len(os.Args) == 2 && os.Args[1] == "qualification-shadow-once":
		err = apptrustworker.RunQualifiedAudienceShadow(ctx, log, os.Stdin)
	case len(os.Args) == 2 && os.Args[1] == "qualification-publish-once":
		err = apptrustworker.RunPublicQualification(ctx, log, os.Stdin)
	case len(os.Args) == 3 && (os.Args[1] == "qualification-repair-once" || os.Args[1] == "qualification-repair-expired-once" || os.Args[1] == "qualification-repair-draining-once" || os.Args[1] == "qualification-repair-draining-over-once" || os.Args[1] == "qualification-repair-building-once"):
		var gen int64
		gen, err = strconv.ParseInt(os.Args[2], 10, 64)
		if err == nil {
			mode := trust.QualificationRepairFresh
			switch os.Args[1] {
			case "qualification-repair-expired-once":
				mode = trust.QualificationRepairExpired
			case "qualification-repair-draining-once":
				mode = trust.QualificationRepairDraining
			case "qualification-repair-draining-over-once":
				mode = trust.QualificationRepairDrainingOver
			case "qualification-repair-building-once":
				mode = trust.QualificationRepairBuilding
			}
			err = apptrustworker.RunPublicRepair(ctx, log, os.Stdin, gen, mode)
		}
	default:
		err = fmt.Errorf("usage: trust_worker [qualification-shadow-once|qualification-publish-once|qualification-repair-once GENERATION|qualification-repair-expired-once GENERATION|qualification-repair-draining-once GENERATION|qualification-repair-draining-over-once GENERATION|qualification-repair-building-once GENERATION]")
	}
	if err != nil {
		log.Error("trust_worker_run", "error", err)
		os.Exit(1)
	}
}
