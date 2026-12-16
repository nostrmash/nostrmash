package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const socketPath = "/run/nostrmash/profile-admission/profile.sock"

var raw = []byte("{\"kind\":0,\"tags\":[[\"example\",\"repeat\"],[\"example\",\"repeat\"]]}")

func main() {
	if len(os.Args) != 2 {
		log.Fatal("use serve or request")
	}
	switch os.Args[1] {
	case "serve":
		logIfError(serve())
	case "request":
		logIfError(request())
	default:
		log.Fatal("use serve or request")
	}
}

func logIfError(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func serve() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	listener, release, err := hydration.ListenForProfileAdmission(socketPath)
	if err != nil {
		return err
	}
	defer release()
	return hydration.ServeProfileAdmission(ctx, listener, func(_ context.Context, obs hydration.ProfileObservation) error {
		if obs.Pubkey != "mount-fixture" || obs.EventID != "signed-event-fixture" ||
			obs.Receipt.RelayURL != "wss://fixture.invalid" || !bytes.Equal(obs.Receipt.RawJSON, raw) {
			return fmt.Errorf("socket role probe changed the fixture")
		}
		return nil
	})
}

func request() error {
	client, err := hydration.NewProfileAdmissionClient(socketPath)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	now := time.Now()
	return client.PersistFallbackProfile(ctx, readmodel.ObservedProfile{
		Profile: readmodel.Profile{Pubkey: "mount-fixture", MetadataEventID: "signed-event-fixture", MetadataCreatedAt: now.Unix()},
		RelayObservations: []readmodel.RelayEventObservation{
			{RawJSON: raw, RelayURL: "wss://fixture.invalid", ObservedAt: now},
		},
	})
}
