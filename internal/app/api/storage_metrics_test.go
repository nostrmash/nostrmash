package appapi

import (
	"context"
	"testing"
	"time"
)

func TestRunNowAndEveryDoesNotWaitForTheFirstTick(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan struct{}, 4)
	done := make(chan struct{})
	go func() {
		runNowAndEvery(ctx, time.Hour, func() { ran <- struct{}{} })
		close(done)
	}()
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("first run waited for the interval")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not stop when the context was cancelled")
	}
	if extra := len(ran); extra != 0 {
		t.Fatalf("ran %d more times before the first tick", extra)
	}
}

func TestRunNowAndEveryRepeatsOnTheInterval(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan struct{}, 16)
	go runNowAndEvery(ctx, 5*time.Millisecond, func() { ran <- struct{}{} })
	for i := range 3 {
		select {
		case <-ran:
		case <-time.After(5 * time.Second):
			t.Fatalf("run %d did not happen", i+1)
		}
	}
}
