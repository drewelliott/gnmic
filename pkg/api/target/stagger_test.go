package target

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/openconfig/gnmi/proto/gnmi"
	"github.com/openconfig/gnmic/pkg/api/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWaitSubscribeSlotDisabled(t *testing.T) {
	tg := NewTarget(&types.TargetConfig{Name: "t1"})
	start := time.Now()
	for range 10 {
		if err := tg.waitSubscribeSlot(context.Background()); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("zero stagger waited %s", elapsed)
	}
}

func TestWaitSubscribeSlotCanceled(t *testing.T) {
	tg := NewTarget(&types.TargetConfig{Name: "t1", SubscribeStagger: time.Hour})
	if err := tg.waitSubscribeSlot(context.Background()); err != nil {
		t.Fatalf("first slot: unexpected error: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := tg.waitSubscribeSlot(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("canceled wait took %s", elapsed)
	}
}

// TestSubscribeStaggerSpacesRPCsAndRetries reproduces a Junos failure
// pattern: several subscriptions start together and the server rejects the
// first attempts with UNAUTHENTICATED. Every Subscribe RPC the server sees,
// first attempts and retries alike, must be at least SubscribeStagger apart.
func TestSubscribeStaggerSpacesRPCsAndRetries(t *testing.T) {
	const (
		subs    = 4
		stagger = 60 * time.Millisecond
		// bufconn and scheduler jitter between the client claiming a slot
		// and the server handler running
		tolerance = 15 * time.Millisecond
	)
	var (
		mu       sync.Mutex
		arrivals []time.Time
	)
	srv := &fakeGNMIServer{handler: func(n int32, stream gnmi.GNMI_SubscribeServer) error {
		mu.Lock()
		arrivals = append(arrivals, time.Now())
		mu.Unlock()
		if n <= subs {
			return status.Error(codes.Unauthenticated, "concurrent subscribe")
		}
		return updateAndHold(n, stream)
	}}
	tg, _ := newBufconnTarget(t, srv)
	tg.Config.SubscribeStagger = stagger

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Subscribe reports to unbuffered channels; drain them.
	rspCh, errCh := tg.ReadSubscriptions()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-rspCh:
			case <-errCh:
			}
		}
	}()

	for i := range subs {
		go tg.Subscribe(ctx, subscribeRequest(gnmi.SubscriptionList_STREAM), fmt.Sprintf("sub%d", i))
	}

	deadline := time.Now().Add(testWait)
	for srv.calls.Load() < 2*subs {
		if time.Now().After(deadline) {
			t.Fatalf("server saw %d Subscribe RPCs, want %d", srv.calls.Load(), 2*subs)
		}
		time.Sleep(5 * time.Millisecond)
	}

	mu.Lock()
	got := slices.Clone(arrivals)
	mu.Unlock()
	slices.SortFunc(got, func(a, b time.Time) int { return a.Compare(b) })
	for i := 1; i < len(got); i++ {
		if gap := got[i].Sub(got[i-1]); gap < stagger-tolerance {
			t.Errorf("RPC %d arrived %s after RPC %d, want at least %s", i+1, gap, i, stagger)
		}
	}
}
