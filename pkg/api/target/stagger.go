// SPDX-License-Identifier: Apache-2.0

package target

import (
	"context"
	"time"
)

// waitSubscribeSlot blocks until at least Config.SubscribeStagger has passed
// since the previous Subscribe RPC opened on this target, then claims the
// slot. Callers queue on staggerMu, so N subscriptions started together go out
// SubscribeStagger apart, and so do their retries.
//
// Some gNMI servers reject concurrent Subscribe RPCs on one session: some Junos
// releases answer some of them with UNAUTHENTICATED. Spacing the RPC
// starts avoids that without reducing the number of subscriptions.
//
// It returns ctx.Err() if ctx is done before the slot is free. A zero or
// negative SubscribeStagger returns immediately.
func (t *Target) waitSubscribeSlot(ctx context.Context) error {
	stagger := t.Config.SubscribeStagger
	if stagger <= 0 {
		return nil
	}
	t.staggerMu.Lock()
	defer t.staggerMu.Unlock()
	if wait := time.Until(t.lastSubscribeAt.Add(stagger)); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	t.lastSubscribeAt = time.Now()
	return nil
}
