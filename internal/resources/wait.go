package resources

import (
	"context"
	"fmt"
	"time"
)

// pollUntil calls check every interval until it reports done, returns an
// error, the timeout elapses, or ctx is cancelled. It covers the few waits
// the modular SDK has no generated waiter for (e.g. a warehouse that is
// already STOPPING when delete runs).
func pollUntil(ctx context.Context, timeout, interval time.Duration, check func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		done, err := check(ctx)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out after %s: %w", timeout, ctx.Err())
		case <-ticker.C:
		}
	}
}

// settingReadBackTimeout and settingReadBackInterval bound how long a Set
// waits for a read to reflect the value it just wrote. The settings and
// workspace-conf APIs can answer a read with the previous value for a moment
// after a write, which would make Set report a stale after-state.
var (
	settingReadBackTimeout  = 15 * time.Second
	settingReadBackInterval = time.Second
)

// readBackUntil calls get until matches reports that the read reflects the
// write, then returns that state. A read that never catches up is not an
// error: the write itself succeeded, so the last state read is returned as
// is once the timeout has passed.
func readBackUntil[T any](ctx context.Context, get func(context.Context) (T, error), matches func(T) bool) (T, error) {
	deadline := time.Now().Add(settingReadBackTimeout)
	for {
		state, err := get(ctx)
		if err != nil || matches(state) || !time.Now().Before(deadline) {
			return state, err
		}
		select {
		case <-ctx.Done():
			return state, nil
		case <-time.After(settingReadBackInterval):
		}
	}
}
