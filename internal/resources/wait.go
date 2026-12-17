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
