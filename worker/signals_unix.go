//go:build !windows

package worker

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// RunWithSignals runs the engine with Sidekiq-style process signals:
//
//	SIGTSTP / SIGUSR1  quiet: stop fetching new jobs, keep running and renewing in-flight ones
//	SIGUSR2            resume fetching after a quiet
//	SIGTERM / SIGINT   shut down: drain according to Config.DrainTimeout, then return
//
// A rolling restart sends TSTP to the old pods as soon as the new ones start, waits until
// they report no busy slots, then sends TERM. With DrainTimeout < 0 TERM waits for every job.
func (e *Engine) RunWithSignals(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	ch := make(chan os.Signal, 4)
	signal.Notify(ch, syscall.SIGTSTP, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(ch)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-ch:
				if s == syscall.SIGUSR2 {
					e.Resume()
				} else {
					e.Quiet()
				}
			}
		}
	}()
	return e.Run(ctx)
}
