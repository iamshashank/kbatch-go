//go:build windows

package worker

import (
	"context"
	"os"
	"os/signal"
)

// RunWithSignals runs the engine until SIGINT; quiet signals are not available on Windows
// (call Engine.Quiet directly).
func (e *Engine) RunWithSignals(ctx context.Context) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	return e.Run(ctx)
}
