// Package kbatch provides a single-import Go SDK facade over client, worker, protocol, and telemetry.
package kbatch

import (
	"context"

	"github.com/iamshashank/kbatch-go/client"
	"github.com/iamshashank/kbatch-go/limiter"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/telemetry"
	"github.com/iamshashank/kbatch-go/worker"
)

const (
	FairNone               = protocol.FairNone
	FairTime               = protocol.FairTime
	FairThroughput         = protocol.FairThroughput
	RuntimeGo              = protocol.RuntimeGo
	RuntimeRuby            = protocol.RuntimeRuby
	UniqModeUntilExecuted  = protocol.UniqModeUntilExecuted
	UniqModeWhileExecuting = protocol.UniqModeWhileExecuting
)

type (
	Client        = client.Client
	ClientConfig  = client.Config
	Batch         = client.Batch
	BatchOptions  = client.BatchOptions
	CallbackSpec  = protocol.CallbackSpec
	CronOptions   = client.CronOptions
	CronEntry     = client.CronEntry
	JobInput      = client.JobInput
	JobOption     = client.JobOption
	EnqueueResult = client.EnqueueResult
	Mux           = worker.Mux
	WorkerEngine  = worker.Engine
	WorkerConfig  = worker.Config
	HandlerOption  = worker.HandlerOption
	Recorder       = telemetry.Recorder
	Limiter        = limiter.Limiter
	LimiterManager = limiter.Manager
)

var (
	NewClientFromEnv  = client.NewFromEnv
	NewClient         = client.New
	NewLimiter        = limiter.New
	NewLimiterFromURL = limiter.NewFromURL
	NewLimiterFromEnv = limiter.NewFromEnv
	NewMux            = worker.NewMux
	NewWorker        = worker.NewEngine
	Permanent        = worker.Permanent
	RetryAfter       = worker.RetryAfter

	WithJobID              = client.WithJobID
	WithRuntime            = client.WithRuntime
	WithQueue              = client.WithQueue
	WithPriority           = client.WithPriority
	WithFairness           = client.WithFairness
	WithTenant             = client.WithTenant
	WithMaxAttempts        = client.WithMaxAttempts
	WithUniq               = client.WithUniq
	WithUniqWhileExecuting = client.WithUniqWhileExecuting
	WithEncryptedArgs      = client.WithEncryptedArgs
	WithDelay              = client.WithDelay
	WithRunAt              = client.WithRunAt
	WithExpireAt           = client.WithExpireAt

	Queue              = worker.Queue
	Priority           = worker.Priority
	Fairness           = worker.Fairness
	MaxAttempts        = worker.MaxAttempts
	Timeout            = worker.Timeout
	Uniq               = worker.Uniq
	UniqWhileExecuting = worker.UniqWhileExecuting
	Encrypted          = worker.Encrypted
)

// Register registers a strongly-typed Go worker handler on mux.
func Register[T any](mux *Mux, jobType string, fn func(ctx context.Context, job *worker.Job[T]) error, opts ...HandlerOption) {
	worker.Register(mux, jobType, fn, opts...)
}
