package client

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/store"
)

// CronEntry is a cron definition plus its runtime state (next/last fire time, last job id/error).
type CronEntry = store.CronEntry

// CronOptions defines a recurring schedule. Only Name, Cron and JobType are required.
type CronOptions struct {
	Name          string                 // unique schedule name (sanitized to [A-Za-z0-9_.-])
	Cron          string                 // 5-field cron or @every_minute, @hourly, @daily, @weekly, @monthly
	JobType       string                 // registered handler (Go "segment.export" or Ruby "Billing::ReconcileWorker")
	Timezone      string                 // IANA zone, default "UTC"
	Queue         string                 // optional queue override
	Runtime       string                 // optional "go" | "ruby" override
	TenantID      string                 // optional WFQ tenant
	Args          map[string]interface{} // static args passed to every fire
	MisfirePolicy string                 // "fire_once" (default) | "skip" | "backfill"
	Disabled      bool                   // create paused
	By            string                 // audit attribution (default "go_api")
}

// UpsertCron validates and stores a cluster-singleton recurring schedule. `kbatch-control` fires it
// with a per-minute Redis lock (exactly one pod enqueues per tick) and works for Go or Ruby handlers.
func (c *Client) UpsertCron(ctx context.Context, o CronOptions) error {
	name := protocol.SanitizeName(o.Name)
	if name == "" {
		return fmt.Errorf("kbatch: cron name must not be empty")
	}
	if strings.TrimSpace(o.JobType) == "" {
		return fmt.Errorf("kbatch: cron job_type must not be empty")
	}
	if _, err := protocol.ParseCron(o.Cron); err != nil {
		return err
	}
	tz := o.Timezone
	if tz == "" {
		tz = "UTC"
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return fmt.Errorf("kbatch: invalid timezone %q: %w", tz, err)
	}
	policy := o.MisfirePolicy
	if policy == "" {
		policy = "fire_once"
	}
	switch policy {
	case "fire_once", "skip", "backfill":
	default:
		return fmt.Errorf("kbatch: misfire_policy must be fire_once, skip or backfill (got %q)", policy)
	}
	switch o.Runtime {
	case "", protocol.RuntimeGo, protocol.RuntimeRuby:
	default:
		return fmt.Errorf("kbatch: runtime must be %q, %q or empty", protocol.RuntimeGo, protocol.RuntimeRuby)
	}
	spec := protocol.CronSpec{
		Name:          name,
		CronExpr:      strings.TrimSpace(o.Cron),
		Timezone:      tz,
		JobType:       strings.TrimSpace(o.JobType),
		Queue:         protocol.SanitizeName(o.Queue),
		Runtime:       o.Runtime,
		TenantID:      strings.TrimSpace(o.TenantID),
		Args:          o.Args,
		MisfirePolicy: policy,
		Enabled:       !o.Disabled,
	}
	return c.store.UpsertCron(ctx, spec, o.By)
}

// EnableCron resumes a paused schedule. Returns false if it does not exist.
func (c *Client) EnableCron(ctx context.Context, name string) (bool, error) {
	return c.store.SetCronEnabled(ctx, protocol.SanitizeName(name), true, "")
}

// DisableCron pauses a schedule without deleting it. Returns false if it does not exist.
func (c *Client) DisableCron(ctx context.Context, name string) (bool, error) {
	return c.store.SetCronEnabled(ctx, protocol.SanitizeName(name), false, "")
}

// DeleteCron removes a schedule and its runtime state. Returns false if it did not exist.
func (c *Client) DeleteCron(ctx context.Context, name string) (bool, error) {
	return c.store.DeleteCron(ctx, protocol.SanitizeName(name), "")
}

// ListCrons returns all schedules (sorted by name) with next/last fire state.
func (c *Client) ListCrons(ctx context.Context) ([]CronEntry, error) {
	return c.store.ListCrons(ctx)
}
