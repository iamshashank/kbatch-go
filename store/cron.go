package store

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/iamshashank/kbatch-go/protocol"
)

func cronAuditJSON(op string, params map[string]string, by string, nowMS int64) string {
	if by == "" {
		by = "go_api"
	}
	if len(by) > 200 {
		by = by[:200]
	}
	b, _ := json.Marshal(map[string]interface{}{
		"op":           op,
		"params":       params,
		"by":           by,
		"requested_ms": nowMS,
		"result":       map[string]bool{"ok": true},
	})
	return string(b)
}

func cronKeys() []string {
	return []string{protocol.KeyCfgCron, protocol.KeyViewCronState, protocol.KeyAuditLog}
}

// UpsertCron atomically writes a cron definition via mutate_config.lua (same state machine as
// KBatch.upsert_cron in Ruby), resets next_run_ms so edits apply on the next control tick, appends an
// audit entry, and publishes a config-changed invalidation.
func (s *Store) UpsertCron(ctx context.Context, sp protocol.CronSpec, by string) error {
	start := time.Now()
	defer s.observeLua("mutate_config", start)

	now := time.Now().UnixMilli()
	sp.UpdatedAtMS = now
	raw, err := json.Marshal(sp)
	if err != nil {
		return err
	}
	audit := cronAuditJSON("cron_upsert", map[string]string{"name": sp.Name, "cron": sp.CronExpr}, by, now)
	return mutateConfigScript.Run(ctx, s.RDB, cronKeys(),
		"cron_upsert", sp.Name, string(raw), now, protocol.ChannelConfigChanged, audit,
	).Err()
}

// SetCronEnabled flips a cron's enabled flag. Returns false when the cron does not exist.
func (s *Store) SetCronEnabled(ctx context.Context, name string, enabled bool, by string) (bool, error) {
	start := time.Now()
	defer s.observeLua("mutate_config", start)

	now := time.Now().UnixMilli()
	flag, op := "0", "cron_disable"
	if enabled {
		flag, op = "1", "cron_enable"
	}
	audit := cronAuditJSON(op, map[string]string{"name": name}, by, now)
	err := mutateConfigScript.Run(ctx, s.RDB, cronKeys(),
		"cron_toggle", name, flag, now, protocol.ChannelConfigChanged, audit,
	).Err()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	return err == nil, err
}

// DeleteCron removes a cron definition and its runtime state. Returns false when it did not exist.
func (s *Store) DeleteCron(ctx context.Context, name, by string) (bool, error) {
	start := time.Now()
	defer s.observeLua("mutate_config", start)

	now := time.Now().UnixMilli()
	audit := cronAuditJSON("cron_delete", map[string]string{"name": name}, by, now)
	n, err := mutateConfigScript.Run(ctx, s.RDB, cronKeys(),
		"cron_delete", name, protocol.ChannelConfigChanged, audit,
	).Int64()
	return n > 0, err
}

// CronEntry is a cron definition joined with its runtime state (next/last fire).
type CronEntry struct {
	protocol.CronSpec
	State protocol.CronState
}

// ListCrons returns every cron definition (sorted by name) joined with its control-plane state.
func (s *Store) ListCrons(ctx context.Context) ([]CronEntry, error) {
	specs, err := s.RDB.HGetAll(ctx, protocol.KeyCfgCron).Result()
	if err != nil {
		return nil, err
	}
	states, _ := s.RDB.HGetAll(ctx, protocol.KeyViewCronState).Result()
	out := make([]CronEntry, 0, len(specs))
	for name, raw := range specs {
		var e CronEntry
		if json.Unmarshal([]byte(raw), &e.CronSpec) != nil {
			continue
		}
		if e.Name == "" {
			e.Name = name
		}
		if st, ok := states[name]; ok {
			_ = json.Unmarshal([]byte(st), &e.State)
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}
