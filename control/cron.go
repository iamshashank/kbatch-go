package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// CronSchedule is the parsed 5-field cron expression (implemented in protocol so the client can validate).
type CronSchedule = protocol.CronSchedule

// ParseCron parses standard 5-field cron expressions plus @hourly, @daily, @weekly, @monthly, @every_minute.
func ParseCron(expr string) (*CronSchedule, error) { return protocol.ParseCron(expr) }

// RunCronTick evaluates kb:cfg:cron against kb:view:cron_state and atomically fires due schedules
// using Redis SET NX EX 7d + outbox staging (zero MySQL required).
func RunCronTick(ctx context.Context, st *store.Store, watcher *runtimecfg.Watcher, rec *telemetry.Recorder, now time.Time) error {
	rawSpecs, err := st.RDB.HGetAll(ctx, protocol.KeyCfgCron).Result()
	if err != nil || len(rawSpecs) == 0 {
		return err
	}
	rawStates, _ := st.RDB.HGetAll(ctx, protocol.KeyViewCronState).Result()

	for name, specJSON := range rawSpecs {
		var sp protocol.CronSpec
		if json.Unmarshal([]byte(specJSON), &sp) != nil {
			continue
		}
		if sp.Name == "" {
			sp.Name = name
		}
		if !sp.Enabled {
			continue
		}

		loc := time.UTC
		if sp.Timezone != "" {
			if l, lerr := time.LoadLocation(sp.Timezone); lerr == nil {
				loc = l
			} else {
				writeCronError(ctx, st, sp.Name, "invalid timezone: "+lerr.Error(), now)
				continue
			}
		}

		sched, perr := ParseCron(sp.CronExpr)
		if perr != nil {
			writeCronError(ctx, st, sp.Name, perr.Error(), now)
			continue
		}

		var curState protocol.CronState
		if sraw, ok := rawStates[sp.Name]; ok {
			_ = json.Unmarshal([]byte(sraw), &curState)
		}

		nowInLoc := now.In(loc)
		nowMS := now.UnixMilli()

		// Initialize NextRunMS on newly created schedule without firing retroactively.
		if curState.NextRunMS <= 0 {
			nxt, nerr := sched.NextAfter(nowInLoc)
			if nerr != nil {
				writeCronError(ctx, st, sp.Name, nerr.Error(), now)
				continue
			}
			initState := protocol.CronState{
				Name:        sp.Name,
				NextRunMS:   nxt.UnixMilli(),
				UpdatedAtMS: nowMS,
			}
			if b, merr := json.Marshal(initState); merr == nil {
				_ = st.RDB.HSet(ctx, protocol.KeyViewCronState, sp.Name, string(b)).Err()
			}
			continue
		}

		if curState.NextRunMS > nowMS {
			continue
		}

		// Determine fire instants based on misfire_policy: "fire_once" (default), "skip", or "backfill" (max 100).
		var fires []time.Time
		dueTime := time.UnixMilli(curState.NextRunMS).In(loc)
		policy := sp.MisfirePolicy
		if policy == "" {
			policy = "fire_once"
		}

		switch policy {
		case "skip":
			if nowInLoc.Sub(dueTime) <= 60*time.Second {
				fires = append(fires, dueTime)
			}
		case "backfill":
			cur := dueTime
			for !cur.After(nowInLoc) && len(fires) < 100 {
				fires = append(fires, cur)
				nxt, nerr := sched.NextAfter(cur)
				if nerr != nil {
					break
				}
				cur = nxt
			}
		default: // "fire_once"
			fires = append(fires, dueTime)
		}

		nxt, nerr := sched.NextAfter(nowInLoc)
		if nerr != nil {
			writeCronError(ctx, st, sp.Name, nerr.Error(), now)
			continue
		}

		if len(fires) == 0 {
			stObj := protocol.CronState{
				Name:        sp.Name,
				NextRunMS:   nxt.UnixMilli(),
				LastFireMS:  curState.LastFireMS,
				LastJobID:   curState.LastJobID,
				UpdatedAtMS: nowMS,
			}
			if b, merr := json.Marshal(stObj); merr == nil {
				_ = st.RDB.HSet(ctx, protocol.KeyViewCronState, sp.Name, string(b)).Err()
			}
			continue
		}

		for _, fireAt := range fires {
			env := buildCronEnvelope(sp, fireAt, watcher)
			newState := protocol.CronState{
				Name:        sp.Name,
				NextRunMS:   nxt.UnixMilli(),
				LastFireMS:  fireAt.UnixMilli(),
				LastJobID:   env.ID,
				UpdatedAtMS: nowMS,
			}
			fired, ferr := st.FireCronInstant(ctx, sp.Name, fireAt.Unix(), newState, env)
			if ferr == nil && fired && rec != nil {
				rec.IncCounter(telemetry.MetricCronFired, 1, map[string]string{"schedule": sp.Name})
			}
		}
	}
	return nil
}

func buildCronEnvelope(sp protocol.CronSpec, fireAt time.Time, watcher *runtimecfg.Watcher) *protocol.Envelope {
	hSpec, hasH := watcher.Handler(sp.JobType)
	rt := sp.Runtime
	if rt == "" {
		if hasH && hSpec.Runtime != "" {
			rt = hSpec.Runtime
		} else if strings.Contains(sp.JobType, "::") {
			rt = protocol.RuntimeRuby
		} else {
			rt = protocol.RuntimeGo
		}
	}
	q := sp.Queue
	if q == "" {
		if hasH && hSpec.Queue != "" {
			q = hSpec.Queue
		} else {
			q = protocol.DefaultQueue
		}
	}
	prio := protocol.DefaultPriority
	if hasH && hSpec.Priority > 0 {
		prio = hSpec.Priority
	}
	maxAtt := 5
	if hasH && hSpec.MaxAttempts > 0 {
		maxAtt = hSpec.MaxAttempts
	}
	args := make(map[string]interface{}, len(sp.Args)+1)
	for k, v := range sp.Args {
		args[k] = v
	}
	return &protocol.Envelope{
		Version:     protocol.WireVersion,
		ID:          fmt.Sprintf("cron:%s:%d", sp.Name, fireAt.UTC().Unix()), // deterministic ID!
		JobType:     sp.JobType,
		Runtime:     rt,
		Queue:       protocol.SanitizeName(q),
		Priority:    prio,
		Fairness:    hSpec.Fairness,
		TenantID:    sp.TenantID,
		Args:        args,
		MaxAttempts: maxAtt,
		EnqueuedMS:  time.Now().UnixMilli(),
	}
}

func writeCronError(ctx context.Context, st *store.Store, name, errMsg string, now time.Time) {
	b, _ := json.Marshal(protocol.CronState{
		Name:        name,
		LastError:   errMsg,
		UpdatedAtMS: now.UnixMilli(),
	})
	_ = st.RDB.HSet(ctx, protocol.KeyViewCronState, name, string(b)).Err()
}
