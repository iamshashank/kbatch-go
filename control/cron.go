package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/y-shashank/kbatch-go/protocol"
	"github.com/y-shashank/kbatch-go/runtimecfg"
	"github.com/y-shashank/kbatch-go/store"
	"github.com/y-shashank/kbatch-go/telemetry"
)

// CronSchedule represents a parsed 5-field cron expression (minute, hour, dom, month, dow).
type CronSchedule struct {
	min   uint64 // bits 0..59
	hour  uint64 // bits 0..23
	dom   uint64 // bits 1..31
	month uint64 // bits 1..12
	dow   uint64 // bits 0..6 (0 = Sunday)
}

// ParseCron parses standard 5-field cron expressions plus @hourly, @daily, @weekly, @monthly.
func ParseCron(expr string) (*CronSchedule, error) {
	s := strings.TrimSpace(expr)
	switch s {
	case "@hourly":
		s = "0 * * * *"
	case "@daily", "@midnight":
		s = "0 0 * * *"
	case "@weekly":
		s = "0 0 * * 0"
	case "@monthly":
		s = "0 0 1 * *"
	case "@every_minute":
		s = "* * * * *"
	}

	fields := strings.Fields(s)
	if len(fields) != 5 {
		return nil, fmt.Errorf("invalid cron %q: expected 5 fields", expr)
	}
	minB, err := parseCronField(fields[0], 0, 59)
	if err != nil {
		return nil, err
	}
	hourB, err := parseCronField(fields[1], 0, 23)
	if err != nil {
		return nil, err
	}
	domB, err := parseCronField(fields[2], 1, 31)
	if err != nil {
		return nil, err
	}
	monB, err := parseCronField(fields[3], 1, 12)
	if err != nil {
		return nil, err
	}
	dowB, err := parseCronField(fields[4], 0, 7)
	if err != nil {
		return nil, err
	}
	if (dowB & (1 << 7)) != 0 {
		dowB |= (1 << 0)
		dowB &^= (1 << 7)
	}
	return &CronSchedule{min: minB, hour: hourB, dom: domB, month: monB, dow: dowB}, nil
}

// NextAfter returns the earliest fire instant strictly after t (minute granularity).
func (cs *CronSchedule) NextAfter(t time.Time) (time.Time, error) {
	cur := t.Truncate(time.Minute).Add(time.Minute)
	limit := cur.Add(366 * 24 * time.Hour)
	for cur.Before(limit) {
		if (cs.month & (1 << uint(cur.Month()))) == 0 {
			cur = time.Date(cur.Year(), cur.Month()+1, 1, 0, 0, 0, 0, cur.Location())
			continue
		}
		if (cs.dom&(1<<uint(cur.Day()))) == 0 || (cs.dow&(1<<uint(cur.Weekday()))) == 0 {
			cur = time.Date(cur.Year(), cur.Month(), cur.Day()+1, 0, 0, 0, 0, cur.Location())
			continue
		}
		if (cs.hour & (1 << uint(cur.Hour()))) == 0 {
			cur = time.Date(cur.Year(), cur.Month(), cur.Day(), cur.Hour()+1, 0, 0, 0, cur.Location())
			continue
		}
		if (cs.min & (1 << uint(cur.Minute()))) == 0 {
			cur = cur.Add(time.Minute)
			continue
		}
		return cur, nil
	}
	return time.Time{}, fmt.Errorf("no cron match within 366 days")
}

func parseCronField(field string, minVal, maxVal int) (uint64, error) {
	var mask uint64
	for _, part := range strings.Split(field, ",") {
		part = strings.TrimSpace(part)
		step := 1
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			st, err := strconv.Atoi(part[idx+1:])
			if err != nil || st <= 0 {
				return 0, fmt.Errorf("invalid cron step in %q", field)
			}
			step = st
			part = part[:idx]
		}
		var lo, hi int
		if part == "*" {
			lo, hi = minVal, maxVal
		} else if idx := strings.IndexByte(part, '-'); idx >= 0 {
			var e1, e2 error
			lo, e1 = strconv.Atoi(part[:idx])
			hi, e2 = strconv.Atoi(part[idx+1:])
			if e1 != nil || e2 != nil || lo < minVal || hi > maxVal || lo > hi {
				return 0, fmt.Errorf("invalid cron range in %q", field)
			}
		} else {
			v, err := strconv.Atoi(part)
			if err != nil || v < minVal || v > maxVal {
				return 0, fmt.Errorf("invalid cron value in %q", field)
			}
			lo, hi = v, v
			if step > 1 {
				hi = maxVal
			}
		}
		for v := lo; v <= hi; v += step {
			mask |= (1 << uint(v))
		}
	}
	return mask, nil
}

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
