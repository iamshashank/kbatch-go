package protocol

import (
	"fmt"
	"strconv"
	"strings"
	"time"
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
