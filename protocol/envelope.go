package protocol

import (
	"encoding/json"
	"time"
)

// Envelope is the wire-identical JSON job message exchanged across Go and Ruby.
type Envelope struct {
	Version     int                    `json:"v"`
	ID          string                 `json:"id"`
	JobType     string                 `json:"type"`
	Runtime     string                 `json:"rt"`                // "go" | "ruby"
	Queue       string                 `json:"q"`                 // logical queue name, e.g. "default"
	Priority    int                    `json:"prio"`              // 0..999 (lower = higher priority)
	Fairness    string                 `json:"fair,omitempty"`    // "" | "time" | "throughput"
	TenantID    string                 `json:"tnt,omitempty"`     // tenant identifier for WFQ & Tenant Guard
	Args        map[string]interface{} `json:"args,omitempty"`    // JSON object arguments
	BatchID     string                 `json:"bid,omitempty"`     // parent batch ID
	BatchSeq    int64                  `json:"bseq,omitempty"`    // 1-based sequence within batch
	Attempt     int                    `json:"att"`               // 0 on first run, incremented on retry
	MaxAttempts int                    `json:"max_att"`           // total retries allowed after initial attempt
	UniqFP      string                 `json:"ufp,omitempty"`     // 32-char hex digest of 16B binary kb:uniq: suffix
	UniqMode    string                 `json:"um,omitempty"`      // "" ("until_executed") | "while_executing"
	UniqTTLSec  int64                  `json:"uttl,omitempty"`    // lock TTL sec for while_executing
	RunAtMS     int64                  `json:"run_at,omitempty"`  // epoch ms for delayed / retry execution
	HopAtMS     int64                  `json:"hop_at,omitempty"`  // epoch ms for current cascading Kafka delay tier hop
	ExpireAtMS  int64                  `json:"exp_at,omitempty"`  // epoch ms deadline (valid_till)
	EnqueuedMS  int64                  `json:"enq_at"`            // epoch ms when first enqueued
	TraceParent string                 `json:"tp,omitempty"`      // W3C traceparent (00-traceid-spanid-flags)
	TraceState  string                 `json:"ts,omitempty"`      // W3C tracestate
	LastError   string                 `json:"err,omitempty"`     // last failure message
	LastErrCls  string                 `json:"err_cls,omitempty"` // last failure error type/class
	Resched     int                    `json:"rs,omitempty"`      // times rescheduled by a rate limiter (does not consume attempts)
}

// MarshalJSONBytes encodes Envelope as compact UTF-8 JSON.
func (e *Envelope) MarshalJSONBytes() ([]byte, error) {
	if e.Version == 0 {
		e.Version = WireVersion
	}
	if e.Queue == "" {
		e.Queue = DefaultQueue
	}
	if e.EnqueuedMS == 0 {
		e.EnqueuedMS = time.Now().UnixMilli()
	}
	return json.Marshal(e)
}

// UnmarshalEnvelope decodes either raw UTF-8 JSON or gzip-compressed bytes into an Envelope.
func UnmarshalEnvelope(b []byte) (*Envelope, error) {
	raw, err := MaybeGunzip(b)
	if err != nil {
		return nil, err
	}
	var env Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, err
	}
	return &env, nil
}

// HandlerSpec is stored in Redis HASH kb:cfg:handlers (<job_type> -> JSON).
// Auto-registered by Go and Ruby workers at boot so clients route with zero YAML files.
type HandlerSpec struct {
	JobType     string `json:"job_type"`
	Runtime     string `json:"runtime"`               // "go" | "ruby"
	Queue       string `json:"queue"`                 // default "default"
	Priority    int    `json:"priority"`              // default 50
	Fairness    string `json:"fairness,omitempty"`    // "" | "time" | "throughput"
	MaxAttempts int    `json:"max_attempts"`          // default 5
	Uniq        bool   `json:"uniq,omitempty"`        // default false
	UniqMode    string `json:"uniq_mode,omitempty"`   // "" ("until_executed") | "while_executing"
	UniqTTLMS   int64  `json:"uniq_ttl_ms,omitempty"` // default 24h
	Encrypt     bool   `json:"encrypt,omitempty"`     // encrypt args at rest (AES-256-GCM, see argcrypt)
	TimeoutMS   int64  `json:"timeout_ms,omitempty"`  // default 180s
	UpdatedAtMS int64  `json:"updated_at_ms"`
}

// QueueConfig is stored in Redis HASH kb:cfg:queues (<queue> -> JSON).
type QueueConfig struct {
	Queue       string `json:"queue"`
	Paused      bool   `json:"paused,omitempty"`
	WindowMax   int    `json:"window_max,omitempty"`   // max items buffered in Redis ready list (default 5000)
	Prefetch    int    `json:"prefetch,omitempty"`     // checkout multiplier per free worker slot (default 1)
	MaxAttempts int    `json:"max_attempts,omitempty"` // queue-level fallback
	TimeoutMS   int64  `json:"timeout_ms,omitempty"`   // queue-level fallback
	UpdatedAtMS int64  `json:"updated_at_ms,omitempty"`
}

// CallbackSpec defines a job-based batch callback (cross-runtime safe).
type CallbackSpec struct {
	JobType  string                 `json:"job_type"`
	Queue    string                 `json:"queue,omitempty"`
	TenantID string                 `json:"tenant_id,omitempty"`
	Args     map[string]interface{} `json:"args,omitempty"`
}

// CronSpec is stored in Redis HASH kb:cfg:cron (<name> -> JSON).
type CronSpec struct {
	Name          string                 `json:"name"`
	CronExpr      string                 `json:"cron"`                     // standard 5-field cron expression
	Timezone      string                 `json:"tz,omitempty"`             // IANA timezone, default "UTC"
	JobType       string                 `json:"job_type"`                 // registered handler job_type
	Queue         string                 `json:"queue,omitempty"`          // optional override if handler not yet booted
	Runtime       string                 `json:"runtime,omitempty"`        // optional override ("go"|"ruby")
	TenantID      string                 `json:"tenant_id,omitempty"`      // optional WFQ tenant
	Args          map[string]interface{} `json:"args,omitempty"`           // static job args
	MisfirePolicy string                 `json:"misfire_policy,omitempty"` // "fire_once" (default) | "skip" | "backfill"
	Enabled       bool                   `json:"enabled"`
	UpdatedAtMS   int64                  `json:"updated_at_ms,omitempty"`
}

// CronState is written by Go Control Plane into kb:view:cron_state (<name> -> JSON).
type CronState struct {
	Name        string `json:"name"`
	NextRunMS   int64  `json:"next_run_ms"`
	LastFireMS  int64  `json:"last_fire_ms,omitempty"`
	LastJobID   string `json:"last_job_id,omitempty"`
	LastError   string `json:"last_error,omitempty"`
	UpdatedAtMS int64  `json:"updated_at_ms"`
}

// DLTRecord represents a terminal failure archived on Kafka kbatch.dead_letter
// and summarized in Redis kb:view:dlt:* (capped at 10,000 entries for UI search/replay).
type DLTRecord struct {
	ID             string    `json:"id"`
	Reason         string    `json:"reason"` // "retries_exhausted" | "expired" | "permanent_error" | "orphaned_exhausted"
	FailedAtMS     int64     `json:"failed_at_ms"`
	ErrorClass     string    `json:"error_class,omitempty"`
	ErrorMessage   string    `json:"error_message,omitempty"`
	Backtrace      string    `json:"backtrace,omitempty"`
	KafkaPartition int32     `json:"kafka_partition"`
	KafkaOffset    int64     `json:"kafka_offset"`
	Source         string    `json:"source,omitempty"` // "<topic>/<partition>/<offset>" for records that never became jobs
	Raw            string    `json:"raw,omitempty"`            // undecodable payload (truncated to 64KiB)
	ArgsTruncated  bool      `json:"args_truncated,omitempty"` // true when Redis view omitted oversized args (full record is on Kafka)
	Envelope       *Envelope `json:"envelope"`
}

// OpsCommand is pushed by Ruby UI into kb:ops:commands and executed by Go Control Plane.
type OpsCommand struct {
	ID          string            `json:"id"`
	Op          string            `json:"op"` // "replay_dlt" | "delete_dlt" | "purge_queue" | "sched_run_now" | "trigger_cron" | "reset_vtime" | "cancel_batch"
	Params      map[string]string `json:"params,omitempty"`
	IDs         []string          `json:"ids,omitempty"`
	CreatedAtMS int64             `json:"created_at_ms"`
	By          string            `json:"by,omitempty"` // operator identity recorded in the audit log
}
