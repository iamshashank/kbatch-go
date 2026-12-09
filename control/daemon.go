package control

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/kafkabus"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/runtimecfg"
	"github.com/iamshashank/kbatch-go/store"
	"github.com/iamshashank/kbatch-go/telemetry"
)

// Config configures the headless Go Control Plane daemon (zero REST APIs; pure Kafka + Redis).
type Config struct {
	PodID   string
	Brokers []string
	Redis   redis.UniversalClient
	Feeder  FeederConfig
	Rec     *telemetry.Recorder

	ReclaimInterval      time.Duration // default 5s: sweep expired worker leases
	MaintenanceInterval  time.Duration // default 10s: tenant guard, vtime GC, orphaned outbox recovery
	ConfigBackupInterval time.Duration // default 60s: kb:cfg:* -> compacted kbatch.config
	SnapshotInterval     time.Duration // default 1s: cron tick, ops commands, UI snapshots
	// HeartbeatTTL bounds how long a crashed pod's in-progress outbox items wait before a peer
	// recovers them. Default 30s.
	HeartbeatTTL time.Duration
	// FairPartitions sets the partition count for kbatch.fair.time and kbatch.fair.throughput
	// on initial topic creation (default 128, configurable via KBATCH_FAIR_PARTITIONS).
	FairPartitions int32

	// TopicReplication is used when auto-creating system topics; <= 0 means the broker default.
	TopicReplication int16
	// DisableTopicGuard stops the control plane from raising feeder topic retention.ms to the
	// minimum that keeps a paused queue's backlog from aging out (14d; 30d for kbatch.delayed).
	DisableTopicGuard bool
}

// Daemon coordinates Kafka -> Redis feeding, delayed/retry wheel dispatch, outbox flushing,
// MySQL-free cron, orphan reclaim, Tenant Guard auto-mitigation, UI snapshots, and config backup.
// Every loop is safe to run on multiple Control pods at once.
type Daemon struct {
	cfg     Config
	st      *store.Store
	watcher *runtimecfg.Watcher
	bus     *kafkabus.FranzBus
	feeder  *Feeder
	tiers   *TierConsumer
	rec     *telemetry.Recorder
}

func NewDaemon(cfg Config) (*Daemon, error) {
	if cfg.PodID == "" {
		cfg.PodID = os.Getenv("KBATCH_POD_ID")
	}
	if cfg.PodID == "" {
		host, _ := os.Hostname()
		cfg.PodID = fmt.Sprintf("ctrl:%s:%d:%s", host, os.Getpid(), uuid.NewString()[:8])
	}
	if cfg.Rec == nil {
		cfg.Rec = telemetry.NewRecorder(telemetry.Config{ServiceName: "kbatch-control"})
	}
	if cfg.ReclaimInterval <= 0 {
		cfg.ReclaimInterval = 5 * time.Second
	}
	if cfg.MaintenanceInterval <= 0 {
		cfg.MaintenanceInterval = 10 * time.Second
	}
	if cfg.ConfigBackupInterval <= 0 {
		cfg.ConfigBackupInterval = time.Minute
	}
	if cfg.SnapshotInterval <= 0 {
		cfg.SnapshotInterval = time.Second
	}
	if cfg.HeartbeatTTL <= 0 {
		cfg.HeartbeatTTL = 30 * time.Second
	}
	bus, err := kafkabus.NewFranzBus(cfg.Brokers)
	if err != nil {
		return nil, err
	}
	st := store.New(cfg.Redis, cfg.Rec)
	watcher := runtimecfg.NewWatcher(cfg.Redis, 30*time.Second)
	feeder := NewFeeder(st, watcher, cfg.Rec, cfg.Feeder)
	return &Daemon{
		cfg:     cfg,
		st:      st,
		watcher: watcher,
		bus:     bus,
		feeder:  feeder,
		tiers:   NewTierConsumer(st, watcher, bus, cfg.Rec, feeder.cfg.ConsumerGroup),
		rec:     cfg.Rec,
	}, nil
}

func (d *Daemon) PodID() string { return d.cfg.PodID }

// DefaultFairPartitions is the default partition count for kbatch.fair.time and
// kbatch.fair.throughput, providing up to 128 head-of-line-isolated parallel tenant lanes.
const DefaultFairPartitions int32 = 128

// SystemTopics returns the topics the Control Plane provisions on boot with default 128 fair partitions.
func SystemTopics(replication int16) []kafkabus.TopicSpec {
	return SystemTopicsWithFairPartitions(replication, DefaultFairPartitions)
}

// SystemTopicsWithFairPartitions returns the topics provisioned on boot with a custom fair partition count.
func SystemTopicsWithFairPartitions(replication int16, fairPartitions int32) []kafkabus.TopicSpec {
	if fairPartitions <= 0 {
		fairPartitions = DefaultFairPartitions
	}
	str := func(s string) *string { return &s }
	days := func(n int) *string { return str(strconv.FormatInt(int64(n)*24*3600*1000, 10)) }
	specs := []kafkabus.TopicSpec{
		// Backlog topics must retain longer than the deepest expected backlog.
		// Runtime-isolated topics prevent slow Ruby workers from pausing fast Go workers' partitions.
		{Name: protocol.JobsTopicForRuntime(protocol.DefaultQueue, protocol.RuntimeGo), Partitions: 8, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		{Name: protocol.JobsTopicForRuntime(protocol.DefaultQueue, protocol.RuntimeRuby), Partitions: 8, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		{Name: protocol.TopicFairTimeGo, Partitions: fairPartitions, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		{Name: protocol.TopicFairTimeRuby, Partitions: fairPartitions, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		{Name: protocol.TopicFairThruGo, Partitions: fairPartitions, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		{Name: protocol.TopicFairThruRuby, Partitions: fairPartitions, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}},
		// Must exceed the 14d schedule horizon plus the 24h max retry backoff.
		{Name: protocol.TopicDelayed, Partitions: 8, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(30)}},
		{Name: protocol.TopicDeadLetter, Partitions: 4, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(30)}},
		{Name: protocol.TopicConfig, Partitions: 1, ReplicationFactor: replication, Configs: map[string]*string{"cleanup.policy": str("compact")}},
	}
	for _, rt := range protocol.RetryTiers {
		specs = append(specs, kafkabus.TopicSpec{Name: rt.Topic, Partitions: 4, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(14)}})
	}
	for _, st := range protocol.SchedTiers {
		specs = append(specs, kafkabus.TopicSpec{Name: st.Topic, Partitions: 4, ReplicationFactor: replication, Configs: map[string]*string{"retention.ms": days(30)}})
	}
	return specs
}

func (d *Daemon) loopErr(ctx context.Context, loop string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	d.rec.IncCounter(telemetry.MetricControlLoopErrors, 1, map[string]string{"loop": loop})
	d.rec.Log(ctx, "loop", loop, "err", err).Error("control loop error")
}

func (d *Daemon) Run(ctx context.Context) error {
	defer d.bus.Close()
	d.watcher.Start(ctx)
	defer d.watcher.Stop()

	if err := d.bus.EnsureTopics(ctx, SystemTopicsWithFairPartitions(d.cfg.TopicReplication, d.cfg.FairPartitions)); err != nil {
		d.loopErr(ctx, "ensure_topics", err)
	}
	d.writeHeartbeat(ctx)
	if n, err := RecoverOrphanedOutboxes(ctx, d.st, d.cfg.PodID); err != nil {
		d.loopErr(ctx, "outbox_recover", err)
	} else if n > 0 {
		d.rec.Log(ctx, "items", n).Info("recovered orphaned outbox items on startup")
	}

	var wg sync.WaitGroup
	spawn := func(fn func()) {
		wg.Add(1)
		go func() { defer wg.Done(); fn() }()
	}

	spawn(func() { _ = d.feeder.RunKafkaLoop(ctx, d.cfg.Brokers) })
	spawn(func() { _ = d.tiers.RunKafkaLoop(ctx, d.cfg.Brokers) })

	spawn(func() {
		for ctx.Err() == nil {
			n, err := FlushOutboxesOnce(ctx, d.st, d.bus, d.cfg.PodID)
			d.loopErr(ctx, "outbox_flush", err)
			if n == 0 || err != nil {
				sleepCtx(ctx, 15*time.Millisecond)
			}
		}
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if n, err := ReturnOwnOutboxes(rctx, d.st, d.cfg.PodID); err != nil {
			d.rec.Log(rctx, "err", err).Error("failed to hand back outbox items on shutdown")
		} else if n > 0 {
			d.rec.Log(rctx, "items", n).Info("handed back in-progress outbox items on shutdown")
		}
	})

	spawn(func() {
		for ctx.Err() == nil {
			n, err := DispatchDueDelayedOnce(ctx, d.st, d.watcher, d.bus, d.bus, 200)
			d.loopErr(ctx, "delayed_dispatch", err)
			if n == 0 || err != nil {
				sleepCtx(ctx, 250*time.Millisecond)
			}
		}
	})

	spawn(func() {
		t := time.NewTicker(d.cfg.SnapshotInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				d.loopErr(ctx, "cron", RunCronTick(ctx, d.st, d.watcher, d.rec, now))
				for i := 0; i < 50; i++ {
					handled, err := ProcessOpsCommandOnce(ctx, d.st, d.watcher, d.bus)
					d.loopErr(ctx, "ops", err)
					if !handled {
						break
					}
				}
				d.loopErr(ctx, "ui_snapshot", WriteUISnapshots(ctx, d.st, d.cfg.PodID))
			}
		}
	})

	spawn(func() {
		t := time.NewTicker(d.cfg.ReclaimInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				for {
					n, err := ReclaimOrphanedLeasesOnce(ctx, d.st, 200)
					d.loopErr(ctx, "reclaim", err)
					if n < 200 || err != nil {
						break
					}
				}
			}
		}
	})

	spawn(func() {
		t := time.NewTicker(d.cfg.MaintenanceInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				d.loopErr(ctx, "tenant_guard", EvaluateTenantGuardOnce(ctx, d.st, d.rec, now))
				for _, lane := range []string{protocol.FairTime, protocol.FairThroughput} {
					for _, rt := range []string{protocol.RuntimeGo, protocol.RuntimeRuby} {
						_, err := d.st.ResetQuiescentVTime(ctx, lane, rt)
						d.loopErr(ctx, "vtime_gc", err)
					}
				}
				_, err := GCIdleFairTenantsOnce(ctx, d.st)
				d.loopErr(ctx, "fair_tenant_gc", err)
				_, err = RecoverOrphanedOutboxes(ctx, d.st, d.cfg.PodID)
				d.loopErr(ctx, "outbox_recover", err)
				_, err = RecoverPurging(ctx, d.st)
				d.loopErr(ctx, "purge_recover", err)
				_, err = ReconcileBatchIndexesOnce(ctx, d.st, now)
				d.loopErr(ctx, "batch_reconcile", err)
			}
		}
	})

	spawn(func() {
		kv := &KafkaViewer{
			Adm:         d.bus.Admin(),
			Group:       d.feeder.cfg.ConsumerGroup,
			TierGroup:   d.tiers.Group(),
			GuardTopics: !d.cfg.DisableTopicGuard,
		}
		d.loopErr(ctx, "kafka_view", kv.WriteOnce(ctx, d.st))
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for i := 1; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.loopErr(ctx, "busy_view", WriteBusyView(ctx, d.st))
				if i%3 == 0 {
					d.loopErr(ctx, "kafka_view", kv.WriteOnce(ctx, d.st))
					d.loopErr(ctx, "redis_health", WriteRedisHealth(ctx, d.st))
					d.loopErr(ctx, "sched_view", WriteSchedView(ctx, d.st))
				}
			}
		}
	})

	spawn(func() {
		t := time.NewTicker(d.cfg.ConfigBackupInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.loopErr(ctx, "config_backup", BackupConfigToKafka(ctx, d.st, d.bus))
			}
		}
	})

	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(d.cfg.HeartbeatTTL / 6)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.writeHeartbeat(ctx)
			}
		}
	}()

	<-ctx.Done()
	wg.Wait()
	<-hbDone
	// The heartbeat goes last: peers must not reclaim our outboxes while we hand them back.
	_ = d.cfg.Redis.Del(context.Background(), protocol.KeyLiveControlPrefix+d.cfg.PodID).Err()
	return nil
}

var controlStartedMS = time.Now().UnixMilli()

func (d *Daemon) writeHeartbeat(ctx context.Context) {
	host, _ := os.Hostname()
	hb, _ := json.Marshal(map[string]interface{}{
		"pod_id":                   d.cfg.PodID,
		"hostname":                 host,
		"pid":                      os.Getpid(),
		"started_ms":               controlStartedMS,
		"updated_ms":               time.Now().UnixMilli(),
		"plain_window":             d.watcher.ClusterInt("default_plain_window", d.feeder.cfg.DefaultPlainWindow),
		"tenant_window":            d.watcher.ClusterInt("default_tenant_window", d.feeder.cfg.DefaultTenantWindow),
		"delayed_window":           d.watcher.ClusterInt("default_delayed_window", d.feeder.cfg.DefaultDelayedWindow),
		"poll_batch_max":           d.watcher.ClusterInt("poll_batch_max", d.feeder.cfg.PollBatchMax),
		"max_redis_memory_ratio":   d.watcher.ClusterFloat("max_redis_memory_ratio", d.feeder.cfg.MaxRedisMemoryRatio),
		"reclaim_interval_sec":     int(d.cfg.ReclaimInterval.Seconds()),
		"maintenance_interval_sec": int(d.cfg.MaintenanceInterval.Seconds()),
		"config_backup_sec":        int(d.cfg.ConfigBackupInterval.Seconds()),
		"snapshot_interval_sec":    int(d.cfg.SnapshotInterval.Seconds()),
		"heartbeat_ttl_sec":        int(d.cfg.HeartbeatTTL.Seconds()),
		"startup_plain_window":     d.feeder.cfg.DefaultPlainWindow,
		"startup_tenant_window":    d.feeder.cfg.DefaultTenantWindow,
		"startup_delayed_window":   d.feeder.cfg.DefaultDelayedWindow,
		"startup_poll_batch_max":   d.feeder.cfg.PollBatchMax,
		"startup_mem_ratio":        d.feeder.cfg.MaxRedisMemoryRatio,
	})
	d.loopErr(ctx, "heartbeat", d.cfg.Redis.Set(ctx, protocol.KeyLiveControlPrefix+d.cfg.PodID, string(hb), d.cfg.HeartbeatTTL).Err())
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
