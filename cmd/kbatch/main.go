package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/control"
	"github.com/iamshashank/kbatch-go/telemetry"
)

func main() {
	mode := "control"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	if mode != "control" {
		fmt.Fprintf(os.Stderr, "Usage: kbatch control\n(Go workers embed github.com/iamshashank/kbatch-go/worker directly in your service binary)\n")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rec := telemetry.NewRecorder(telemetry.Config{ServiceName: "kbatch-control"})
	defer rec.Close()

	// Optional Prometheus /metrics + /healthz scrape endpoint for Grafana / Datadog / Kubernetes probes.
	if metricsAddr := strings.TrimSpace(os.Getenv("KBATCH_METRICS_ADDR")); metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", rec.PrometheusHandler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		})
		srv := &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			rec.Log(ctx, "addr", metricsAddr).Info("starting prometheus metrics server")
			_ = srv.ListenAndServe()
		}()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
	}

	redisURL := os.Getenv("KBATCH_REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		rec.Log(ctx, "err", err).Error("invalid KBATCH_REDIS_URL")
		os.Exit(1)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()

	var brokers []string
	for _, b := range strings.Split(os.Getenv("KBATCH_BROKERS"), ",") {
		if strings.TrimSpace(b) != "" {
			brokers = append(brokers, strings.TrimSpace(b))
		}
	}
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}

	var replication int16
	if v, perr := strconv.Atoi(os.Getenv("KBATCH_TOPIC_REPLICATION")); perr == nil && v > 0 {
		replication = int16(v)
	}
	fairPartitions := control.DefaultFairPartitions
	if v, perr := strconv.Atoi(os.Getenv("KBATCH_FAIR_PARTITIONS")); perr == nil && v > 0 {
		fairPartitions = int32(v)
	}

	daemon, err := control.NewDaemon(control.Config{
		PodID:                os.Getenv("KBATCH_POD_ID"),
		Brokers:              brokers,
		Redis:                rdb,
		Rec:                  rec,
		TopicReplication:     replication,
		FairPartitions:       fairPartitions,
		DisableTopicGuard:    os.Getenv("KBATCH_TOPIC_GUARD") == "0",
		ReclaimInterval:      envDuration("KBATCH_RECLAIM_INTERVAL"),
		MaintenanceInterval:  envDuration("KBATCH_MAINTENANCE_INTERVAL"),
		ConfigBackupInterval: envDuration("KBATCH_CONFIG_BACKUP_INTERVAL"),
		HeartbeatTTL:         envDuration("KBATCH_HEARTBEAT_TTL"),
		Feeder: control.FeederConfig{
			ConsumerGroup:       os.Getenv("KBATCH_CONSUMER_GROUP"),
			DefaultPlainWindow:  envInt("KBATCH_PLAIN_WINDOW"),
			DefaultTenantWindow: envInt("KBATCH_TENANT_WINDOW"),
			TopicDiscovery:      envDuration("KBATCH_TOPIC_DISCOVERY"),
			RedisWaitReplicas:   envInt("KBATCH_REDIS_WAIT_REPLICAS"),
			RedisWaitTimeout:    envDuration("KBATCH_REDIS_WAIT_TIMEOUT"),
		},
	})
	if err != nil {
		rec.Log(ctx, "err", err).Error("failed to initialize kbatch control daemon")
		os.Exit(1)
	}

	rec.Log(ctx, "brokers", brokers, "redis_addr", opt.Addr, "pod_id", daemon.PodID()).Info("kbatch v2 control plane started")
	if err := daemon.Run(ctx); err != nil {
		rec.Log(ctx, "err", err).Error("kbatch control exited with error")
		os.Exit(1)
	}
}

// envDuration parses Go duration strings ("750ms", "5s"); unset or invalid means the default.
func envDuration(key string) time.Duration {
	d, err := time.ParseDuration(strings.TrimSpace(os.Getenv(key)))
	if err != nil || d <= 0 {
		return 0
	}
	return d
}

func envInt(key string) int {
	n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key)))
	if err != nil || n <= 0 {
		return 0
	}
	return n
}
