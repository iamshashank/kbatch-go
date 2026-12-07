//go:build integration

// Package integration runs KBatch end to end against a real Kafka broker and a real Redis server,
// with the control plane and workers running as separate OS processes that tests can SIGKILL.
//
// By default the suite boots its own single-node KRaft Kafka (Homebrew/Apache layout, found via
// KAFKA_HOME, PATH, or /usr/local|/opt/homebrew/opt/kafka) and redis-server on random ports.
// Set KBATCH_IT_BROKERS and KBATCH_IT_REDIS_URL to reuse an existing stack instead; the suite
// FLUSHALLs that Redis between tests.
package integration

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var stack *Stack

type Stack struct {
	Brokers  []string
	RedisURL string
	BinDir   string
	tmp      string
	infra    []*Proc
	rdb      *redis.Client
	adm      *kadm.Client
	kcl      *kgo.Client
}

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	s, err := bootStack()
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration stack failed to start:", err)
		if s != nil {
			s.Close()
		}
		return 1
	}
	defer s.Close()
	stack = s
	return m.Run()
}

func bootStack() (*Stack, error) {
	tmp, err := os.MkdirTemp("", "kbatch-it-")
	if err != nil {
		return nil, err
	}
	s := &Stack{tmp: tmp, BinDir: filepath.Join(tmp, "bin")}

	if err := s.buildBinaries(); err != nil {
		return s, err
	}

	if b, r := os.Getenv("KBATCH_IT_BROKERS"), os.Getenv("KBATCH_IT_REDIS_URL"); b != "" && r != "" {
		s.Brokers = strings.Split(b, ",")
		s.RedisURL = r
	} else {
		if err := s.startRedis(); err != nil {
			return s, err
		}
		if err := s.startKafka(); err != nil {
			return s, err
		}
	}

	opt, err := redis.ParseURL(s.RedisURL)
	if err != nil {
		return s, err
	}
	s.rdb = redis.NewClient(opt)
	s.kcl, err = kgo.NewClient(kgo.SeedBrokers(s.Brokers...))
	if err != nil {
		return s, err
	}
	s.adm = kadm.NewClient(s.kcl)
	fmt.Fprintf(os.Stderr, "integration stack: brokers=%v redis=%s tmp=%s\n", s.Brokers, s.RedisURL, tmp)
	return s, nil
}

func (s *Stack) Close() {
	if s.kcl != nil {
		s.kcl.Close()
	}
	if s.rdb != nil {
		_ = s.rdb.Close()
	}
	for i := len(s.infra) - 1; i >= 0; i-- {
		s.infra[i].Stop(20 * time.Second)
	}
	if os.Getenv("KBATCH_IT_KEEP_TMP") == "" {
		_ = os.RemoveAll(s.tmp)
	}
}

func (s *Stack) buildBinaries() error {
	if err := os.MkdirAll(s.BinDir, 0o755); err != nil {
		return err
	}
	for out, pkg := range map[string]string{"kbatch": "../cmd/kbatch", "itworker": "./itworker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(s.BinDir, out), pkg)
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("go build %s: %w", pkg, err)
		}
	}
	return nil
}

func freePort() int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func (s *Stack) startRedis() error {
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		return fmt.Errorf("redis-server not found on PATH: %w", err)
	}
	port := freePort()
	dir := filepath.Join(s.tmp, "redis")
	_ = os.MkdirAll(dir, 0o755)
	p, err := startProc(filepath.Join(s.tmp, "redis.log"), nil, bin,
		"--port", fmt.Sprint(port), "--bind", "127.0.0.1", "--dir", dir,
		"--appendonly", "yes", "--appendfsync", "everysec", "--save", "")
	if err != nil {
		return err
	}
	s.infra = append(s.infra, p)
	s.RedisURL = fmt.Sprintf("redis://127.0.0.1:%d/0", port)
	rdb := redis.NewClient(&redis.Options{Addr: fmt.Sprintf("127.0.0.1:%d", port)})
	defer rdb.Close()
	return waitFor(15*time.Second, func() error { return rdb.Ping(context.Background()).Err() })
}

func kafkaBinDir() (string, error) {
	cands := []string{}
	if h := os.Getenv("KAFKA_HOME"); h != "" {
		cands = append(cands, filepath.Join(h, "bin"))
	}
	if p, err := exec.LookPath("kafka-server-start"); err == nil {
		cands = append(cands, filepath.Dir(p))
	}
	if p, err := exec.LookPath("kafka-server-start.sh"); err == nil {
		cands = append(cands, filepath.Dir(p))
	}
	cands = append(cands, "/usr/local/opt/kafka/bin", "/opt/homebrew/opt/kafka/bin")
	for _, c := range cands {
		for _, n := range []string{"kafka-server-start", "kafka-server-start.sh"} {
			if _, err := os.Stat(filepath.Join(c, n)); err == nil {
				return c, nil
			}
		}
	}
	return "", fmt.Errorf("kafka binaries not found (set KAFKA_HOME, or KBATCH_IT_BROKERS + KBATCH_IT_REDIS_URL)")
}

func kafkaTool(dir, name string) string {
	if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
		return filepath.Join(dir, name)
	}
	return filepath.Join(dir, name+".sh")
}

func (s *Stack) startKafka() error {
	dir, err := kafkaBinDir()
	if err != nil {
		return err
	}
	bport, cport := freePort(), freePort()
	logDir := filepath.Join(s.tmp, "kraft")
	cfgPath := filepath.Join(s.tmp, "server.properties")
	cfg := fmt.Sprintf(`process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:%[2]d
listeners=PLAINTEXT://127.0.0.1:%[1]d,CONTROLLER://127.0.0.1:%[2]d
advertised.listeners=PLAINTEXT://127.0.0.1:%[1]d
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=%[3]s
num.partitions=4
default.replication.factor=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=4
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=true
log.flush.interval.messages=1
`, bport, cport, logDir)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		return err
	}

	raw := make([]byte, 16)
	_, _ = rand.Read(raw)
	clusterID := base64.RawURLEncoding.EncodeToString(raw)
	env := []string{"KAFKA_HEAP_OPTS=-Xmx768m -Xms256m", "LOG_DIR=" + filepath.Join(s.tmp, "kafka-logs")}
	format := exec.Command(kafkaTool(dir, "kafka-storage"), "format", "--cluster-id="+clusterID, "--config", cfgPath)
	format.Env = append(os.Environ(), env...)
	if out, err := format.CombinedOutput(); err != nil {
		return fmt.Errorf("kafka-storage format: %v\n%s", err, out)
	}
	p, err := startProc(filepath.Join(s.tmp, "kafka.log"), env, kafkaTool(dir, "kafka-server-start"), cfgPath)
	if err != nil {
		return err
	}
	s.infra = append(s.infra, p)
	s.Brokers = []string{fmt.Sprintf("127.0.0.1:%d", bport)}

	cl, err := kgo.NewClient(kgo.SeedBrokers(s.Brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	return waitFor(90*time.Second, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := adm.ListBrokers(ctx)
		return err
	})
}

// --- process management ----------------------------------------------------------------------

type Proc struct {
	Name    string
	LogPath string
	cmd     *exec.Cmd
	done    chan struct{}
	once    sync.Once
}

func startProc(logPath string, env []string, bin string, args ...string) (*Proc, error) {
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = f, f
	// Own process group so a SIGKILL takes out wrapper scripts (kafka-server-start) and the JVM.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, err
	}
	p := &Proc{Name: filepath.Base(logPath), LogPath: logPath, cmd: cmd, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); f.Close(); close(p.done) }()
	return p, nil
}

func (p *Proc) signal(sig syscall.Signal) {
	if p.cmd.Process != nil {
		_ = syscall.Kill(-p.cmd.Process.Pid, sig)
	}
}

// Kill simulates a crash: SIGKILL, no shutdown hooks run.
func (p *Proc) Kill() {
	p.once.Do(func() {
		p.signal(syscall.SIGKILL)
		<-p.done
	})
}

// Stop requests a graceful shutdown and escalates to SIGKILL after timeout.
func (p *Proc) Stop(timeout time.Duration) {
	p.once.Do(func() {
		p.signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(timeout):
			p.signal(syscall.SIGKILL)
			<-p.done
		}
	})
}

func (p *Proc) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *Proc) Tail(n int) string {
	f, err := os.Open(p.LogPath)
	if err != nil {
		return ""
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		lines = append(lines, sc.Text())
		if len(lines) > n {
			lines = lines[1:]
		}
	}
	return strings.Join(lines, "\n")
}

// --- per-test environment ------------------------------------------------------------------

// Env is one test's isolated view of the shared stack: a clean Redis and a fresh consumer group
// whose offsets start at the current end of every kbatch topic, so records produced by earlier
// tests are never re-ingested.
type Env struct {
	t     *testing.T
	s     *Stack
	Group string
	Redis *redis.Client
	procs []*Proc
	mu    sync.Mutex
	// produced remembers where every job landed in Kafka, for failure diagnostics.
	produced sync.Map // job id -> client.EnqueueResult
}

func NewEnv(t *testing.T) *Env {
	t.Helper()
	s := stack
	ctx := context.Background()
	if err := s.rdb.FlushAll(ctx).Err(); err != nil {
		t.Fatalf("flushall: %v", err)
	}
	group := "kbatch-it-" + uuid.NewString()[:8]
	topics, err := s.adm.ListTopics(ctx)
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	var names []string
	for _, td := range topics.Sorted() {
		if strings.HasPrefix(td.Topic, "kbatch.") {
			names = append(names, td.Topic)
		}
	}
	if len(names) > 0 {
		ends, err := s.adm.ListEndOffsets(ctx, names...)
		if err != nil {
			t.Fatalf("list end offsets: %v", err)
		}
		if _, err := s.adm.CommitOffsets(ctx, group, ends.Offsets()); err != nil {
			t.Fatalf("pre-commit group offsets: %v", err)
		}
	}
	e := &Env{t: t, s: s, Group: group, Redis: s.rdb}
	t.Cleanup(func() {
		e.mu.Lock()
		procs := append([]*Proc(nil), e.procs...)
		e.mu.Unlock()
		for _, p := range procs {
			if t.Failed() {
				t.Logf("---- tail of %s ----\n%s", p.Name, p.Tail(40))
			}
			p.Stop(15 * time.Second)
		}
	})
	return e
}

func (e *Env) start(name, bin string, env []string, args ...string) *Proc {
	e.t.Helper()
	logPath := filepath.Join(e.s.tmp, fmt.Sprintf("%s-%s-%s.log", e.t.Name(), name, uuid.NewString()[:4]))
	logPath = strings.ReplaceAll(logPath, "/", "_")
	logPath = filepath.Join(e.s.tmp, filepath.Base(logPath))
	p, err := startProc(logPath, env, filepath.Join(e.s.BinDir, bin), args...)
	if err != nil {
		e.t.Fatalf("start %s: %v", name, err)
	}
	p.Name = name
	e.mu.Lock()
	e.procs = append(e.procs, p)
	e.mu.Unlock()
	return p
}

// ControlOpts tunes the control daemon for fast, deterministic tests.
type ControlOpts struct {
	PlainWindow  int
	TenantWindow int
}

// StartControl launches the real `kbatch control` binary.
func (e *Env) StartControl(podID string, o ControlOpts) *Proc {
	env := []string{
		"KBATCH_BROKERS=" + strings.Join(e.s.Brokers, ","),
		"KBATCH_REDIS_URL=" + e.s.RedisURL,
		"KBATCH_POD_ID=" + podID,
		"KBATCH_CONSUMER_GROUP=" + e.Group,
		"KBATCH_RECLAIM_INTERVAL=500ms",
		"KBATCH_MAINTENANCE_INTERVAL=1s",
		"KBATCH_HEARTBEAT_TTL=3s",
		"KBATCH_TOPIC_DISCOVERY=1s",
		"KBATCH_LOG_LEVEL=info",
	}
	if o.PlainWindow > 0 {
		env = append(env, fmt.Sprintf("KBATCH_PLAIN_WINDOW=%d", o.PlainWindow))
	}
	if o.TenantWindow > 0 {
		env = append(env, fmt.Sprintf("KBATCH_TENANT_WINDOW=%d", o.TenantWindow))
	}
	return e.start("control-"+podID, "kbatch", env, "control")
}

// StartWorker launches the itworker binary (Go worker engine as a separate OS process).
func (e *Env) StartWorker(id string, concurrency int, lease time.Duration) *Proc {
	return e.StartWorkerWith(id, concurrency, lease)
}

// StartWorkerWith is StartWorker plus extra environment (IT_DRAIN, KBATCH_ENCRYPTION_KEYS, ...).
func (e *Env) StartWorkerWith(id string, concurrency int, lease time.Duration, extra ...string) *Proc {
	env := append(extra,
		"KBATCH_REDIS_URL="+e.s.RedisURL,
		"IT_WORKER_ID="+id,
		fmt.Sprintf("IT_CONCURRENCY=%d", concurrency),
		"IT_LEASE_TTL="+lease.String(),
	)
	return e.start("worker-"+id, "itworker", env)
}

func waitFor(timeout time.Duration, fn func() error) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		if last = fn(); last == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("timed out after %s: %w", timeout, last)
}
