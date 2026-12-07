package kafkabus

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Record is a transport-agnostic Kafka message used across Producer, Delay Seeker, and Outbox Flusher.
type Record struct {
	Topic     string
	Key       []byte
	Value     []byte
	Partition int32 // -1 for automatic Murmur2 key/sticky partitioning
	Offset    int64 // populated on delivery / fetch
}

// ProduceOutcome reports per-record delivery success so Batch.PushMany only rolls back failed items.
type ProduceOutcome struct {
	Partition int32
	Offset    int64
	Err       error
}

// Producer abstracts synchronous batched Kafka publishing (implemented by FranzBus and MemoryBus for tests).
type Producer interface {
	ProduceBatch(ctx context.Context, recs []*Record) ([]ProduceOutcome, error)
	Close()
}

// FetchResult separates records that were read from offsets that can never be read again
// (below the log start after retention/compaction, or skipped over by the broker). Offsets in
// neither map are simply not visible yet and should be retried later.
type FetchResult struct {
	Found   map[[2]int64][]byte
	Missing map[[2]int64]bool
}

// OffsetFetcher fetches exact (topic, partition, offset) records for kbatch.delayed & DLT replay.
type OffsetFetcher interface {
	FetchExactOffsets(ctx context.Context, topic string, partOffsets map[int32][]int64) (FetchResult, error)
}

// TopicSpec describes auto-provisioned Kafka topic parameters.
type TopicSpec struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
	Configs           map[string]*string
}

// FranzBus wraps franz-go (kgo + kadm) with Murmur2 key hashing parity with Ruby WaterDrop.
type FranzBus struct {
	brokers []string
	prod    *kgo.Client
	adm     *kadm.Client

	fetchMu sync.Mutex
	fetchCl *kgo.Client
}

func NewFranzBus(brokers []string) (*FranzBus, error) {
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression(), kgo.SnappyCompression(), kgo.NoCompression()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, err
	}
	return &FranzBus{
		brokers: brokers,
		prod:    cl,
		adm:     kadm.NewClient(cl),
	}, nil
}

func (b *FranzBus) Brokers() []string   { return b.brokers }
func (b *FranzBus) Admin() *kadm.Client { return b.adm }

// ProduceBatch sends records in chunks of 500 and returns individual delivery outcomes.
func (b *FranzBus) ProduceBatch(ctx context.Context, recs []*Record) ([]ProduceOutcome, error) {
	outcomes := make([]ProduceOutcome, len(recs))
	if len(recs) == 0 {
		return outcomes, nil
	}
	const chunkSize = 500
	var firstErr error
	for start := 0; start < len(recs); start += chunkSize {
		end := start + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		kRecs := make([]*kgo.Record, end-start)
		for i := start; i < end; i++ {
			r := recs[i]
			kr := &kgo.Record{
				Topic: r.Topic,
				Key:   r.Key,
				Value: r.Value,
			}
			if r.Partition >= 0 {
				kr.Partition = r.Partition
			}
			kRecs[i-start] = kr
		}
		indexOf := make(map[*kgo.Record]int, len(kRecs))
		for j, kr := range kRecs {
			indexOf[kr] = start + j
			outcomes[start+j] = ProduceOutcome{Err: errNoProduceResult}
		}
		// ProduceSync returns results in completion order, not input order.
		res := b.prod.ProduceSync(ctx, kRecs...)
		for _, pr := range res {
			idx, ok := indexOf[pr.Record]
			if !ok {
				continue
			}
			delete(indexOf, pr.Record)
			if pr.Err != nil {
				outcomes[idx] = ProduceOutcome{Err: pr.Err}
				if firstErr == nil {
					firstErr = pr.Err
				}
			} else {
				outcomes[idx] = ProduceOutcome{
					Partition: pr.Record.Partition,
					Offset:    pr.Record.Offset,
				}
			}
		}
	}
	if firstErr == nil {
		for _, o := range outcomes {
			if o.Err != nil {
				firstErr = o.Err
				break
			}
		}
	}
	return outcomes, firstErr
}

var errNoProduceResult = errors.New("kafkabus: no produce result for record")

// EnsureTopics creates system topics idempotently when broker permissions allow.
func (b *FranzBus) EnsureTopics(ctx context.Context, specs []TopicSpec) error {
	existing, err := b.adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, sp := range specs {
		if existing.Has(sp.Name) {
			continue
		}
		rf := sp.ReplicationFactor
		if rf <= 0 {
			rf = -1 // broker default.replication.factor
		}
		parts := sp.Partitions
		if parts <= 0 {
			parts = 8
		}
		resp, cerr := b.adm.CreateTopic(ctx, parts, rf, sp.Configs, sp.Name)
		if cerr == nil {
			cerr = resp.Err
		}
		if cerr != nil && !errors.Is(cerr, kerr.TopicAlreadyExists) && firstErr == nil {
			firstErr = fmt.Errorf("create topic %s: %w", sp.Name, cerr)
		}
	}
	return firstErr
}

// fetchClusterSpan bounds how far a single seek reads sequentially; offsets further apart are
// fetched with separate seeks so sparse pointers never force a scan of everything between them.
const fetchClusterSpan = 2000

// FetchExactOffsets reads specific (partition, offset) records from topic.
func (b *FranzBus) FetchExactOffsets(ctx context.Context, topic string, partOffsets map[int32][]int64) (FetchResult, error) {
	res := FetchResult{Found: make(map[[2]int64][]byte), Missing: make(map[[2]int64]bool)}
	if len(partOffsets) == 0 {
		return res, nil
	}
	b.fetchMu.Lock()
	defer b.fetchMu.Unlock()
	if b.fetchCl == nil {
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(b.brokers...),
			kgo.FetchMaxWait(100*time.Millisecond),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.FetchMaxPartitionBytes(4<<20),
		)
		if err != nil {
			return res, err
		}
		b.fetchCl = cl
	}

	for part, offs := range partOffsets {
		sorted := uniqueSorted(offs)
		for i := 0; i < len(sorted); {
			j := i
			for j+1 < len(sorted) && sorted[j+1]-sorted[i] <= fetchClusterSpan {
				j++
			}
			if err := b.readCluster(ctx, topic, part, sorted[i:j+1], &res); err != nil {
				return res, err
			}
			i = j + 1
		}
	}
	return res, nil
}

func (b *FranzBus) readCluster(ctx context.Context, topic string, part int32, cluster []int64, res *FetchResult) error {
	cl := b.fetchCl
	cl.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: {part: kgo.NewOffset().At(cluster[0])}})
	defer cl.RemoveConsumePartitions(map[string][]int32{topic: {part}})

	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	idx := 0
	for idx < len(cluster) {
		fetches := cl.PollFetches(fctx)
		if fetches.IsClientClosed() {
			return fmt.Errorf("kafkabus: fetch client closed")
		}
		if fctx.Err() != nil {
			// Remaining offsets are not visible yet (e.g. leader failover); the caller retries.
			return nil
		}
		fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
			if fp.Topic != topic || fp.Partition != part {
				return
			}
			for _, r := range fp.Records {
				for idx < len(cluster) && cluster[idx] < r.Offset {
					// The broker served a later offset first: the wanted one was deleted by
					// retention/compaction or is a transaction marker, and will never appear.
					res.Missing[[2]int64{int64(part), cluster[idx]}] = true
					idx++
				}
				if idx < len(cluster) && cluster[idx] == r.Offset {
					cp := make([]byte, len(r.Value))
					copy(cp, r.Value)
					res.Found[[2]int64{int64(part), r.Offset}] = cp
					idx++
				}
			}
		})
	}
	return nil
}

func uniqueSorted(in []int64) []int64 {
	out := append([]int64(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	w := 0
	for i, v := range out {
		if i == 0 || v != out[w-1] {
			out[w] = v
			w++
		}
	}
	return out[:w]
}

func (b *FranzBus) Close() {
	b.fetchMu.Lock()
	if b.fetchCl != nil {
		b.fetchCl.Close()
		b.fetchCl = nil
	}
	b.fetchMu.Unlock()
	if b.prod != nil {
		b.prod.Close()
	}
}

// MemoryBus is an in-memory Producer + OffsetFetcher for fast deterministic unit & integration tests.
type MemoryBus struct {
	mu         sync.RWMutex
	partitions int32
	topics     map[string]map[int32][][]byte
}

func NewMemoryBus(partitions int32) *MemoryBus {
	if partitions <= 0 {
		partitions = 1
	}
	return &MemoryBus{
		partitions: partitions,
		topics:     make(map[string]map[int32][][]byte),
	}
}

func (m *MemoryBus) ProduceBatch(_ context.Context, recs []*Record) ([]ProduceOutcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	outcomes := make([]ProduceOutcome, len(recs))
	for i, r := range recs {
		if m.topics[r.Topic] == nil {
			m.topics[r.Topic] = make(map[int32][][]byte)
		}
		part := r.Partition
		if part < 0 {
			var h uint32
			for _, b := range r.Key {
				h = h*31 + uint32(b)
			}
			part = int32(h % uint32(m.partitions))
		}
		cp := make([]byte, len(r.Value))
		copy(cp, r.Value)
		off := int64(len(m.topics[r.Topic][part]))
		m.topics[r.Topic][part] = append(m.topics[r.Topic][part], cp)
		outcomes[i] = ProduceOutcome{Partition: part, Offset: off}
	}
	return outcomes, nil
}

func (m *MemoryBus) FetchExactOffsets(_ context.Context, topic string, partOffsets map[int32][]int64) (FetchResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	res := FetchResult{Found: make(map[[2]int64][]byte), Missing: make(map[[2]int64]bool)}
	pm := m.topics[topic]
	for part, offs := range partOffsets {
		var logSlice [][]byte
		if pm != nil {
			logSlice = pm[part]
		}
		for _, off := range offs {
			k := [2]int64{int64(part), off}
			switch {
			case off < 0:
				res.Missing[k] = true
			case int(off) < len(logSlice):
				cp := make([]byte, len(logSlice[off]))
				copy(cp, logSlice[off])
				res.Found[k] = cp
			}
		}
	}
	return res, nil
}

// ReadPartitionSlice returns records from startOffset on (topic, part) for MemoryBus-driven Feeder tests.
func (m *MemoryBus) ReadPartitionSlice(topic string, part int32, startOffset int64, max int) ([][]byte, int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	pm := m.topics[topic]
	if pm == nil {
		return nil, startOffset
	}
	s := pm[part]
	if startOffset < 0 {
		startOffset = 0
	}
	if int(startOffset) >= len(s) {
		return nil, startOffset
	}
	end := int(startOffset) + max
	if end > len(s) {
		end = len(s)
	}
	out := make([][]byte, end-int(startOffset))
	for i := int(startOffset); i < end; i++ {
		cp := make([]byte, len(s[i]))
		copy(cp, s[i])
		out[i-int(startOffset)] = cp
	}
	return out, int64(end)
}

func (m *MemoryBus) TopicCount(topic string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	total := 0
	for _, s := range m.topics[topic] {
		total += len(s)
	}
	return total
}

func (m *MemoryBus) Topics() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.topics))
	for t := range m.topics {
		out = append(out, t)
	}
	return out
}

func (m *MemoryBus) Close() {}

var _ Producer = (*FranzBus)(nil)
var _ Producer = (*MemoryBus)(nil)
var _ OffsetFetcher = (*FranzBus)(nil)
var _ OffsetFetcher = (*MemoryBus)(nil)
var _ = fmt.Sprint
