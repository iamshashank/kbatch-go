package telemetry

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

func float64ToBits(f float64) uint64 { return math.Float64bits(f) }
func bitsToFloat64(b uint64) float64 { return math.Float64frombits(b) }

// PrometheusHandler serves standard Prometheus text exposition format (/metrics)
// for Grafana, Prometheus, Datadog OpenMetrics, and New Relic Prometheus Scraper.
func (r *Recorder) PrometheusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if r == nil {
			return
		}
		var buf bytes.Buffer
		r.mu.RLock()
		cKeys := make([]string, 0, len(r.counters))
		for k := range r.counters {
			cKeys = append(cKeys, k)
		}
		sort.Strings(cKeys)
		typed := make(map[string]bool)
		writeType := func(name, kind string) {
			if !typed[name] {
				typed[name] = true
				fmt.Fprintf(&buf, "# TYPE %s %s\n", name, kind)
			}
		}
		for _, k := range cKeys {
			ce := r.counters[k]
			writeType(promName(ce.name)+"_total", "counter")
			fmt.Fprintf(&buf, "%s_total%s %d\n", promName(ce.name), promLabels(ce.tags, r.ServiceName, r.Env), ce.val.Load())
		}

		gKeys := make([]string, 0, len(r.gauges))
		for k := range r.gauges {
			gKeys = append(gKeys, k)
		}
		sort.Strings(gKeys)
		for _, k := range gKeys {
			ge := r.gauges[k]
			writeType(promName(ge.name), "gauge")
			fmt.Fprintf(&buf, "%s%s %g\n", promName(ge.name), promLabels(ge.tags, r.ServiceName, r.Env), bitsToFloat64(ge.bits.Load()))
		}

		hKeys := make([]string, 0, len(r.hists))
		for k := range r.hists {
			hKeys = append(hKeys, k)
		}
		sort.Strings(hKeys)
		for _, k := range hKeys {
			he := r.hists[k]
			pName := promName(he.name)
			writeType(pName, "histogram")
			var cum uint64
			for i, b := range he.buckets {
				cum += he.counts[i].Load()
				lbls := cloneTags(he.tags)
				if lbls == nil {
					lbls = make(map[string]string, 1)
				}
				lbls["le"] = fmt.Sprintf("%g", b)
				fmt.Fprintf(&buf, "%s_bucket%s %d\n", pName, promLabels(lbls, r.ServiceName, r.Env), cum)
			}
			cum += he.counts[len(he.buckets)].Load()
			lblsInf := cloneTags(he.tags)
			if lblsInf == nil {
				lblsInf = make(map[string]string, 1)
			}
			lblsInf["le"] = "+Inf"
			fmt.Fprintf(&buf, "%s_bucket%s %d\n", pName, promLabels(lblsInf, r.ServiceName, r.Env), cum)
			fmt.Fprintf(&buf, "%s_sum%s %g\n", pName, promLabels(he.tags, r.ServiceName, r.Env), float64(he.sumMicros.Load())/1000.0)
			fmt.Fprintf(&buf, "%s_count%s %d\n", pName, promLabels(he.tags, r.ServiceName, r.Env), he.total.Load())
		}
		r.mu.RUnlock()
		_, _ = w.Write(buf.Bytes())
	})
}

func promName(s string) string {
	return strings.NewReplacer(".", "_", "-", "_").Replace(s)
}

func promLabels(tags map[string]string, svc, env string) string {
	merged := make(map[string]string, len(tags)+2)
	merged["service"] = svc
	merged["env"] = env
	for k, v := range tags {
		merged[k] = v
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(promName(k))
		b.WriteString(`="`)
		b.WriteString(strings.ReplaceAll(merged[k], `"`, `\"`))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// DogStatsDSink streams counters, gauges, and distributions over UDP to Datadog Agent / StatsD.
type DogStatsDSink struct {
	conn       net.Conn
	globalTags map[string]string
}

func NewDogStatsDSink(addr string, globalTags map[string]string) (*DogStatsDSink, error) {
	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		return nil, err
	}
	return &DogStatsDSink{conn: conn, globalTags: globalTags}, nil
}

func (d *DogStatsDSink) IncCounter(name string, delta int64, tags map[string]string) {
	d.send(fmt.Sprintf("%s:%d|c%s", name, delta, d.formatTags(tags)))
}

func (d *DogStatsDSink) SetGauge(name string, val float64, tags map[string]string) {
	d.send(fmt.Sprintf("%s:%g|g%s", name, val, d.formatTags(tags)))
}

func (d *DogStatsDSink) ObserveHistogram(name string, val float64, tags map[string]string) {
	d.send(fmt.Sprintf("%s:%g|d%s", name, val, d.formatTags(tags)))
}

func (d *DogStatsDSink) RecordSpan(_ CompletedSpan) {}

func (d *DogStatsDSink) Close() error {
	if d.conn != nil {
		return d.conn.Close()
	}
	return nil
}

func (d *DogStatsDSink) send(line string) {
	if d.conn != nil {
		_, _ = d.conn.Write([]byte(line))
	}
}

func (d *DogStatsDSink) formatTags(tags map[string]string) string {
	if len(d.globalTags) == 0 && len(tags) == 0 {
		return ""
	}
	var parts []string
	for k, v := range d.globalTags {
		parts = append(parts, k+":"+v)
	}
	for k, v := range tags {
		parts = append(parts, k+":"+v)
	}
	sort.Strings(parts)
	return "|#" + strings.Join(parts, ",")
}

// OTLPHTTPSink batches CompletedSpans and exports OTLP/HTTP JSON traces to New Relic, Datadog Agent, or Grafana Tempo.
type OTLPHTTPSink struct {
	endpoint string
	headers  map[string]string
	service  string
	env      string
	client   *http.Client

	mu     sync.Mutex
	buffer []CompletedSpan
	stopCh chan struct{}
	wg     sync.WaitGroup
}

func NewOTLPHTTPSink(endpoint, rawHeaders, service, env string) *OTLPHTTPSink {
	ep := strings.TrimRight(endpoint, "/")
	if !strings.HasSuffix(ep, "/v1/traces") {
		ep += "/v1/traces"
	}
	hdrs := make(map[string]string)
	for _, pair := range strings.Split(rawHeaders, ",") {
		if kv := strings.SplitN(strings.TrimSpace(pair), "=", 2); len(kv) == 2 {
			hdrs[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
		}
	}
	s := &OTLPHTTPSink{
		endpoint: ep,
		headers:  hdrs,
		service:  service,
		env:      env,
		client:   &http.Client{Timeout: 5 * time.Second},
		stopCh:   make(chan struct{}),
	}
	s.wg.Add(1)
	go s.flushLoop()
	return s
}

func (s *OTLPHTTPSink) IncCounter(string, int64, map[string]string)         {}
func (s *OTLPHTTPSink) SetGauge(string, float64, map[string]string)         {}
func (s *OTLPHTTPSink) ObserveHistogram(string, float64, map[string]string) {}

func (s *OTLPHTTPSink) RecordSpan(sp CompletedSpan) {
	s.mu.Lock()
	if len(s.buffer) < 4096 {
		s.buffer = append(s.buffer, sp)
	}
	shouldFlush := len(s.buffer) >= 256
	var batch []CompletedSpan
	if shouldFlush {
		batch = s.buffer
		s.buffer = nil
	}
	s.mu.Unlock()
	if len(batch) > 0 {
		go s.sendBatch(batch)
	}
}

func (s *OTLPHTTPSink) flushLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			s.flushNow()
			return
		case <-ticker.C:
			s.flushNow()
		}
	}
}

func (s *OTLPHTTPSink) flushNow() {
	s.mu.Lock()
	batch := s.buffer
	s.buffer = nil
	s.mu.Unlock()
	if len(batch) > 0 {
		s.sendBatch(batch)
	}
}

func (s *OTLPHTTPSink) sendBatch(spans []CompletedSpan) {
	type kvVal struct {
		StringValue string `json:"stringValue"`
	}
	type attr struct {
		Key   string `json:"key"`
		Value kvVal  `json:"value"`
	}
	type otlpSpan struct {
		TraceID           string `json:"traceId"`
		SpanID            string `json:"spanId"`
		ParentSpanID      string `json:"parentSpanId,omitempty"`
		Name              string `json:"name"`
		Kind              int    `json:"kind"`
		StartTimeUnixNano string `json:"startTimeUnixNano"`
		EndTimeUnixNano   string `json:"endTimeUnixNano"`
		Attributes        []attr `json:"attributes,omitempty"`
		Status            struct {
			Code    int    `json:"code"`
			Message string `json:"message,omitempty"`
		} `json:"status"`
	}

	outSpans := make([]otlpSpan, 0, len(spans))
	for _, sp := range spans {
		kindCode := 1 // INTERNAL
		switch sp.Kind {
		case "PRODUCER":
			kindCode = 4
		case "CONSUMER":
			kindCode = 5
		}
		attrs := make([]attr, 0, len(sp.Attributes))
		for k, v := range sp.Attributes {
			attrs = append(attrs, attr{Key: k, Value: kvVal{StringValue: v}})
		}
		os := otlpSpan{
			TraceID:           sp.TraceID,
			SpanID:            sp.SpanID,
			ParentSpanID:      sp.ParentSpanID,
			Name:              sp.Name,
			Kind:              kindCode,
			StartTimeUnixNano: fmt.Sprintf("%d", sp.StartTime.UnixNano()),
			EndTimeUnixNano:   fmt.Sprintf("%d", sp.EndTime.UnixNano()),
			Attributes:        attrs,
		}
		if sp.Err != nil {
			os.Status.Code = 2 // ERROR
			os.Status.Message = sp.Err.Error()
		} else {
			os.Status.Code = 1 // OK
		}
		outSpans = append(outSpans, os)
	}

	payload := map[string]interface{}{
		"resourceSpans": []map[string]interface{}{
			{
				"resource": map[string]interface{}{
					"attributes": []attr{
						{Key: "service.name", Value: kvVal{StringValue: s.service}},
						{Key: "deployment.environment", Value: kvVal{StringValue: s.env}},
					},
				},
				"scopeSpans": []map[string]interface{}{
					{
						"scope": map[string]string{"name": "kbatch"},
						"spans": outSpans,
					},
				},
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, s.endpoint, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range s.headers {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err == nil && resp != nil {
		_ = resp.Body.Close()
	}
}

func (s *OTLPHTTPSink) Close() error {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()
	return nil
}
