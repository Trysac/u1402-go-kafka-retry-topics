package gokafkaretrytopics

import (
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

// ErrInvalidConfig is returned for an invalid configuration.
var ErrInvalidConfig = errors.New("gokafkaretrytopics: invalid config")

// Message is a Kafka record.
type Message struct {
	Key     string
	Value   []byte
	Headers map[string]string
	Tier    int
	Seq     uint64
	ReadyAt time.Time
}

// Handler processes a message.
type Handler func(Message) error

// permanentError marks a failure as not retryable.
type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent wraps err so that it is dead-lettered without retries.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was marked permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// Publisher republishes messages; Publish to tier -1 means dead-letter.
type Publisher interface {
	Publish(m Message, tier int) error
}

// Config configures a Processor.
type Config struct {
	Delays    []time.Duration
	Handler   Handler
	Publisher Publisher
	Now       func() time.Time
	MaxHeld   int
	// Wait, if set, blocks for the remaining tier delay before processing.
	Wait func(time.Duration)
}

// Metrics holds Prometheus collectors.
type Metrics struct {
	mu        sync.Mutex
	processed counter
	retried   counterVec
	dead      counter
	delayLag  gauge
}

type counter struct {
	m *Metrics
	v float64
}

func (c *counter) Inc() { c.m.mu.Lock(); c.v++; c.m.mu.Unlock() }

type gauge struct {
	m *Metrics
	v float64
}

func (g *gauge) Set(v float64) { g.m.mu.Lock(); g.v = v; g.m.mu.Unlock() }

type counterVec struct {
	m *Metrics
	v map[string]float64
}

type vecItem struct {
	c *counterVec
	k string
}

func (c *counterVec) WithLabelValues(k string) vecItem { return vecItem{c, k} }
func (i vecItem) Inc()                                 { i.c.m.mu.Lock(); i.c.v[i.k]++; i.c.m.mu.Unlock() }

// NewMetrics builds a metrics set.
func NewMetrics() *Metrics {
	m := &Metrics{}
	m.processed.m = m
	m.dead.m = m
	m.delayLag.m = m
	m.retried = counterVec{m: m, v: map[string]float64{}}
	return m
}

// Handler returns the /metrics HTTP handler (Prometheus text format).
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
		_, _ = fmt.Fprintf(w, "# TYPE kafka_retry_processed_total counter\nkafka_retry_processed_total %s\n", f(m.processed.v))
		_, _ = fmt.Fprint(w, "# TYPE kafka_retry_retried_total counter\n")
		tiers := make([]string, 0, len(m.retried.v))
		for k := range m.retried.v {
			tiers = append(tiers, k)
		}
		sort.Strings(tiers)
		for _, k := range tiers {
			_, _ = fmt.Fprintf(w, "kafka_retry_retried_total{tier=%q} %s\n", k, f(m.retried.v[k]))
		}
		_, _ = fmt.Fprintf(w, "# TYPE kafka_retry_dead_lettered_total counter\nkafka_retry_dead_lettered_total %s\n", f(m.dead.v))
		_, _ = fmt.Fprintf(w, "# TYPE kafka_retry_delay_lag_seconds gauge\nkafka_retry_delay_lag_seconds %s\n", f(m.delayLag.v))
	})
}

// Processor applies the retry policy.
type Processor struct {
	cfg     Config
	Metrics *Metrics
	mu      sync.Mutex
	queue   map[string][]uint64 // key -> sequence numbers pending in retry tiers, in order
	seq     uint64
}

// New creates a Processor.
func New(cfg Config) (*Processor, error) {
	if cfg.Handler == nil || cfg.Publisher == nil || len(cfg.Delays) == 0 {
		return nil, ErrInvalidConfig
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MaxHeld <= 0 {
		cfg.MaxHeld = 10000
	}
	return &Processor{cfg: cfg, Metrics: NewMetrics(), queue: map[string][]uint64{}}, nil
}

// Handle processes one message. A nil result means the caller may commit the
// offset: the message was handled or safely re-published. A non-nil result
// means the offset must not be committed.
func (p *Processor) Handle(m Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if m.Tier > 0 && !m.ReadyAt.IsZero() {
		if lag := p.cfg.Now().Sub(m.ReadyAt); lag > 0 {
			p.Metrics.delayLag.Set(lag.Seconds())
		} else {
			p.Metrics.delayLag.Set(0)
		}
	}
	if m.Tier == 0 && len(p.queue[m.Key]) > 0 {
		// earlier message of this key is in a retry tier: follow it to tier 1.
		return p.route(m, 1, errors.New("key held back"))
	}
	if m.Tier > 0 {
		if q := p.queue[m.Key]; len(q) > 0 && q[0] != m.Seq {
			// not the head for its key: hold it in the same tier.
			if p.cfg.Wait != nil && !m.ReadyAt.IsZero() {
				if d := m.ReadyAt.Sub(p.cfg.Now()); d > 0 {
					p.cfg.Wait(d)
				}
			}
			return p.cfg.Publisher.Publish(clone(m), m.Tier)
		}
		if p.cfg.Wait != nil && !m.ReadyAt.IsZero() {
			if d := m.ReadyAt.Sub(p.cfg.Now()); d > 0 {
				p.cfg.Wait(d)
			}
		}
	}
	err := p.cfg.Handler(m)
	if err == nil {
		p.Metrics.processed.Inc()
		p.release(m)
		return nil
	}
	if IsPermanent(err) {
		return p.dead(m, err)
	}
	if m.Tier >= len(p.cfg.Delays) {
		return p.dead(m, err)
	}
	return p.route(m, m.Tier+1, err)
}

func (p *Processor) route(m Message, tier int, cause error) error {
	out := clone(m)
	out.Tier = tier
	if m.Tier == 0 {
		p.seq++
		out.Seq = p.seq
	}
	out.ReadyAt = p.cfg.Now().Add(p.cfg.Delays[tier-1])
	if err := p.cfg.Publisher.Publish(out, tier); err != nil {
		return err
	}
	if m.Tier == 0 {
		p.queue[m.Key] = append(p.queue[m.Key], out.Seq)
	}
	p.Metrics.retried.WithLabelValues(strconv.Itoa(tier)).Inc()
	return nil
}

func (p *Processor) dead(m Message, cause error) error {
	out := clone(m)
	out.Headers["x-error"] = truncate(cause.Error(), 200)
	out.Headers["x-original-tier"] = strconv.Itoa(m.Tier)
	if err := p.cfg.Publisher.Publish(out, -1); err != nil {
		return err
	}
	p.release(m)
	p.Metrics.dead.Inc()
	return nil
}

func (p *Processor) release(m Message) {
	if m.Tier == 0 {
		return
	}
	q := p.queue[m.Key]
	for i, s := range q {
		if s == m.Seq {
			q = append(q[:i:i], q[i+1:]...)
			break
		}
	}
	if len(q) == 0 {
		delete(p.queue, m.Key)
	} else {
		p.queue[m.Key] = q
	}
}

func clone(m Message) Message {
	h := make(map[string]string, len(m.Headers)+2)
	for k, v := range m.Headers {
		h[k] = v
	}
	m.Headers = h
	return m
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
