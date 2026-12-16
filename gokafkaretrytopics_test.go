package gokafkaretrytopics_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	g "github.com/Trysac/u1402-go-kafka-retry-topics"
)

type fakePub struct {
	msgs map[int][]g.Message
	fail bool
}

func (f *fakePub) Publish(m g.Message, tier int) error {
	if f.fail {
		return errors.New("down")
	}
	if f.msgs == nil {
		f.msgs = map[int][]g.Message{}
	}
	f.msgs[tier] = append(f.msgs[tier], m)
	return nil
}

var t0 = time.Unix(1000, 0)

func mk(h g.Handler, p g.Publisher) *g.Processor {
	pr, err := g.New(g.Config{Delays: []time.Duration{time.Second, 10 * time.Second, time.Minute}, Handler: h, Publisher: p, Now: func() time.Time { return t0.Add(5 * time.Second) }})
	if err != nil {
		panic(err)
	}
	return pr
}

func TestConfig(t *testing.T) {
	if _, err := g.New(g.Config{}); !errors.Is(err, g.ErrInvalidConfig) {
		t.Fatal(err)
	}
	pr, err := g.New(g.Config{Delays: []time.Duration{1}, Handler: func(g.Message) error { return nil }, Publisher: &fakePub{}})
	if err != nil || pr == nil {
		t.Fatal(err)
	}
}

func TestTransientTiersThenDead(t *testing.T) {
	p := &fakePub{}
	pr := mk(func(g.Message) error { return errors.New("boom") }, p)
	m := g.Message{Key: "k"}
	for i := 0; i < 4; i++ {
		if err := pr.Handle(m); err != nil {
			t.Fatal(err)
		}
		if i < 3 {
			m = p.msgs[i+1][0]
			if m.Tier != i+1 {
				t.Fatal(m.Tier)
			}
		}
	}
	if len(p.msgs[-1]) != 1 || p.msgs[-1][0].Headers["x-error"] != "boom" {
		t.Fatal(p.msgs)
	}
}

func TestPermanent(t *testing.T) {
	p := &fakePub{}
	pr := mk(func(g.Message) error { return g.Permanent(errors.New(strings.Repeat("x", 300))) }, p)
	if err := pr.Handle(g.Message{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if len(p.msgs[-1]) != 1 || len(p.msgs[-1][0].Headers["x-error"]) != 200 || len(p.msgs[1]) != 0 {
		t.Fatal(p.msgs)
	}
	if !g.IsPermanent(g.Permanent(errors.New("a"))) || g.IsPermanent(errors.New("a")) {
		t.Fatal("IsPermanent")
	}
	if g.Permanent(errors.New("a")).Error() != "a" {
		t.Fatal("msg")
	}
}

func TestPerKeyOrdering(t *testing.T) {
	p := &fakePub{}
	var order []string
	fail := true
	pr := mk(func(m g.Message) error {
		if string(m.Value) == "a" && fail {
			return errors.New("t")
		}
		order = append(order, string(m.Value))
		return nil
	}, p)
	_ = pr.Handle(g.Message{Key: "k", Value: []byte("a")})
	_ = pr.Handle(g.Message{Key: "k", Value: []byte("b")})
	_ = pr.Handle(g.Message{Key: "z", Value: []byte("c")})
	if len(order) != 1 || order[0] != "c" || len(p.msgs[1]) != 2 {
		t.Fatal(order, p.msgs)
	}
	fail = false
	_ = pr.Handle(p.msgs[1][0])
	_ = pr.Handle(p.msgs[1][1])
	if strings.Join(order, "") != "cab" {
		t.Fatal(order)
	}
	// key released
	_ = pr.Handle(g.Message{Key: "k", Value: []byte("d")})
	if order[len(order)-1] != "d" {
		t.Fatal(order)
	}
}

func TestPublishFailureNoCommit(t *testing.T) {
	p := &fakePub{fail: true}
	pr := mk(func(g.Message) error { return errors.New("t") }, p)
	if err := pr.Handle(g.Message{Key: "k"}); err == nil {
		t.Fatal("expected error so offset is not committed")
	}
	pr2 := mk(func(g.Message) error { return g.Permanent(errors.New("p")) }, p)
	if err := pr2.Handle(g.Message{Key: "k"}); err == nil {
		t.Fatal("expected error")
	}
	// retry after publisher recovers
	p.fail = false
	if err := pr.Handle(g.Message{Key: "k"}); err != nil {
		t.Fatal(err)
	}
}

func TestDeadLetterReleasesKey(t *testing.T) {
	p := &fakePub{}
	calls := 0
	pr := mk(func(m g.Message) error {
		calls++
		if calls == 1 {
			return errors.New("t")
		}
		return g.Permanent(errors.New("p"))
	}, p)
	_ = pr.Handle(g.Message{Key: "k"})
	_ = pr.Handle(p.msgs[1][0])
	p.msgs = nil
	_ = pr.Handle(g.Message{Key: "k"})
	if len(p.msgs[-1]) != 1 {
		t.Fatal(p.msgs)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	p := &fakePub{}
	n := 0
	pr := mk(func(g.Message) error {
		n++
		switch n {
		case 1:
			return errors.New("t")
		case 2:
			return nil
		}
		return g.Permanent(errors.New("p"))
	}, p)
	_ = pr.Handle(g.Message{Key: "a"})
	_ = pr.Handle(p.msgs[1][0])
	_ = pr.Handle(g.Message{Key: "b"})
	rec := httptest.NewRecorder()
	pr.Metrics.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"kafka_retry_processed_total 1",
		`kafka_retry_retried_total{tier="1"} 1`,
		"kafka_retry_dead_lettered_total 1",
		"kafka_retry_delay_lag_seconds 0",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in %s", want, body)
		}
	}
}

func TestFaultInjection(t *testing.T) {
	p := &fakePub{}
	done := map[string][]int{}
	pr := mk(func(m g.Message) error {
		v := int(m.Value[0])
		if v%5 == 0 && m.Tier == 0 {
			return errors.New("t")
		}
		if v%7 == 0 {
			return g.Permanent(errors.New("p"))
		}
		done[m.Key] = append(done[m.Key], v)
		return nil
	}, p)
	total := 40
	for i := 1; i <= total; i++ {
		_ = pr.Handle(g.Message{Key: string(rune('a' + i%3)), Value: []byte{byte(i)}})
	}
	for tier := 1; tier <= 3; tier++ {
		q := p.msgs[tier]
		p.msgs[tier] = nil
		for _, m := range q {
			_ = pr.Handle(m)
		}
	}
	count := len(p.msgs[-1])
	for _, l := range done {
		count += len(l)
	}
	if count != total {
		t.Fatalf("lost: %d of %d", count, total)
	}
}
