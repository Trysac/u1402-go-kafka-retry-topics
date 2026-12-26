# go-kafka-retry-topics

[![Go Reference](https://pkg.go.dev/badge/github.com/Trysac/u1402-go-kafka-retry-topics.svg)](https://pkg.go.dev/github.com/Trysac/u1402-go-kafka-retry-topics)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![CI](https://github.com/Trysac/u1402-go-kafka-retry-topics/actions/workflows/ci.yml/badge.svg)](https://github.com/Trysac/u1402-go-kafka-retry-topics/actions/workflows/ci.yml)

Kafka consumer with tiered retry topics of growing delay, a dead-letter topic, per-key ordering and Prometheus metrics

## Problem

A Kafka consumer that fails on one message either blocks its partition or loses the message. Tiered retry topics with growing delay unblock the main flow, but they can reorder messages that share a key. This library implements the retry-topic pattern while keeping per-key order, routing permanent failures to a dead-letter topic, and exposing Prometheus metrics.

## Install

```sh
go get github.com/Trysac/u1402-go-kafka-retry-topics
```

Requires Go 1.23 or newer. The only module dependencies are `github.com/prometheus/client_golang` (>=1.18, <2) for metrics and `github.com/twmb/franz-go` (>=1.15, <2) as the allowed Kafka client; the franz-go adapter is not included in the current code, so the library runs against its abstract Broker interface and the in-memory fake.

## Usage

```go
import (
	"net/http"
	"time"

	"github.com/Trysac/u1402-go-kafka-retry-topics"
)

p, _ := gokafkaretrytopics.New(gokafkaretrytopics.Config{Delays: []time.Duration{time.Second, 10 * time.Second}, Handler: handle, Publisher: pub})
err := p.Handle(gokafkaretrytopics.Message{Key: "k", Value: []byte("v")})
if err == nil {
	// the message was handled or re-published; the offset may be committed
}
http.Handle("/metrics", p.Metrics.Handler())
```

## Public API

- `New(Config) (*Pipeline, error)`: builds a pipeline. `Config.Delays` lists the delay of each retry tier in order (for example 1s, 10s). `Config.Handler` processes a `Message`. `Config.Publisher` re-publishes messages to retry and dead-letter topics through the Broker interface.
- `(*Pipeline).Handle(Message) error`: processes one message. Transient handler failures move the message to the next retry tier; permanent failures are sent to the dead-letter topic with error headers. A nil error means the message was handled or safely re-published, so its offset may be committed.
- `Message`: carries `Key` and `Value`.
- `Metrics.Handler()`: returns an `http.Handler` exposing processed, retried-per-tier, dead-lettered and delay-lag metrics.
- Ordering: while a key has a message in a retry tier, later messages with that key are held back and are not processed before it.
- Limits: the retry delays are only as precise as the consumer's polling. The in-memory Broker is the only backend in this version. The fault-injection suite runs only against that fake; real Kafka mode (`KAFKA_BROKERS`) is not implemented.
- Errors: invalid configuration and publish failures are returned as errors; the library does not panic on input.

## Why not a plain retry loop?

A blocking retry loop stalls the whole partition while one message is retried. Retry topics with growing delay keep the main flow moving, and this library adds per-key holding so that retries do not reorder messages of the same key.

## Documentation

- [Architecture](docs/ARCHITECTURE.md) and [decisions](docs/decisions/)
- [Testing](docs/TESTING.md) and [security](docs/SECURITY.md)
- [Project record](docs/PROJECT.md) and [stack](docs/STACK.md)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

## License

[MIT](LICENSE) (c) 2026 Miguel Gomez
