# Architecture

## Purpose

`github.com/Trysac/u1402-go-kafka-retry-topics` is a Go library for Kafka consumers. It provides tiered retry topics with growing delay, a dead-letter topic, per-key ordering and Prometheus metrics. It depends on an abstract Broker interface; an in-memory fake implements it.

## Shape

```text
caller code --> package gokafkaretrytopics (repository root)
                    |
                    +-- Pipeline: Handle(Message) classifies failures and routes messages
                    +-- Broker interface, with an in-memory fake
                    +-- Metrics: Prometheus collectors and Handler()
```

- **Public API**: the exported identifiers of the root package (`New`, `Config`, `Pipeline`, `Message`, `Metrics`). Unexported identifiers may change without a major version.
- **Failure routing**: handler failures are classified as transient or permanent. Transient failures go to the next retry tier; permanent failures go to the dead-letter topic with error headers.
- **Ordering**: a key with a message in a retry tier holds back its later messages.
- **Offsets**: the caller commits an offset only after `Handle` returns nil, which happens after the message is handled or re-published.
- **Errors**: invalid input and publish failures are returned as errors. The library does not panic on input.

## Not included

The franz-go adapter and the real-Kafka mode selected by `KAFKA_BROKERS` are not implemented. Only the in-memory fake Broker is available.

## Decisions

Architecture decisions are recorded in [decisions/](decisions/) as numbered ADRs.
