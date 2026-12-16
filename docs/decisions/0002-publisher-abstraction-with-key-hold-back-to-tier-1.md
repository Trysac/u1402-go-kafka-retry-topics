# Publisher abstraction with key hold-back to tier 1

Status: accepted (generated, pending human review)

## Context

Retry topics with delays can reorder messages of one key. The library must keep per-key order without depending on a live broker in tests.

## Decision

A Processor is broker agnostic and uses a Publisher interface. While a key has a message in a retry tier, new tier-0 messages of that key are re-published to tier 1, behind it. The offset is committed only when Handle returns nil.

## Consequences

Order per key is kept and tests run offline with a fake. A real franz-go adapter is left to callers. Hold-back state is in memory and is lost on restart.
