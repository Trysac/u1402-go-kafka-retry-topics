# Security notes

## Threat model

`github.com/Trysac/u1402-go-kafka-retry-topics` is a library. It has no network listener of its own; the Prometheus `Handler()` is an `http.Handler` that the caller mounts.

### Defended

- **Invalid input**: invalid configuration and publish failures are returned as errors; the library does not panic.
- **Lost messages**: offsets are committed by the caller only after `Handle` returns nil, so a crash between publish and commit leads to redelivery rather than loss.
- **Per-key reordering**: later messages of a key are held back while an earlier one is in a retry tier.
- **Supply chain**: dependencies are limited to the Go standard library, `github.com/prometheus/client_golang` and `github.com/twmb/franz-go`, verified through `go.sum`.

### Not defended

- **Metrics endpoint access**: `Metrics.Handler()` has no authentication or access control; the caller must restrict who can reach `/metrics`.
- **Payload content**: message keys, values and error headers are passed through unchanged; the library does not inspect, sanitize or limit their size. Error text placed in headers may expose internal details.
- **Broker security**: TLS, SASL and authorization for Kafka are not handled, because the Kafka adapter is not implemented.
- **Handler behavior**: a handler that hangs or crashes is not isolated by the library.

## Publishing

Releases are git tags served through the Go module proxy and checksum database. No registry token is stored in the repository.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
