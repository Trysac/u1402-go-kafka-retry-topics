# Testing

## Running

```sh
go test -cover .
```

Tests run offline. They use the in-memory fake Broker and do not require Kafka, a network connection or a live service.

## Policy

- Tests assert observable effects: return values, returned errors (`errors.Is`) and the routing of messages to retry tiers, the dead-letter topic and the metrics.
- Fault-injection tests mix transient and permanent failures and check that each message is processed once or dead-lettered, and that per-key order is kept. They run on the in-memory fake only.
- Tests are deterministic: no network and no dependence on test order.
- Real-Kafka tests are not part of this version, because the Kafka adapter is not implemented.

## Layout

Test files sit next to the code they test, in the root package. Fixtures, if any, go in `testdata/`.
