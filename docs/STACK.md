# Stack

## Used

| Tool | Why |
|---|---|
| Go >= 1.23 | Oldest supported release line; one toolchain covers build, test and format. |
| Go modules | Dependency management with checksum verification (`go.sum`). |
| github.com/prometheus/client_golang >=1.18,<2 | Prometheus metrics and the `/metrics` HTTP handler. |
| github.com/twmb/franz-go >=1.15,<2 | Allowed Kafka client for the planned adapter; not used by the current code. |
| gofmt + go vet | The canonical formatter and static checks. |
| go test (race detector, cover) | Built-in tests, runnable examples, race detection and coverage. |
| govulncheck | Official scanner that reports only vulnerabilities reachable from the code. |
| gitleaks | Secret scanning. |
| GitHub Actions + Dependabot | CI and weekly dependency updates. |

## Discarded

| Tool | Why not |
|---|---|
| testify | The standard `testing` package keeps test dependencies minimal. |
| Makefile / shell scripts for gates | Not portable to Windows; the gates are a Go program. |
