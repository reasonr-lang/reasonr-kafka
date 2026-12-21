# ReasonR Kafka adapters

[![CI](https://github.com/reasonr-lang/reasonr-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/reasonr-lang/reasonr-kafka/actions/workflows/ci.yml) [![coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Freasonr-lang%2Freasonr-site%2Fstatus%2Freasonr-kafka%2Fcoverage.json)](https://reasonr.dev/status/) [![tests](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Freasonr-lang%2Freasonr-site%2Fstatus%2Freasonr-kafka%2Ftests.json)](https://reasonr.dev/status/) [![release](https://img.shields.io/github/v/tag/reasonr-lang/reasonr-kafka?filter=v*&label=release)](https://github.com/reasonr-lang/reasonr-kafka/tags) [![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE) [![Go reference](https://pkg.go.dev/badge/github.com/reasonr-lang/reasonr-kafka.svg)](https://pkg.go.dev/github.com/reasonr-lang/reasonr-kafka)

The Kafka bus of the ReasonR engine and the `kafka` transport of external requests, on franz-go: an idempotent producer, `acks=all`, partitioning by key compatible with the Java client (murmur2).

The standard `reasonrd` distribution ([reasonr-engine](https://github.com/reasonr-lang/reasonr-engine)) includes the adapters. A server of your own imports the package:

```go
import _ "github.com/reasonr-lang/reasonr-kafka/src" // bus, integrations.<System>, notifications.hub: { type: kafka }
```

## Contracts

It requires the contract of plugins alone (`reasonr-engine/port`): imports `port` and `port/registry`; tests: `port/porttest` (the bus and transport suites). The bus gets ready messages (topic, CloudEvents attributes, body) and the request transport ready requests (topic, key, attributes, body).

## Layout

| Path | What is in it |
|---|---|
| `src/publisher.go` | The bus: a ready message is a record with ce_* headers |
| `src/requests.go` | The request transport: a ready request is a record in the system's topic |
| `src/hub.go` | The notification hub: one topic every instance writes and reads from its end |
| `src/client.go` | Connections, TLS, SASL, topic creation |
| `src/register.go` | The `bus` and `integrations` factories |
| `docs` | The documentation |

## Documentation

- [Configuration](docs/configuration.md)
- [Messages](docs/messages.md)
- [Development and tests](docs/development.md)
