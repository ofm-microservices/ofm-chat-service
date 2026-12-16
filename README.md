# OFM Chat Service

Owns chat threads/messages and persistence; realtime owns socket connections.

## Ownership and flow

gRPC API, NATS lifecycle, PostgreSQL/outbox, Kafka CDC, realtime notifications.

## Technologies and libraries

Go, pgx/sqlx, NATS, kafka-go, gRPC, Fx, OTel.

| Library | Role |
|---|---|
| `pgx/v5` and `sqlx` | PostgreSQL driver and SQL convenience layer for the service-owned write model. |
| `google.golang.org/grpc` + protobuf | Typed internal RPC APIs and generated wire contracts. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `nats.go` | NATS connection and JetStream command/event transport. |
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `prometheus/client_golang` / shared metrics | Counters, histograms and `/metrics` exposition. |
| OpenTelemetry SDK + OTLP | Distributed trace creation/export; HTTP/gRPC instrumentation where the service has those boundaries. |
| `go.uber.org/fx` | Explicit dependency composition and lifecycle wiring. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_ENV` | Optional; default is configured in code | Selects the runtime environment. |
| `APP_LOG_LEVEL` | Optional; default is configured in code | Sets the minimum application log level. |
| `APP_NAME` | Optional; default is configured in code | Sets the service name used in startup and telemetry. |
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `CRYPTO_SECRET` | Required | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `CURSOR_SECRET` | Required | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `DB_CONN_MAX_LIFETIME` | Optional; default is configured in code | Maximum lifetime for pooled database connections. |
| `DB_HOST` | Optional; default is configured in code | PostgreSQL hostname. |
| `DB_MAX_IDLE_CONNS` | Optional; default is configured in code | Maximum idle database connections. |
| `DB_MAX_OPEN_CONNS` | Optional; default is configured in code | Maximum database connection pool size. |
| `DB_MIGRATIONS_PATH` | Optional; default is configured in code | Migration source path. |
| `DB_MIGRATIONS_TABLE` | Optional; default is configured in code | Schema version tracking table. |
| `DB_NAME` | Optional; default is configured in code | Database name. |
| `DB_PASSWORD` | Optional; default is configured in code | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `DB_PORT` | Optional; default is configured in code | PostgreSQL port. |
| `DB_SSLMODE` | Optional; default is configured in code | PostgreSQL TLS mode. |
| `DB_USER` | Optional; default is configured in code | Database username. |
| `FILE_SERVICE_ADDRESS` | Optional; default is configured in code | Address of the downstream service gRPC endpoint. |
| `GRPC_HOST` | Optional; default is configured in code | Internal gRPC listener address. |
| `GRPC_PORT` | Optional; default is configured in code | Internal gRPC listener address. |
| `KAFKA_CHAT_CLOSE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_CREATE_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_GROUP_ID` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_CHAT_REALTIME_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_RECOVERY_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_CHAT_RECOVERY_GROUP` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_CHAT_RECOVERY_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `METRICS_ENABLED` | Optional; default is configured in code | Enables or disables the Prometheus endpoint. |
| `METRICS_HOST` | Optional; default is configured in code | Prometheus listener host. |
| `METRICS_PATH` | Optional; default is configured in code | Prometheus scrape path. |
| `METRICS_PORT` | Optional; default is configured in code | Prometheus listener port. |
| `NATS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `NATS_STREAM_CHAT_LIFECYCLE` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_REALTIME` | Optional; default is configured in code | JetStream stream name. |
| `NATS_SUBJECT_CHAT_CLOSE` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_CHAT_CREATE` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_REALTIME` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_URL` | Optional; unset unless needed | NATS server URL. |
| `NATS_USER` | Optional; unset unless needed | NATS authentication credentials. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `SERVICE_VERSION` | Optional; default is configured in code | Version attached to telemetry resource attributes. |
| `TRACING_ENABLED` | Optional; default is configured in code | Enables OpenTelemetry trace export. |
| `TRACING_SAMPLE_RATIO` | Optional; default is configured in code | Fraction of traces sampled. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Services use Uber `zap` structured JSON logs, Prometheus metrics and OpenTelemetry traces. Logs flow through Vector to ClickHouse/Grafana; Prometheus scrapes metrics; OTLP traces flow through the Collector to Tempo/Grafana. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` runs the small unit/config suite. Tests use standard Go testing and selected Ginkgo/Gomega conventions; there is no declared GoMock or Testcontainers dependency, so these are not live broker/database integration tests.

## Local development

```sh
cp .env.example .env
go test ./...
go run ./cmd/chat-service
```

To start the complete local stack, open [ofm-infra](https://github.com/ofm-microservices/ofm-infra) and run `just up`. The service Dockerfile and Helm values are deployment sources.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
