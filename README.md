<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query RabbitMQ Queues, Topology and Streams With SQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-rabbitmq/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-rabbitmq/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-rabbitmq/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-rabbitmq?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/rabbitmq/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-rabbitmq</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The RabbitMQ management UI shows one broker one page at a time. This worker turns the
**RabbitMQ Management HTTP API** into SQL tables in DuckDB: queue depth and consumers,
the exchange-to-queue routing graph, connections, channels, users and permissions,
policies, shovels and federation upstreams (credentials masked), node alarms and health
checks. Join them with each other and with anything else DuckDB reads, and read the
messages in a **stream without consuming them**.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/rabbitmq/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'rabbitmq' AS rabbitmq (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-rabbitmq'
);

-- Cluster name, version and message backlog at a glance
SELECT cluster_name, rabbitmq_version, messages_ready,
  messages_unacknowledged, queues, connections
FROM rabbitmq.main.overview();

-- Resource alarms, memory headroom and partitions per node
SELECT name, mem_alarm, disk_free_alarm,
  round(100.0 * mem_used / mem_limit, 1) AS mem_pct, fd_used,
  len(partitions) AS partitions
FROM rabbitmq.main.nodes()
ORDER BY name;

-- Virtual hosts ordered by backlog
SELECT name, default_queue_type, messages_ready, messages_unacknowledged
FROM rabbitmq.main.vhosts()
ORDER BY messages_ready DESC NULLS LAST, name;
```

## Secrets and configuration

Every function that talks to the broker reads a DuckDB secret of type `rabbitmq`:

| Field | Meaning |
|---|---|
| `MANAGEMENT_URL` | Management plugin root: `http://rabbit:15672`, or `https://ops.example.com/rabbitmq` behind a path prefix. `/api/...` is appended. |
| `USERNAME` / `PASSWORD` | Basic auth. A `monitoring` user can read most listings; `users`, `permissions`, `topic_permissions` and `definitions_summary` need `administrator`. Password redacted. |
| `BEARER_TOKEN` | OAuth 2 access token (rabbitmq_auth_backend_oauth2), sent as `Authorization: Bearer …`; for AMQP it is sent as the password. Redacted. |
| `AMQP_URL` | AMQP 0-9-1 URL for `stream_messages`, e.g. `amqp://user:pass@rabbit:5672/` or `amqps://…`. The vhost argument overrides its path; without user info, `USERNAME`/`PASSWORD` (or the token) are used. Redacted. |
| `TLS_CA_CERT` | PEM CA bundle for HTTPS and AMQPS. |
| `TLS_CLIENT_CERT` / `TLS_CLIENT_KEY` | PEM client certificate and key for mutual TLS (key redacted). |
| `TLS_SERVER_NAME` | Name to verify instead of the URL host. |
| `TLS_SKIP_VERIFY` | `'true'` disables certificate verification (testing only). |

```sql
-- Two brokers; pick one per call with secret_name.
CREATE SECRET prod (TYPE rabbitmq, MANAGEMENT_URL 'https://rabbit-prod:15671', BEARER_TOKEN '...',
                    TLS_CA_CERT '-----BEGIN CERTIFICATE-----...');
CREATE SECRET staging (TYPE rabbitmq, MANAGEMENT_URL 'http://rabbit-staging:15672', USERNAME 'monitor', PASSWORD '...');

SELECT * FROM rabbitmq.main.overview(secret_name := 'staging');
```

Credentials never enter table-function state or logs. Requests that get **429, 502, 503 or
504** are retried with exponential backoff (5 attempts), honouring `Retry-After`. A health
check's own `503 {"status":"failed"}` is an answer, not an outage: it becomes a row with
`ok = false`. Other errors carry the HTTP status and the broker's `error`/`reason`.

## Documentation

- **[Orchard: Query RabbitMQ Queues, Topology and Streams With SQL](https://query.farm/products/orchard/connectors/rabbitmq/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/rabbitmq/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
