# WKS reference

[Back to the quickstart](../README.md#quickstart)

## Handler contract

WKS sends a batch as protobuf JSON. Kafka byte fields such as `key`, `value`,
and header values are base64 encoded:

```json
{
  "messages": [
    {
      "topic": "orders",
      "partition": 0,
      "offset": "0",
      "headers": [],
      "key": "",
      "value": "eyJvcmRlcl9pZCI6IjEyMyJ9",
      "encoding": 0
    }
  ]
}
```

Return exactly one result for every input message, in the same order:

```json
{"messages":[{"status":2}]}
```

| Status | Meaning |
| --- | --- |
| `2` / `STATUS_SUCCESS` | Processing succeeded; the response may be sent to configured Kafka output. |
| `0` / `STATUS_RETRY` | Retry this record according to the retry policy. |
| `1` / `STATUS_FAILED` | Apply the configured DLQ or explicit drop action. |

If the handler is overloaded, respond with HTTP `429` (optionally with
`Retry-After`) instead of per-record statuses. WKS waits and retries without
using up the retry budget; see [throttling](delivery-and-security.md#throttling-429-and-retry-after).

Always return an explicit status. An omitted status is protobuf enum value zero,
which means retry—not success. See [delivery, retry, and migration semantics](delivery-and-security.md)
before using WKS with production traffic.

The messages are defined in
[`proto/handler/v1/handler.proto`](../proto/handler/v1/handler.proto)
(package `wolvekafka.handler.v1`). Within `v1`, fields are only ever added, and
the JSON above stays stable; an incompatible change would ship as `v2`
alongside it.

Stripped of HTTP boilerplate, that is the whole of a handler:

```python
request = json.loads(body)
results = []

for message in request["messages"]:
    process(base64.b64decode(message["value"]))  # your logic
    results.append({"status": 2})                # 2 = SUCCESS

return json.dumps({"messages": results})
```

The runnable version is [`examples/quickstart/handler.py`](../examples/quickstart/handler.py).

Dependency-free HTTP examples are also available in
[Go](../examples/handlers/go/README.md) and
[Node.js](../examples/handlers/node/README.md). They follow the same batch
contract and include a `/health` endpoint.

### Test a handler without Kafka

You can check a handler with `curl` before running Kafka or WKS. This sends a
batch of two records: a valid order, and a value that is not JSON.

Start your handler, or the quickstart's:

```sh
python examples/quickstart/handler.py
```

Then, in another terminal:

```sh
curl -sS http://localhost:8081/ \
  -H 'Content-Type: application/json' \
  --data '{
    "messages": [
      {"topic": "orders", "partition": 0, "offset": "0", "headers": [], "key": "Y3VzdG9tZXItNw==", "value": "eyJvcmRlcl9pZCI6IjEyMyJ9", "encoding": 0},
      {"topic": "orders", "partition": 0, "offset": "1", "headers": [], "key": "Y3VzdG9tZXItNw==", "value": "bm90IGpzb24=", "encoding": 0}
    ]
  }'
```

The quickstart handler answers with one result per record, in the same order.
The first succeeded (`2`) and the second failed (`1`):

```json
{"messages": [{"status": 2}, {"status": 1}]}
```

If your handler returns a different number of results, WKS treats the whole call
as failed and retries it. To send your own data, encode it with
`printf '%s' '{"order_id":"123"}' | base64`.

### gRPC handlers

A handler can be a gRPC service instead of an HTTP endpoint. It implements one
unary method from `handler.proto`, using the same messages and per-record
statuses as the JSON contract:

```proto
service HandlerService {
  rpc Handle(LambdaRequest) returns (LambdaResponse);
}
```

WKS calls `/wolvekafka.handler.v1.HandlerService/Handle`. Point a lambda at it
with a `grpc://` URL (plaintext) or `grpcs://` (TLS, verified against the
system roots):

```json
"lambdas": [{"url": "grpc://orders-handler:9090", "timeout_ms": 10000}]
```

Runnable Python and Go handlers are in [`examples/grpc`](../examples/grpc/README.md).

The URL is `host:port` only. One consumer can mix HTTP and gRPC lambdas, so you
can move traffic over gradually with weights. `timeout_ms` becomes the call's
gRPC deadline, and trace context travels in the call metadata.

Call-level errors map to the same outcomes as HTTP:

| gRPC status | Treated as |
| --- | --- |
| `OK` | Per-record statuses apply, as with HTTP `2xx` |
| `RESOURCE_EXHAUSTED` | Throttled, like `429`; waits `RetryInfo.retry_delay` if set |
| `UNAVAILABLE` with `RetryInfo` | Throttled, like `503` with `Retry-After` |
| `UNIMPLEMENTED`, `UNAUTHENTICATED`, `PERMISSION_DENIED` | Failed attempt, logged as a misconfigured handler |
| Anything else | Failed attempt, retried under the `retry_policy` |

Throttling waits are capped at five minutes and do not use up the retry budget.
Report a bad record with a per-record `STATUS_FAILED`, not a call-level error,
so the rest of the batch still succeeds.

Deploying gRPC handlers:

- **Spread load across replicas.** gRPC keeps one long-lived connection, which
  a regular Kubernetes Service pins to a single pod. WKS resolves the host
  through DNS and balances calls round-robin across every address, so give
  handlers a [headless Service](https://kubernetes.io/docs/concepts/services-networking/service/#headless-services)
  (`clusterIP: None`).
- **Let new replicas join.** WKS re-resolves DNS when a connection breaks. Set
  `MaxConnectionAge` (for example five minutes) on the handler's gRPC server so
  connections recycle and newly started pods begin receiving calls.
- **Message size.** gRPC servers reject requests over 4 MiB by default. Keep the
  consumer's `batch.max_bytes` below the server's limit, or raise the limit.

## Configuration

A minimal configuration looks like this:

```json
{
  "cluster": {
    "bootstrap_servers": ["kafka:9092"]
  },
  "consumers": [
    {
      "group_id": "orders-handler",
      "topics": ["orders"],
      "lambdas": [{"url": "http://orders-api:8080/events"}],
      "batch": {
        "max_messages": 100,
        "max_bytes": 1048576,
        "max_wait_ms": 500
      },
      "retry_policy": {
        "exponential_backoff": {
          "initial_backoff_ms": 100,
          "max_backoff_ms": 5000,
          "multiplier": 2
        },
        "dlq": {"topic": "orders.dlq"}
      }
    }
  ]
}
```

Important options:

- `cluster`: bootstrap servers plus optional SASL/PLAIN, SCRAM-SHA-256/512,
  [OAUTHBEARER](delivery-and-security.md#oauth-oauthbearer),
  [AWS MSK IAM](delivery-and-security.md#aws-msk-iam), TLS, and mTLS settings.
- `lambdas`: one or more HTTP or [gRPC](#grpc-handlers) targets with optional
  weights. Retries select a target again so a failed peer does not permanently
  pin a batch. Each target takes an optional `timeout_ms` (default 30000,
  maximum 900000) for one request, including reading the response. A timed-out request is retried
  under the consumer's `retry_policy`, so handlers that run long should be
  idempotent. A pending rebalance cancels the in-flight request regardless of
  `timeout_ms`, so a slow handler cannot hold partitions past a rebalance.
- `batch`: maximum messages, bytes, and fetch wait. Processing is ordered per
  worker.
- `parallel`: worker count for higher throughput; it may reorder processing
  within a partition. It is mutually exclusive with `batch`.
- `retry_policy`: exponential backoff followed by an explicit `dlq` or `drop`
  action. Without a terminal action, unresolved input remains uncommitted.
- Output policy: omit output or select `drop`; use `kafka` to publish successful
  handler responses to another topic.

WKS watches the configuration file and applies valid content changes without a
process restart. Unknown fields are rejected. The protobuf definitions under
[`proto/configs`](../proto/configs) are the complete schema; the operational and
security details are in [`docs/delivery-and-security.md`](delivery-and-security.md).

## Delivery, ordering, and failure handling

WKS provides **at-least-once delivery**. It commits input offsets only after the
handler result is resolved, required Kafka output succeeds, and any explicit
drop or durable DLQ action completes. A crash or partial output/DLQ write before
the input commit can cause duplicates. Handlers should be idempotent, commonly
using topic/partition/offset or a business key for deduplication.

Ordering depends on the execution mode you choose. In `batch` mode records are
processed in order. `parallel` mode trades that for throughput: workers may
process records from the same partition concurrently, so per-partition order is
not preserved. Pick `batch` when downstream correctness depends on order.

Rebalances, partial handler results, output failures, and restart/replay
behavior are covered by unit, race, and real-Kafka integration tests.

## Observability

WKS exports OpenTelemetry metrics and serves them for Prometheus on
`:8080/metrics`, where they appear with underscore separators:

| Metric | Meaning |
| --- | --- |
| `wks.kafka.messages_processed` | Records successfully processed and committed |
| `wks.kafka.messages_dead_lettered` | Records dead-lettered and committed |
| `wks.kafka.messages_dropped` | Records explicitly dropped and committed |
| `wks.lambda.duration_ms` | Handler invocation latency, as a histogram |
| `wks.lambda.failures`, `wks.lambda.retries` | Handler errors and retry attempts |
| `wks.lambda.throttled` | Handler throttling responses (429, or 503 with `Retry-After`), by `transport` and `http.status_code` or `rpc.grpc.status_code` |
| `wks.kafka.commit_errors`, `wks.output.errors` | Offset commit and output policy failures |
| `wks.consumers.configured`, `wks.jobs.inflight` | Active consumer groups and in-flight jobs |
| `wks.config.applied_total` | Configuration reloads applied at runtime |
| `wks.kafka.consumer_lag` | Records not yet committed, by `consumer`, `topic`, and `partition` |
| `wks.kafka.consumer_lag_seconds` | Age of the oldest record not yet committed; zero when caught up |
| `wks.kafka.partitions_assigned` | Partitions this process owns, by `consumer` and `topic` |
| `wks.kafka.partition.blocked_seconds` | Time since the handler first failed the oldest unresolved record, by `consumer`, `topic`, and `partition`; absent when nothing is blocked |
| `wks.kafka.partition.blocked_attempts` | Failed attempts on that record |
| `wks.kafka.partition.blocked_records` | Unresolved records in the batch holding the partition |

See [blocked partitions](observability.md#blocked-partitions) for the alert rule.
Lag metrics are on by default. See [consumer lag](observability.md#consumer-lag)
for how they are measured and how to reduce series count on large topics.

[`WKS-Grafana.json`](../WKS-Grafana.json) is a ready-to-import dashboard built on
these metrics.

WKS also propagates W3C trace context from Kafka record headers to the handler
request (`traceparent`) and can export spans over OTLP. See
[distributed tracing](observability.md#distributed-tracing).
