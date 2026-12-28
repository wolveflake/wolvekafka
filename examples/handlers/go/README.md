# Go HTTP handler

This handler uses only the Go standard library. From this directory, run:

```sh
go run .
```

It listens on port `8081`. `GET /health` returns `200 OK`. `POST /` accepts
the [WKS batch contract](../../../docs/reference.md#handler-contract) and
returns one explicit status for each message in the same order. The example
returns `2` (`SUCCESS`) when a message value contains a JSON object and `1`
(`FAILED`) when it does not. The base64 `value` field is decoded into `[]byte`
by `encoding/json`; the protobuf JSON `offset` remains a string.

For example, this request contains one valid JSON message:

```sh
curl -sS -X POST http://127.0.0.1:8081 \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"topic":"orders","partition":0,"offset":"0","key":"","value":"eyJvcmRlcl9pZCI6IjEyMyJ9","encoding":0}]}'
```

The response is:

```json
{"messages":[{"status":2}]}
```

Run the tests from this directory with `go test .`.
