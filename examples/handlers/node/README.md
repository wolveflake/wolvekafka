# Node.js HTTP handler

This handler uses only the Node.js standard library. From this directory, run:

```sh
node server.js
```

It listens on port `8081`. `GET /health` returns `200 OK`. `POST /` accepts the
[WKS batch contract](../../../docs/reference.md#handler-contract) and returns
one explicit status for each message in the same order: `2` (`SUCCESS`) when the
value contains a JSON object and `1` (`FAILED`) when it does not. Put your own
logic in `processOrder`.

To try it without Kafka, use the
[sample curl request](../../../docs/reference.md#test-a-handler-without-kafka).

To receive records from WKS, set the consumer's `lambdas` URL to an address WKS
can reach, such as `http://localhost:8081/` when both run on the same machine:

```json
"lambdas": [{"url": "http://localhost:8081/"}]
```

From the quickstart's containers, use `http://host.docker.internal:8081/` with
Docker Desktop.

Run the tests with `node --test`. They need Node.js 18 or later.
