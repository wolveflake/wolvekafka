# Benchmarks and capacity planning

Short answer to "isn't HTTP slow?": the transport is rarely what limits WKS.
With batches of 100, one WKS process delivered 60,000 to 80,000 records per
second on a laptop, over HTTP or gRPC. How many records go in each call, and how
long your handler takes, matter far more.

## Results

Measured on 1 January 2027 from the code being prepared for v0.3.0, with
256-byte values, 10 partitions, 10 workers, and a handler that does no work
unless stated. Each figure is the median of three runs.

| Scenario | Handler | Records/s | p50 | p95 | p99 | WKS CPU per 1,000 records |
| --- | --- | --- | --- | --- | --- | --- |
| Clear a backlog, batches of 100 | HTTP | 71,222 | – | – | – | 16.9 ms |
| Clear a backlog, batches of 100 | gRPC | 70,128 | – | – | – | 10.1 ms |
| Clear a backlog, one record per call | HTTP | 857 | – | – | – | 690 ms |
| Clear a backlog, one record per call | gRPC | 934 | – | – | – | 568 ms |
| Clear a backlog, one record per call, 20 ms handler | HTTP | 305 | – | – | – | 1,107 ms |
| Steady 200 records/s, one record per call | HTTP | 200 | 2.4 ms | 4.7 ms | 9.2 ms | 1,464 ms |
| Steady 200 records/s, one record per call | gRPC | 200 | 2.3 ms | 4.1 ms | 7.7 ms | 1,613 ms |

Latency is from producing a record to the handler receiving it. It is not shown
for backlogs, where it only measures how long a record waited in the queue.

**What this shows**

- HTTP and gRPC are close next to the effect of batching. gRPC used less WKS CPU
  when clearing backlogs, because it skips JSON and base64, and it can be faster
  when CPU is short.
- Batching matters most. One record per call means one offset commit per record,
  so batches of 100 were 75 to 100 times faster.
- CPU per record looks high at low rates because it includes WKS's fixed
  background work, spread over few records.

**What to keep in mind**

Everything ran on one laptop: an Intel Core i7-1068NG7 (4 cores, 8 threads) with
Kafka 4.1.0 as a single broker in Docker Desktop, no replication, and no TLS.
Docker Desktop adds latency to every Kafka request, and the producer, broker,
handler, and WKS shared the same CPUs. Treat the numbers as a comparison between
settings, not as a promise for your cluster.

Results also shift between sessions on the same laptop. A second set, run later
that day, cleared batches of 100 at 61,581 records per second over HTTP and
77,818 over gRPC, and its steady-rate p99 latency was 21 to 30 ms. The same code
as the table gave the same batch speeds in that session, so the difference came
from the machine.

Memory was checked separately on Linux: with a 256 MiB limit, the Helm chart's
default, WKS cleared 1,000,000 records in batches of 100 and peaked at 92 MiB.
Larger records need more.

These runs do not cover broker failures, long soak tests, large records, or many
consumers in one process.

## Run it yourself

You need Docker and Bazelisk:

```sh
scripts/bench/run.sh                     # every scenario once, about 2 minutes
scripts/bench/run.sh --repeat=3          # the median of three, as above
scripts/bench/run.sh --scenario=steady   # only matching scenarios
```

The script builds WKS, starts a temporary Kafka container on port 19092, and
removes it afterwards. Close other programs first: latency in particular is
sensitive to anything else using the CPU.

## Plan your capacity

Each worker handles one batch at a time, so:

```text
records per second = workers × records per batch ÷ (handler time + overhead)
```

Overhead is the time WKS spends outside your handler, mostly the call itself and
the offset commit. It was about 12 ms in these runs; measure your own by running
WKS against your cluster with a fast handler.

The formula matches the 20 ms scenario: 10 workers × 1 record ÷ (20 + 12 ms) is
312 records per second, and the measured result was 305.

**Example.** You need 5,000 records per second, and your handler takes 50 ms for
a batch of 20:

1. One worker handles 20 ÷ (50 + 12 ms), about 320 records per second.
2. You need 5,000 ÷ 320, about 16 workers.
3. Plan for 70% use so you can catch up after a restart: about 23 workers.

**Then set:**

- **Partitions:** at least as many as the total number of workers. Extra workers
  sit idle, because Kafka gives each partition to one worker.
- **Pods:** total workers divided by workers per process. A `batch` consumer runs
  10 workers per process; a `parallel` consumer runs `parallelism` workers and
  sends one record per call.
- **Batch size:** raise `batch.max_messages` before adding workers, if your
  handler can process records together. Low-traffic topics may still see small
  batches.
- **CPU:** multiply your rate by the CPU per 1,000 records for the closest
  scenario. The chart's default limit of 200m is meant for light traffic.

Watch [consumer lag](observability.md#consumer-lag) after you deploy. If it keeps
growing at normal traffic, you need more workers, bigger batches, or a faster
handler.
