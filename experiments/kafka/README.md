# Consumer-side merge experiment

`compare_merge.py` runs the existing Loader query stages with either immediate
Kafka writes or consumer-side document merging. It does not alter the Prefect
deployment or production loading path.

```sh
tmp/kafka-merge-venv/bin/python experiments/kafka/compare_merge.py --sample-percent 5
```

Dependencies: pymgclient, confluent-kafka, opensearch-py, pyyaml,
requests-aws4auth, boto3. Local endpoints are fixed intentionally:
Memgraph `127.0.0.1:17689`, Kafka `127.0.0.1:19092`, and a two-data-node
OpenSearch cluster at `http://127.0.0.1:19204`.

The source specification is the local general-commons query-pairs checkout's
`indices.yaml`. A manifest records its SHA256, sampled internal IDs, and settings.
Five percent means the first 5% of each query's root-node label, rounded up; it
does not mean a random 5% of final documents. Updates outside the initial sample
are excluded in **both** modes. Static/model indexes are fully loaded. About-page
documents retain the existing direct single-write path.

Both modes use four concurrent index tasks, four query subprocesses, and four
shared Kafka consumer subprocesses. Documents are consistently routed by ID.
Batch limits are 5,000 documents and about 5 MiB of document JSON.

## Completion contract

The loader sends partial results in its original stage order. Consumers send
receipt acknowledgements for flow control; these are not durable write ACKs in
merge mode. The producer sends an explicit per-index `complete` message to every
partition after all its queries have succeeded. Each consumer then bulk-indexes
its complete documents once and returns a completion ACK. The parent requires
all four completion ACKs before refresh/count verification.

Objects merge recursively; arrays, nulls, and scalar values replace earlier
values. Update-only rows never create documents without an initial row. An
initial row replaces previous content, preserving existing index-operation
semantics. No time window is treated as proof of completion.

This is a local, fail-fast experiment, **not a production recovery protocol**.
Fresh topics and fresh `bench_merge_*` indexes isolate each run. No Kafka offsets
are committed while state lives only in memory; consumer failure fails the run.
Consumers have a 3 GiB peak-RSS guard on macOS. Each fresh benchmark index is
deleted after its count and hashes are recorded, avoiding accumulated shard/heap
pressure between trials. Kafka topics are not automatically deleted.

## Measurements

Each mode records per-index load wall time (through final refresh), query wall
time, consumer merge/write duration, write-operation count, and consumer peak
RSS. Consumer durations are sums across processes and **not** elapsed wall time.
Overall mode duration includes content validation and setup of individual
indexes. Final `_id` and `_source` hashes are compared both exactly and with array
order normalized because Cypher collection order may vary between executions.
Independent query runs can vary; report query timing alongside total timing and
do not extrapolate a 5% sample linearly to full-load duration.
