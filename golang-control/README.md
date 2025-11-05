golang-control
===============

Pure Go control service to benchmark against the Tangent mapper example.

What it does
------------
- Listens on a Unix domain socket (default `/tmp/golang-control.sock`, override with `SOCK` env var)
- Reads newline-delimited JSON logs from clients
- Transforms into the ExampleOutput shape (message, level, seen, duration, service, tags)
- Serializes to JSON using Go's `encoding/json`
- Writes to a blackhole (`io.Discard`) to isolate transformation cost
- Emits per-second metrics to stdout: `ingest_mb_per_s`, `records_per_s`, `total_mb`, `uptime`

Run
---

From this directory:

```bash
go run .
```

Or with a custom socket path:

```bash
SOCK=/tmp/golang-control-bench.sock go run .
```

Send test data (JSONL)
----------------------

Using socat:

```bash
socat - UNIX-CONNECT:/tmp/golang-control.sock < sample.jsonl
```

If your netcat supports Unix sockets:

```bash
nc -U /tmp/golang-control.sock < sample.jsonl
```

Observability
-------------

The service logs per-second throughput metrics, e.g.:

```text
2025/10/28 12:00:00 ingest_mb_per_s=123.456 records_per_s=500000 total_mb=1024.000 uptime=2m0s
```

Use these to compare with Tangent+Wasm by sending the same JSONL workload and comparing `ingest_mb_per_s`.

Expected input format (examples)
--------------------------------

```json
{"msg":"hello","msg":{"level":"info"},"seen":1,"duration":2.5,"source":{"name":"myservice"},"tags":["a","b"]}
{"msg":"world","seen":2,"duration":1.1,"source":{"name":"myservice"}}
```

Notes
-----
- Fields are extracted via dotted-paths when nested (e.g. `source.name`, `msg.level`).
- If a field is missing or of an unexpected type, it is omitted in output.


