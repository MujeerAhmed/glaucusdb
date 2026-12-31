# GlaucusDB

A single-binary, open-source time-series database with a KairosDB-compatible API.

GlaucusDB aims to replace the KairosDB + Cassandra/ScyllaDB pair with one process:
no second database to run, and no compaction storms. In the myth, Glaucus is the
sea god who fell for Scylla.

> **Status: early development.** The single-node engine and a subset of the Kairos
> API work. It is not ready for production data.

## Design

- **Write path:** points are appended to a write-ahead log and held in an in-memory
  buffer, then flushed to immutable Parquet files.
- **Time partitions:** files are grouped by time window (one day by default). A
  closed window is never rewritten.
- **Retention drops files:** expiring data deletes whole partitions, so there are
  no tombstones.
- **Last write wins:** writing the same series and timestamp again replaces the
  earlier value.

## Quick start

```bash
cargo run --release -- --data-dir ./glaucus-data
```

Write points:

```bash
curl -X POST localhost:8080/api/v1/datapoints -d '[{
  "name": "cpu.load",
  "tags": {"host": "web1"},
  "datapoints": [[1767000000000, 0.5], [1767000030000, 0.7]]
}]'
```

Query them:

```bash
curl -X POST localhost:8080/api/v1/datapoints/query -d '{
  "start_relative": {"value": 1, "unit": "hours"},
  "metrics": [{
    "name": "cpu.load",
    "group_by": [{"name": "tag", "tags": ["host"]}],
    "aggregators": [{"name": "avg", "sampling": {"value": 1, "unit": "minutes"}}]
  }]
}'
```

Run `glaucusdb --help` for all options (partition width, flush thresholds,
retention, WAL fsync).

## Kairos API coverage

| Endpoint | Status |
|---|---|
| `POST /api/v1/datapoints` | Numeric values only; no gzip bodies yet |
| `POST /api/v1/datapoints/query` | Absolute and relative times, tag filters, `group_by` tag |
| `GET /api/v1/metricnames` | Supported |
| `GET /api/v1/health/check` | Supported |
| `GET /api/v1/version` | Supported |

Aggregators: `avg`, `sum`, `min`, `max`, `count`, `first`, `last`, with
`align_sampling` and `align_start_time`. Months and years are fixed at 30 and 365
days.

## Known limits

- Single node, no replication, no authentication (it binds to localhost by default).
- Queries scan every file in the matching time partitions; there is no index or
  predicate pushdown yet.
- Small files within a partition are not merged yet.
- By default the write-ahead log is not fsynced per write, so a power failure can
  lose the last moments of data. Use `--sync-wal` to trade throughput for safety.

## Roadmap

1. Merge small files within a partition; prune by Parquet statistics.
2. SQL queries through Apache DataFusion.
3. Wider Kairos coverage: more aggregators, tag and metric deletion, rollups.
4. Migration tool that reads existing KairosDB tables from Cassandra/ScyllaDB.
5. Built-in query and graphing UI.
6. Object storage, then clustering and replication.

## Development

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
```

## License

Apache 2.0. See [LICENSE](LICENSE).
