# ScaleLake architecture

The benchmark answers whether a date-partitioned Parquet layout selects fewer files for a
single-day sales query while preserving the totals. The workload runs on Spark 3.5.6 in a
digest-pinned Linux container with two worker threads. Each source row represents one
synthetic order keyed by `order_id`. The schema uses a Spark date and an exact long
integer amount in minor units.

```mermaid
flowchart LR
    A[Deterministic JSONL and daily source totals] --> B[Spark schema and Parquet writes]
    B --> C[Four flat files by order ID hash]
    B --> D[One Parquet file per event date]
    C --> E[Filter one date and aggregate]
    D --> E
    A --> F[Check daily totals and selected files]
    E --> F
    F --> G[JSON report with metric samples and plans]
```

```mermaid
erDiagram
    ORDER_DATE ||--o{ ORDER_FACT : groups
    ORDER_DATE {
        date event_date PK
    }
    ORDER_FACT {
        long order_id PK
        date event_date FK
        long amount_minor
    }
```

## Measurement decisions

- The Python generator streams 14 dates to JSONL, calculates daily totals and records the
  SHA-256 of the exact input. Spark validates the declared schema when reading it and
  compares each layout's daily aggregates to that independent reference.
- The flat write distributes rows across four files by order ID. The partitioned write
  puts one file under each date directory. The workload measures this specific layout and
  a single-date count and sum. Wider date ranges and different file sizes can change the trade-off.
- Each run warms both layouts once. Measured runs alternate execution order and report the
  median action time with adaptive execution disabled. Input generation, writes, layout
  validation and Spark startup happen before timing.
- Spark physical scan metrics provide the selected file count and combined selected file
  size. The physical plans show the flat layout's data filter and the partitioned layout's
  partition filter.

## Isolation and recovery

The container reads the project package through a read-only mount, uses no runtime
network and allocates temporary scratch space for input and Parquet files. It exits on
schema, totals or scan failures. The launcher reports failures with a nonzero exit and
replaces the report atomically after successful completion. Each invocation generates
its own scratch data and can repeat the same input by using the same row count.

## Delta transaction verification

A temporary Delta table holds synthetic integer order IDs and amounts. A fixed application
ID with monotonically increasing batch versions identifies the logical writes. Retrying a
committed version exercises Delta's transaction tracking. Reading both the current snapshot
and the transaction history verifies that the duplicate produces neither rows nor a commit.
The schema check rejects a string amount at batch 2. After the corrected batch commits,
`versionAsOf` resolves the earlier snapshots and the latest read verifies the recovered table.

```mermaid
flowchart LR
    A[Version 0 initial orders] --> B[Version 1 append]
    B --> C[Duplicate batch and invalid schema leave version 1]
    C --> D[Version 2 corrected append]
    D --> E[Verify snapshots 0 1 and 2]
```

The host fetches two fixed Maven artifacts and checks their SHA-256 hashes before updating
the local jar cache. Spark uses the existing pinned image, read-only mounts and a networkless
container. This exercise covers a single local writer and retained versions in one isolated
run. Retention policies, object storage and multi-writer behavior are separate experiments.
