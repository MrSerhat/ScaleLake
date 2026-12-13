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

## Iceberg partition evolution

The local Hadoop catalog stores a temporary Iceberg v2 table with three columns.
A first append writes unpartitioned files under specification 0. The Iceberg SQL
extension adds the hidden daily transform `days(event_date)` under specification 1.
The experiment checks the metadata tables before and after the change. A second append
creates a new snapshot with the initial snapshot as its parent. The current files table
contains both specifications, and the original Parquet file hashes stay the same.

```mermaid
flowchart LR
    A[Append to unpartitioned table] --> B[Initial snapshot and file hashes]
    B --> C[Add daily partition field]
    C --> D[Append data under new specification]
    D --> E[Read both snapshots and verify original file hashes]
```

The date query checks both snapshots across the layout change. The report contains
snapshot IDs, file counts and order totals. The catalog and tables exist only inside
the isolated Spark container for the duration of the exercise.

## Iceberg file compaction

A separate temporary Iceberg v2 fixture provides six source files for January 7
and two source files for January 8. The procedure selects January 7 and groups
small files with the bin-pack strategy. Partial-progress commits are disabled.
The current snapshot gains one replacement file. The query checks every row in
both snapshots, and byte fingerprints confirm that January 8 was excluded from
the rewrite. A second call checks that the compacted partition produces no
additional commit.

```mermaid
flowchart LR
    A[Two daily partitions] --> B[Target one partition]
    B --> C[Bin-pack rewrite]
    C --> D[Compare current and historical rows]
    C --> E[Check untouched file hashes]
    D --> F[Repeat the rewrite and check the snapshot]
```

File counts and byte totals refer to the active snapshot. The historical snapshot
retains access to its data files. The exercise uses no production tables and
measures layout effects on a small local fixture.

## Iceberg retention and orphan cleanup

The maintenance scenario owns a temporary Hadoop catalog and the table data
directory inside the networkless Spark container. Each overwrite produces a
distinct snapshot and data file. Expiration selects the oldest snapshot by ID.
The authorization boundary for orphan cleanup is that same fixture data directory.
The exercise ages two live files and one unreferenced control file. A second
unreferenced file remains recent. Cleanup proceeds only when a dry run returns
exactly the aged unreferenced file. The final checks compare file hashes, snapshot
metadata and the query results for both surviving versions.

## Distributed Spark and HDFS

```mermaid
flowchart LR
    A[Deterministic input and control totals] --> D[Spark driver]
    D --> M[Spark standalone master]
    M --> W1[Spark worker A]
    M --> W2[Spark worker B]
    D --> N[HDFS NameNode]
    W1 --> N
    W2 --> N
    N --> H1[HDFS DataNode A]
    N --> H2[HDFS DataNode B]
```

One Spark driver submits two simultaneous barrier tasks and validates that their worker hostnames
are different. The SQL workload parses JSONL, redistributes data by event date, and writes Parquet
under the HDFS URI. All 14 daily results are compared with independently calculated counts and
integer minor-unit totals. The verifier measures write plus query and then a separate read on the
remaining replica. The runs have different operations and are reported independently.

The original input and Parquet blocks have two live replicas on the fresh cluster. After one
DataNode stops, the verifier waits for the NameNode's reported live membership to change, confirms
one live replica of every block, and starts a separate application against those files. It
checks the same source checksum and all expected totals. This tests a DataNode failure on one
physical host. The NameNode, Spark master, network and host are shared failure domains.

The Compose project exposes no host ports, creates an internal network and keeps data within
disposable container filesystems. HDFS file permissions and hostname registration checks are
disabled for this synthetic environment. It does not use YARN, a high-availability NameNode or
cloud storage. [HDFS commands](https://hadoop.apache.org/docs/r3.4.3/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html)
