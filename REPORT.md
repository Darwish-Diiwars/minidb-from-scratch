---
title: "MiniDB: Technical Project Report"
subtitle: "CSAI 302 Advanced Database Systems, Fall 2026"
author: "[Your name / team members and IDs]"
---

# Abstract, objectives and scope
MiniDB is a custom DBMS in Python (standard library only) built as one integrated system: storage, indexing, query processing, transactions, recovery and distribution. The demonstration domain is retail orders: customers, products, orders and order items. Representative queries are product lookup by ID, sales by category (join) and price-range search. The multi-record transaction creates an order and reduces stock; product stock is moved across shards for distribution; invoices go to object storage; product embeddings serve vector search. The goal was clarity over performance. SQL subset and commands are listed in the README.

# Architecture

```
 CLI / ORM (Model) / demo           Cluster: coordinator, 2PC, scatter-gather
           |                                   | pipes
  query.py: parser -> optimizer -> operators   v
           |                        dist.py: node processes running Raft
  engine.py: tables, MVCC, locks, WAL, recovery  (each applies to its own engine)
           |                 \
  storage.py: buffer pool     index.py: B+ Tree, LSM Tree
           |
  FileBackend or ObjectBackend (+ encryption hook) -> disk
```

# Implementation by milestone

## M1 Storage
Pages are 8 KB and hold `{lsn, slots}` as JSON with a length prefix. Row layout keeps 32 whole records per page. Column layout keeps one column per file: 128 scalar values or 32 vectors per page. A version number maps to page and slot by integer division. The buffer pool supports LRU, FIFO and CLOCK, tracks dirty pages and forces the log before writing a page. Alternative considered: binary slotted pages, which are faster but harder to explain.

## M2 Indexing
The B+ Tree (order 64) keeps values in linked leaves and supports equality and range search. The LSM Tree has a memtable, sorted run files with a sparse index, and compaction when more than four runs exist. Both map key to version numbers; MVCC visibility filters old versions. Selection rule: range share of at least 30% chooses B+ Tree; otherwise write share above 50% chooses LSM; otherwise B+ Tree. Object storage is a content-addressed store and also an alternative page backend. The encryption hook has `encrypt` and `decrypt`; the XOR example is not secure.

## M3 Query processing
A recursive-descent parser builds the query. Parameters are bound as values after tokenizing, which prevents injection. Scans filter column batches of 1024 rows, with predicate and projection pushdown. Joins: nested loop, hash and sort-merge. The optimizer picks an index scan when 4 x estimated matching rows is below the table size. It picks the join algorithm with the lowest cost formula using actual input sizes. Join order is left-deep as written. EXPLAIN prints estimated and actual rows, cost and time. A small ORM generates parameterized SQL.

## M4 Transactions and recovery
Each record version has hidden `_xmin` (creator) and `_xmax` (deleter). Read committed sees commits up to now; repeatable read sees commits up to its start, and the first updater wins; serializable adds a shared table lock held until commit (strict two-phase locking). Writers take row exclusive locks. Deadlocks are found by a cycle search in the wait-for graph; the requester is aborted. Every slot change is logged with before and after images. Commit forces the log. Recovery follows ARIES phases: analysis, redo using page LSNs, then undo of losers with compensation records.

## M5 Distribution
Keys are hash-partitioned (CRC32) across 2 shards, each with 3 replicas in separate processes. Each shard is a Raft group: randomized election timeouts in logical ticks, log matching, majority commit and persisted term, vote and log. A restarted replica rebuilds its database by replaying the log. Cross-shard updates use two-phase commit where prepare and decision are Raft log entries; the coordinator logs its decision and presumes abort if none exists. Vector search is exact top-k (cosine or Euclidean) with a heap, merged across shards.

## M6 Integration
`demo.py` runs load, restart, indexes, joins, a crash during an order transaction, two-phase commit, leader failure and vector search on the same engine.

# Experimental method and correctness
Data is synthetic and seeded. TPC-H-style tables follow TPC-H names but are **not** produced by the official dbgen and use a subset of columns. Q1, Q3 and Q6 are adapted (explicit JOIN, literal dates) on 6,000 line items. Tests compare their answers with SQLite (used only as a reference) for all three join algorithms, compare indexes with a brute-force list, and compare top-k with a full sort. Failure tests cover crash recovery, deadlock, leader loss, replica rejoin and loss of majority. All 12 tests pass. Timing commands: `python bench.py`; raw runs are in `results/raw.csv`.

# Results
Machine: Linux 6.18.44-fc-v5796, x86_64, 1 CPUs, Python 3.12.3. Seed 42, 1 warm-up + 5 runs. With 5 runs, p95 is the slowest run (nearest rank).

| milestone | case | mean_ms | std_ms | median_ms | p95_ms | ops_per_s | notes |
|---|---|---|---|---|---|---|---|
| M1 | 1000 skewed lookups, lru | 16.335 | 0.036 | 16.347 | 16.371 | 61219.0 | hit=0.727 miss=0.273 page_reads=273 |
| M1 | 1000 skewed lookups, fifo | 19.62 | 0.061 | 19.631 | 19.705 | 50968.3 | hit=0.622 miss=0.378 page_reads=378 |
| M1 | 1000 skewed lookups, clock | 15.277 | 0.066 | 15.301 | 15.358 | 65459.9 | hit=0.765 miss=0.235 page_reads=235 |
| M1 | scan 1 column, row | 12.233 | 0.127 | 12.201 | 12.421 | 81.7 | page_reads=188 |
| M1 | scan all columns, row | 19.836 | 0.147 | 19.808 | 19.995 | 50.4 | page_reads=188 |
| M1 | scan 1 column, column | 13.623 | 0.068 | 13.63 | 13.71 | 73.4 | page_reads=141 |
| M1 | scan all columns, column | 47.286 | 9.529 | 42.915 | 64.317 | 21.1 | page_reads=517 |
| M2 | build/insert 50k, btree | 50.456 | 10.314 | 43.74 | 64.191 | 990963.7 |  |
| M2 | 2000 lookups, btree | 3.444 | 0.051 | 3.424 | 3.509 | 580734.3 | size_bytes=882366 |
| M2 | read-heavy 10% writes, btree | 20.312 | 0.416 | 20.159 | 20.764 | 984631.9 |  |
| M2 | write-heavy 90% writes, btree | 17.923 | 0.152 | 17.978 | 18.104 | 1115892.3 |  |
| M2 | build/insert 50k, lsm | 480.297 | 13.227 | 474.476 | 503.712 | 104102.2 |  |
| M2 | 2000 lookups, lsm | 99.211 | 0.378 | 99.038 | 99.881 | 20159.0 | size_bytes=783291 |
| M2 | read-heavy 10% writes, lsm | 764.634 | 0.637 | 764.793 | 765.301 | 26156.3 |  |
| M2 | write-heavy 90% writes, lsm | 259.672 | 0.568 | 259.59 | 260.318 | 77020.4 |  |
| M2 | point query, index | 0.147 | 0.045 | 0.136 | 0.225 | 6816.5 |  |
| M2 | point query, full scan | 8.948 | 0.085 | 8.972 | 9.04 | 111.8 |  |
| M3 | join 2000x500, nested_loop | 17.169 | 0.359 | 17.004 | 17.8 | 58.2 |  |
| M3 | join 2000x500, hash | 0.216 | 0.007 | 0.215 | 0.226 | 4629.1 |  |
| M3 | join 2000x500, merge | 0.643 | 0.007 | 0.642 | 0.651 | 1555.7 |  |
| M3 | TPC-H-style Q1 | 11.53 | 0.049 | 11.519 | 11.589 | 86.7 | result_rows=6 root_est_rows=6 root_cost=5722 |
| M3 | TPC-H-style Q3 | 10.503 | 0.13 | 10.522 | 10.633 | 95.2 | result_rows=10 root_est_rows=223 root_cost=560 |
| M3 | TPC-H-style Q6 | 7.883 | 0.149 | 7.922 | 8.024 | 126.9 | result_rows=1 root_est_rows=1 root_cost=102 |
| M4 | 160 transfer txns, 1 threads | 34.549 | 6.278 | 35.018 | 42.671 | 4631.1 | aborts_over_6_runs=0 |
| M4 | 160 transfer txns, 4 threads | 58.934 | 6.238 | 59.034 | 66.416 | 2714.9 | aborts_over_6_runs=0 |
| M4 | 160 transfer txns, 8 threads | 87.993 | 7.052 | 87.295 | 96.706 | 1818.3 | aborts_over_6_runs=6 |
| M4 | recovery of 2000 uncommitted inserts | 20.105 | 8.825 | 16.184 | 35.89 |  | undone=2000 |
| M5 | 20 replicated inserts, 1 shard(s) | 72.311 | 19.515 | 72.598 | 97.324 | 276.6 |  |
| M5 | vector top-5, 1 shard(s) | 0.5 | 0.02 | 0.492 | 0.528 | 1999.7 | vectors=120 |
| M5 | 20 replicated inserts, 2 shard(s) | 60.514 | 10.825 | 61.099 | 73.267 | 330.5 |  |
| M5 | vector top-5, 2 shard(s) | 0.719 | 0.041 | 0.704 | 0.775 | 1390.6 | vectors=120 |
| M5 | leader failover | 7.108 | 0.399 | 7.314 | 7.491 |  | kill to new leader |
| M5 | 20 replicated inserts, 3 shard(s) | 62.107 | 7.323 | 60.912 | 71.053 | 322.0 |  |
| M5 | vector top-5, 3 shard(s) | 0.94 | 0.111 | 0.891 | 1.132 | 1064.0 | vectors=120 |

![M1 timings](results/M1.png){width=6in}

![M2 timings](results/M2.png){width=6in}

![M3 timings](results/M3.png){width=6in}

![M4 timings](results/M4.png){width=6in}

![M5 timings](results/M5.png){width=6in}

## Execution plans

```
--- Q1
-> HashAggregate by ['lineitem.l_returnflag', 'lineitem.l_linestatus']  (est_rows=6 cost=5722 actual_rows=6 ms=3.41)
  -> SeqScan[row] lineitem filter l_shipdate<='1998-09-02'  (est_rows=1800 cost=6000 actual_rows=5722 ms=8.37)

--- Q3
-> HashAggregate by ['lineitem.l_orderkey', 'tpch_orders.o_orderdate', 'tpch_orders.o_shippriority']  (est_rows=223 cost=560 actual_rows=223 ms=0.25)
  -> hash_join tpch_orders.o_orderkey = lineitem.l_orderkey  (est_rows=184 cost=5045 actual_rows=560 ms=0.56)
    -> hash_join customer.c_custkey = tpch_orders.o_custkey  (est_rows=150 cost=1060 actual_rows=245 ms=0.10)
      -> SeqScan[row] customer filter c_mktsegment='BUILDING'  (est_rows=50 cost=150 actual_rows=55 ms=0.23)
      -> SeqScan[row] tpch_orders filter o_orderdate<'1995-03-15'  (est_rows=450 cost=1500 actual_rows=670 ms=1.85)
    -> SeqScan[row] lineitem filter l_shipdate>'1995-03-15'  (est_rows=1800 cost=6000 actual_rows=3200 ms=7.12)

--- Q6
-> HashAggregate by []  (est_rows=1 cost=102 actual_rows=1 ms=0.02)
  -> SeqScan[row] lineitem filter l_shipdate>='1994-01-01' and l_shipdate<'1995-01-01' and l_discount>=0.05 and l_discount<=0.07 and l_quantity<24  (est_rows=89 cost=6000 actual_rows=102 ms=7.25)
```

# Discussion
- **Buffer policies.** CLOCK (hit 0.765) and LRU (0.727) beat FIFO (0.622) on skewed lookups, as expected, because they keep recently used pages.
- **Row and column.** Reading one column, the column layout needs fewer pages (141 against 188) but was not faster (13.6 ms against 12.2 ms): JSON decoding and the two visibility columns cost more than the saved reads, and the OS caches the files. Reading all columns is much slower in column layout, as expected.
- **B+ Tree and LSM.** The B+ Tree won every test, including write-heavy. This contradicts the usual expectation. Our B+ Tree lives in memory while the LSM writes and compacts files, so the comparison does not show the disk I/O advantage of LSM trees. The selection rule rests on theory for the LSM case.
- **Index and scan.** The indexed point query took about 0.15 ms against 8.9 ms for a full scan.
- **Joins.** Hash was fastest, then merge, then nested loop, which matches the cost formulas.
- **Estimates.** Range estimates assume uniform, independent columns. For example, Q1 estimated 1,800 rows and got 5,722 because string dates get a fixed 0.3 selectivity.
- **Concurrency.** More threads lowered throughput: one engine latch, Python's global lock and one CPU. With 8 threads there were aborts from deadlocks.
- **Shards.** Adding shards did not clearly improve insert time, since one coordinator sends requests one at a time on one CPU. Vector latency grew with shard count because of extra messages.
- **Bugs found while testing.** ORDER BY defaulted to descending (caught by the SQLite comparison). Column pages first held only 32 values, giving no I/O benefit.

# Limitations and future work
- Indexes are rebuilt when the database opens; old versions are never vacuumed.
- The log is never truncated and recovery reads all of it; no dirty-page table is used. Torn page writes are not handled. Table creation is not transactional.
- UPDATE and DELETE do not re-check the WHERE clause after waiting for a lock.
- "Vectorized" means batch processing of Python lists, not SIMD.
- No Raft snapshots or membership changes; the network is pipes on one machine; leader reads can be stale during a partition.
- Two-phase commit supports numeric changes only and blocks until the coordinator recovers.
- Distributed queries concatenate shard rows: no cross-shard joins or aggregates.
- SQL has AND only, inner equality joins and no subqueries.
- Future: binary pages, disk-based B+ Tree, vacuum, log truncation, join reordering.

# Contributions, dependencies and references
Contributions: [state honestly who did and can explain what, including any AI assistance as your course policy requires].

Dependencies: Python standard library; matplotlib (charts only).

References: Mohan et al., *ARIES*, ACM TODS 1992; Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm*, 2014; O'Neil et al., *The Log-Structured Merge-Tree*, 1996; TPC-H specification.

# Reproducibility appendix
`python tests.py`, `python demo.py`, `python bench.py`. Seed 42; machine details are above the results table.
