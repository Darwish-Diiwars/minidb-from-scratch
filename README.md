# MiniDB: CSAI 302 course project
A small database engine in pure Python. No existing database is used by the engine (`sqlite3` appears only in tests, to check answers).

## Setup
Python 3.10+. No packages needed. `matplotlib` is optional (benchmark charts).

    python tests.py     # 12 correctness, crash and failure tests
    python demo.py      # end-to-end M1-M6 demonstration
    python bench.py     # measurements -> results/
    python cli.py       # interactive SQL shell (loads retail data)

## Supported commands
    SELECT *|expr [AS a],... FROM t [JOIN t2 ON a=b]... [WHERE c op v [AND ...] | c BETWEEN x AND y]
           [GROUP BY cols] [ORDER BY col [ASC|DESC],...] [LIMIT n]
    EXPLAIN SELECT ...      INSERT INTO t VALUES (...)
    UPDATE t SET c=expr [WHERE ...]      DELETE FROM t [WHERE ...]
    BEGIN [read committed|repeatable read|serializable], COMMIT, ROLLBACK   (CLI)
Aggregates: sum, count, avg, min, max. Parameters use `?`.

## Files
    minidb/storage.py  pages, file/object backends, encryption hook, buffer pool   M1, M2
    minidb/index.py    B+ Tree, LSM Tree, selection rule                           M2
    minidb/query.py    parser, scans, joins, optimizer, plans, ORM, vector search  M3, M5
    minidb/engine.py   tables, layouts, MVCC, locks, WAL, recovery                 M1, M4
    minidb/dist.py     node processes, Raft, sharding, two-phase commit            M5
    datagen.py         retail and TPC-H-style data, queries Q1 Q3 Q6
    tests.py demo.py bench.py cli.py                                               M6

Data loading: `datagen.load(db, datagen.RETAIL, datagen.retail())` (seeded).
Crash simulation: `db.crash()`; node failure: `cluster.kill(name)`.
