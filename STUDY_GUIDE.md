# Study guide for the discussion

## 30-second pitch
"We built a small database engine in Python. Data is stored in 8 KB pages cached by a buffer pool. On top are B+ Tree and LSM indexes, a SQL engine with three joins and a cost-based optimizer, MVCC transactions with write-ahead logging and recovery, and a distributed layer with Raft, sharding and two-phase commit."

## Follow one UPDATE (learn this first)
1. `query.Engine.execute` parses it and starts a transaction.
2. A scan finds matching primary keys.
3. `Database._modify` locks the row, marks the old version (`_xmax`) and appends a new one (`_xmin`).
4. `_write` logs before/after in the WAL, then changes the page in the buffer pool.
5. `commit` flushes the WAL to disk. Pages can be written later.

## Questions you will probably get
**Why a buffer pool?** Disk is slow; keep hot pages in memory.
**LRU, FIFO, CLOCK?** Evict least recently used; oldest loaded; CLOCK gives a used page a second chance (cheap LRU).
**Row or column?** Row for whole records (OLTP); column for few columns over many rows (OLAP). Ours reads fewer pages but is not faster, because of JSON decoding.
**B+ Tree or LSM?** B+ Tree: fast reads and ranges. LSM: buffers writes and writes sorted files sequentially, but reads check several files.
**Why was your LSM slower?** Our B+ Tree is in memory and the LSM writes to disk, so it is not a fair disk comparison.
**How do you stop SQL injection?** `?` values are never parsed as SQL.
**How does the optimizer choose?** Index if few rows match; join by cost: nested n*m, hash n+1.5m, merge sorting cost.
**When is nested loop bad?** Large inputs on both sides.
**What is MVCC?** Keep versions so readers do not block writers. Visible if creator committed in my snapshot and deleter did not.
**Three isolation levels?** Read committed: latest commits. Repeatable read: snapshot (write skew still possible). Serializable: shared table lock too.
**Deadlock?** A cycle in the wait-for graph; abort the one asking.
**WAL rule?** Log reaches disk before the changed page.
**ARIES steps?** Analysis (who did not commit), redo everything missing (page LSN tells), undo losers and log CLRs so a second crash is safe.
**Raft?** Followers time out, ask for votes, majority makes a leader; entries commit when a majority stores them. 3 nodes survive 1 failure.
**2PC?** Prepare: every shard does the work, keeps locks, votes. Then coordinator logs the decision and tells all. Weakness: blocking if coordinator dies.
**Raft against 2PC?** Raft copies the same data across replicas (majority). 2PC makes different shards agree (all of them).
**Exact vector search?** Compare with every vector, keep the k nearest in a heap: O(n log k).

## Where to point in the code
`BufferPool` storage.py; `BPlusTree`, `LSMTree` index.py; `Parser`, `hash_join`, `_scan` query.py; `LockManager`, `_visible`, `recover` engine.py; `RaftNode`, `transaction` dist.py.

## Demo order
`python tests.py`, then `python demo.py`, then `python cli.py` and try `explain select * from products where pid = 7`.

## Be upfront about
The data is TPC-H-style, not official TPC-H. Indexes are rebuilt at startup. The cluster runs on one machine. The other items are in the report's Limitations.

## Before you go
Run all three scripts on your laptop. Try changing one thing (buffer size in demo.py) and predict the result. If they ask about the late milestones or how you built it, answer truthfully.
