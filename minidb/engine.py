"""M4: MVCC, lock manager + deadlock detection, WAL + ARIES-style recovery.
Also the catalog and table access used by every other layer."""
import json, os, threading
from .storage import FileBackend, ObjectBackend, ObjectStore, BufferPool, PAGE_SIZE
from .index import BPlusTree, LSMTree, choose_index

ROWS_PER_PAGE = 32     # row layout, and vector columns
VALUES_PER_PAGE = 128  # scalar columns in column layout
ISOLATION = ("read committed", "repeatable read", "serializable")

class TxError(Exception): pass
class Deadlock(TxError): pass
class Conflict(TxError): pass

class LockManager:
    """Modes: S (shared), X (exclusive), IX (intent to write, table level)."""
    OK = {("S", "S"), ("IX", "IX")}
    def __init__(self):
        self.held, self.waits, self.cv = {}, {}, threading.Condition()
        self.deadlocks = 0
    def acquire(self, tx, res, mode, wait=True):
        with self.cv:
            while True:
                owners = self.held.setdefault(res, {})
                mine = owners.get(tx, set())
                blockers = {t for t, ms in owners.items()
                            if t != tx and any((m, mode) not in self.OK for m in ms)}
                if not blockers:
                    owners[tx] = mine | {mode}; self.waits.pop(tx, None); return
                if not wait: raise Conflict(f"lock busy on {res}")
                self.waits[tx] = blockers
                if self._cycle(tx):
                    del self.waits[tx]; self.deadlocks += 1
                    raise Deadlock(f"deadlock: tx {tx} chosen as victim")
                self.cv.wait(0.05)
    def _cycle(self, start):
        stack, seen = list(self.waits.get(start, ())), set()
        while stack:
            t = stack.pop()
            if t == start: return True
            if t not in seen:
                seen.add(t); stack += self.waits.get(t, ())
        return False
    def release(self, tx):
        with self.cv:
            for owners in self.held.values(): owners.pop(tx, None)
            self.waits.pop(tx, None); self.cv.notify_all()

class WAL:
    def __init__(self, path):
        self.records, good = [], 0
        if os.path.exists(path):
            with open(path, "rb") as f:
                for line in f:
                    try: rec = json.loads(line)
                    except ValueError: break      # torn last record
                    self.records.append(rec); good += len(line)
            os.truncate(path, good)
        self.f = open(path, "a")
        self.lsn = self.records[-1]["lsn"] if self.records else 0
        self.flushed = self.lsn
    def append(self, type, tx, **data):
        self.lsn += 1
        rec = dict(lsn=self.lsn, type=type, tx=tx, **data)
        self.records.append(rec); self.f.write(json.dumps(rec) + "\n")
        return self.lsn
    def flush(self, upto=None):
        if upto is None or upto > self.flushed:
            self.f.flush(); os.fsync(self.f.fileno()); self.flushed = self.lsn

class Tx:
    def __init__(self, id, iso, snapshot):
        self.id, self.iso, self.snapshot = id, iso, snapshot
        self.undo, self.done = [], False

class Table:
    def __init__(self, name, meta):
        self.name, self.layout = name, meta["layout"]
        self.cols, self.types = [c for c, _ in meta["columns"]], dict(meta["columns"])
        self.pk = self.cols[0]
        self.all = ["_xmin", "_xmax"] + self.cols   # hidden MVCC columns first
        self.next_vid, self.indexes = 0, {}
    def per(self, col=None):
        """How many versions one page holds."""
        if self.layout == "row" or self.types.get(col) == "vector": return ROWS_PER_PAGE
        return VALUES_PER_PAGE
    def place(self, vid, col=None):
        no, slot = divmod(vid, self.per(col))
        return no, str(slot)

class Database:
    def __init__(self, path, policy="lru", frames=256, backend="file", crypto=None):
        self.path = path
        os.makedirs(path, exist_ok=True)
        cls = ObjectBackend if backend == "object" else FileBackend
        self.backend = cls(os.path.join(path, "pages"), crypto)
        self.objects = ObjectStore(os.path.join(path, "objects"), crypto)
        self.wal = WAL(os.path.join(path, "wal.log"))
        self.pool = BufferPool(self.backend, frames, policy, self.wal.flush)
        self.locks = LockManager()
        self.latch = threading.RLock()             # protects pages, WAL, indexes
        self.tables, self.meta = {}, {}
        self.commits, self.seq, self.next_tx, self.active = {}, 0, 1, {}
        cat = os.path.join(path, "catalog.json")
        if os.path.exists(cat):
            with open(cat) as f: self.meta = json.load(f)
        for name, m in self.meta.items(): self.tables[name] = Table(name, m)
        self.recovery_info = self.recover()
        for t in self.tables.values(): self._load(t)

    # ---------- catalog ----------
    def _save_catalog(self):
        tmp = os.path.join(self.path, "catalog.tmp")
        with open(tmp, "w") as f: json.dump(self.meta, f)
        os.replace(tmp, os.path.join(self.path, "catalog.json"))

    def create_table(self, name, columns, layout="row"):
        """columns: [(name, 'int'|'float'|'str'|'vector')]; first one is the primary key."""
        assert layout in ("row", "column") and name.isidentifier()
        if name in self.tables: raise ValueError("table exists")
        self.meta[name] = dict(columns=[list(c) for c in columns], layout=layout, indexes={})
        self.tables[name] = Table(name, self.meta[name]); self._save_catalog()

    def create_index(self, table, col, kind="auto", write_ratio=0.1, range_ratio=0.5):
        if kind == "auto": kind = choose_index(write_ratio, range_ratio)
        self.meta[table]["indexes"][col] = kind; self._save_catalog()
        self._build(self.tables[table], col, kind)
        return kind

    def _build(self, t, col, kind):
        idx = BPlusTree() if kind == "btree" else LSMTree(os.path.join(self.path, "lsm", f"{t.name}.{col}"))
        with self.latch:
            for vid, row in self._versions(t, ["_xmin", col]):
                if row[0] is not None: idx.insert(row[1], vid)
            t.indexes[col] = idx

    def _load(self, t):
        seg = self._seg(t, "_xmin")
        n = self.backend.pages(seg)
        n = max([n] + [no + 1 for s, no in self.pool.frames if s == seg])
        for no in range(n - 1, -1, -1):
            slots = self.pool.get(seg, no)["slots"]
            if slots: t.next_vid = no * t.per("_xmin") + max(map(int, slots)) + 1; break
        for col, kind in self.meta[t.name]["indexes"].items(): self._build(t, col, kind)

    # ---------- layouts ----------
    def _seg(self, t, col):
        return f"{t.name}.row" if t.layout == "row" else f"{t.name}.col.{col}"

    def _versions(self, t, cols, vids=None):
        """Yield (vid, [values of cols]). Column layout touches only those columns."""
        ids = range(t.next_vid) if vids is None else vids
        if t.layout == "row":
            pos, current = [t.all.index(c) for c in cols], None
            for vid in ids:
                no, s = t.place(vid)
                if no != current: current, slots = no, self.pool.get(self._seg(t, None), no)["slots"]
                row = slots.get(s)
                if row is not None: yield vid, [row[i] for i in pos]
        else:
            current, pages = [None] * len(cols), [None] * len(cols)
            for vid in ids:
                values = []
                for i, c in enumerate(cols):
                    no, s = t.place(vid, c)
                    if no != current[i]: current[i], pages[i] = no, self.pool.get(self._seg(t, c), no)["slots"]
                    values.append(pages[i].get(s))
                if values[0] is not None: yield vid, values    # every caller passes _xmin or a user column first

    # ---------- logged page updates ----------
    def _apply(self, seg, no, slot, value, lsn):
        page = self.pool.get(seg, no)
        page["slots"][slot] = value; page["lsn"] = lsn
        self.pool.mark_dirty(seg, no)

    def _write(self, tx, seg, no, slot, value):
        old = self.pool.get(seg, no)["slots"].get(slot)
        lsn = self.wal.append("update", tx.id, seg=seg, page=no, slot=slot, before=old, after=value)
        tx.undo.append((seg, no, slot, old, lsn))
        self._apply(seg, no, slot, value, lsn)

    # ---------- transactions ----------
    def begin(self, iso="repeatable read"):
        assert iso in ISOLATION
        with self.latch:
            tx = Tx(self.next_tx, iso, self.seq); self.next_tx += 1
            self.active[tx.id] = tx; self.wal.append("begin", tx.id)
        return tx

    def commit(self, tx):
        self._check(tx)
        with self.latch:
            self.wal.append("commit", tx.id); self.wal.flush()   # durability point
            self.seq += 1; self.commits[tx.id] = self.seq
            self._finish(tx)

    def abort(self, tx):
        if tx.done: return
        with self.latch:
            for seg, no, slot, old, lsn in reversed(tx.undo):
                clr = self.wal.append("clr", tx.id, seg=seg, page=no, slot=slot, after=old, undone=lsn)
                self._apply(seg, no, slot, old, clr)
            self.wal.append("abort", tx.id); self.wal.flush()
            self._finish(tx)

    def _finish(self, tx):
        tx.done = True; self.active.pop(tx.id, None); self.locks.release(tx.id)

    def _check(self, tx):
        if tx.done: raise TxError("transaction already finished")

    def _visible(self, tx, xmin, xmax):
        snap = tx.snapshot if tx.iso == "repeatable read" else self.seq
        def seen(x): return x == tx.id or self.commits.get(x, float("inf")) <= snap
        return seen(xmin) and not (xmax and seen(xmax))

    # ---------- data access ----------
    def scan(self, tx, table, cols, vids=None, batch=1024):
        """Yield batches {col: [values]} of the rows visible to tx."""
        self._check(tx)
        t = self.tables[table]
        if tx.iso == "serializable": self.locks.acquire(tx.id, (table,), "S")
        with self.latch:
            out = {c: [] for c in cols}; batches = []; n = 0
            for _, row in self._versions(t, ["_xmin", "_xmax"] + cols, vids):
                if not self._visible(tx, row[0], row[1]): continue
                for c, v in zip(cols, row[2:]): out[c].append(v)
                n += 1
                if n == batch: batches.append(out); out = {c: [] for c in cols}; n = 0
            if n: batches.append(out)
        yield from batches

    def rows(self, tx, table):
        cols = self.tables[table].cols
        for b in self.scan(tx, table, cols):
            yield from (dict(zip(cols, r)) for r in zip(*b.values()))

    def _candidates(self, t, key):
        if t.pk in t.indexes: return sorted(t.indexes[t.pk].search(key))
        return [v for v, r in self._versions(t, ["_xmin", t.pk]) if r[1] == key]

    def get(self, tx, table, key):
        t = self.tables[table]
        with self.latch: vids = self._candidates(t, key)
        for b in self.scan(tx, table, t.cols, vids):
            return {c: b[c][0] for c in t.cols}
        return None

    def _coerce(self, t, row):
        conv = dict(int=int, float=float, str=str, vector=lambda v: [float(x) for x in v])
        return {c: conv[t.types[c]](row[c]) for c in t.cols}

    def _append(self, tx, t, row):
        values = [tx.id, 0] + [row[c] for c in t.cols]
        # every value must fit its share of a page (big documents go to the object store)
        parts = [(None, values)] if t.layout == "row" else list(zip(t.all, values))
        for col, v in parts:
            if len(json.dumps(v)) + 12 > PAGE_SIZE // t.per(col): raise ValueError("value too large for a page slot")
        vid = t.next_vid; t.next_vid += 1
        for col, v in parts:
            no, slot = t.place(vid, col)
            self._write(tx, self._seg(t, col), no, slot, v)
        for col, idx in t.indexes.items(): idx.insert(row[col], vid)

    def _end_version(self, tx, t, vid):
        col = None if t.layout == "row" else "_xmax"
        no, slot = t.place(vid, col)
        seg, value = self._seg(t, col), tx.id
        if col is None:
            value = list(self.pool.get(seg, no)["slots"][slot]); value[1] = tx.id
        self._write(tx, seg, no, slot, value)

    def _lock_row(self, tx, table, key, wait):
        self.locks.acquire(tx.id, (table,), "IX", wait)
        self.locks.acquire(tx.id, (table, key), "X", wait)

    def _latest(self, tx, t, key):
        """Newest version that is committed or ours: (vid, xmin, xmax)."""
        found = None
        for vid, r in self._versions(t, ["_xmin", "_xmax", t.pk], self._candidates(t, key)):
            if r[2] == key and (r[0] == tx.id or r[0] in self.commits): found = (vid, r[0], r[1])
        return found

    def insert(self, tx, table, row, wait=True):
        self._check(tx)
        t = self.tables[table]; row = self._coerce(t, row); key = row[t.pk]
        self._lock_row(tx, table, key, wait)
        with self.latch:
            last = self._latest(tx, t, key)
            if last and not (last[2] == tx.id or last[2] in self.commits):
                raise TxError(f"duplicate key {key} in {table}")
            self._append(tx, t, row)

    def _modify(self, tx, table, key, changes, wait):
        self._check(tx)
        t = self.tables[table]
        self._lock_row(tx, table, key, wait)
        with self.latch:
            last = self._latest(tx, t, key)
            if tx.iso == "repeatable read" and last:
                # first updater wins: someone committed after our snapshot
                for x in last[1:]:
                    if x and x != tx.id and self.commits.get(x, 0) > tx.snapshot:
                        raise Conflict(f"write conflict on {table} {key}")
            if not last or last[2] == tx.id or last[2] in self.commits: return 0
            old = next(self._versions(t, t.cols, [last[0]]))[1]
            self._end_version(tx, t, last[0])
            if changes is not None:
                row = dict(zip(t.cols, old))
                row.update(changes(row) if callable(changes) else changes)
                if row[t.pk] != key: raise TxError("primary key cannot be changed")
                self._append(tx, t, self._coerce(t, row))
        return 1

    def update(self, tx, table, key, changes, wait=True): return self._modify(tx, table, key, changes, wait)
    def delete(self, tx, table, key, wait=True): return self._modify(tx, table, key, None, wait)

    # ---------- recovery ----------
    def checkpoint(self):
        with self.latch:
            self.pool.flush_all()
            self.wal.append("checkpoint", 0, active=list(self.active), dirty=[])
            self.wal.flush()

    def recover(self):
        """ARIES phases: analysis, redo (repeat history), undo losers with CLRs.
        The whole log is read; pageLSN makes redo skip changes already on disk."""
        log = self.wal.records
        # analysis
        losers, undone = set(), set()
        for r in log:
            if r["tx"]:
                self.next_tx = max(self.next_tx, r["tx"] + 1); losers.add(r["tx"])
            if r["type"] == "commit":
                self.seq += 1; self.commits[r["tx"]] = self.seq
            if r["type"] in ("commit", "abort"): losers.discard(r["tx"])
            if r["type"] == "clr": undone.add(r["undone"])
        # redo
        redone = 0
        for r in log:
            if r["type"] in ("update", "clr") and self.pool.get(r["seg"], r["page"])["lsn"] < r["lsn"]:
                self._apply(r["seg"], r["page"], r["slot"], r["after"], r["lsn"]); redone += 1
        # undo
        count = 0
        for r in reversed(list(log)):
            if r["type"] == "update" and r["tx"] in losers and r["lsn"] not in undone:
                clr = self.wal.append("clr", r["tx"], seg=r["seg"], page=r["page"], slot=r["slot"],
                                      after=r["before"], undone=r["lsn"])
                self._apply(r["seg"], r["page"], r["slot"], r["before"], clr); count += 1
        for tx in sorted(losers): self.wal.append("abort", tx)
        self.wal.flush()
        return dict(losers=sorted(losers), redone=redone, undone=count)

    def close(self):
        for tx in list(self.active.values()): self.abort(tx)
        self.checkpoint(); self.wal.f.close()

    def crash(self):
        """Simulate power loss: buffered pages are lost, only flushed data stays."""
        self.wal.f.flush(); self.wal.f.close()
        self.pool.frames.clear(); self.pool.dirty.clear()
