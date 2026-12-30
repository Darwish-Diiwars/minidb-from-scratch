import os, random, shutil, sqlite3, tempfile, threading, unittest, warnings
import datagen
from minidb.engine import Database, Deadlock, Conflict, TxError
from minidb.query import Engine, Model, top_k, cosine_distance
from minidb.index import BPlusTree, LSMTree, choose_index
from minidb.storage import XorHook
from minidb.dist import Cluster
warnings.simplefilter("ignore", ResourceWarning)

class Base(unittest.TestCase):
    def setUp(self): self.dir = tempfile.mkdtemp()
    def tearDown(self): shutil.rmtree(self.dir, ignore_errors=True)
    def db(self, **kw): return Database(self.dir, **kw)
    def accounts(self, db, layout="row"):
        db.create_table("acc", [("id", "int"), ("bal", "int")], layout)
        tx = db.begin()
        for i in range(1, 101): db.insert(tx, "acc", dict(id=i, bal=100))
        db.commit(tx)
    def bal(self, db, i, tx=None):
        own = tx or db.begin(); row = db.get(own, "acc", i)
        if not tx: db.commit(own)
        return row["bal"] if row else None

class M1Storage(Base):
    def test_persist_all_layouts_backends_policies(self):
        for layout in ("row", "column"):
            for backend in ("file", "object"):
                for policy in ("lru", "fifo", "clock"):
                    shutil.rmtree(self.dir)
                    db = self.db(backend=backend, policy=policy, frames=3, crypto=XorHook())
                    self.accounts(db, layout); db.close()
                    db = self.db(backend=backend, crypto=XorHook())
                    tx = db.begin()
                    self.assertEqual(sum(r["bal"] for r in db.rows(tx, "acc")), 10000)

class M2Index(Base):
    def test_indexes_match_reference(self):
        r = random.Random(0); pairs = [(r.randint(0, 500), v) for v in range(5000)]
        for idx in (BPlusTree(order=8), LSMTree(os.path.join(self.dir, "l"), limit=300)):
            for k, v in pairs: idx.insert(k, v)
            for lo, hi in [(7, 7), (100, 200), (None, 50), (450, None), (900, 999)]:
                want = sorted(v for k, v in pairs if (lo is None or k >= lo) and (hi is None or k <= hi))
                self.assertEqual(sorted(idx.range(lo, hi)), want, idx.kind)
    def test_selection_rule_and_objects(self):
        self.assertEqual(choose_index(0.9, 0.0), "lsm")
        self.assertEqual(choose_index(0.9, 0.8), "btree")
        db = self.db(); key = db.objects.put(b"invoice")
        self.assertEqual(db.objects.get(key), b"invoice")

class M3Query(Base):
    def test_tpch_matches_sqlite_and_joins_agree(self):
        data = datagen.tpch(lines=2000)
        db = self.db(); datagen.load(db, datagen.TPCH, data, "column"); e = Engine(db)
        ref = sqlite3.connect(":memory:")            # used only as a test oracle
        for name, cols in datagen.TPCH.items():
            ref.execute(f"create table {name} ({','.join(c for c, _ in cols)})")
            ref.executemany(f"insert into {name} values ({','.join('?' * len(cols))})", data[name])
        for q in (datagen.Q1, datagen.Q3, datagen.Q6):
            want = ref.execute(q).fetchall()
            for algo in ("nested_loop", "hash", "merge"):
                got = [tuple(r.values()) for r in e.execute(q, join=algo)]
                self.assertEqual(len(got), len(want))
                for g, w in zip(got, want):
                    for a, b in zip(g, w):
                        if isinstance(a, float): self.assertAlmostEqual(a, b, delta=1e-4)
                        else: self.assertEqual(a, b)
        self.assertIn("hash_join", e.execute("explain " + datagen.Q3))
    def test_index_injection_orm(self):
        db = self.db(); datagen.load(db, datagen.RETAIL, datagen.retail()); e = Engine(db)
        q = "select name from products where pid = ?"
        self.assertEqual(e.execute(q, [7]), e.execute(q, [7], scan="seq"))
        self.assertIn("IndexScan", e.execute("explain select * from products where pid = 7"))
        self.assertEqual(e.execute("select * from customers where name = ?", ["x' or '1'='1"]), [])
        with self.assertRaises(SyntaxError): e.execute("select * from customers; drop table customers")
        m = Model(e, "products")
        self.assertTrue(all(r["price"] < 50 for r in m.filter(price__lt=50).all()))
        self.assertEqual(e.execute("update products set stock = stock + 1 where pid = 1"), 1)
        self.assertEqual(e.execute("delete from products where pid = 1"), 1)
        self.assertEqual(m.filter(pid=1).all(), [])
        db.close()
        self.assertEqual(Engine(self.db()).execute("select count(*) as n from products")[0]["n"], 199)

class M4Transactions(Base):
    def test_isolation(self):
        db = self.db(); self.accounts(db)
        rc, rr, w = db.begin("read committed"), db.begin("repeatable read"), db.begin()
        db.update(w, "acc", 1, dict(bal=50))
        self.assertEqual(self.bal(db, 1, rc), 100)          # no dirty read
        db.commit(w)
        self.assertEqual(self.bal(db, 1, rc), 50)           # non-repeatable read allowed
        self.assertEqual(self.bal(db, 1, rr), 100)          # snapshot
        with self.assertRaises(Conflict): db.update(rr, "acc", 1, dict(bal=0))
    def test_serializable_blocks_writers(self):
        db = self.db(); self.accounts(db)
        s = db.begin("serializable"); list(db.rows(s, "acc"))
        w = db.begin()
        with self.assertRaises(Conflict): db.insert(w, "acc", dict(id=500, bal=1), wait=False)
    def test_concurrent_updates_no_lost_update(self):
        db = self.db(); self.accounts(db)
        def work():
            for _ in range(25):
                tx = db.begin("read committed")
                db.update(tx, "acc", 1, lambda r: {"bal": r["bal"] + 1}); db.commit(tx)
        ts = [threading.Thread(target=work) for _ in range(4)]
        for t in ts: t.start()
        for t in ts: t.join()
        self.assertEqual(self.bal(db, 1), 200)
    def test_deadlock_detected(self):
        db = self.db(); self.accounts(db)
        a, b = db.begin(), db.begin(); barrier = threading.Barrier(2); out = []
        def work(tx, first, second):
            db.update(tx, "acc", first, dict(bal=1)); barrier.wait()
            try: db.update(tx, "acc", second, dict(bal=2)); db.commit(tx); out.append("ok")
            except Deadlock: db.abort(tx); out.append("deadlock")
        ts = [threading.Thread(target=work, args=x) for x in ((a, 1, 2), (b, 2, 1))]
        for t in ts: t.start()
        for t in ts: t.join(5)
        self.assertEqual(sorted(out), ["deadlock", "ok"])
    def test_crash_recovery(self):
        for layout in ("row", "column"):
            shutil.rmtree(self.dir)
            db = self.db(frames=2); self.accounts(db, layout)
            done = db.begin(); db.update(done, "acc", 1, dict(bal=70)); db.commit(done)
            lost = db.begin(); db.update(lost, "acc", 2, dict(bal=0)); db.insert(lost, "acc", dict(id=200, bal=9))
            db.pool.flush_all()                    # uncommitted pages reach disk (steal)
            db.crash()
            db = self.db()
            self.assertGreater(db.recovery_info["undone"], 0)
            self.assertEqual((self.bal(db, 1), self.bal(db, 2), self.bal(db, 200)), (70, 100, None))
            db.crash(); db = self.db()             # recovery is repeatable
            self.assertEqual(self.bal(db, 2), 100)

class M5Distributed(Base):
    def test_vector_exact(self):
        db = self.db(); datagen.load(db, datagen.RETAIL, datagen.retail())
        tx = db.begin(); q = [0.5] * 8
        full = sorted((cosine_distance(q, r["embedding"]), r["pid"]) for r in db.rows(tx, "products"))[:5]
        self.assertEqual(top_k(db, tx, "products", "embedding", q, 5), full)
    def test_cluster(self):
        c = Cluster(self.dir)
        try:
            c.create_table("stock", [("id", "int"), ("qty", "int")])
            for i in range(1, 11): c.insert("stock", dict(id=i, qty=10))
            total = lambda: sum(r["qty"] for r in c.query("select qty from stock"))
            qty = lambda i: c.query("select qty from stock where id = ?", [i])[0]["qty"]
            a = 1; b = next(i for i in range(2, 11) if c.shard_of(i) != c.shard_of(a))
            move = lambda n: [("stock", a, "qty", -n), ("stock", b, "qty", n)]
            self.assertEqual(c.transaction("t1", move(3)), "commit")
            self.assertEqual((qty(a), qty(b)), (7, 13))
            self.assertEqual(c.transaction("t2", move(100)), "abort")
            self.assertEqual((qty(a), qty(b), total()), (7, 13, 100))
            self.assertEqual(c.transaction("t3", move(1), crash_after_prepare=True), "in doubt")
            c.recover_coordinator()
            self.assertEqual((qty(a), qty(b)), (7, 13))
            s = c.shard_of(a); old = c.leader(s); c.kill(old)        # failover
            self.assertEqual(c.transaction("t4", move(2)), "commit")
            self.assertNotEqual(c.leader(s), old)
            c.start(old)                                             # rejoin and catch up
            for _ in range(20): c.step()
            self.assertEqual(c.call(old, "query", "select qty from stock where id = ?", [a])[0]["qty"], 5)
            for n in c.groups[s][:2]: c.kill(n)                      # no majority
            with self.assertRaises(RuntimeError): c.replicate(s, ["noop"])
        finally: c.close()

if __name__ == "__main__": unittest.main(verbosity=2, warnings="ignore")
