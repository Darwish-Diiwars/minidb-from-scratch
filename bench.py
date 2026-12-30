"""Reproducible benchmarks:  python bench.py   (writes results/)"""
import csv, os, platform, random, shutil, statistics as st, sys, tempfile, threading, time
import datagen
from minidb.engine import Database, Deadlock, Conflict
from minidb.query import Engine, top_k, JOINS
from minidb.index import BPlusTree, LSMTree
from minidb.dist import Cluster

SEED, RUNS, rows = 42, 5, []

def measure(group, case, fn, ops=1, extra=""):
    fn()                                               # warm-up
    ms = []
    for _ in range(RUNS):
        t = time.perf_counter(); fn(); ms.append((time.perf_counter() - t) * 1000)
    mean = st.mean(ms)
    rows.append([group, case, round(mean, 3), round(st.stdev(ms), 3), round(st.median(ms), 3),
                 round(max(ms), 3), round(ops / mean * 1000, 1), extra] + [round(x, 3) for x in ms])
    print(f"{group:8} {case:34} {mean:10.2f} ms  {extra}")

def main():
    root = tempfile.mkdtemp(); r = random.Random(SEED); data = datagen.tpch(SEED, 6000)
    # M1
    dbs = {}
    for layout in ("row", "column"):
        dbs[layout] = Database(f"{root}/{layout}", frames=1024)
        datagen.load(dbs[layout], datagen.TPCH, data, layout); dbs[layout].close()
    keys = [r.randint(1, 600) if r.random() < .8 else r.randint(1, 6000) for _ in range(1000)]
    for policy in ("lru", "fifo", "clock"):
        db = Database(f"{root}/row", policy=policy, frames=24)
        def lookups():
            tx = db.begin()
            for k in keys: db.get(tx, "lineitem", k)
            db.commit(tx)
        lookups()
        db.pool.hits = db.pool.misses = db.pool.reads = 0
        lookups(); s = db.pool.stats()
        measure("M1", f"1000 skewed lookups, {policy}", lookups, 1000,
                f"hit={s['hit_ratio']} miss={round(1 - s['hit_ratio'], 3)} page_reads={s['reads']}")
        db.close()
    for layout in ("row", "column"):
        db = Database(f"{root}/{layout}", frames=24); e = Engine(db)
        for label, sql in (("scan 1 column", "select sum(l_quantity) as s from lineitem"),
                           ("scan all columns", "select * from lineitem")):
            e.execute(sql); db.pool.frames.clear(); db.pool.reads = 0; e.execute(sql); reads = db.pool.reads
            def cold(): db.pool.frames.clear(); e.execute(sql)
            measure("M1", f"{label}, {layout}", cold, 1, f"page_reads={reads}")
        db.close()
    # M2
    pairs = [(r.randint(0, 10**6), v) for v in range(50000)]
    probes = [k for k, _ in r.sample(pairs, 2000)]
    for name, make in (("btree", BPlusTree), ("lsm", lambda: LSMTree(f"{root}/lsm"))):
        def build():
            idx = make()
            for k, v in pairs: idx.insert(k, v)
            return idx
        measure("M2", f"build/insert 50k, {name}", build, 50000)
        idx = build()
        measure("M2", f"2000 lookups, {name}", lambda: [idx.search(k) for k in probes], 2000,
                f"size_bytes={idx.size_bytes()}")
        for label, writes in (("read-heavy 10% writes", .1), ("write-heavy 90% writes", .9)):
            def mixed():
                i = make(); rr = random.Random(SEED)
                for k, v in pairs[:10000]: i.insert(k, v)
                for n in range(10000):
                    if rr.random() < writes: i.insert(rr.randint(0, 10**6), n)
                    else: i.search(rr.choice(probes))
            measure("M2", f"{label}, {name}", mixed, 20000)
    db = Database(f"{root}/row", frames=1024); e = Engine(db)
    for mode in (None, "seq"):
        sql = "select * from lineitem where l_id = 3000"
        measure("M2", f"point query, {'index' if mode is None else 'full scan'}",
                lambda: e.execute(sql, scan=mode))
    # M3
    for algo in JOINS:
        L = [r.randint(1, 500) for _ in range(2000)]; R = list(range(1, 501))
        measure("M3", f"join 2000x500, {algo}", lambda: JOINS[algo](L, R))
    for name, q in (("Q1", datagen.Q1), ("Q3", datagen.Q3), ("Q6", datagen.Q6)):
        out = e.execute(q); p = e.last_plan
        measure("M3", f"TPC-H-style {name}", lambda: e.execute(q), 1,
                f"result_rows={len(out)} root_est_rows={p.est:.0f} root_cost={p.cost:.0f}")
    plans = [f"--- {n}\n{e.execute('explain ' + q)}" for n, q in (("Q1", datagen.Q1), ("Q3", datagen.Q3), ("Q6", datagen.Q6))]
    db.close()
    # M4
    db = Database(f"{root}/tx"); db.create_table("acc", [("id", "int"), ("bal", "int")]); db.create_index("acc", "id", "btree")
    tx = db.begin()
    for i in range(100): db.insert(tx, "acc", dict(id=i, bal=0))
    db.commit(tx)
    for threads in (1, 4, 8):
        aborts = [0]
        def work(n):
            rr = random.Random(n)
            for _ in range(160 // threads):
                t = db.begin("read committed")
                try:
                    for k in rr.sample(range(20), 2): db.update(t, "acc", k, lambda x: {"bal": x["bal"] + 1})
                    db.commit(t)
                except (Deadlock, Conflict): aborts[0] += 1; db.abort(t)
        def run():
            ts = [threading.Thread(target=work, args=(i,)) for i in range(threads)]
            for t in ts: t.start()
            for t in ts: t.join()
        measure("M4", f"160 transfer txns, {threads} threads", run, 160)
        rows[-1][7] = f"aborts_over_6_runs={aborts[0]}"
    db.close()
    times = []
    for i in range(RUNS + 1):
        path = f"{root}/rec{i}"; db = Database(path); db.create_table("acc", [("id", "int"), ("bal", "int")])
        t = db.begin()
        for k in range(2000): db.insert(t, "acc", dict(id=k, bal=1))
        db.crash(); start = time.perf_counter(); db = Database(path)
        times.append((time.perf_counter() - start) * 1000); info = db.recovery_info; db.close()
    t = times[1:]
    rows.append(["M4", "recovery of 2000 uncommitted inserts", round(st.mean(t), 3), round(st.stdev(t), 3),
                 round(st.median(t), 3), round(max(t), 3), "", f"undone={info['undone']}"] + [round(x, 3) for x in t])
    # M5
    for shards in (1, 2, 3):
        c = Cluster(f"{root}/c{shards}", shards=shards)
        try:
            c.create_table("v", [("id", "int"), ("vec", "vector")])
            n = [0]
            def inserts():
                for _ in range(20): n[0] += 1; c.insert("v", dict(id=n[0], vec=[r.random() for _ in range(8)]))
            measure("M5", f"20 replicated inserts, {shards} shard(s)", inserts, 20)
            measure("M5", f"vector top-5, {shards} shard(s)", lambda: c.vector_search("v", "vec", [.5] * 8, 5),
                    1, f"vectors={n[0]}")
            if shards == 2:
                ft = []
                for _ in range(RUNS):
                    old = c.leader(0); t0 = time.perf_counter(); c.kill(old); c.leader(0)
                    ft.append((time.perf_counter() - t0) * 1000); c.start(old)
                    for _ in range(10): c.step()
                rows.append(["M5", "leader failover", round(st.mean(ft), 3), round(st.stdev(ft), 3),
                             round(st.median(ft), 3), round(max(ft), 3), "", "kill to new leader"] + [round(x, 3) for x in ft])
        finally: c.close()
    # output
    os.makedirs("results", exist_ok=True)
    head = ["milestone", "case", "mean_ms", "std_ms", "median_ms", "p95_ms", "ops_per_s", "notes"]
    with open("results/raw.csv", "w", newline="") as f:
        w = csv.writer(f); w.writerow(head + [f"run{i}" for i in range(1, RUNS + 1)]); w.writerows(rows)
    cpu = platform.processor() or platform.machine()
    with open("results/summary.md", "w") as f:
        f.write(f"Machine: {platform.system()} {platform.release()}, {cpu}, {os.cpu_count()} CPUs, "
                f"Python {sys.version.split()[0]}. Seed {SEED}, 1 warm-up + {RUNS} runs. "
                "With 5 runs, p95 is the slowest run (nearest rank).\n\n")
        f.write("| " + " | ".join(head) + " |\n|" + "---|" * len(head) + "\n")
        for row in rows: f.write("| " + " | ".join(map(str, row[:8])) + " |\n")
    with open("results/plans.txt", "w") as f: f.write("\n\n".join(plans))
    try:
        import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
        for g in ("M1", "M2", "M3", "M4", "M5"):
            d = [x for x in rows if x[0] == g]
            plt.figure(figsize=(9, 0.4 * len(d) + 1.5))
            plt.barh([x[1] for x in d], [x[2] for x in d], xerr=[x[3] for x in d])
            plt.xscale("log"); plt.xlabel("mean time (ms, log scale)"); plt.title(g); plt.gca().invert_yaxis()
            plt.tight_layout(); plt.savefig(f"results/{g}.png", dpi=110); plt.close()
    except ImportError: print("matplotlib not installed: skipping charts")
    shutil.rmtree(root, ignore_errors=True)

if __name__ == "__main__": main()
