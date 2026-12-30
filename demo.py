"""End-to-end demonstration of M1-M6 on the retail domain:  python demo.py"""
import shutil, datagen
from minidb.engine import Database
from minidb.query import Engine, Model, top_k
from minidb.dist import Cluster

def title(t): print(f"\n===== {t} =====")

def main():
    shutil.rmtree("demo_data", ignore_errors=True)
    title("M1 storage: load, restart, buffer pool")
    db = Database("demo_data/single", frames=16)
    datagen.load(db, datagen.RETAIL, datagen.retail()); db.close()
    db = Database("demo_data/single", frames=16); e = Engine(db)
    print("rows after restart:", e.execute("select count(*) as n from products"))
    print("buffer pool:", db.pool.stats())

    title("M2 indexes and object storage")
    print("read-heavy range workload ->", db.create_index("products", "price", "auto", 0.1, 0.5))
    print("write-heavy workload      ->", db.create_index("orders", "cid", "auto", 0.9, 0.0))
    print(e.execute("explain select name from products where pid = 7"))
    key = db.objects.put(b"invoice for order 1"); print("object", key[:12], db.objects.get(key))

    title("M3 query processing")
    sql = """select category, sum(price*qty) as sales from order_items
             join products on order_items.pid = products.pid group by category order by sales desc"""
    for row in e.execute(sql): print(row)
    print(e.execute("explain " + sql))
    print("ORM:", Model(e, "products").filter(price__lt=20).order_by("price").all()[:2] and "ok")
    print("injection attempt returns:", e.execute("select * from customers where name = ?", ["' or 1=1"]))

    title("M4 transactions: order + inventory, then crash before commit")
    stock = lambda: e.execute("select stock from products where pid = 1")[0]["stock"]
    before = stock()
    tx = db.begin()
    db.insert(tx, "orders", dict(oid=9999, cid=1, odate="1998-12-30"))
    db.update(tx, "products", 1, lambda r: {"stock": r["stock"] - 1})
    db.pool.flush_all(); db.crash()
    db = Database("demo_data/single"); e = Engine(db)
    print("recovery:", db.recovery_info)
    print(f"stock before={before} after recovery={stock()}, order 9999:",
          e.execute("select * from orders where oid = 9999"))

    title("M5 vector search and distribution (2 shards x 3 replicas)")
    q = db.begin()
    print("local top-3:", top_k(db, q, "products", "embedding", [0.5] * 8, 3)); db.commit(q)
    c = Cluster("demo_data/cluster")
    try:
        c.create_table("products", datagen.RETAIL["products"])
        data = datagen.retail(n=20)["products"]
        for v in data: c.insert("products", dict(zip([n for n, _ in datagen.RETAIL["products"]], v)))
        a = 1; b = next(i for i in range(2, 21) if c.shard_of(i) != c.shard_of(a))
        get = lambda i: c.query("select stock from products where pid = ?", [i])[0]["stock"]
        print("shards of", a, b, "=", c.shard_of(a), c.shard_of(b), "stock:", get(a), get(b))
        print("2PC move 2:", c.transaction("m1", [("products", a, "stock", -2), ("products", b, "stock", 2)]),
              "->", get(a), get(b))
        print("2PC move 999:", c.transaction("m2", [("products", a, "stock", -999), ("products", b, "stock", 999)]),
              "->", get(a), get(b))
        s = c.shard_of(a); old = c.leader(s); c.kill(old)
        print(f"killed leader {old}; new leader {c.leader(s)}; data still there: {get(a)}")
        print("distributed top-3:", c.vector_search("products", "embedding", [0.5] * 8, 3))
    finally: c.close()

    title("M6: all of the above ran on one engine; see tests.py and bench.py")
    db.close()

if __name__ == "__main__": main()
