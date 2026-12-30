"""Seeded synthetic data: retail demo domain and TPC-H-style tables."""
import random

RETAIL = dict(
    customers=[("cid", "int"), ("name", "str"), ("region", "str")],
    products=[("pid", "int"), ("name", "str"), ("category", "str"), ("price", "float"),
              ("stock", "int"), ("embedding", "vector")],
    orders=[("oid", "int"), ("cid", "int"), ("odate", "str")],
    order_items=[("iid", "int"), ("oid", "int"), ("pid", "int"), ("qty", "int")])

TPCH = dict(
    customer=[("c_custkey", "int"), ("c_mktsegment", "str")],
    tpch_orders=[("o_orderkey", "int"), ("o_custkey", "int"), ("o_orderdate", "str"), ("o_shippriority", "int")],
    lineitem=[("l_id", "int"), ("l_orderkey", "int"), ("l_quantity", "float"), ("l_extendedprice", "float"),
              ("l_discount", "float"), ("l_tax", "float"), ("l_returnflag", "str"),
              ("l_linestatus", "str"), ("l_shipdate", "str")])

def day(r): return f"{r.randint(1992, 1998)}-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}"

def load(db, schema, data, layout="row"):
    for name, cols in schema.items():
        db.create_table(name, cols, layout)
        tx = db.begin()
        for values in data[name]:
            db.insert(tx, name, dict(zip([c for c, _ in cols], values)))
        db.commit(tx)
        db.create_index(name, cols[0][0], "btree")

def retail(seed=1, n=200):
    r = random.Random(seed)
    cats = ["phones", "laptops", "audio", "home"]
    return dict(
        customers=[(i, f"cust{i}", r.choice(["north", "south", "east"])) for i in range(1, 51)],
        products=[(i, f"product{i}", r.choice(cats), round(r.uniform(5, 500), 2), r.randint(5, 50),
                   [round(r.random(), 4) for _ in range(8)]) for i in range(1, n + 1)],
        orders=[(i, r.randint(1, 50), day(r)) for i in range(1, n + 1)],
        order_items=[(i, r.randint(1, n), r.randint(1, n), r.randint(1, 4)) for i in range(1, 2 * n + 1)])

def tpch(seed=1, lines=6000):
    r = random.Random(seed)
    nc, no = lines // 40, lines // 4
    return dict(
        customer=[(i, r.choice(["BUILDING", "AUTOMOBILE", "MACHINERY"])) for i in range(1, nc + 1)],
        tpch_orders=[(i, r.randint(1, nc), day(r), 0) for i in range(1, no + 1)],
        lineitem=[(i, r.randint(1, no), float(r.randint(1, 50)), round(r.uniform(900, 100000), 2),
                   r.randint(0, 10) / 100, r.randint(0, 8) / 100, r.choice("ANR"), r.choice("OF"), day(r))
                  for i in range(1, lines + 1)])

Q1 = """select l_returnflag, l_linestatus, sum(l_quantity) as sum_qty, sum(l_extendedprice) as sum_base,
 sum(l_extendedprice*(1-l_discount)) as sum_disc, sum(l_extendedprice*(1-l_discount)*(1+l_tax)) as sum_charge,
 avg(l_quantity) as avg_qty, avg(l_extendedprice) as avg_price, avg(l_discount) as avg_disc, count(*) as n
 from lineitem where l_shipdate <= '1998-09-02'
 group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus"""
Q3 = """select l_orderkey, sum(l_extendedprice*(1-l_discount)) as revenue, o_orderdate, o_shippriority
 from customer join tpch_orders on c_custkey = o_custkey join lineitem on o_orderkey = l_orderkey
 where c_mktsegment = 'BUILDING' and o_orderdate < '1995-03-15' and l_shipdate > '1995-03-15'
 group by l_orderkey, o_orderdate, o_shippriority order by revenue desc, o_orderdate limit 10"""
Q6 = """select sum(l_extendedprice*l_discount) as revenue from lineitem
 where l_shipdate >= '1994-01-01' and l_shipdate < '1995-01-01'
 and l_discount between 0.05 and 0.07 and l_quantity < 24"""
