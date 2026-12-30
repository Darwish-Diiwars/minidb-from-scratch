"""M3: safe SQL subset, vectorized operators, 3 join algorithms, cost-based
optimizer, plan display, small ORM. Also the M5 exact vector search."""
import heapq, math, operator, re, time

OPS = {"=": operator.eq, "!=": operator.ne, "<": operator.lt, "<=": operator.le,
       ">": operator.gt, ">=": operator.ge}
ARITH = {"+": operator.add, "-": operator.sub, "*": operator.mul, "/": operator.truediv}
AGGS = ("sum", "count", "avg", "min", "max")
TOKEN = re.compile(r"\s*(?:('(?:[^']|'')*')|(\d+\.\d+|\d+)|([A-Za-z_][\w.]*)|(<=|>=|!=|[-+*/(),=<>?]))")

# ---------------- parser ----------------
class Parser:
    """Recursive descent. '?' values are bound AFTER tokenizing, so user input
    can never change the query structure (no SQL injection)."""
    def __init__(self, sql, params=()):
        self.toks, self.i, params = [], 0, list(params)
        pos, sql = 0, sql.strip().rstrip(";")
        while pos < len(sql):
            m = TOKEN.match(sql, pos)
            if not m: raise SyntaxError(f"bad input near {sql[pos:pos+10]!r}")
            s, num, name, sym = m.groups(); pos = m.end()
            if s: self.toks.append(("lit", s[1:-1].replace("''", "'")))
            elif num: self.toks.append(("lit", float(num) if "." in num else int(num)))
            elif name: self.toks.append(("name", name))
            elif sym == "?":
                if not params: raise SyntaxError("missing parameter")
                self.toks.append(("lit", params.pop(0)))
            else: self.toks.append(("sym", sym))
        if params: raise SyntaxError("too many parameters")
    def peek(self):
        if self.i >= len(self.toks): return ""
        kind, v = self.toks[self.i]
        return v.lower() if kind == "name" else v if kind == "sym" else None
    def next(self):
        if self.i >= len(self.toks): raise SyntaxError("unexpected end of query")
        self.i += 1; return self.toks[self.i - 1]
    def accept(self, word):
        if self.peek() == word: self.i += 1; return True
        return False
    def expect(self, word):
        if not self.accept(word): raise SyntaxError(f"expected {word!r}")
    def name(self):
        kind, v = self.next()
        if kind != "name": raise SyntaxError(f"expected a name, got {v!r}")
        return v
    def literal(self):
        neg = self.accept("-"); kind, v = self.next()
        if kind != "lit": raise SyntaxError("expected a value")
        return -v if neg else v
    def many(self, fn):
        out = [fn()]
        while self.accept(","): out.append(fn())
        return out
    # expressions: ('col',n) ('lit',v) ('agg',f,e) (op,a,b)
    def expr(self):
        e = self.term()
        while self.peek() in ("+", "-"): e = (self.next()[1], e, self.term())
        return e
    def term(self):
        e = self.factor()
        while self.peek() in ("*", "/"): e = (self.next()[1], e, self.factor())
        return e
    def factor(self):
        if self.accept("("):
            e = self.expr(); self.expect(")"); return e
        w = self.peek()
        if w in AGGS:
            self.i += 1; self.expect("(")
            e = ("lit", 1) if self.accept("*") else self.expr()
            self.expect(")"); return ("agg", w, e)
        kind, v = self.next()
        if kind == "lit": return ("lit", v)
        if kind == "name": return ("col", v)
        raise SyntaxError(f"unexpected {v!r}")
    def where(self):
        preds = []
        if not self.accept("where"): return preds
        while True:
            col = self.name()
            if self.accept("between"):
                preds.append((col, ">=", self.literal())); self.expect("and")
                preds.append((col, "<=", self.literal()))
            else:
                op = self.next()[1]
                if op not in OPS: raise SyntaxError(f"bad operator {op}")
                preds.append((col, op, self.literal()))
            if not self.accept("and"): return preds
    def item(self):
        start = self.i; e = self.expr()
        alias = self.name() if self.accept("as") else "".join(str(t[1]) for t in self.toks[start:self.i])
        return alias, e
    def select(self):
        star = self.accept("*"); items = [] if star else self.many(self.item)
        self.expect("from"); tables, joins = [self.name()], []
        while self.accept("join"):
            tables.append(self.name()); self.expect("on")
            a = self.name(); self.expect("="); joins.append((a, self.name()))
        q = dict(items=items, tables=tables, joins=joins, where=self.where(), group=[], order=[], limit=None)
        if self.accept("group"): self.expect("by"); q["group"] = self.many(self.name)
        if self.accept("order"):
            self.expect("by")
            q["order"] = self.many(lambda: (self.name(), self.accept("desc") or (self.accept("asc") and False)))
        if self.accept("limit"): q["limit"] = self.literal()
        return q

# ---------------- join algorithms: return matching (left_i, right_j) ----------------
def nested_loop(L, R):
    return [(i, j) for i, a in enumerate(L) for j, b in enumerate(R) if a == b]

def hash_join(L, R):
    table = {}
    for j, b in enumerate(R): table.setdefault(b, []).append(j)
    return [(i, j) for i, a in enumerate(L) for j in table.get(a, ())]

def merge_join(L, R):
    ls, rs = sorted(range(len(L)), key=L.__getitem__), sorted(range(len(R)), key=R.__getitem__)
    out, i, j = [], 0, 0
    while i < len(ls) and j < len(rs):
        a, b = L[ls[i]], R[rs[j]]
        if a < b: i += 1
        elif a > b: j += 1
        else:
            k = j
            while k < len(rs) and R[rs[k]] == a: out.append((ls[i], rs[k])); k += 1
            i += 1
    return out

JOINS = {"nested_loop": nested_loop, "hash": hash_join, "merge": merge_join}

def join_cost(n, m):
    return {"nested_loop": n * m, "hash": n + 1.5 * m,
            "merge": n * math.log2(n + 2) + m * math.log2(m + 2)}

# ---------------- planner + executor ----------------
class Plan:
    def __init__(self, text, est, cost, kids=()):
        self.text, self.est, self.cost, self.kids = text, est, cost, list(kids)
        self.actual = self.ms = None
    def show(self, depth=0):
        line = f"{'  ' * depth}-> {self.text}  (est_rows={self.est:.0f} cost={self.cost:.0f}" \
               f" actual_rows={self.actual} ms={self.ms:.2f})"
        return "\n".join([line] + [k.show(depth + 1) for k in self.kids])

def statistics(db, table):
    """(row count, {col: (distinct, min, max)}), cached until the table grows."""
    t = db.tables[table]
    cache = db.__dict__.setdefault("_stats", {})
    if table not in cache or cache[table][0] != t.next_vid:
        cols = [c for c in t.cols if t.types[c] != "vector"]
        with db.latch: data = [r for _, r in db._versions(t, ["_xmin"] + cols)]
        data = [r for r in data if r[0] is not None]
        info = {}
        for i, c in enumerate(cols, 1):
            vals = {r[i] for r in data}
            info[c] = (len(vals), min(vals, default=0), max(vals, default=0))
        cache[table] = (t.next_vid, len(data), info)
    return cache[table][1:]

def selectivity(info, col, op, val):
    distinct, lo, hi = info[col]
    if op == "=": return 1 / max(distinct, 1)
    if op == "!=": return 1.0
    if isinstance(val, (int, float)) and isinstance(lo, (int, float)) and hi > lo:
        below = min(max((val - lo) / (hi - lo), 0), 1)
        return below if op[0] == "<" else 1 - below
    return 0.3

def evaluate(e, batch, n):
    """Evaluate an expression over a whole column batch."""
    if e[0] == "lit": return [e[1]] * n
    if e[0] == "col": return batch[e[1]]
    return list(map(ARITH[e[0]], evaluate(e[1], batch, n), evaluate(e[2], batch, n)))

def columns_of(e):
    if e[0] == "col": return [e[1]]
    if e[0] == "lit": return []
    if e[0] == "agg": return columns_of(e[2])
    return columns_of(e[1]) + columns_of(e[2])

class Engine:
    def __init__(self, db): self.db, self.last_plan = db, None

    def _resolve(self, name, tables):
        if "." in name:
            t, c = name.split(".", 1)
            if t in tables and c in self.db.tables[t].cols: return name
        else:
            found = [f"{t}.{name}" for t in tables if name in self.db.tables[t].cols]
            if len(found) == 1: return found[0]
        raise ValueError(f"unknown or ambiguous column {name}")

    def _scan(self, tx, table, cols, preds, force=None):
        db, t = self.db, self.db.tables[table]
        n, info = statistics(db, table)
        sels = [selectivity(info, c, o, v) for c, o, v in preds]
        est = n * math.prod(sels)
        best, cost, used = None, n, None
        for (c, o, v), s in zip(preds, sels):
            if c in t.indexes and o != "!=" and n * s * 4 < cost and force != "seq":
                best, cost, used = (c, o, v), n * s * 4, t.indexes[c].kind
        start = time.perf_counter()
        vids = None
        if best:
            c, o, v = best
            lo = v if o in ("=", ">", ">=") else None
            hi = v if o in ("=", "<", "<=") else None
            with db.latch: vids = sorted(t.indexes[c].range(lo, hi))
        need = list(dict.fromkeys(cols + [p[0] for p in preds]))
        out = {f"{table}.{c}": [] for c in need}
        for b in db.scan(tx, table, need, vids):                      # one batch at a time
            keep = [True] * len(b[need[0]])
            for c, o, v in preds:
                keep = [k and OPS[o](x, v) for k, x in zip(keep, b[c])]
            for c in need: out[f"{table}.{c}"] += [x for x, k in zip(b[c], keep) if k]
        label = f"IndexScan[{used}] {table}.{best[0]}" if best else f"SeqScan[{t.layout}] {table}"
        if preds: label += " filter " + " and ".join(f"{c}{o}{v!r}" for c, o, v in preds)
        plan = Plan(label, est, cost)
        plan.actual, plan.ms = len(out[f"{table}.{need[0]}"]), (time.perf_counter() - start) * 1000
        return out, plan

    def select(self, tx, q, join=None, scan=None):
        db, tables = self.db, q["tables"]
        for t in tables:
            if t not in db.tables: raise ValueError(f"unknown table {t}")
        res = lambda c: self._resolve(c, tables)
        def rex(e):
            if e[0] == "col": return ("col", res(e[1]))
            if e[0] == "lit": return e
            if e[0] == "agg": return ("agg", e[1], rex(e[2]))
            return (e[0], rex(e[1]), rex(e[2]))
        items = [(a, rex(e)) for a, e in q["items"]] or \
                [(c, ("col", f"{t}.{c}")) for t in tables for c in db.tables[t].cols]
        aliases = [a for a, _ in items]
        preds = [(res(c), o, v) for c, o, v in q["where"]]
        joins = [(res(a), res(b)) for a, b in q["joins"]]
        group = [res(c) for c in q["group"]]
        needed = [c for _, e in items for c in columns_of(e)] + group + [c for j in joins for c in j]
        needed += [res(n) for n, _ in q["order"] if n not in aliases]

        def scan_one(t):                       # predicate and projection pushdown
            cols = list(dict.fromkeys(c.split(".")[1] for c in needed if c.startswith(t + "."))) \
                   or [db.tables[t].pk]
            mine = [(c.split(".")[1], o, v) for c, o, v in preds if c.startswith(t + ".")]
            return self._scan(tx, t, cols, mine, scan)

        data, plan = scan_one(tables[0])
        size = plan.actual
        for right, (a, b) in zip(tables[1:], joins):
            if a.startswith(right + "."): a, b = b, a
            rdata, rplan = scan_one(right)
            costs = join_cost(size, rplan.actual)
            algo = join or min(costs, key=costs.get)
            start = time.perf_counter()
            pairs = JOINS[algo](data[a], rdata[b])
            data = {**{k: [v[i] for i, _ in pairs] for k, v in data.items()},
                    **{k: [v[j] for _, j in pairs] for k, v in rdata.items()}}
            est = plan.est * rplan.est / max(statistics(db, right)[1][b.split(".")[1]][0], 1)
            plan = Plan(f"{algo}_join {a} = {b}", est, costs[algo], [plan, rplan])
            size = plan.actual = len(pairs)
            plan.ms = (time.perf_counter() - start) * 1000

        start = time.perf_counter()
        if group or any(e[0] == "agg" for _, e in items):
            keys = list(zip(*(data[c] for c in group))) if group else [()] * size
            groups = {}
            for i, k in enumerate(keys): groups.setdefault(k, []).append(i)
            if not group and not groups: groups[()] = []
            values = {}
            for alias, e in items:
                if e[0] == "agg":
                    col = evaluate(e[2], data, size)
                    fn = dict(sum=sum, count=len, min=min, max=max,
                              avg=lambda v: sum(v) / len(v))[e[1]]
                    values[alias] = [fn([col[i] for i in g]) if g or e[1] in ("sum", "count") else None
                                     for g in groups.values()]
                elif e[0] == "col" and e[1] in group:
                    values[alias] = [k[group.index(e[1])] for k in groups]
                else: raise ValueError(f"{alias} must be an aggregate or in GROUP BY")
            rows = list(zip(*values.values()))
            order_cols = values
            plan = Plan(f"HashAggregate by {group}", len(rows), size, [plan])
            plan.actual, plan.ms = len(rows), (time.perf_counter() - start) * 1000
        else:
            values = {a: evaluate(e, data, size) for a, e in items}
            rows = list(zip(*values.values()))
            order_cols = {**data, **values}
        if q["order"]:
            idx = list(range(len(rows)))
            for name, desc in reversed(q["order"]):
                col = order_cols[name] if name in order_cols else order_cols[res(name)]
                idx.sort(key=col.__getitem__, reverse=desc)
            rows = [rows[i] for i in idx]
        if q["limit"] is not None: rows = rows[:q["limit"]]
        self.last_plan = plan
        return [dict(zip(aliases, r)) for r in rows]

    def execute(self, sql, params=(), tx=None, **opts):
        """Run one statement; without tx it runs in its own transaction."""
        p = Parser(sql, params)
        verb = p.name().lower()
        own = tx is None
        tx = tx or self.db.begin()
        try:
            result = self._run(p, verb, tx, opts)
            if own: self.db.commit(tx)
            return result
        except BaseException:
            self.db.abort(tx); raise

    def _run(self, p, verb, tx, opts):
        db = self.db
        def done():
            if p.i != len(p.toks): raise SyntaxError(f"unexpected {p.toks[p.i][1]!r}")
        if verb == "explain":
            p.expect("select"); q = p.select(); done()
            self.select(tx, q, **opts); return self.last_plan.show()
        if verb == "select":
            q = p.select(); done(); return self.select(tx, q, **opts)
        if verb == "insert":
            p.expect("into"); table = p.name(); p.expect("values"); p.expect("(")
            vals = p.many(p.literal); p.expect(")"); done()
            cols = db.tables[table].cols
            if len(vals) != len(cols): raise ValueError("wrong number of values")
            db.insert(tx, table, dict(zip(cols, vals))); return 1
        if verb == "update":
            table = p.name(); p.expect("set")
            def assign():
                c = p.name(); p.expect("=")
                if c not in db.tables[table].cols: raise ValueError(f"unknown column {c}")
                return c, p.expr()
            sets = p.many(assign)
        elif verb == "delete":
            p.expect("from"); table = p.name()
        else: raise SyntaxError(f"unsupported command {verb}")
        preds = p.where(); done()
        pk = db.tables[table].pk
        preds = [(c.split(".")[-1], o, v) for c, o, v in preds]
        data, _ = self._scan(tx, table, [pk], preds)
        count = 0
        for key in data[f"{table}.{pk}"]:
            if verb == "delete": count += db.delete(tx, table, key)
            else:
                change = lambda row: {c: evaluate(e, {k: [v] for k, v in row.items()}, 1)[0] for c, e in sets}
                count += db.update(tx, table, key, change)
        return count

# ---------------- ORM ----------------
class Model:
    """orm = Model(engine, 'products'); orm.filter(price__lt=100).order_by('price').all()"""
    SUFFIX = dict(eq="=", ne="!=", lt="<", le="<=", gt=">", ge=">=")
    def __init__(self, engine, table, conds=(), order=None):
        if table not in engine.db.tables: raise ValueError("unknown table")
        self.e, self.table, self.conds, self.order = engine, table, list(conds), order
    def _col(self, c):
        if c not in self.e.db.tables[self.table].cols: raise ValueError(f"unknown column {c}")
        return c
    def filter(self, **kw):
        new = list(self.conds)
        for k, v in kw.items():
            col, _, op = k.partition("__")
            new.append((self._col(col), self.SUFFIX[op or "eq"], v))
        return Model(self.e, self.table, new, self.order)
    def order_by(self, col): return Model(self.e, self.table, self.conds, self._col(col))
    def _where(self):
        sql = " and ".join(f"{c} {o} ?" for c, o, _ in self.conds)
        return (" where " + sql if sql else ""), [v for *_, v in self.conds]
    def all(self, tx=None):
        where, params = self._where()
        order = f" order by {self.order}" if self.order else ""
        return self.e.execute(f"select * from {self.table}{where}{order}", params, tx)
    def add(self, tx=None, **row):
        cols = self.e.db.tables[self.table].cols
        marks = ",".join("?" * len(cols))
        return self.e.execute(f"insert into {self.table} values ({marks})", [row[c] for c in cols], tx)

# ---------------- exact vector search ----------------
def cosine_distance(a, b):
    norm = math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(x * x for x in b))
    return 1 - (sum(x * y for x, y in zip(a, b)) / norm if norm else 0)

def top_k(db, tx, table, col, query, k=5, metric="cosine"):
    """Exact top-k: compare with every vector, keep k best in a heap."""
    dist = cosine_distance if metric == "cosine" else math.dist
    pk = db.tables[table].pk
    def scored():
        for b in db.scan(tx, table, [pk, col]):
            for key, vec in zip(b[pk], b[col]):
                if len(vec) != len(query): raise ValueError("dimension mismatch")
                yield dist(query, vec), key
    return heapq.nsmallest(k, scored())
