"""M5: separate node processes, hash sharding, Raft replication, two-phase commit,
distributed vector search. Network = pipes between the coordinator and nodes."""
import json, os, random, shutil, zlib, heapq
import multiprocessing as mp
from .engine import Database, TxError
from .query import Engine, top_k

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"

class RaftNode:
    def __init__(self, path, me, peers):
        self.path, self.me, self.peers = path, me, peers
        os.makedirs(path, exist_ok=True)
        self.state_file = os.path.join(path, "raft.json")
        self.term, self.vote, self.log = 0, None, []          # persistent
        if os.path.exists(self.state_file):
            with open(self.state_file) as f: self.term, self.vote, self.log = json.load(f)
        self.role, self.commit, self.applied = FOLLOWER, 0, 0  # volatile
        self.rng = random.Random(zlib.crc32(me.encode()))
        self.next, self.match, self.votes = {}, {}, set()
        self._timer()
        # state machine = local database, rebuilt by replaying the committed log
        shutil.rmtree(os.path.join(path, "db"), ignore_errors=True)
        self.db = Database(os.path.join(path, "db"))
        self.sql, self.prepared, self.results = Engine(self.db), {}, {}

    def _save(self):
        with open(self.state_file + ".tmp", "w") as f:
            json.dump([self.term, self.vote, self.log], f); f.flush(); os.fsync(f.fileno())
        os.replace(self.state_file + ".tmp", self.state_file)
    def _timer(self): self.left = self.rng.randint(10, 20)
    def _last(self): return len(self.log), (self.log[-1][0] if self.log else 0)

    def tick(self):
        if self.role == LEADER:
            return [(p, self._entries(p)) for p in self.peers]       # heartbeat
        self.left -= 1
        if self.left > 0: return []
        self.role, self.term, self.vote, self.votes = CANDIDATE, self.term + 1, self.me, {self.me}
        self._save(); self._timer()
        i, t = self._last()
        return [(p, dict(type="vote", term=self.term, src=self.me, last_i=i, last_t=t)) for p in self.peers]

    def _entries(self, p):
        i = self.next[p]
        prev = self.log[i - 2][0] if i > 1 else 0
        return dict(type="append", term=self.term, src=self.me, prev_i=i - 1, prev_t=prev,
                    entries=self.log[i - 1:], commit=self.commit)

    def receive(self, m):
        out = []
        if m["term"] > self.term:
            self.term, self.vote, self.role = m["term"], None, FOLLOWER; self._save()
        src, kind = m["src"], m["type"]
        reply = lambda **kw: out.append((src, dict(term=self.term, src=self.me, **kw)))
        if kind == "vote":
            i, t = self._last()
            ok = (m["term"] == self.term and self.vote in (None, src)
                  and (m["last_t"], m["last_i"]) >= (t, i))       # candidate log up to date
            if ok: self.vote = src; self._save(); self._timer()
            reply(type="vote_reply", ok=ok)
        elif kind == "vote_reply" and self.role == CANDIDATE and m["term"] == self.term and m["ok"]:
            self.votes.add(src)
            if len(self.votes) * 2 > len(self.peers) + 1:
                self.role = LEADER
                self.next = {p: len(self.log) + 1 for p in self.peers}
                self.match = {p: 0 for p in self.peers}
                self.propose(["noop"])
        elif kind == "append":
            ok = False
            if m["term"] == self.term:
                self.role = FOLLOWER; self._timer()
                p = m["prev_i"]
                if p == 0 or (p <= len(self.log) and self.log[p - 1][0] == m["prev_t"]):
                    ok = True
                    for k, entry in enumerate(m["entries"], p):
                        if k < len(self.log) and self.log[k][0] != entry[0]: del self.log[k:]
                        if k >= len(self.log): self.log.append(entry)
                    if m["entries"]: self._save()
                    self.commit = max(self.commit, min(m["commit"], p + len(m["entries"])))
                    self._apply()
            reply(type="append_reply", ok=ok, match=m["prev_i"] + len(m["entries"]))
        elif kind == "append_reply" and self.role == LEADER and m["term"] == self.term:
            if m["ok"]:
                self.match[src] = max(self.match[src], m["match"]); self.next[src] = self.match[src] + 1
                for n in range(len(self.log), self.commit, -1):   # majority, current term
                    votes = 1 + sum(v >= n for v in self.match.values())
                    if votes * 2 > len(self.peers) + 1 and self.log[n - 1][0] == self.term:
                        self.commit = n; self._apply(); break
            else: self.next[src] = max(1, self.next[src] - 1)
        return out

    def propose(self, command):
        if self.role != LEADER: return None
        self.log.append([self.term, command]); self._save()
        return len(self.log)

    def _apply(self):
        while self.applied < self.commit:
            self.applied += 1
            self.results[self.applied] = self._execute(self.log[self.applied - 1][1])

    def _execute(self, cmd):
        """Deterministic state machine: every replica does the same thing."""
        kind, args = cmd[0], cmd[1:]
        try:
            if kind == "create": self.db.create_table(*args)
            elif kind == "insert":
                tx = self.db.begin()
                try: self.db.insert(tx, args[0], args[1], wait=False); self.db.commit(tx)
                finally: self.db.abort(tx)
            elif kind == "prepare":                # 2PC phase 1: do work, keep locks
                gid, ops = args
                tx = self.db.begin()
                try:
                    for table, key, col, delta in ops:
                        row = self.db.get(tx, table, key)
                        if row is None or row[col] + delta < 0: raise TxError("check failed")
                        self.db.update(tx, table, key, {col: row[col] + delta}, wait=False)
                    self.prepared[gid] = tx
                except TxError:
                    self.db.abort(tx); raise
            elif kind in ("commit2pc", "abort2pc"):
                tx = self.prepared.pop(args[0], None)
                if tx: (self.db.commit if kind == "commit2pc" else self.db.abort)(tx)
            return "ok"
        except (TxError, ValueError, KeyError) as e:
            return f"error: {e}"

    # read helpers, called by the coordinator
    def status(self): return dict(role=self.role, term=self.term, log=len(self.log), commit=self.commit)
    def result(self, i): return self.results.get(i)
    def query(self, sql, params): return self.sql.execute(sql, params)
    def vector(self, table, col, q, k):
        tx = self.db.begin()
        try: return top_k(self.db, tx, table, col, q, k)
        finally: self.db.commit(tx)

def serve(conn, path, me, peers):
    node = RaftNode(path, me, peers)
    while True:
        method, args = conn.recv()
        try: conn.send(("ok", getattr(node, method)(*args)))
        except Exception as e: conn.send(("err", repr(e)))

class Cluster:
    def __init__(self, path, shards=2, replicas=3):
        self.path, self.shards = path, shards
        self.groups = [[f"s{s}n{r}" for r in range(replicas)] for s in range(shards)]
        self.nodes, self.inbox = {}, []
        os.makedirs(path, exist_ok=True)
        self.decisions = os.path.join(path, "decisions.log")
        for g in self.groups:
            for n in g: self.start(n)
        for s in range(shards): self.leader(s)

    def start(self, name):
        group = next(g for g in self.groups if name in g)
        a, b = mp.Pipe()
        p = mp.Process(target=serve, daemon=True,
                       args=(b, os.path.join(self.path, name), name, [n for n in group if n != name]))
        p.start(); b.close(); self.nodes[name] = (p, a)

    def kill(self, name):
        p, _ = self.nodes.pop(name); p.terminate(); p.join()

    def close(self):
        for n in list(self.nodes): self.kill(n)

    def call(self, name, method, *args):
        conn = self.nodes[name][1]
        conn.send((method, args)); status, value = conn.recv()
        if status == "err": raise RuntimeError(value)
        return value

    def step(self):
        """One logical time unit: tick every node, then deliver all messages."""
        for n in list(self.nodes): self.inbox += self.call(n, "tick")
        while self.inbox:
            dst, msg = self.inbox.pop(0)
            if dst in self.nodes: self.inbox += self.call(dst, "receive", msg)

    def leader(self, shard):
        for _ in range(500):
            found = [(self.call(n, "status")["term"], n) for n in self.groups[shard]
                     if n in self.nodes and self.call(n, "status")["role"] == LEADER]
            if found: return max(found)[1]
            self.step()
        raise RuntimeError(f"shard {shard} has no majority")

    def replicate(self, shard, command):
        leader = self.leader(shard)
        index = self.call(leader, "propose", command)
        for _ in range(50):
            self.step()
            res = self.call(leader, "result", index)
            if res is not None:
                self.step()                     # followers learn the commit index
                return res
        raise RuntimeError("not committed: no majority")

    def shard_of(self, key): return zlib.crc32(str(key).encode()) % self.shards

    def create_table(self, name, columns):
        for s in range(self.shards): self.replicate(s, ["create", name, columns])

    def insert(self, table, row):
        key = next(iter(row.values()))
        return self.replicate(self.shard_of(key), ["insert", table, row])

    def query(self, sql, params=()):
        """Scatter-gather; rows from all shards are concatenated."""
        return [r for s in range(self.shards) for r in self.call(self.leader(s), "query", sql, params)]

    def vector_search(self, table, col, q, k=5):
        parts = [self.call(self.leader(s), "vector", table, col, q, k) for s in range(self.shards)]
        return heapq.nsmallest(k, (tuple(x) for p in parts for x in p))

    def _log_decision(self, gid, decision, shards):
        with open(self.decisions, "a") as f:
            f.write(json.dumps([gid, decision, shards]) + "\n"); f.flush(); os.fsync(f.fileno())

    def transaction(self, gid, ops, crash_after_prepare=False):
        """2PC over Raft groups. ops: [(table, key, column, delta)]."""
        by_shard = {}
        for op in ops: by_shard.setdefault(self.shard_of(op[1]), []).append(op)
        self._log_decision(gid, "begin", list(by_shard))
        votes = [self.replicate(s, ["prepare", gid, o]) for s, o in by_shard.items()]
        if crash_after_prepare: return "in doubt"
        decision = "commit" if all(v == "ok" for v in votes) else "abort"
        self._log_decision(gid, decision, list(by_shard))       # commit point
        for s in by_shard: self.replicate(s, [decision + "2pc", gid])
        return decision

    def recover_coordinator(self):
        """Presumed abort: no logged decision means abort; otherwise resend it."""
        state = {}
        if os.path.exists(self.decisions):
            with open(self.decisions) as f:
                for line in f:
                    gid, d, shards = json.loads(line); state[gid] = (d, shards)
        for gid, (d, shards) in state.items():
            d = "abort" if d == "begin" else d
            for s in shards: self.replicate(s, [d + "2pc", gid])
