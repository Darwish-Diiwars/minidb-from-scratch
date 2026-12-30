"""M2: B+ Tree (read-oriented), LSM Tree (write-oriented), selection rule.
Both map key -> set of version ids. Indexes are rebuilt from storage on open."""
import bisect, json, os

class Node:
    def __init__(self, leaf):
        self.leaf, self.keys, self.kids, self.next = leaf, [], [], None

class BPlusTree:
    kind = "btree"
    def __init__(self, order=64):
        self.order, self.root = order, Node(True)
    def _leaf(self, key):
        n = self.root
        while not n.leaf: n = n.kids[bisect.bisect_right(n.keys, key)]
        return n
    def insert(self, key, vid):
        split = self._insert(self.root, key, vid)
        if split:
            root = Node(False); root.keys = [split[0]]; root.kids = [self.root, split[1]]
            self.root = root
    def _insert(self, n, key, vid):
        if n.leaf:
            i = bisect.bisect_left(n.keys, key)
            if i < len(n.keys) and n.keys[i] == key: n.kids[i].append(vid)
            else: n.keys.insert(i, key); n.kids.insert(i, [vid])
        else:
            i = bisect.bisect_right(n.keys, key)
            split = self._insert(n.kids[i], key, vid)
            if split: n.keys.insert(i, split[0]); n.kids.insert(i + 1, split[1])
        if len(n.keys) < self.order: return None
        mid = len(n.keys) // 2
        right = Node(n.leaf)
        if n.leaf:      # copy the separator up
            right.keys, right.kids = n.keys[mid:], n.kids[mid:]
            n.keys, n.kids = n.keys[:mid], n.kids[:mid]
            right.next, n.next = n.next, right
            return right.keys[0], right
        sep = n.keys[mid]   # move the separator up
        right.keys, right.kids = n.keys[mid + 1:], n.kids[mid + 1:]
        n.keys, n.kids = n.keys[:mid], n.kids[:mid + 1]
        return sep, right
    def range(self, lo=None, hi=None):
        if lo is None:
            n = self.root
            while not n.leaf: n = n.kids[0]
        else: n = self._leaf(lo)
        while n:
            for k, v in zip(n.keys, n.kids):
                if lo is not None and k < lo: continue
                if hi is not None and k > hi: return
                yield from v
            n = n.next
    def search(self, key): return list(self.range(key, key))
    def size_bytes(self):
        return len(json.dumps([[k] for k in self._keys()])) + 8 * sum(1 for _ in self.range())
    def _keys(self):
        n = self.root
        while not n.leaf: n = n.kids[0]
        while n:
            yield from n.keys
            n = n.next

class LSMTree:
    """Writes go to an in-memory memtable; full memtables become sorted files."""
    kind, BLOCK = "lsm", 64
    def __init__(self, path, limit=2000, max_runs=4):
        self.path, self.limit, self.max_runs = path, limit, max_runs
        os.makedirs(path, exist_ok=True)
        for f in os.listdir(path): os.remove(os.path.join(path, f))
        self.mem, self.count, self.runs, self.seq = {}, 0, [], 0
    def insert(self, key, vid):
        self.mem.setdefault(key, []).append(vid); self.count += 1
        if self.count >= self.limit: self.flush()
    def _write(self, pairs):
        self.seq += 1
        file = os.path.join(self.path, f"run{self.seq}.sst")
        keys, offsets = [], []                    # sparse index: every BLOCK-th key
        with open(file, "wb") as f:
            for i, (k, v) in enumerate(pairs):
                if i % self.BLOCK == 0: keys.append(k); offsets.append(f.tell())
                f.write((json.dumps([k, v]) + "\n").encode())
        return file, keys, offsets
    def flush(self):
        if not self.mem: return
        self.runs.append(self._write(sorted((k, v) for k, vs in self.mem.items() for v in vs)))
        self.mem, self.count = {}, 0
        if len(self.runs) > self.max_runs: self.compact()
    def compact(self):
        pairs = []
        for file, _, _ in self.runs:
            with open(file) as f: pairs += [tuple(json.loads(line)) for line in f]
            os.remove(file)
        self.runs = [self._write(sorted(pairs))]
    def range(self, lo=None, hi=None):
        ok = lambda k: (lo is None or k >= lo) and (hi is None or k <= hi)
        for k, vs in list(self.mem.items()):
            if ok(k): yield from vs
        for file, keys, offsets in self.runs:
            i = 0 if lo is None else max(bisect.bisect_left(keys, lo) - 1, 0)
            with open(file, "rb") as f:
                f.seek(offsets[i])
                for line in f:
                    k, v = json.loads(line)
                    if hi is not None and k > hi: break
                    if ok(k): yield v
    def search(self, key): return list(self.range(key, key))
    def size_bytes(self): return sum(os.path.getsize(r[0]) for r in self.runs)

def choose_index(write_ratio, range_ratio):
    """Documented rule: range-heavy -> B+ Tree; else write-heavy -> LSM; else B+ Tree."""
    if range_ratio >= 0.3: return "btree"
    return "lsm" if write_ratio > 0.5 else "btree"
