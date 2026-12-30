"""M1/M2: pages, storage backends (file / object), encryption hook, buffer pool."""
import json, os, hashlib
from collections import OrderedDict

PAGE_SIZE = 8192

class NoEncryption:
    def encrypt(self, b): return b
    def decrypt(self, b): return b

class XorHook:
    """Demo of the encryption extension point. NOT secure; plug AES in here."""
    def __init__(self, key=b"demo-key"): self.key = key
    def encrypt(self, b): return bytes(x ^ self.key[i % len(self.key)] for i, x in enumerate(b))
    decrypt = encrypt

class FileBackend:
    """One file per segment; page n lives at offset n * PAGE_SIZE."""
    def __init__(self, root, crypto=None):
        self.root, self.crypto = root, crypto or NoEncryption()
        os.makedirs(root, exist_ok=True)
    def read(self, seg, no):
        path = os.path.join(self.root, seg)
        if not os.path.exists(path): return None
        with open(path, "rb") as f:
            f.seek(no * PAGE_SIZE); raw = f.read(PAGE_SIZE)
        n = int.from_bytes(raw[:4], "big")
        return self.crypto.decrypt(raw[4:4 + n]) if n else None
    def write(self, seg, no, data):
        enc = self.crypto.encrypt(data)
        if len(enc) + 4 > PAGE_SIZE: raise ValueError("page overflow: record too large")
        path = os.path.join(self.root, seg)
        with open(path, "r+b" if os.path.exists(path) else "w+b") as f:
            f.seek(no * PAGE_SIZE)
            f.write((len(enc).to_bytes(4, "big") + enc).ljust(PAGE_SIZE, b"\0"))
    def pages(self, seg):
        path = os.path.join(self.root, seg)
        return (os.path.getsize(path) // PAGE_SIZE) if os.path.exists(path) else 0

class ObjectStore:
    """Flat key -> bytes store (local stand-in for S3). Writes are atomic."""
    def __init__(self, root, crypto=None):
        self.root, self.crypto = root, crypto or NoEncryption()
        os.makedirs(root, exist_ok=True)
    def put(self, data, key=None):
        key = key or hashlib.sha256(data).hexdigest()
        tmp = os.path.join(self.root, key + ".tmp")
        with open(tmp, "wb") as f: f.write(self.crypto.encrypt(data))
        os.replace(tmp, os.path.join(self.root, key))
        return key
    def get(self, key):
        path = os.path.join(self.root, key)
        if not os.path.exists(path): return None
        with open(path, "rb") as f: return self.crypto.decrypt(f.read())

class ObjectBackend:
    """Same interface as FileBackend, but each page is one object."""
    def __init__(self, root, crypto=None):
        self.store = ObjectStore(root, crypto)
    def read(self, seg, no): return self.store.get(f"{seg}.{no}")
    def write(self, seg, no, data):
        if len(data) + 4 > PAGE_SIZE: raise ValueError("page overflow: record too large")
        self.store.put(data, f"{seg}.{no}")
    def pages(self, seg):
        nums = [int(k.rsplit(".", 1)[1]) for k in os.listdir(self.store.root)
                if k.rsplit(".", 1)[0] == seg and not k.endswith(".tmp")]
        return max(nums) + 1 if nums else 0

class BufferPool:
    """Caches decoded pages. Policies: lru, fifo, clock."""
    def __init__(self, backend, capacity=64, policy="lru", before_write=lambda lsn: None):
        assert policy in ("lru", "fifo", "clock")
        self.backend, self.capacity, self.policy = backend, capacity, policy
        self.before_write = before_write          # WAL rule hook
        self.frames = OrderedDict()               # (seg,no) -> page
        self.dirty, self.ref = set(), {}
        self.hits = self.misses = self.reads = self.writes = 0

    def get(self, seg, no):
        key = (seg, no)
        if key in self.frames:
            self.hits += 1
            if self.policy == "lru": self.frames.move_to_end(key)
            self.ref[key] = True
            return self.frames[key]
        self.misses += 1
        raw = self.backend.read(seg, no); self.reads += 1
        page = json.loads(raw) if raw else {"lsn": 0, "slots": {}}
        while len(self.frames) >= self.capacity: self._evict()
        self.frames[key] = page; self.ref[key] = False
        return page

    def mark_dirty(self, seg, no): self.dirty.add((seg, no))

    def _evict(self):
        if self.policy == "clock":                # second chance
            while True:
                key = next(iter(self.frames))
                if not self.ref[key]: break
                self.ref[key] = False; self.frames.move_to_end(key)
        else:                                     # front = oldest used (lru) / loaded (fifo)
            key = next(iter(self.frames))
        self._flush(key)
        del self.frames[key]; del self.ref[key]

    def _flush(self, key):
        if key in self.dirty:
            page = self.frames[key]
            self.before_write(page["lsn"])        # log must be durable first
            self.backend.write(*key, json.dumps(page, separators=(",", ":")).encode())
            self.writes += 1; self.dirty.discard(key)

    def flush_all(self):
        for key in list(self.dirty): self._flush(key)

    def stats(self):
        total = self.hits + self.misses
        return dict(hits=self.hits, misses=self.misses, reads=self.reads, writes=self.writes,
                    hit_ratio=round(self.hits / total, 3) if total else 0)
