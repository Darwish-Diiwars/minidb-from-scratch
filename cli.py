"""Interactive shell:  python cli.py [data_dir]"""
import sys, datagen
from minidb.engine import Database
from minidb.query import Engine

db = Database(sys.argv[1] if len(sys.argv) > 1 else "shopdata")
if not db.tables: datagen.load(db, datagen.RETAIL, datagen.retail())
e, tx = Engine(db), None
print("SQL, explain <select>, begin [isolation], commit, rollback, tables, exit")
while True:
    try: line = input("db> ").strip().rstrip(";")
    except EOFError: break
    word = line.lower()
    try:
        if word == "exit": break
        elif word == "tables":
            for t in db.tables.values(): print(t.name, t.layout, t.cols)
        elif word.startswith("begin"):
            if tx: print("already in a transaction")
            else: tx = db.begin(word[5:].strip() or "repeatable read")
        elif word in ("commit", "rollback"):
            if tx: (db.commit if word == "commit" else db.abort)(tx); tx = None
        elif line:
            out = e.execute(line, tx=tx)
            if isinstance(out, list):
                for row in out[:20]: print(row)
                print(f"({len(out)} rows)")
            else: print(out)
    except Exception as ex:
        print("error:", ex)
        if tx and tx.done: tx = None
db.close()
