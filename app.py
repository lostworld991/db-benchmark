import asyncio
import os
from time import time
from flask import Flask
from pymongo import AsyncMongoClient
from plyvel import DB as LevelDB
from gc import collect

app = Flask(__name__)
DB_URL = os.environ.get("DATABASE_URL", "")

@app.route("/")
def index():
    return "<h2>DB Benchmark</h2><p>GET /bench to run MongoDB → LevelDB speed test</p>"

@app.route("/bench")
def bench():
    result = asyncio.run(run_benchmark())
    return f"<pre>{result}</pre>"

async def run_benchmark():
    out = []
    conn = AsyncMongoClient(DB_URL)
    db = conn.bypass

    # Ping
    t0 = time()
    await db.command("ping")
    out.append(f"MongoDB ping: {(time()-t0)*1000:.0f}ms")

    # Count
    total = await db.links.estimated_document_count()
    out.append(f"Total docs: {total}")

    # Read speed test — 50k docs
    t0 = time()
    count = 0
    async for _ in db.links.find({}).limit(50000):
        count += 1
    elapsed = time() - t0
    rate = count / elapsed
    out.append(f"Read 50k docs: {elapsed:.1f}s = {rate:.0f} docs/s")
    out.append(f"Full {total} estimate: {total/rate:.0f}s")

    # Full load into LevelDB
    ldb = LevelDB("/tmp/test_leveldb", create_if_missing=True)
    t0 = time()
    batch_data = []
    links = 0
    docs = 0
    async for document in db.links.find({}):
        document.pop("_id", None)
        docs += 1
        for k, v in document.items():
            if not k or not v:
                continue
            if not isinstance(k, str) or not isinstance(v, str):
                continue
            if "filepress" not in k and "400" not in v:
                batch_data.append((k, v))
                links += 1
                if len(batch_data) >= 10000:
                    with ldb.write_batch() as wb:
                        for bk, bv in batch_data:
                            wb.put(bk.encode(), bv.encode())
                    batch_data.clear()
    if batch_data:
        with ldb.write_batch() as wb:
            for bk, bv in batch_data:
                wb.put(bk.encode(), bv.encode())
    elapsed = time() - t0
    out.append(f"\nFull load: {docs} docs → {links} links in {elapsed:.1f}s ({docs/elapsed:.0f} docs/s)")
    
    ldb.close()
    del batch_data
    collect()

    # Cleanup
    import shutil
    shutil.rmtree("/tmp/test_leveldb", ignore_errors=True)

    await conn.close()
    return "\n".join(out)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
