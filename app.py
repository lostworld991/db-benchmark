import asyncio
import os
from time import time
from flask import Flask
from pymongo import AsyncMongoClient
from plyvel import DB as LevelDB
from gc import collect
import shutil

app = Flask(__name__)
DB_URL = os.environ.get("DATABASE_URL", "")

@app.route("/")
def index():
    return "<h2>DB Benchmark</h2><a href='/ping'>Ping</a> | <a href='/quick'>Quick 50k</a> | <a href='/full'>Full Load</a>"

@app.route("/ping")
def ping():
    return f"<pre>{asyncio.run(do_ping())}</pre>"

@app.route("/quick")
def quick():
    return f"<pre>{asyncio.run(do_quick())}</pre>"

@app.route("/full")
def full():
    return f"<pre>{asyncio.run(do_full())}</pre>"

async def do_ping():
    conn = AsyncMongoClient(DB_URL)
    t0 = time()
    await conn.bypass.command("ping")
    ping_ms = (time() - t0) * 1000
    total = await conn.bypass.links.estimated_document_count()
    users = await conn.bypass.users.estimated_document_count()
    await conn.close()
    return f"MongoDB ping: {ping_ms:.0f}ms\nLinks: {total}\nUsers: {users}"

async def do_quick():
    conn = AsyncMongoClient(DB_URL)
    db = conn.bypass
    t0 = time()
    await db.command("ping")
    out = [f"Ping: {(time()-t0)*1000:.0f}ms"]
    total = await db.links.estimated_document_count()
    out.append(f"Total: {total}")
    t0 = time()
    c = 0
    async for _ in db.links.find({}).limit(50000):
        c += 1
    e = time() - t0
    out.append(f"50k docs: {e:.1f}s = {c/e:.0f}/s")
    out.append(f"822k estimate: {total/(c/e):.0f}s")
    await conn.close()
    return "\n".join(out)

async def do_full():
    conn = AsyncMongoClient(DB_URL)
    db = conn.bypass
    t0 = time()
    await db.command("ping")
    out = [f"Ping: {(time()-t0)*1000:.0f}ms"]
    total = await db.links.estimated_document_count()
    out.append(f"Total: {total}")
    
    shutil.rmtree("/tmp/test_ldb", ignore_errors=True)
    ldb = LevelDB("/tmp/test_ldb", create_if_missing=True)
    t0 = time()
    batch = []
    count = 0
    docs = 0
    async for document in db.links.find({}):
        document.pop("_id", None)
        docs += 1
        for k, v in document.items():
            if not k or not v: continue
            if not isinstance(k, str) or not isinstance(v, str): continue
            if "filepress" not in k and "400" not in v:
                batch.append((k, v))
                count += 1
                if len(batch) >= 10000:
                    with ldb.write_batch() as wb:
                        for bk, bv in batch:
                            wb.put(bk.encode(), bv.encode())
                    batch.clear()
    if batch:
        with ldb.write_batch() as wb:
            for bk, bv in batch:
                wb.put(bk.encode(), bv.encode())
    elapsed = time() - t0
    out.append(f"Full: {docs} docs → {count} links in {elapsed:.1f}s ({docs/elapsed:.0f}/s)")
    ldb.close()
    del batch
    collect()
    shutil.rmtree("/tmp/test_ldb", ignore_errors=True)
    await conn.close()
    return "\n".join(out)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
