import asyncio
import os
from time import time
from flask import Flask
from pymongo import AsyncMongoClient
from plyvel import DB as LevelDB
from gc import collect
from concurrent.futures import ThreadPoolExecutor
import shutil

app = Flask(__name__)
DB_URL = os.environ.get("DATABASE_URL", "")
executor = ThreadPoolExecutor(max_workers=2)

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

def write_batch_sync(ldb, pairs):
    with ldb.write_batch() as wb:
        for k, v in pairs:
            wb.put(k.encode(), v.encode())

async def do_full():
    conn = AsyncMongoClient(DB_URL)
    db = conn.bypass
    t0 = time()
    await db.command("ping")
    out = [f"Ping: {(time()-t0)*1000:.0f}ms"]
    total = await db.links.estimated_document_count()
    out.append(f"Total: {total}")

    shutil.rmtree("/tmp/test_ldb", ignore_errors=True)
    ldb = LevelDB("/tmp/test_ldb", create_if_missing=True, write_buffer_size=64*1024*1024, block_size=64*1024)

    loop = asyncio.get_event_loop()
    t0 = time()
    batch = []
    count = 0
    docs = 0
    write_task = None

    async for document in db.links.find({}):
        document.pop("_id", None)
        docs += 1
        for k, v in document.items():
            if not k or not v: continue
            if not isinstance(k, str) or not isinstance(v, str): continue
            if "filepress" not in k and "400" not in v:
                batch.append((k, v))
                count += 1
                if len(batch) >= 50000:
                    if write_task:
                        await write_task
                    write_task = loop.run_in_executor(executor, write_batch_sync, ldb, batch)
                    batch = []

    if write_task:
        await write_task
    if batch:
        await loop.run_in_executor(executor, write_batch_sync, ldb, batch)

    elapsed = time() - t0
    import resource
    ram_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    out.append(f"Full: {docs} docs -> {count} links in {elapsed:.1f}s ({docs/elapsed:.0f}/s)")
    out.append(f"Peak RAM: {ram_mb:.1f} MB")

    ldb.close()
    collect()
    shutil.rmtree("/tmp/test_ldb", ignore_errors=True)
    await conn.close()
    return "\n".join(out)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
