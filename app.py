import os
import asyncio
import logging
from time import time
from contextlib import asynccontextmanager
from concurrent.futures import ThreadPoolExecutor

from aiohttp import web
from pymongo import AsyncMongoClient
from plyvel import DB as LevelDB
from gc import collect

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("db-api")

DB_URL = os.environ.get("DATABASE_URL", "")
API_KEY = os.environ.get("API_KEY", "bypass-db-key")
PORT = int(os.environ.get("PORT", 5000))

ldb = None
mongo_db = None
_executor = ThreadPoolExecutor(max_workers=4)
_loaded = False


def _ldb_get(key):
    val = ldb.get(key.encode())
    return val.decode() if val else None

def _ldb_put(key, value):
    ldb.put(key.encode(), value.encode())

def _ldb_batch_write(pairs):
    with ldb.write_batch() as wb:
        for k, v in pairs:
            wb.put(k.encode(), v.encode())


async def load_links():
    global _loaded
    if _loaded:
        return
    loop = asyncio.get_event_loop()
    total = await mongo_db.links.estimated_document_count()
    LOG.info(f"Loading {total} link docs → LevelDB")

    t0 = time()
    batch = []
    count = 0
    write_task = None
    last_log = t0

    async for doc in mongo_db.links.find({}):
        doc.pop('_id', None)
        for k, v in doc.items():
            if not k or not v:
                continue
            if not isinstance(k, str) or not isinstance(v, str):
                continue
            if "filepress" not in k and "400" not in v:
                batch.append((k, v))
                count += 1
                if len(batch) >= 50000:
                    if write_task:
                        await write_task
                    write_task = loop.run_in_executor(_executor, _ldb_batch_write, batch)
                    batch = []
        now = time()
        if now - last_log >= 5:
            elapsed = now - t0
            pct = (count * 100) // total if total else 0
            LOG.info(f"Links: {pct}% ({count}/{total}) {elapsed:.0f}s {count/elapsed:.0f}/s")
            last_log = now

    if write_task:
        await write_task
    if batch:
        await loop.run_in_executor(_executor, _ldb_batch_write, batch)

    elapsed = time() - t0
    LOG.info(f"Links loaded: {count} in {elapsed:.1f}s ({count/elapsed:.0f}/s)")
    _loaded = True
    collect()


def check_key(request):
    key = request.headers.get("X-API-Key") or request.query.get("key")
    return key == API_KEY


async def handle_index(request):
    return web.Response(text="DB API running")

async def handle_health(request):
    return web.json_response({"status": "ok", "loaded": _loaded})

async def handle_get(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    url = request.query.get("url")
    if not url:
        return web.json_response({"error": "url required"}, status=400)

    loop = asyncio.get_event_loop()
    value = await loop.run_in_executor(_executor, _ldb_get, url)
    if value:
        return web.json_response({"result": value, "s": "c"})

    try:
        doc = await mongo_db.links.find_one({url: {"$exists": True}}, {'_id': 0})
        if doc and url in doc:
            val = doc[url]
            if isinstance(val, str) and val:
                await loop.run_in_executor(_executor, _ldb_put, url, val)
                return web.json_response({"result": val, "s": "m"})
    except Exception:
        pass

    return web.json_response({"result": None, "s": "n"})

async def handle_set(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    url = data.get("url")
    result = data.get("result")
    if not url or not result:
        return web.json_response({"error": "url and result required"}, status=400)

    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_executor, _ldb_put, url, result)
    try:
        await mongo_db.links.insert_one({url: result})
    except Exception as e:
        LOG.error(f"MongoDB insert: {e}")

    return web.json_response({"ok": True})

async def handle_get_bulk(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    urls = data.get("urls", [])
    loop = asyncio.get_event_loop()
    results = {}
    for url in urls:
        val = await loop.run_in_executor(_executor, _ldb_get, url)
        if val:
            results[url] = val
    return web.json_response(results)

async def handle_users(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    _keep = {'is_sudo', 'is_auth', 'AUTH', 'SUDO', 'BLOCK', 'user-bot', 'thread_ids', 'track'}
    users = {}
    async for row in mongo_db.users.find({}, {k: 1 for k in _keep}):
        uid = row['_id']
        row.pop('_id', None)
        if row:
            users[str(uid)] = row
    return web.json_response(users)

async def handle_user_update(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    uid = data.get("user_id")
    udata = data.get("data")
    if uid is None or udata is None:
        return web.json_response({"error": "user_id and data required"}, status=400)
    await mongo_db.users.replace_one({'_id': uid}, udata, upsert=True)
    return web.json_response({"ok": True})

async def handle_link_update(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    url = data.get("url")
    result = data.get("result")
    if not url or not result:
        return web.json_response({"error": "url and result required"}, status=400)
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(_executor, _ldb_put, url, result)
    try:
        await mongo_db.links.insert_one({url: result})
    except Exception as e:
        LOG.error(f"MongoDB insert: {e}")
    return web.json_response({"ok": True})

async def handle_config_update(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    data = await request.json()
    bot_id = data.get("bot_id")
    config = data.get("config")
    await mongo_db.settings.config.update_one({'_id': bot_id}, {'$set': config}, upsert=True)
    return web.json_response({"ok": True})

async def handle_stats(request):
    if not check_key(request):
        return web.json_response({"error": "unauthorized"}, status=401)
    import resource
    links = await mongo_db.links.estimated_document_count()
    users = await mongo_db.users.estimated_document_count()
    ram = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    return web.json_response({"links": links, "users": users, "ram_mb": round(ram, 1), "loaded": _loaded})


async def on_startup(app):
    global ldb, mongo_db
    conn = AsyncMongoClient(DB_URL)
    mongo_db = conn.bypass
    ldb = LevelDB("links_leveldb", create_if_missing=True, write_buffer_size=64*1024*1024, block_size=64*1024)
    t0 = time()
    await mongo_db.command("ping")
    LOG.info(f"MongoDB ping: {(time()-t0)*1000:.0f}ms")
    asyncio.create_task(load_links())


app_web = web.Application()
app_web.on_startup.append(on_startup)
app_web.router.add_get("/", handle_index)
app_web.router.add_get("/health", handle_health)
app_web.router.add_get("/get", handle_get)
app_web.router.add_post("/set", handle_set)
app_web.router.add_post("/bulk", handle_get_bulk)
app_web.router.add_get("/users", handle_users)
app_web.router.add_post("/users/update", handle_user_update)
app_web.router.add_post("/links/update", handle_link_update)
app_web.router.add_post("/config/update", handle_config_update)
app_web.router.add_get("/stats", handle_stats)

if __name__ == "__main__":
    web.run_app(app_web, host="0.0.0.0", port=PORT)
