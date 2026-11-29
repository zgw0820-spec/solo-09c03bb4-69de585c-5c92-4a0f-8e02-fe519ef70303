"""缩容限流控制器。

位于 HPA 建议方（网页 / API 客户端）与 Kubernetes API（本地替身）之间：
- 任意连续 WINDOW_SECONDS 秒内，缩容生效的副本数不超过 SCALEDOWN_LIMIT（N 可配置）；
- 扩容不受限；额度不足时只缩到允许的位置；
- 每笔缩减按“变动生效时间”记账，满 WINDOW_SECONDS 秒即归还额度；
- 替身丢应答时回读确认实际状态；同号重试只返回首次结果；
- 全部状态落 SQLite，控制器重启后仍按生效时间扣额。
"""
import asyncio
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

STANDIN_URL = os.environ.get("STANDIN_URL", "http://localhost:8001").rstrip("/")
NAMESPACE = os.environ.get("NAMESPACE", "default")
DEPLOYMENT = os.environ.get("DEPLOYMENT_NAME", "demo-app")
SCALEDOWN_LIMIT = int(os.environ.get("SCALEDOWN_LIMIT", "2"))
WINDOW_SECONDS = float(os.environ.get("SCALEDOWN_WINDOW_SECONDS", "60"))
DB_PATH = os.environ.get("CONTROLLER_DB", "./controller.db")
STANDIN_TIMEOUT = float(os.environ.get("STANDIN_TIMEOUT_SECONDS", "2.0"))
ENABLE_TEST_RESET = os.environ.get("ENABLE_TEST_RESET", "0") == "1"
STATIC_DIR = Path(__file__).parent / "static"

DEPLOYMENT_URL = f"{STANDIN_URL}/apis/apps/v1/namespaces/{NAMESPACE}/deployments/{DEPLOYMENT}"


class Store:
    """SQLite 持久化：请求幂等表 + 缩减台账（按生效时间记账）。"""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock, self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS requests (
                    request_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,               -- pending | done
                    requested_replicas INTEGER NOT NULL,
                    baseline_replicas INTEGER,          -- 写入前观测到的期望副本数
                    target_replicas INTEGER,            -- 限流钳制后尝试写入的值
                    applied_replicas INTEGER,           -- 确认生效的值
                    quota_consumed INTEGER NOT NULL DEFAULT 0,
                    effective_at REAL,                  -- 变动生效时间
                    note TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reductions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL UNIQUE,
                    amount INTEGER NOT NULL,
                    effective_at REAL NOT NULL
                );
                """
            )

    # ---- 请求幂等表 ----
    def get_request(self, request_id: str):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            return dict(row) if row else None

    def insert_pending(self, request_id, requested, baseline, target, now):
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO requests(request_id, status, requested_replicas,"
                " baseline_replicas, target_replicas, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (request_id, "pending", requested, baseline, target, now, now),
            )

    def insert_done(self, request_id, requested, baseline, applied, quota,
                    effective_at, note, now):
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO requests(request_id, status, requested_replicas,"
                " baseline_replicas, target_replicas, applied_replicas,"
                " quota_consumed, effective_at, note, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (request_id, "done", requested, baseline, applied, applied,
                 quota, effective_at, note, now, now),
            )
        return self.get_request(request_id)

    def finalize_done(self, request_id, applied, quota, effective_at, note, now):
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE requests SET status='done', applied_replicas=?,"
                " quota_consumed=?, effective_at=?, note=?, updated_at=?"
                " WHERE request_id=?",
                (applied, quota, effective_at, note, now, request_id),
            )
        return self.get_request(request_id)

    def delete_request(self, request_id):
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM requests WHERE request_id=?", (request_id,))

    def list_pending(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM requests WHERE status='pending' ORDER BY created_at"
            ).fetchall()
            return [dict(r) for r in rows]

    def recent_requests(self, limit=20):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM requests ORDER BY updated_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    # ---- 缩减台账 ----
    def add_reduction(self, request_id, amount, effective_at):
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR IGNORE INTO reductions(request_id, amount, effective_at)"
                " VALUES (?,?,?)",
                (request_id, amount, effective_at),
            )

    def quota_used(self, now):
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(amount),0) AS used FROM reductions"
                " WHERE effective_at > ?",
                (now - WINDOW_SECONDS,),
            ).fetchone()
            return int(row["used"])

    def active_reductions(self, now):
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, amount, effective_at FROM reductions"
                " WHERE effective_at > ? ORDER BY effective_at",
                (now - WINDOW_SECONDS,),
            ).fetchall()
            return [dict(r) for r in rows]

    def reset_all(self):
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM requests")
            self._conn.execute("DELETE FROM reductions")


store = Store(DB_PATH)
state_lock = asyncio.Lock()  # 串行化“查额度-写入-记账”，并发请求共用同一份额度


class StandinUnavailable(Exception):
    pass


async def standin_get_replicas() -> int:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.get(DEPLOYMENT_URL)
            resp.raise_for_status()
            return int(resp.json()["spec"]["replicas"])
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        raise StandinUnavailable(f"无法从替身读取 Deployment: {exc}") from exc


async def standin_put_replicas(replicas: int) -> None:
    """写入期望副本数。应答丢失时抛 httpx 异常，由调用方回读确认。"""
    async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
        resp = await client.put(DEPLOYMENT_URL, json={"spec": {"replicas": replicas}})
        resp.raise_for_status()


def result_payload(row, replay: bool) -> dict:
    used = store.quota_used(time.time())
    return {
        "request_id": row["request_id"],
        "deployment": DEPLOYMENT,
        "namespace": NAMESPACE,
        "requested_replicas": row["requested_replicas"],
        "baseline_replicas": row["baseline_replicas"],
        "applied_replicas": row["applied_replicas"],
        "quota_consumed": row["quota_consumed"],
        "quota": {
            "limit": SCALEDOWN_LIMIT,
            "used": used,
            "available": SCALEDOWN_LIMIT - used,
        },
        "effective_at": row["effective_at"],
        "note": row["note"],
        "idempotent_replay": replay,
    }


async def execute_fresh(request_id: str, replicas: int) -> dict:
    current = await standin_get_replicas()
    now = time.time()
    target = replicas
    notes = []
    if replicas < current:
        available = SCALEDOWN_LIMIT - store.quota_used(now)
        allowed = max(0, min(current - replicas, available))
        target = current - allowed
        if allowed < current - replicas:
            notes.append("quota_limited")
    if target == current:
        note = "no_change" if replicas == current else ",".join(notes + ["no_change"])
        row = store.insert_done(request_id, replicas, current, current, 0, None, note, now)
        return result_payload(row, replay=False)

    started = time.time()  # 变动生效时间：写入发出的时刻
    store.insert_pending(request_id, replicas, current, target, started)
    try:
        await standin_put_replicas(target)
        actual, outcome = target, "applied"
    except httpx.HTTPError:
        # 应答丢失：写入可能已生效也可能没生效，回读确认真实状态。
        actual = await standin_get_replicas()  # 若替身仍不可达 -> 503，pending 保留待重试
        if actual == target:
            outcome = "confirmed_after_dropped_response"
        elif actual == current:
            outcome = "write_not_applied"
        else:
            outcome = "external_change"
    if actual == current:
        # 写入未生效：删掉 pending，同号重试会重新执行。
        store.delete_request(request_id)
        raise StandinUnavailable("写入未生效，请用同一请求号重试")
    reduction = max(0, current - actual)
    if reduction:
        store.add_reduction(request_id, reduction, started)
    row = store.finalize_done(
        request_id, actual, reduction, started, ",".join(notes + [outcome]), time.time()
    )
    return result_payload(row, replay=False)


async def reconcile_pending(row):
    """收尾遗留的 pending 请求。返回 done 行；若当初写入根本没生效，
    删除记录并返回 None（调用方可按新请求重新执行）。"""
    actual = await standin_get_replicas()
    if actual == row["baseline_replicas"] and actual != row["target_replicas"]:
        store.delete_request(row["request_id"])
        return None
    reduction = max(0, row["baseline_replicas"] - actual)
    if reduction:
        # 按变动的生效时间（当初写入时刻）补记账，而不是按现在。
        store.add_reduction(row["request_id"], reduction, row["created_at"])
    return store.finalize_done(
        row["request_id"], actual, reduction, row["created_at"],
        "reconciled_pending_write", time.time(),
    )


async def handle_recommendation(request_id: str, replicas: int) -> dict:
    row = store.get_request(request_id)
    if row and row["status"] == "done":
        return result_payload(row, replay=True)  # 同号重试只取原结果
    if row and row["status"] == "pending":
        done = await reconcile_pending(row)
        if done is not None:
            return result_payload(done, replay=False)
        # 当初的写入未生效，按新请求继续执行
    return await execute_fresh(request_id, replicas)


@asynccontextmanager
async def lifespan(_app):
    # 重启后收尾崩溃前留下的 pending 请求，按生效时间补扣额度。
    async with state_lock:
        for row in store.list_pending():
            try:
                await reconcile_pending(row)
            except StandinUnavailable:
                pass  # 替身暂未就绪，留待客户端同号重试时再收尾
    yield


app = FastAPI(title="scaledown-controller", lifespan=lifespan)


class RecommendationIn(BaseModel):
    request_id: str = Field(min_length=1, max_length=128)
    replicas: int = Field(ge=0, le=100)


@app.post("/api/recommendations")
async def post_recommendation(body: RecommendationIn):
    async with state_lock:
        try:
            return await handle_recommendation(body.request_id, body.replicas)
        except StandinUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.get("/api/status")
async def get_status():
    now = time.time()
    used = store.quota_used(now)
    try:
        desired = await standin_get_replicas()
        reachable = True
    except StandinUnavailable:
        desired = None
        reachable = False
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            chaos = (await client.get(f"{STANDIN_URL}/chaos")).json().get("mode")
    except httpx.HTTPError:
        chaos = None
    return {
        "deployment": DEPLOYMENT,
        "namespace": NAMESPACE,
        "desired_replicas": desired,
        "standin_reachable": reachable,
        "standin_chaos_mode": chaos,
        "quota": {
            "limit": SCALEDOWN_LIMIT,
            "window_seconds": WINDOW_SECONDS,
            "used": used,
            "available": SCALEDOWN_LIMIT - used,
        },
        "active_reductions": [
            {
                "request_id": r["request_id"],
                "amount": r["amount"],
                "effective_at": r["effective_at"],
                "return_in_seconds": max(0.0, r["effective_at"] + WINDOW_SECONDS - now),
            }
            for r in store.active_reductions(now)
        ],
        "pending_requests": len(store.list_pending()),
        "now": now,
    }


@app.get("/api/requests")
async def get_requests():
    return {"requests": store.recent_requests(20)}


class ChaosIn(BaseModel):
    mode: str = Field(pattern="^(normal|drop_after_write|drop_before_write)$")


@app.post("/api/chaos")
async def set_chaos(body: ChaosIn):
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.post(f"{STANDIN_URL}/chaos", json={"mode": body.mode})
            resp.raise_for_status()
            return resp.json()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=503, detail=f"替身不可达: {exc}") from exc


@app.post("/api/test-reset")
async def test_reset():
    if not ENABLE_TEST_RESET:
        raise HTTPException(status_code=404, detail="not enabled")
    async with state_lock:
        store.reset_all()
    return {"ok": True}


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")
