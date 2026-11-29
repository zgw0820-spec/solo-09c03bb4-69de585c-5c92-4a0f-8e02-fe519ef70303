"""缩容限流控制器 + 滚动换镜像发布。

位于 HPA 建议方 / 值班员（网页）与 Kubernetes API（本地替身）之间：

缩容限流（原有能力）：
- 任意连续 WINDOW_SECONDS 秒内，缩容生效的副本数不超过 SCALEDOWN_LIMIT（N 可配置）；
- 扩容不受限；额度不足时只缩到允许的位置；
- 每笔缩减按“变动生效时间”记账，满 WINDOW_SECONDS 秒即归还额度；
- 替身丢应答时回读确认实际状态；同号重试只返回首次结果；
- 全部状态落 SQLite，控制器重启后仍按生效时间扣额。

滚动换镜像（本次新增）：
- 值班员在网页提交新镜像发起发布，一次只跑一轮（进行中的发布会拒绝新发布）；
- 替身里的 Pod 总数最多比当前期望数多一个（maxSurge=1）；
- 每换掉一个旧版 Pod，须先有一个新版 Pod 就绪（maxUnavailable=0）；
- 值班员给启动中的新版 Pod 上报探针结果；探针失败时保留待替换的旧 Pod，
  之后可以补报探针结果；已移除的 Pod 迟报就绪不推进发布（替身返回 404）；
- 等探针期间 HPA 建议仍按原规则处理；发布按替身实际保存的期望数推进；
- Pod 数与期望数一致且全是就绪的新版才算完成，完成后切换当前镜像；
- 期望数为零时，清空 Pod 后直接切换镜像；
- 发布记录落 SQLite，控制器重启后由调和循环继续推进。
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
RECONCILE_INTERVAL = float(os.environ.get("RECONCILE_INTERVAL_SECONDS", "0.5"))
ENABLE_TEST_RESET = os.environ.get("ENABLE_TEST_RESET", "0") == "1"
STATIC_DIR = Path(__file__).parent / "static"

DEPLOYMENT_URL = f"{STANDIN_URL}/apis/apps/v1/namespaces/{NAMESPACE}/deployments/{DEPLOYMENT}"


class Store:
    """SQLite 持久化：请求幂等表 + 缩减台账（按生效时间记账）+ 发布记录。"""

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
                CREATE TABLE IF NOT EXISTS rollouts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    image TEXT NOT NULL,                -- 要发布的新镜像
                    status TEXT NOT NULL DEFAULT 'active',  -- active | done
                    note TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    finished_at REAL
                );
                -- 一次只跑一轮发布：最多一条 active 记录
                CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_rollout
                    ON rollouts(status) WHERE status='active';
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

    # ---- 发布记录 ----
    def create_rollout(self, image, now):
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO rollouts(image, status, created_at, updated_at)"
                " VALUES (?,?,?,?)",
                (image, "active", now, now),
            )
            rollout_id = cur.lastrowid
        return self.get_rollout(rollout_id)

    def get_rollout(self, rollout_id):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM rollouts WHERE id=?", (rollout_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_active_rollout(self):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM rollouts WHERE status='active'"
                " ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return dict(row) if row else None

    def finish_rollout(self, rollout_id, note, now):
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE rollouts SET status='done', note=?, finished_at=?,"
                " updated_at=? WHERE id=?",
                (note, now, now, rollout_id),
            )

    def recent_rollouts(self, limit=10):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM rollouts ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def reset_all(self):
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM requests")
            self._conn.execute("DELETE FROM reductions")
            self._conn.execute("DELETE FROM rollouts")


store = Store(DB_PATH)
state_lock = asyncio.Lock()  # 串行化“查额度-写入-记账”与发布调和，并发请求共用同一份状态


class StandinUnavailable(Exception):
    pass


class PodGone(Exception):
    """Pod 已移除：迟报的探针结果不推进发布。"""


async def standin_get_deployment() -> dict:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.get(DEPLOYMENT_URL)
            resp.raise_for_status()
            data = resp.json()
            return {
                "replicas": int(data["spec"]["replicas"]),
                "image": data["spec"].get("image", ""),
                "pods": data.get("pods", []),
            }
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        raise StandinUnavailable(f"无法从替身读取 Deployment: {exc}") from exc


async def standin_get_replicas() -> int:
    return (await standin_get_deployment())["replicas"]


async def standin_put_replicas(replicas: int) -> None:
    """写入期望副本数。应答丢失时抛 httpx 异常，由调用方回读确认。"""
    async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
        resp = await client.put(DEPLOYMENT_URL, json={"spec": {"replicas": replicas}})
        resp.raise_for_status()


async def standin_set_image(image: str) -> None:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.post(f"{DEPLOYMENT_URL}/image", json={"image": image})
            resp.raise_for_status()
    except httpx.HTTPError as exc:
        raise StandinUnavailable(f"无法切换镜像: {exc}") from exc


async def standin_create_pod(image: str, state: str) -> dict:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.post(f"{DEPLOYMENT_URL}/pods",
                                     json={"image": image, "state": state})
            resp.raise_for_status()
            return resp.json()
    except httpx.HTTPError as exc:
        raise StandinUnavailable(f"无法创建 Pod: {exc}") from exc


async def standin_delete_pod(pod_id: str) -> None:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.delete(f"{DEPLOYMENT_URL}/pods/{pod_id}")
            if resp.status_code == 404:
                return  # 已不存在，删除视为幂等成功
            resp.raise_for_status()
    except httpx.HTTPError as exc:
        raise StandinUnavailable(f"无法删除 Pod: {exc}") from exc


async def standin_probe_pod(pod_id: str, result: str) -> dict:
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            resp = await client.post(f"{DEPLOYMENT_URL}/pods/{pod_id}/probe",
                                     json={"result": result})
            if resp.status_code == 404:
                raise PodGone(pod_id)
            resp.raise_for_status()
            return resp.json()
    except httpx.HTTPError as exc:
        raise StandinUnavailable(f"无法上报探针: {exc}") from exc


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


# ================= 滚动换镜像 =================

def _split_pods(pods, target_image):
    old = [p for p in pods if p["image"] != target_image]
    new_ready = [p for p in pods
                 if p["image"] == target_image and p["state"] == "ready"]
    new_starting = [p for p in pods
                    if p["image"] == target_image and p["state"] == "starting"]
    new_failed = [p for p in pods
                  if p["image"] == target_image and p["state"] == "failed"]
    return old, new_ready, new_starting, new_failed


def _first(*groups):
    for group in groups:
        if group:
            return group[0]
    return None


async def rollout_pass(rollout) -> str:
    """按替身实际保存的期望数执行一步发布动作。

    返回 "acted"（做了动作，可继续）/ "waiting"（等探针或补报）/ "done"（完成）。
    不变量：任何动作执行后 Pod 总数不超过 期望数 + 1。
    """
    dep = await standin_get_deployment()
    desired = dep["replicas"]
    pods = dep["pods"]
    total = len(pods)
    target = rollout["image"]
    old, new_ready, new_starting, new_failed = _split_pods(pods, target)

    # 期望数为零：清空 Pod 后直接切换镜像。
    if desired == 0:
        if total:
            for pod in pods:
                await standin_delete_pod(pod["id"])
            return "acted"
        await standin_set_image(target)
        store.finish_rollout(rollout["id"], "completed_zero_replicas", time.time())
        return "done"

    # 完成：Pod 数与期望数一致，且全是就绪的新版。
    if total == desired and not old and not new_starting and not new_failed:
        await standin_set_image(target)
        store.finish_rollout(rollout["id"], "completed", time.time())
        return "done"

    # 总数超过 期望+1（例如等探针期间 HPA 缩容）：先裁失败/启动中的新版，
    # 再裁旧版，最后才动就绪新版。
    if total > desired + 1:
        victim = _first(new_failed, new_starting, old, new_ready)
        await standin_delete_pod(victim["id"])
        return "acted"

    # 换掉一个旧版：须有一个新版 Pod 就绪，且没有未就绪的新版占着位置
    # （启动中/失败的新版只是占位，不能作为换旧版的依据；否则一个就绪
    #   新版会被重复拿去换掉多个旧版）。
    if (total > desired and old and new_ready
            and not new_starting and not new_failed):
        await standin_delete_pod(old[0]["id"])
        return "acted"

    # 全是新版但多出一个：裁掉多余的（失败/启动中优先）。
    if total > desired and not old:
        victim = _first(new_failed, new_starting, new_ready)
        await standin_delete_pod(victim["id"])
        return "acted"

    # 全是旧版且比期望多（HPA 缩容）：按缩容裁掉多余旧版。
    if total > desired and not (new_ready or new_starting or new_failed):
        await standin_delete_pod(old[0]["id"])
        return "acted"

    # 还有“期望+1”内的空位且新版还不够：启动一个新版 Pod 等探针。
    new_total = len(new_ready) + len(new_starting) + len(new_failed)
    if total < desired + 1 and new_total < desired:
        await standin_create_pod(target, "starting")
        return "acted"

    # 探针失败的新版会占着位置：保留待替换的旧 Pod，等值班员补报探针。
    return "waiting"


async def converge_pods(desired: int, pods: list, image: str) -> None:
    """无发布进行时：把 Pod 对齐到期望数（新版扩容直接就绪）。"""
    if len(pods) < desired:
        for _ in range(desired - len(pods)):
            await standin_create_pod(image, "ready")
    elif len(pods) > desired:
        # 先删未就绪的，再删最新创建的。
        victims = sorted(pods, key=lambda p: (p["state"] == "ready", -p["created_at"]))
        for pod in victims[: len(pods) - desired]:
            await standin_delete_pod(pod["id"])


async def reconcile_once() -> None:
    rollout = store.get_active_rollout()
    if rollout is not None:
        for _ in range(20):
            if await rollout_pass(rollout) != "acted":
                break
        return
    dep = await standin_get_deployment()
    await converge_pods(dep["replicas"], dep["pods"], dep["image"])


async def rollout_worker():
    """后台调和循环：推进发布、对齐 Pod；替身暂时不可达时下轮再试。"""
    while True:
        await asyncio.sleep(RECONCILE_INTERVAL)
        try:
            async with state_lock:
                await reconcile_once()
        except Exception as exc:  # noqa: BLE001 - 工作循环不能退出
            print(f"[rollout-worker] reconcile 失败，下轮重试: {exc}", flush=True)


def rollout_payload(row) -> dict:
    return {
        "id": row["id"],
        "image": row["image"],
        "status": row["status"],
        "note": row["note"],
        "created_at": row["created_at"],
        "finished_at": row["finished_at"],
    }


@asynccontextmanager
async def lifespan(_app):
    # 重启后收尾崩溃前留下的 pending 请求，按生效时间补扣额度。
    async with state_lock:
        for row in store.list_pending():
            try:
                await reconcile_pending(row)
            except StandinUnavailable:
                pass  # 替身暂未就绪，留待客户端同号重试时再收尾
    worker = asyncio.create_task(rollout_worker())
    try:
        yield
    finally:
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass


app = FastAPI(title="scaledown-controller", lifespan=lifespan)


class RecommendationIn(BaseModel):
    request_id: str = Field(min_length=1, max_length=128)
    replicas: int = Field(ge=0, le=100)


@app.post("/api/recommendations")
async def post_recommendation(body: RecommendationIn):
    async with state_lock:
        try:
            result = await handle_recommendation(body.request_id, body.replicas)
        except StandinUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        try:
            # 期望数可能变了：立刻推进发布/对齐 Pod（等探针期间 HPA 照常生效）。
            await reconcile_once()
        except StandinUnavailable:
            pass
        return result


@app.get("/api/status")
async def get_status():
    now = time.time()
    used = store.quota_used(now)
    try:
        dep = await standin_get_deployment()
        desired = dep["replicas"]
        image = dep["image"]
        pods = dep["pods"]
        reachable = True
    except StandinUnavailable:
        desired = None
        image = None
        pods = None
        reachable = False
    try:
        async with httpx.AsyncClient(timeout=STANDIN_TIMEOUT) as client:
            chaos = (await client.get(f"{STANDIN_URL}/chaos")).json().get("mode")
    except httpx.HTTPError:
        chaos = None
    active = store.get_active_rollout()
    latest = active or (store.recent_rollouts(1) or [None])[0]
    return {
        "deployment": DEPLOYMENT,
        "namespace": NAMESPACE,
        "desired_replicas": desired,
        "image": image,
        "pods": pods,
        "pod_total": len(pods) if pods is not None else None,
        "pod_cap": (desired + 1) if desired is not None else None,
        "rollout": rollout_payload(latest) if latest else None,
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


class RolloutIn(BaseModel):
    image: str = Field(min_length=1, max_length=256)


@app.post("/api/rollouts", status_code=201)
async def start_rollout(body: RolloutIn):
    async with state_lock:
        if store.get_active_rollout() is not None:
            raise HTTPException(status_code=409,
                                detail="已有进行中的发布，一次只跑一轮")
        try:
            await standin_get_deployment()  # 替身不可达则不创建发布
        except StandinUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        try:
            store.create_rollout(body.image.strip(), time.time())
        except sqlite3.IntegrityError as exc:  # 唯一索引兜底
            raise HTTPException(status_code=409,
                                detail="已有进行中的发布，一次只跑一轮") from exc
        try:
            await reconcile_once()
        except StandinUnavailable:
            pass  # 后台调和循环会继续推进
        latest = store.get_active_rollout() or store.recent_rollouts(1)[0]
        return {"rollout": rollout_payload(latest)}


@app.get("/api/rollouts")
async def list_rollouts():
    active = store.get_active_rollout()
    return {
        "active": rollout_payload(active) if active else None,
        "recent": [rollout_payload(r) for r in store.recent_rollouts(10)],
    }


class ProbeIn(BaseModel):
    pod_id: str = Field(min_length=1, max_length=64)
    result: str = Field(pattern="^(ready|failed)$")


@app.post("/api/rollout/probe")
async def report_probe(body: ProbeIn):
    async with state_lock:
        try:
            pod = await standin_probe_pod(body.pod_id, body.result)
        except PodGone as exc:
            raise HTTPException(
                status_code=404,
                detail="Pod 已移除，迟报的探针结果不推进发布") from exc
        except StandinUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        try:
            await reconcile_once()
        except StandinUnavailable:
            pass
        active = store.get_active_rollout()
        return {
            "pod": pod,
            "rollout": rollout_payload(active) if active else None,
        }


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
