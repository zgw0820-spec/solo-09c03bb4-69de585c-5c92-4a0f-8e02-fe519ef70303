"""本地 Kubernetes API 替身。

保存 Deployment 的期望副本数、当前镜像和 Pod 集合（持久化到 JSON 文件）：
- 写期望副本数时可模拟“丢应答”：写操作按混沌模式生效/不生效之后，
  响应被拖延到远超控制器客户端超时，从控制器视角看就是“应答丢了”；
- Pod 由控制器驱动创建/删除，探针结果把启动中的 Pod 标记为就绪/失败，
  失败后可补报；替身只如实存取，不含发布逻辑；
- 已删除的 Pod 再上报探针返回 404（迟报不就绪）。
"""
import asyncio
import json
import os
import tempfile
import threading
import time
import uuid

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("STANDIN_DB", "./standin.json")
INITIAL_REPLICAS = int(os.environ.get("INITIAL_REPLICAS", "5"))
INITIAL_IMAGE = os.environ.get("INITIAL_IMAGE", "demo-app:v1")
DROP_SLEEP_SECONDS = float(os.environ.get("DROP_SLEEP_SECONDS", "30"))
MAX_REPLICAS = 100
MAX_PODS = 200

# 混沌模式
MODE_NORMAL = "normal"                      # 写入生效，正常应答
MODE_DROP_AFTER_WRITE = "drop_after_write"  # 写入生效，但应答丢失
MODE_DROP_BEFORE_WRITE = "drop_before_write"  # 写入未生效，且应答丢失

app = FastAPI(title="k8s-standin")
_lock = threading.Lock()
_chaos_mode = MODE_NORMAL


def _load() -> dict:
    try:
        with open(DB_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"deployments": {}}


def _save(state: dict) -> None:
    directory = os.path.dirname(os.path.abspath(DB_PATH))
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".standin-", suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, DB_PATH)


def _key(ns: str, name: str) -> str:
    return f"{ns}/{name}"


def _ensure_dep(state: dict, ns: str, name: str) -> dict:
    """取出 Deployment 结构（旧格式只存副本数 int，这里就地升级）。"""
    deps = state["deployments"]
    k = _key(ns, name)
    dep = deps.get(k)
    changed = False
    if dep is None:
        dep = {"replicas": INITIAL_REPLICAS, "image": INITIAL_IMAGE, "pods": {}}
        changed = True
    elif isinstance(dep, int):
        dep = {"replicas": dep, "image": INITIAL_IMAGE, "pods": {}}
        changed = True
    else:
        dep = dict(dep)
        for key, default in (("replicas", INITIAL_REPLICAS),
                             ("image", INITIAL_IMAGE), ("pods", {})):
            if key not in dep:
                dep[key] = default
                changed = True
    deps[k] = dep
    if changed:
        _save(state)
    return dep


def _view(ns: str, name: str, dep: dict) -> dict:
    pods = sorted(dep["pods"].values(), key=lambda p: (p["created_at"], p["id"]))
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "namespace": ns},
        "spec": {"replicas": dep["replicas"], "image": dep["image"]},
        "pods": [dict(p) for p in pods],
    }


def get_deployment(ns: str, name: str) -> dict:
    with _lock:
        state = _load()
        return _view(ns, name, _ensure_dep(state, ns, name))


def set_replicas(ns: str, name: str, replicas: int) -> None:
    with _lock:
        state = _load()
        _ensure_dep(state, ns, name)["replicas"] = replicas
        _save(state)


def set_image(ns: str, name: str, image: str) -> None:
    with _lock:
        state = _load()
        _ensure_dep(state, ns, name)["image"] = image
        _save(state)


def create_pod(ns: str, name: str, image: str, pod_state: str) -> dict:
    with _lock:
        state = _load()
        dep = _ensure_dep(state, ns, name)
        if len(dep["pods"]) >= MAX_PODS:
            raise HTTPException(status_code=409, detail="Pod 数量超出替身上限")
        pod = {
            "id": "pod-" + uuid.uuid4().hex[:10],
            "image": image,
            "state": pod_state,          # ready | starting | failed
            "created_at": time.time(),
        }
        dep["pods"][pod["id"]] = pod
        _save(state)
        return dict(pod)


def delete_pod(ns: str, name: str, pod_id: str) -> bool:
    with _lock:
        state = _load()
        dep = _ensure_dep(state, ns, name)
        if pod_id not in dep["pods"]:
            return False
        del dep["pods"][pod_id]
        _save(state)
        return True


def probe_pod(ns: str, name: str, pod_id: str, result: str):
    """上报探针结果。Pod 已移除返回 None（迟报不就绪）。"""
    with _lock:
        state = _load()
        dep = _ensure_dep(state, ns, name)
        pod = dep["pods"].get(pod_id)
        if pod is None:
            return None
        if pod["state"] in ("starting", "failed"):
            pod["state"] = "ready" if result == "ready" else "failed"
            _save(state)
        return dict(pod)


def reset_deployment(ns: str, name: str, replicas: int, image: str) -> None:
    with _lock:
        state = _load()
        state["deployments"][_key(ns, name)] = {
            "replicas": replicas, "image": image, "pods": {},
        }
        _save(state)


class Spec(BaseModel):
    replicas: int = Field(ge=0, le=MAX_REPLICAS)


class DeploymentBody(BaseModel):
    spec: Spec


@app.get("/apis/apps/v1/namespaces/{ns}/deployments/{name}")
async def read_deployment(ns: str, name: str):
    return get_deployment(ns, name)


@app.put("/apis/apps/v1/namespaces/{ns}/deployments/{name}")
async def write_deployment(ns: str, name: str, body: DeploymentBody):
    mode = _chaos_mode
    if mode != MODE_DROP_BEFORE_WRITE:
        set_replicas(ns, name, body.spec.replicas)
    if mode != MODE_NORMAL:
        # “丢掉应答”：客户端早已超时放弃，这个响应永远到不了对端。
        await asyncio.sleep(DROP_SLEEP_SECONDS)
    return get_deployment(ns, name)


class ImageBody(BaseModel):
    image: str = Field(min_length=1, max_length=256)


@app.post("/apis/apps/v1/namespaces/{ns}/deployments/{name}/image")
async def switch_image(ns: str, name: str, body: ImageBody):
    """发布完成（或期望数为零清空 Pod）后切换当前镜像。"""
    set_image(ns, name, body.image)
    return get_deployment(ns, name)


class PodCreateBody(BaseModel):
    image: str = Field(min_length=1, max_length=256)
    state: str = Field(default="ready", pattern="^(ready|starting|failed)$")


@app.post("/apis/apps/v1/namespaces/{ns}/deployments/{name}/pods", status_code=201)
async def add_pod(ns: str, name: str, body: PodCreateBody):
    return create_pod(ns, name, body.image, body.state)


@app.delete("/apis/apps/v1/namespaces/{ns}/deployments/{name}/pods/{pod_id}")
async def remove_pod(ns: str, name: str, pod_id: str):
    if not delete_pod(ns, name, pod_id):
        raise HTTPException(status_code=404, detail="Pod 不存在或已移除")
    return {"deleted": pod_id}


class ProbeBody(BaseModel):
    result: str = Field(pattern="^(ready|failed)$")


@app.post("/apis/apps/v1/namespaces/{ns}/deployments/{name}/pods/{pod_id}/probe")
async def report_probe(ns: str, name: str, pod_id: str, body: ProbeBody):
    pod = probe_pod(ns, name, pod_id, body.result)
    if pod is None:
        raise HTTPException(status_code=404, detail="Pod 已移除，迟报的探针结果不生效")
    return pod


class ChaosConfig(BaseModel):
    mode: str = Field(pattern="^(normal|drop_after_write|drop_before_write)$")


@app.post("/chaos")
async def set_chaos(cfg: ChaosConfig):
    global _chaos_mode
    _chaos_mode = cfg.mode
    return {"mode": _chaos_mode}


@app.get("/chaos")
async def get_chaos():
    return {"mode": _chaos_mode}


class ResetBody(BaseModel):
    namespace: str = "default"
    name: str = "demo-app"
    replicas: int = Field(ge=0, le=MAX_REPLICAS)
    image: str = Field(default=None, min_length=1, max_length=256)


@app.post("/chaos/reset")
async def reset(body: ResetBody):
    """演示/测试辅助：重置副本数与镜像，并清空 Pod（控制器随后会重新对齐）。"""
    reset_deployment(body.namespace, body.name, body.replicas, body.image or INITIAL_IMAGE)
    return get_deployment(body.namespace, body.name)


@app.get("/healthz")
async def healthz():
    return {"ok": True}
