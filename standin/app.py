"""本地 Kubernetes API 替身。

保存 Deployment 的期望副本数（持久化到 JSON 文件），并可模拟“丢应答”：
写操作按混沌模式生效/不生效之后，响应被拖延到远超控制器客户端超时，
从控制器视角看就是“应答丢了”。
"""
import asyncio
import json
import os
import tempfile
import threading

from fastapi import FastAPI
from pydantic import BaseModel, Field

DB_PATH = os.environ.get("STANDIN_DB", "./standin.json")
INITIAL_REPLICAS = int(os.environ.get("INITIAL_REPLICAS", "5"))
DROP_SLEEP_SECONDS = float(os.environ.get("DROP_SLEEP_SECONDS", "30"))
MAX_REPLICAS = 100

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


def get_replicas(ns: str, name: str) -> int:
    with _lock:
        state = _load()
        deps = state["deployments"]
        k = _key(ns, name)
        if k not in deps:
            deps[k] = INITIAL_REPLICAS
            _save(state)
        return int(deps[k])


def set_replicas(ns: str, name: str, replicas: int) -> int:
    with _lock:
        state = _load()
        state["deployments"][_key(ns, name)] = replicas
        _save(state)
    return replicas


class Spec(BaseModel):
    replicas: int = Field(ge=0, le=MAX_REPLICAS)


class DeploymentBody(BaseModel):
    spec: Spec


def deployment_view(ns: str, name: str, replicas: int) -> dict:
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "namespace": ns},
        "spec": {"replicas": replicas},
    }


@app.get("/apis/apps/v1/namespaces/{ns}/deployments/{name}")
async def read_deployment(ns: str, name: str):
    return deployment_view(ns, name, get_replicas(ns, name))


@app.put("/apis/apps/v1/namespaces/{ns}/deployments/{name}")
async def write_deployment(ns: str, name: str, body: DeploymentBody):
    mode = _chaos_mode
    if mode != MODE_DROP_BEFORE_WRITE:
        set_replicas(ns, name, body.spec.replicas)
    if mode != MODE_NORMAL:
        # “丢掉应答”：客户端早已超时放弃，这个响应永远到不了对端。
        await asyncio.sleep(DROP_SLEEP_SECONDS)
    return deployment_view(ns, name, get_replicas(ns, name))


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


@app.post("/chaos/reset")
async def reset_deployment(body: ResetBody):
    """演示/测试辅助：直接把某个 Deployment 重置为指定副本数。"""
    set_replicas(body.namespace, body.name, body.replicas)
    return deployment_view(body.namespace, body.name, body.replicas)


@app.get("/healthz")
async def healthz():
    return {"ok": True}
