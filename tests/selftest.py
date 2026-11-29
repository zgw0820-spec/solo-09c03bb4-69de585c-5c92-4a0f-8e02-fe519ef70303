#!/usr/bin/env python3
"""端到端自测：缩容限流控制器 + 本地 Kubernetes 替身。

自行启动两个服务（短限流窗口便于测试），覆盖：
  1. 初始状态与扩容不受限
  2. 缩容扣额度、额度耗尽只缩到允许位置
  3. 同号重试只取原结果（不重复扣额）
  4. 缩减满窗口即归还额度
  5. 写入生效后丢应答 -> 回读确认、结果正确、只扣一次
  6. 写入未生效且丢应答 -> 报错后可同号重试重新执行
  7. 并发请求共用额度（总额不超过 N）
  8. 控制器重启后仍按生效时间扣额（含“写入后崩溃”的 pending 收尾）
用法: python3 tests/selftest.py
"""
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTROLLER_PORT = 18000
STANDIN_PORT = 18001
CONTROLLER = f"http://127.0.0.1:{CONTROLLER_PORT}"
STANDIN = f"http://127.0.0.1:{STANDIN_PORT}"
WINDOW = 6.0      # 测试用短窗口；生产默认 60s
LIMIT = 2         # N
INITIAL = 5

PASSES, FAILURES = [], []


def check(name, cond, detail=""):
    if cond:
        PASSES.append(name)
        print(f"  PASS  {name}")
    else:
        FAILURES.append((name, detail))
        print(f"  FAIL  {name}  {detail}")


def http(method, url, body=None, timeout=15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw}


def start(name, module, port, env, cwd, logdir):
    log = open(os.path.join(logdir, f"{name}.log"), "ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module,
         "--host", "127.0.0.1", "--port", str(port)],
        env=env, cwd=cwd, stdout=log, stderr=subprocess.STDOUT)
    return proc


def wait_up(url, timeout=25):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.2)
    return False


def reset_all():
    s, _ = http("POST", f"{CONTROLLER}/api/test-reset")
    assert s == 200, "controller test-reset"
    s, _ = http("POST", f"{STANDIN}/chaos/reset",
                {"namespace": "default", "name": "demo-app", "replicas": INITIAL})
    assert s == 200, "standin reset"
    s, _ = http("POST", f"{STANDIN}/chaos", {"mode": "normal"})
    assert s == 200, "chaos normal"


def status():
    s, body = http("GET", f"{CONTROLLER}/api/status")
    assert s == 200, f"status {s}"
    return body


def recommend(rid, replicas):
    return http("POST", f"{CONTROLLER}/api/recommendations",
                {"request_id": rid, "replicas": replicas})


def main():
    tmp = tempfile.mkdtemp(prefix="scaledown-test-")
    standin_env = dict(os.environ,
                       STANDIN_DB=os.path.join(tmp, "standin.json"),
                       INITIAL_REPLICAS=str(INITIAL),
                       DROP_SLEEP_SECONDS="8")
    controller_env = dict(os.environ,
                          STANDIN_URL=STANDIN,
                          CONTROLLER_DB=os.path.join(tmp, "controller.db"),
                          DEPLOYMENT_NAME="demo-app", NAMESPACE="default",
                          SCALEDOWN_LIMIT=str(LIMIT),
                          SCALEDOWN_WINDOW_SECONDS=str(WINDOW),
                          STANDIN_TIMEOUT_SECONDS="1.5",
                          ENABLE_TEST_RESET="1")

    standin = start("standin", "app:app", STANDIN_PORT, standin_env,
                    os.path.join(ROOT, "standin"), tmp)
    controller = start("controller", "app:app", CONTROLLER_PORT, controller_env,
                       os.path.join(ROOT, "controller"), tmp)

    def restart_controller(kill=False):
        nonlocal controller
        (controller.kill if kill else controller.terminate)()
        controller.wait(timeout=10)
        controller = start("controller", "app:app", CONTROLLER_PORT, controller_env,
                           os.path.join(ROOT, "controller"), tmp)
        return wait_up(CONTROLLER)

    try:
        assert wait_up(STANDIN), "standin 未能启动"
        assert wait_up(CONTROLLER), "controller 未能启动"
        print("两个服务已启动（窗口 %.0fs，N=%d，初始副本 %d）\n" % (WINDOW, LIMIT, INITIAL))

        print("[1] 初始状态")
        st = status()
        check("初始期望副本为 5", st["desired_replicas"] == INITIAL, str(st))
        check("初始剩余额度为 N", st["quota"]["available"] == LIMIT, str(st["quota"]))

        print("[2] 扩容不受限")
        s, r = recommend("t2-up", 8)
        check("扩容到 8 生效", s == 200 and r["applied_replicas"] == 8, f"{s} {r}")
        check("扩容不扣额度", r["quota_consumed"] == 0 and r["quota"]["used"] == 0, str(r))

        print("[3] 缩容扣额度")
        s, r = recommend("t3-down", 6)
        check("缩到 6 生效", s == 200 and r["applied_replicas"] == 6, f"{s} {r}")
        check("扣掉 2 点额度", r["quota_consumed"] == 2 and r["quota"]["available"] == 0, str(r))

        print("[4] 额度耗尽只缩到允许位置")
        s, r = recommend("t4-down", 4)
        check("仍停在 6（未超额缩容）", s == 200 and r["applied_replicas"] == 6, f"{s} {r}")
        check("标记 quota_limited", "quota_limited" in r["note"], r["note"])
        check("未再扣额度", r["quota_consumed"] == 0, str(r))

        print("[5] 同号重试只取原结果")
        s, r = recommend("t3-down", 6)
        check("返回首次结果 applied=6", s == 200 and r["applied_replicas"] == 6, f"{s} {r}")
        check("标记为幂等重放", r["idempotent_replay"] is True, str(r))
        check("额度未重复扣", status()["quota"]["used"] == 2, str(status()["quota"]))

        print("[6] 满窗口归还额度（等 %.0fs）" % (WINDOW + 0.8))
        time.sleep(WINDOW + 0.8)
        check("额度归还", status()["quota"]["available"] == LIMIT, str(status()["quota"]))

        print("[7] 写入生效后丢应答 -> 回读确认")
        http("POST", f"{STANDIN}/chaos", {"mode": "drop_after_write"})
        t0 = time.time()
        s, r = recommend("t7-down", 4)
        check("控制器超时后回读确认，仍返回 200", s == 200, f"{s} {r}")
        check("缩到 4 生效", r["applied_replicas"] == 4, str(r))
        check("note 标记丢应答确认", r["note"] == "confirmed_after_dropped_response", r["note"])
        check("回读确认耗时约一个客户端超时", 1.0 < time.time() - t0 < 6, f"{time.time()-t0:.1f}s")
        check("只扣一次额度", status()["quota"]["used"] == 2, str(status()["quota"]))
        s, r = recommend("t7-down", 4)
        check("同号重试取原结果且不再扣额", s == 200 and r["idempotent_replay"] and
              status()["quota"]["used"] == 2, f"{s} {r}")
        http("POST", f"{STANDIN}/chaos", {"mode": "normal"})
        time.sleep(WINDOW + 0.8)

        print("[8] 并发请求共用额度")
        reset_all()
        results = []
        def worker(i):
            results.append(recommend(f"t8-{i}", 1))  # 都想从 5 直接缩到 1
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads: t.start()
        for t in threads: t.join()
        ok = [r for r in results if r[0] == 200]
        consumed = sum(r[1]["quota_consumed"] for r in ok)
        st = status()
        check("8 个并发全部返回 200", len(ok) == 8, str(results[:2]))
        check("并发总扣额不超过 N", consumed <= LIMIT, f"consumed={consumed}")
        check("最终副本 = 5 - N（额度不够只缩到允许位置）",
              st["desired_replicas"] == INITIAL - LIMIT, str(st["desired_replicas"]))
        check("没有请求被放到允许位置以下",
              all(r[1]["applied_replicas"] >= INITIAL - LIMIT for r in ok), str(results[:3]))
        s, r = recommend("t8-up", 9)
        check("额度耗尽时扩容照常", s == 200 and r["applied_replicas"] == 9, f"{s} {r}")
        time.sleep(WINDOW + 0.8)

        print("[9] 控制器重启后仍按生效时间扣额")
        reset_all()
        s, r = recommend("t9-down", 3)
        check("缩到 3 生效", s == 200 and r["applied_replicas"] == 3, f"{s} {r}")
        t_eff = r["effective_at"]
        assert restart_controller(), "controller 重启失败"
        st = status()
        check("重启后额度仍被扣", st["quota"]["used"] == 2, str(st["quota"]))
        check("重启后副本仍是 3", st["desired_replicas"] == 3, str(st["desired_replicas"]))
        remain = st["active_reductions"][0]["return_in_seconds"]
        check("归还倒计时按原生效时间计算", 0 < remain < WINDOW, f"remain={remain}")
        wait = t_eff + WINDOW + 0.8 - time.time()
        if wait > 0:
            time.sleep(wait)
        check("到期归还额度", status()["quota"]["available"] == LIMIT, str(status()["quota"]))

        print("[10] 写入生效后控制器崩溃 -> 重启按生效时间补扣")
        reset_all()
        http("POST", f"{STANDIN}/chaos", {"mode": "drop_after_write"})
        holder = {}
        def fire():
            try:
                holder["res"] = recommend("t10-crash", 3)
            except Exception as e:  # 控制器被杀，连接断开属预期
                holder["err"] = str(e)
        th = threading.Thread(target=fire)
        t_req = time.time()
        th.start()
        time.sleep(0.6)          # 替身已生效写入，控制器还在等超时
        assert restart_controller(kill=True), "controller 崩溃重启失败"
        th.join(timeout=5)
        http("POST", f"{STANDIN}/chaos", {"mode": "normal"})
        st = status()
        check("重启后副本为 3", st["desired_replicas"] == 3, str(st["desired_replicas"]))
        check("重启后按原生效时间补扣 2 点", st["quota"]["used"] == 2, str(st["quota"]))
        eff = st["active_reductions"][0]["effective_at"]
        check("生效时间是当初写入时刻而非重启时刻", abs(eff - t_req) < 2.0,
              f"eff={eff:.1f} req={t_req:.1f}")
        s, r = recommend("t10-crash", 3)
        check("同号重试取原结果 applied=3", s == 200 and r["applied_replicas"] == 3, f"{s} {r}")
        check("崩溃+重试全程只扣一次", status()["quota"]["used"] == 2, str(status()["quota"]))
        wait = eff + WINDOW + 0.8 - time.time()
        if wait > 0:
            time.sleep(wait)
        check("到期归还额度", status()["quota"]["available"] == LIMIT, str(status()["quota"]))

        print("[11] 写入未生效且丢应答 -> 同号重试重新执行")
        reset_all()
        http("POST", f"{STANDIN}/chaos", {"mode": "drop_before_write"})
        s, r = recommend("t11-lost", 3)
        check("返回 503 提示重试", s == 503, f"{s} {r}")
        check("副本未变", status()["desired_replicas"] == INITIAL, str(status()))
        http("POST", f"{STANDIN}/chaos", {"mode": "normal"})
        s, r = recommend("t11-lost", 3)
        check("同号重试重新执行成功", s == 200 and r["applied_replicas"] == 3, f"{s} {r}")
        check("只扣一次额度", status()["quota"]["used"] == 2, str(status()["quota"]))
        time.sleep(WINDOW + 0.8)

        print("[12] 参数校验")
        s, _ = recommend("t12-bad", 101)
        check("副本数超界返回 422", s == 422, f"{s}")
        s, _ = http("POST", f"{CONTROLLER}/api/recommendations", {"replicas": 3})
        check("缺请求号返回 422", s == 422, f"{s}")

    finally:
        for p in (controller, standin):
            try:
                p.terminate()
                p.wait(timeout=8)
            except Exception:
                p.kill()

    print(f"\n==== 结果: {len(PASSES)} 通过, {len(FAILURES)} 失败 ====")
    if FAILURES:
        for name, detail in FAILURES:
            print(f"  FAIL  {name}  {detail}")
        print(f"日志目录: {tmp}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
