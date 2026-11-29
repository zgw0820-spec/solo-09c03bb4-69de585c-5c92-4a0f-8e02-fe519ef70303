# Deployment 缩容限流控制器

流量回落时，HPA 会建议把 Deployment 缩到更少副本。本系统在建议真正写入集群前加一道**缩容限流闸**：任意连续 60 秒内缩容生效的副本数不超过 N（可配置），避免副本骤降。

## 做成了什么

- **控制器（FastAPI，`controller/`）**
  - 网页（`http://localhost:8000`）：提交单个 Deployment 的 HPA 建议副本数 + 请求号；实时查看集群实际保存的期望副本数、剩余缩容额度、每笔缩减的归还倒计时；一键试扩容 / 缩容 / 同号重试 / 丢应答。
  - `POST /api/recommendations` `{request_id, replicas}`：提交建议。扩容照常；缩容按剩余额度钳制，额度不够只缩到允许的位置（响应 `note` 含 `quota_limited`）。
  - `GET /api/status`：期望副本数（实时读自替身）、额度 `limit/used/available`、进行中的缩减及归还倒计时。
  - `GET /api/requests`、`POST /api/chaos`（代理替身混沌模式）、`POST /api/test-reset`（仅 `ENABLE_TEST_RESET=1` 时开放）。
- **限流与幂等**
  - 滑动窗口：每笔缩减按**变动生效时间**记入 SQLite 台账，满 60 秒（`SCALEDOWN_WINDOW_SECONDS`）即归还额度。
  - 全局互斥锁串行化“查额度→写入→记账”，并发请求共用同一份额度，不会超扣。
  - 同号重试只返回首次结果（`idempotent_replay: true`），不重复执行、不重复扣额。
- **丢应答处理**：替身写入后丢应答时，控制器客户端超时，随后**回读**替身确认真实状态再记账（`note: confirmed_after_dropped_response`）；若确认写入未生效则报 503，同号重试会重新执行。
- **崩溃恢复**：写入前先落 `pending` 记录（含基线、目标、写入时刻）。控制器在写入后崩溃/重启时，启动阶段或同号重试会回读替身收尾，并按**当初变动的生效时间**补扣额度，而不是按重启时间。
- **Kubernetes 替身（FastAPI，`standin/`）**：保存 Deployment 期望副本数（JSON 持久化），支持三种混沌模式：`normal`、`drop_after_write`（写入生效后丢应答）、`drop_before_write`（写入未生效且丢应答）。丢应答用“响应拖延 30s、远超控制器 2s 客户端超时”模拟。
- **Docker Compose（`docker-compose.yml`）**：一条命令启动控制器 + 替身，各挂一个数据卷持久化状态。

## 运行

```bash
docker compose up --build
# 网页: http://localhost:8000   替身: http://localhost:8001
```

关键配置（环境变量，见 `docker-compose.yml`）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SCALEDOWN_LIMIT` | 2 | N：任意窗口内最多缩减的副本数 |
| `SCALEDOWN_WINDOW_SECONDS` | 60 | 限流窗口（秒） |
| `DEPLOYMENT_NAME` / `NAMESPACE` | demo-app / default | 目标 Deployment |
| `STANDIN_TIMEOUT_SECONDS` | 2 | 控制器客户端超时，超过即视为应答丢失 |
| `INITIAL_REPLICAS` | 5 | 替身初始期望副本数 |
| `DROP_SLEEP_SECONDS` | 30 | 替身丢应答时响应被拖延的时长 |

本地（不用 Docker）：

```bash
pip install -r standin/requirements.txt -r controller/requirements.txt
( cd standin && uvicorn app:app --port 8001 & )
( cd controller && STANDIN_URL=http://localhost:8001 uvicorn app:app --port 8000 & )
```

## 实测结果

自测脚本 `tests/selftest.py` 会自行拉起两个服务（6 秒短窗口加速验证），覆盖 12 组场景。本环境实测 **41 项全部通过**：

```
[1] 初始状态：期望副本 5，剩余额度 = N
[2] 扩容不受限：5→8 生效，不扣额度
[3] 缩容扣额度：8→6 生效，扣 2 点，剩余 0
[4] 额度耗尽：建议 4 被钳制在 6，note=quota_limited，不再扣额
[5] 同号重试：返回首次结果，idempotent_replay=true，不重复扣额
[6] 满窗口归还额度：等待后 available 恢复为 N
[7] 写入生效后丢应答：控制器超时→回读确认→200，note=confirmed_after_dropped_response，只扣一次
[8] 并发共用额度：8 路并发都想 5→1，总扣额 ≤ N，最终停在 3，无请求越限；额度耗尽时扩容照常
[9] 控制器重启：额度仍被扣、归还倒计时按原生效时间计算、到期归还
[10] 写入生效后控制器崩溃（SIGKILL）：重启后按当初写入时刻补扣额度（非重启时刻），同号重试不双扣
[11] 写入未生效且丢应答：503 提示重试，副本未变；同号重试重新执行成功，只扣一次
[12] 参数校验：副本数超界 / 缺请求号返回 422
==== 结果: 41 通过, 0 失败 ====
```

另用默认 60s 窗口做了网页冒烟：`GET /` 正常返回页面；缩容 5→4 扣 1 点；开启 `drop_after_write` 后缩容 4→3 经回读确认生效，额度累计 2 点。

运行方式：`python3 tests/selftest.py`（需先安装两个服务的依赖）。

## 余项 / 已知限制

- 本环境没有 Docker，`docker-compose.yml` 与两个 Dockerfile 只做了静态校验（YAML 结构、依赖版本与本地实测一致），未实际构建镜像；首次在有 Docker 的机器上跑 `docker compose up --build` 即可。
- 限流账本是控制器单实例内的 SQLite：多副本部署控制器需要换成共享存储 + 分布式锁。
- “丢应答”用“响应拖延超过客户端超时”模拟，不是真正的 TCP RST；对控制器逻辑等价（都是超时后回读确认）。
- 替身只实现了 `spec.replicas` 的读/写，没有 resourceVersion、并发冲突等真实 K8s 语义；`INITIAL_REPLICAS` 对首次访问的 Deployment 生效。
- 无认证鉴权；`/api/test-reset` 仅供测试，需显式 `ENABLE_TEST_RESET=1` 开启。
- pending 请求在替身长期不可达时不会被主动收尾，等客户端同号重试或控制器下次重启时再按生效时间补记。
