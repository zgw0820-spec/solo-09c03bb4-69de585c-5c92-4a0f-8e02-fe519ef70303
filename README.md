# Deployment 运维台：缩容限流 + 滚动换镜像

两件能力共用一个控制器 + 一个 Kubernetes 替身：

1. **缩容限流闸**：流量回落时 HPA 会建议缩容；任意连续 60 秒内缩容生效的副本数不超过 N（可配置），避免副本骤降。
2. **滚动换镜像**：值班员在网页提交新镜像发起发布，一次只跑一轮；新版 Pod 逐个启动、上报探针、就绪后才换掉旧版 Pod。

## 做成了什么

- **控制器（FastAPI，`controller/`）**
  - 网页（`http://localhost:8000`）：提交 HPA 建议（副本数 + 请求号）；查看期望副本数、当前镜像、剩余缩容额度、新旧 Pod 列表；提交新镜像发起发布；给启动中/探针失败的新版 Pod 上报探针结果（就绪/失败，失败可补报）。
  - `POST /api/recommendations` `{request_id, replicas}`：HPA 建议。扩容照常；缩容按剩余额度钳制；同号重试只返回首次结果。等探针期间照此原规则处理。
  - `POST /api/rollouts` `{image}`：发起一轮发布（201）；已有进行中的发布返回 409（一次只跑一轮）。
  - `POST /api/rollout/probe` `{pod_id, result: ready|failed}`：上报探针结果；Pod 已移除返回 404，迟报不就绪、不推进发布。
  - `GET /api/status`：期望副本数、当前镜像、Pod 列表（含 `pod_total` 与上限 `pod_cap = 期望+1`）、进行中的发布、额度与归还倒计时。
  - `GET /api/rollouts`、`GET /api/requests`、`POST /api/chaos`、`POST /api/test-reset`（仅 `ENABLE_TEST_RESET=1`）。
- **滚动换镜像发布机**（控制器内的调和循环，间隔 `RECONCILE_INTERVAL_SECONDS`）
  - **总数上限**：替身里的 Pod 总数任何时候最多比当前期望数多一个（maxSurge=1）。
  - **逐个替换**：先启动一个新版 Pod 等探针；每换掉一个旧 Pod，须先有一个新版 Pod 就绪；启动中/失败的新版只是占位，不能作为换旧版的依据。
  - **探针失败**：失败的新版 Pod 占着位置等待，保留待替换的旧 Pod；值班员可补报探针结果，补报就绪后继续。
  - **按实际期望数推进**：每一轮动作都实时读替身保存的期望副本数；等探针期间 HPA 缩容/扩容生效后，发布按新期望数裁 Pod（先裁失败/启动中的新版）或补新版 Pod。
  - **迟报不就绪**：已移除的 Pod（如被缩容裁掉的启动中 Pod）再上报探针，替身返回 404，发布不受影响。
  - **完成条件**：Pod 数与期望数一致且全是就绪的新版，才把当前镜像切到新镜像；期望数为零时清空 Pod 后直接切换镜像。
  - 发布记录落 SQLite（唯一索引保证最多一轮 active），控制器重启后由调和循环继续推进。
- **限流与幂等（原有）**
  - 滑动窗口：每笔缩减按**变动生效时间**记入 SQLite 台账，满 60 秒（`SCALEDOWN_WINDOW_SECONDS`）即归还额度。
  - 全局互斥锁串行化“查额度→写入→记账”与发布调和，并发请求共用同一份额度，不会超扣。
  - 同号重试只返回首次结果（`idempotent_replay: true`），不重复执行、不重复扣额。
- **丢应答处理**：替身写入后丢应答时，控制器客户端超时，随后**回读**替身确认真实状态再记账（`note: confirmed_after_dropped_response`）；若确认写入未生效则报 503，同号重试会重新执行。
- **崩溃恢复**：写入前先落 `pending` 记录。控制器在写入后崩溃/重启时，启动阶段或同号重试会回读替身收尾，并按**当初变动的生效时间**补扣额度。
- **Kubernetes 替身（FastAPI，`standin/`）**：保存 Deployment 期望副本数、当前镜像与 Pod 集合（JSON 持久化）。Pod 的创建/删除/探针上报由控制器驱动；写期望副本数支持三种混沌模式：`normal`、`drop_after_write`、`drop_before_write`（丢应答用“响应拖延 30s、远超控制器 2s 客户端超时”模拟）。
- **Docker Compose（`docker-compose.yml`）**：一条命令启动控制器 + 替身，各挂一个数据卷持久化状态。

## 运行

```bash
docker compose up --build
# 网页: http://localhost:8000   替身: http://localhost:8001
```

网页演练路径：提交新镜像（如 `demo-app:v2`）→ 在 Pod 列表看新版 Pod 启动 → 点“上报就绪/失败”推进发布 → 中途可提交 HPA 缩容建议看发布按新期望推进 → 全部换成就绪新版后当前镜像切换。

关键配置（环境变量，见 `docker-compose.yml`）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `SCALEDOWN_LIMIT` | 2 | N：任意窗口内最多缩减的副本数 |
| `SCALEDOWN_WINDOW_SECONDS` | 60 | 限流窗口（秒） |
| `DEPLOYMENT_NAME` / `NAMESPACE` | demo-app / default | 目标 Deployment |
| `STANDIN_TIMEOUT_SECONDS` | 2 | 控制器客户端超时，超过即视为应答丢失 |
| `RECONCILE_INTERVAL_SECONDS` | 0.5 | 发布调和循环间隔 |
| `INITIAL_REPLICAS` | 5 | 替身初始期望副本数 |
| `INITIAL_IMAGE` | demo-app:v1 | 替身初始镜像 |
| `DROP_SLEEP_SECONDS` | 30 | 替身丢应答时响应被拖延的时长 |

本地（不用 Docker）：

```bash
pip install -r standin/requirements.txt -r controller/requirements.txt
( cd standin && uvicorn app:app --port 8001 & )
( cd controller && STANDIN_URL=http://localhost:8001 uvicorn app:app --port 8000 & )
```

## 实测结果

自测脚本 `tests/selftest.py` 会自行拉起两个服务（6 秒短窗口加速验证），覆盖 18 组场景。本环境实测 **87 项全部通过**：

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
[13] 发起发布：先起 1 个新版 Pod（总数=期望+1），当前镜像不变；进行中的发布拒绝新发布（409）
[14] 探针失败：失败 Pod 占位等待，3 个旧 Pod 全保留，总数仍=期望+1；补报就绪后换掉 1 个旧 Pod
[15] 完成条件：还有旧版/启动中时不完成；Pod 数=期望且全就绪新版才完成并切换镜像；发布不扣额度
[16] 等探针期间 HPA 缩容：启动中的新版先被裁，发布按新期望推进；已移除 Pod 迟报就绪返回 404
     且不推进；HPA 建议仍按原规则限流（quota_limited）
[17] 期望数为零：清空 Pod 后直接切换镜像（note=completed_zero_replicas）；再扩容直接用新镜像
[18] 控制器重启后发布继续推进（发布记录落 SQLite，Pod 状态在替身）
==== 结果: 87 通过, 0 失败 ====
```

另用默认 60s 窗口做了网页冒烟：`GET /` 正常返回页面；网页/API 发起 v1→v2 发布，探针失败保留旧 Pod、补报就绪继续、等探针期间 HPA 缩容 3→2 生效且发布按新期望推进、迟报 404、最终 2 个就绪 v2 Pod 完成发布并切换镜像。

运行方式：`python3 tests/selftest.py`（需先安装两个服务的依赖）。

## 余项 / 已知限制

- 本环境没有 Docker，`docker-compose.yml` 与两个 Dockerfile 只做了静态校验（YAML 结构、依赖版本与本地实测一致），未实际构建镜像；首次在有 Docker 的机器上跑 `docker compose up --build` 即可。
- 限流账本与发布记录是控制器单实例内的 SQLite：多副本部署控制器需要换成共享存储 + 分布式锁。
- 探针结果由值班员手动上报（演练性质）；真实集群里这是 kubelet 的就绪探针自动完成的。失败的新版 Pod 不会自动重建，需补报探针或由 HPA 缩容裁掉。
- 发布只支持“跑到完”，没有主动的暂停/回滚接口；要中止可把期望数缩到 0（清空 Pod 切镜像）或等当前轮完成后重新发布旧镜像。
- “丢应答”用“响应拖延超过客户端超时”模拟，不是真正的 TCP RST；对控制器逻辑等价（都是超时后回读确认）。
- 替身只实现了 `spec.replicas`/`spec.image` 与 Pod 集合的读/写，没有 resourceVersion、并发冲突、Pod 生命周期（Pending→Running）等真实 K8s 语义；无发布时 Pod 由控制器调和循环直接对齐到期望数（立即就绪）。
- 无认证鉴权；`/api/test-reset` 仅供测试，需显式 `ENABLE_TEST_RESET=1` 开启。
- pending 请求在替身长期不可达时不会被主动收尾，等客户端同号重试或控制器下次重启时再按生效时间补记。
