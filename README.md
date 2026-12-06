# Redis Cluster 迁槽并发读取演示

演示应用在槽迁移期间同时读取“已搬 / 未搬”的同槽会话键，并在页面上展示每个键
实际走过的节点、重定向路径和本批新开的连接数。

```
浏览器 ──► Flask (app/web.py) ──► ClusterReader ──► redis-1/2/3 (3 master, 16384 slots)
                                   │
                                   ├─ ASK   : 目标节点上同一连接顺序发送 ASKING + GET，槽归属不变
                                   └─ MOVED : 更新本地槽归属表，换目标重连后再读
```

* 三个 master 节点由 `scripts/cluster-init.sh` 用 `redis-cli --cluster create` 组建。
* 样例键 `{account}:1000` 与 `{account}:1001` 因 hash tag 落在同一个槽（1407，属于 node1）。
* 迁移只搬一个键后，槽仍处于 MIGRATING/IMPORTING：已搬的键读到 `ASK`，未搬、
  仍留在源节点的键直接本地返回；读到目标节点的请求在**同一连接**上先 `ASKING`
  再发原始 `GET`，且不修改槽归属。
* 提交槽归属后，所有节点都指向 node2；第一次读取收到 `MOVED`，客户端更新槽归属，
  同批仍在源节点上的键会被丢弃（日志与响应里的 `dropped` 列出），之后读取直达 node2。
* 一次读取从发起时开始计时，所有重定向（连接、排队、回包）都消耗同一个时限；
  超时报 `timeout`，键不存在报 `miss`，协议/拓扑问题报 `error`，三者分开统计。

## 运行

### Docker Compose（目标交付方式）

```bash
docker compose up --build
# 打开 http://127.0.0.1:8080
```

服务：`redis-1/2/3`(6379，宿主端口 7001-7003) → `cluster-init`（一次性组建集群并
写入样例键）→ `web`(8080)。`web` 只在集群 `cluster_state:ok` 且 16384 槽全部
分配后启动。停止并清空数据：

```bash
docker compose down -v
```

### 无 Docker 的等价环境（本仓库中实际实测用）

```bash
# 需要 redis-server / redis-cli 8.x、python3 + flask
export REDIS_SERVER=/path/to/redis-server REDIS_CLI=/path/to/redis-cli
tests/local_up.sh          # 起 7001-7003 三节点集群 + 8080 的 Flask
tests/reset_cluster.py     # 随时把槽/样例键恢复为初始状态
```

页面操作顺序：`迁移下一个键`（点一次只搬 `{account}:1000`）→ 随时在下方输入同槽
键名并发 GET → `提交槽归属` → 再读 → `重置演示` 可重复实验。

### Web 重启后的续接与“待核对”

阶段与 `copied` 集合只存在 Web 进程内存里；**只重启 Web、不动 Redis** 时，Redis 侧的
迁槽状态仍然保留。现在 `GET /api/status`（以及每次迁移/提交前）都会先做一次**只读核对**
（`app/reconcile.py`）：并行询问三个节点 `CLUSTER MYID` + `CLUSTER SLOTS`（槽 1407 的归属），
并对两个样例键在每个节点上发 `ASKING` + `EXISTS`（只读；`ASKING` 只是连接级标志），
据此恢复进度：

* 三个可达节点报告的槽归属一致且都是 `node1`：按两个键的实际位置判定——有键在 `node2`
  （IMPORTING 侧）即“迁槽进行中”，`copied` 恢复为已在目标侧的键；两个都在源侧则为“初始”。
  半途重启后再点`迁移下一个键`，会搬**剩下的那个键**（日志出现 `resume:`），两键搬齐后
  `提交槽归属` 不产生 `dropped`。
* 三个节点一致报告归属 `node2`：直接显示“已提交切换”，即使这次 Web 进程从没执行过提交；
  重启后的首批读取按新归属直达 `node2`。
* 任一节点不可达（连接/超时/协议错误），或各节点报告的槽归属 node id 不一致：页面显示
  **待核对**（黄色横幅 + 每节点报告），`迁移下一个键`/`提交槽归属` 在前后端同时拒绝
  （响应 `blocked: true`）；横幅期间每 4 秒自动只读重试，也可点`重新核对`或刷新页面。
  **批量 GET 不走核对闸门**：仍按请求的 `timeout_ms` 逐键返回 hit/miss/timeout/error，
  核对只影响阶段展示与写操作。

`VERIFY_TIMEOUT_MS`（默认 1500）控制单次核对探针的时限；核对并行探测所有节点，
最坏耗时约一个探针超时。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 演示页面 |
| GET | `/api/status` | 阶段、槽、归属、已搬键、迁移日志；**每次调用都先做只读集群核对**，返回 `verification`（`state=ok/pending`、各节点可达性/归属、每键实际位置、`reason`/`blocking`）与服务端闸门 `can_migrate`/`can_commit` |
| GET | `/api/cluster` | 每个节点自报的槽归属 / 槽内键数 / importing-migrating 标志 |
| POST | `/api/migrate-next` | 搬下一个尚未在目标侧的样例键（首次调用会建立 IMPORTING/MIGRATING）；调用前只读核对，待核对时返回 `ok:false, blocked:true`；重启续接时响应带 `resumed:true` |
| POST | `/api/commit-slot` | 在所有节点提交槽归属到目标；未搬的键从源节点删除并返回 `dropped`；待核对时拒绝 |
| POST | `/api/read` | `{"keys": [...], "timeout_ms": 1500}`，并发读取，返回逐键结果；**不触发核对、不受待核对闸门影响** |
| POST | `/api/reset` | 恢复初始状态（槽归源节点、样例键只在源节点），随后只读核对确认 |
| GET | `/healthz` | 健康检查 |

`/api/read` 每个结果含：`status`（hit/miss/timeout/error）、`value`、`error`、
`slot`、`hops`（如 `["ASK 127.0.0.1:7001","ASKING 127.0.0.1:7002"]`）、
`served_by`（最终应答节点）、`connections`（该键读取新开的连接数）。`summary`
含命中/不存在/超时/错误计数、总新开连接数、耗时与时限。

## 关键实现

* `app/resp.py` — 最小 RESP2 客户端；`NodeConnection` 的每次收/发都以同一个
  绝对 deadline 为上限，`commands()` 把多条命令一次写入同一 socket（ASKING+GET）。
* `app/cluster_reader.py` — 槽归属表 + 重定向循环。ASK 不改归属、目标节点上
  `ASKING` 紧跟原 `GET`；MOVED 才更新归属。超时/错误分别收敛为 `timeout` / `error`。
* `app/migrate.py` — `SETSLOT IMPORTING/MIGRATING`、`MIGRATE key host port 0 5000`、
  提交时目标节点先自任槽主（提升 config epoch，gossip 让其他节点接受），再逐节点
  `SETSLOT NODE`；重置时先清空旧主的槽内键、再用 IMPORTING + 自任做 epoch 提升。
* `app/reconcile.py` — **重启续接的事实来源**：并行只读探测全部节点的 `CLUSTER MYID/SLOTS`
  与每个样例键的 `ASKING+EXISTS`，聚合出一致/待核对状态、槽归属名、每键实际位置与
  `id_to_name` 映射；不发任何写命令。
* `app/demo.py` — 阶段状态机（`stable/moving/committed` + 对外 `idle/migrating/committed/
  verifying`）、每次 status/迁移/提交前的核对与进度采纳、待核对闸门、并发批读（线程池，
  每键一条独立连接）、连接数统计。
* `app/web.py` — Flask 路由与 JSON API；`app/templates` + `app/static` 为单页 UI。

## 测试

```bash
python3 tests/test_resp.py     # 槽计算、RESP 编解码、ASK/MOVED 解析、时限生效
python3 tests/e2e.py           # 对运行中的 demo 端到端：初始 → 只搬一键 → 提交 → 超时 → 重置

# 重启续接 / 待核对 / 节点不可达专项（会通过 tests/start_web.sh 重启 Web 两次，
# 并对 7002/7003 做 CLIENT PAUSE 与 node3 的停机重启）：
REDIS_SERVER=/path/to/redis-server CLUSTER_DEMO_ROOT=/tmp/cluster-demo \
  python3 tests/test_recovery.py http://127.0.0.1:8080
# Docker 环境下把 Web 重启换成 compose：
WEB_RESTART_CMD="docker compose restart web" python3 tests/test_recovery.py
```

`tests/e2e.py` 与 `tests/test_recovery.py` 都会先用 `/api/reset` 复位，因此可反复执行。
`tests/test_recovery.py` 覆盖：搬一键后重启 Web → 状态恢复为 migrating 且 `copied`
只含第一键 → 再点迁移搬的是第二键（`resumed:true`）→ 两键搬齐提交（`dropped:[]`）→
提交后再次重启 Web 仍显示已提交且首批读取直达新主；节点暂停/停机时状态变“待核对”、
迁移与提交被拒、批读按原时限逐键返回（目标节点暂停时 500 ms 时限下已搬键报 timeout、
未搬键仍命中源）；节点恢复后刷新续接并完成提交。前端四态（idle/migrating/pending/
committed）另用 jsdom 加载真实 `app.js` + 真实接口快照做了 DOM 断言。

## 实测结果（本机，Redis 8.12.1，3 master；见下方“待补事项”关于 Docker）

* 初始 8 键并发：8 次读取共 8 条连接，全部直达 node1，3.7 ms。
* 只搬 `{account}:1000` 后 8 键并发：15 条连接（已搬键/目标侧键各 1 条到源 + 1 条
  到目标），已搬键路径为 `ASK → ASKING`，仍留在源节点的 `{account}:1001` 直达源；
  其余落到目标节点的键同样走 `ASK → ASKING`；5.0 ms；槽归属仍显示 node1。
* 提交后：8 键首次并发出现 `MOVED`（部分键在并发中已被其他请求更新归属后直达），
  14 条连接；未搬的 `{account}:1001` 被删除并在响应 `dropped` 中列出；第二次并发
  8 条连接、无重定向、直达 node2。
* 超时：暂停 node1（2.5 s，WRITE+READ 全暂停）后以 250 ms 时限读 8 键 → 8 个
  `timeout`、0 个 `miss`/`error`，总耗时 254 ms；在“已搬键触发 ASK 到被暂停的
  node2”场景以 300 ms 时限读 2 键 → 1 个 `timeout`（连接数 2，中间停在 ASK 之后）、
  1 个 `hit`（留在源节点），总耗时 302 ms。单个键不存在时正常报 `miss`。
* `python3 tests/test_resp.py` 与 `python3 tests/e2e.py` 全部通过。

### 重启续接修复的复测（本次改动，2026-12-06）

当前沙箱没有 docker/daemon、没有 root 且禁止 user namespace，无法 `docker compose up`；
改用仓库自带的等价本地 harness（`tests/local_up.sh` + `tests/start_web.sh`）实测：
Redis 为源码构建的 **7.0.15**（`MALLOC=libc CC=/usr/bin/gcc`；`local_up.sh` 已按主版本
自动省略 Redis 8 才有的 `--cluster-bus-port-protected-mode`），Web 为 Python 3.11 +
Flask 3.1.3 venv，三节点 127.0.0.1:7001-7003。

* `python3 tests/test_resp.py`：15 项全部通过。
* `python3 tests/e2e.py`：全部检查通过（含提交后首批 `MOVED`、200 ms 暂停时限 →
  2 个 timeout / 201 ms、重置后双命中）。
* `python3 tests/test_recovery.py`：**全部通过**。关键实测数字：
  - 搬完 `{account}:1000` 后 `tests/start_web.sh` 只重启 Web：`GET /api/status`
    立即恢复 `phase=migrating`、`copied=['{account}:1000']`，核对显示 k0 在 node2、
    k1 在 node1、三节点归属均为 node1；再调 `/api/migrate-next` 返回
    `migrated={account}:1001, resumed=true`（不再重搬第一键）；两键并发读均由
    node2 应答（ASK→ASKING）；`/api/commit-slot` 返回 `dropped=[]`。
  - 提交后第二次重启 Web：`phase=committed`、三节点一致报告 node2；首批 3 键读取
    全部无重定向、3 条连接直达 127.0.0.1:7002。
  - `CLIENT PAUSE 9000` 暂停 node3：`/api/status` 约 1.5 s（核对时限）后报
    `pending/node_unreachable`，两个写接口均返回 `blocked:true`；此时 1000 ms 批读
    3 键 4 ms 返回 2 hit + 1 miss（k1 仍直达 node1），响应内嵌 `verification.state=pending`。
  - 暂停读路径目标 node2（9 s）后以 500 ms 时限批读：整批墙钟 505 ms、汇总耗时
    502 ms，k1 仍 hit（源），k0 为 `timeout`（2 条连接，停在 ASK 到 7002 之后），
    不存在键同样按路径返回；暂停结束后状态自动/刷新恢复，续搬 k1 并提交成功。
  - `SHUTDOWN NOSAVE` 硬停 node3：状态变 pending；槽内两键批读仍双命中；用与
    `local_up.sh` 相同参数重启 node3 后，约数秒内核对恢复 ok 且 k0 进度保留，
    续搬 k1、提交成功。
  - 手动在 node2 上单点 `CLUSTER SETSLOT 1407 NODE <node2-id>` 制造不一致：状态报
    `pending/ownership_mismatch` 并列出三节点不同 owner，迁移被拒；`/api/reset` 后恢复。
* 前端：`node --check app/static/app.js` 通过；用 jsdom 加载真实 `index.html` +
  `app.js` 与四种真实接口快照（idle/migrating/pending/committed）做 DOM 断言，
  30+ 项全部通过（阶段胶囊、横幅文案/样式、按钮 `disabled` 与 `can_*` 一致、
  键位置标签、待核对节点明细、`重新核对` 按钮触发 `/api/status`）。
* `docker compose -f docker-compose.yml config`（Compose v2.32.4 独立二进制）校验通过；
  新增的 `app/reconcile.py` 位于 `COPY app ./app` 范围内，无新增 pip 依赖。

## 待补事项 / 已知限制

* **Docker Compose 仍未在本沙箱实跑 `up`**：环境内没有 docker 二进制/daemon、无 root、
  且禁止 unprivileged user namespace，无法起容器。已做的校验：`docker compose config`
  （Compose v2.32.4）通过；Dockerfile 的 `COPY app ./app` 自动包含新增的
  `app/reconcile.py`；无新增依赖；`VERIFY_TIMEOUT_MS` 已在 compose 中给出默认值。
  所有功能与恢复路径均在仓库自带的等价本地 harness（真实 Redis 集群 + 真实 Flask）上
  实测通过。在有 Docker 的机器上应补一次 `docker compose up --build`，并可用
  `WEB_RESTART_CMD="docker compose restart web" python3 tests/test_recovery.py`
  复验容器内 Web 重启（注意测试里的节点暂停/硬重启助手走宿主机映射端口
  7001-7003 与本地进程参数，Phase C 在纯 Docker 下应跳过或改用 `docker stop/start redis-x`）。
* 本地实测用的是源码构建的 **Redis 7.0.15**（沙箱无法安装/拉取 Redis 8）；Compose
  钉的是 `redis:8.12.1-alpine`。用到的 `CLUSTER SLOTS/MYID`、`ASKING+EXISTS`、
  `MIGRATE`、`SETSLOT`、`CLIENT PAUSE/UNPAUSE`、`SHUTDOWN` 语义在 7/8 一致；
  `local_up.sh` 与 `test_recovery.py` 已按主版本条件传 `cluster-bus-port-protected-mode`。
  Redis 8 上的完整复测仍建议在 Docker 链路补做。
* 容器网络中 `CLUSTER SLOTS` 返回容器 IP；逐跳路径展示的是实际 IP:port。阶段面板的
  “当前归属”与每节点核对明细现在通过 `CLUSTER MYID` 建立 cluster-id → 配置名
  （node1/2/3）映射，容器内也能正确显示节点名（不再依赖端口回退匹配）。
* 提交槽归属时，未搬的键会被删除（Redis 不允许源节点带键交出槽）。这是演示中
  “只搬一键”刻意的取舍：重启续接流程会把剩下的键也 `MIGRATE` 走后再提交（此时
  `dropped=[]`）；原有“搬一键直接提交”的 e2e 路径保留。
* 演示是单进程（gunicorn 1 worker × 8 threads），槽归属表与阶段状态都在进程内；
  但进度的事实来源是 Redis，重启/多实例都能通过只读核对恢复一致视图；多 worker 时
  各 worker 各自处理 MOVED/ASK，语义仍正确但页面统计不是全局聚合（且每个 worker
  都会独立核对，结果一致）。
* 待核对的自动轮询目前是页面打开时每 4 秒一次只读 `/api/status`；没有服务端推送。
* 未做鉴权/TLS；集群总线保护模式与 `protected-mode` 仅为本地演示关闭。
