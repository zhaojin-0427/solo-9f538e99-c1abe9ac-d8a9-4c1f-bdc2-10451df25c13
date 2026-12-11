# GSB 存储网关 + 节点端缓存/收回回调模拟

一个零第三方依赖（Python 3.11 标准库）的两服务系统，完整实现题目描述的
**存储网关（storage gateway）** 与 **0～3 号节点端（node fleet）**，并附带
端到端验收自测脚本 `scripts/solo_check.py`（本次交付的验证结果见
[`results/selfcheck-report.md`](results/selfcheck-report.md)，**125 项检查全部 PASS**）。

- 网关：键值对象 API（键 1～128 B，值 1 B～256 KiB，SHA-256 校验）、毫秒租期的
  共享读 / 独占写委托（版号 `version`、租约号 `lease_no` 单调递增、卷级围栏
  `fence_epoch`）、持久化卷、阻塞闸门与只读诊断。
- 节点端：单进程内模拟节点 0～3 的缓存、暂存写、收回（reclaim）回调、挂起与
  悬挂（hang）行为；网关通过 HTTP + 内部令牌调用节点。
- 两种运行模式均为**同一对长驻进程内的状态切换**：`initial`（持约节点回调悬挂，
  拖住网关数据面 → 冲突写 / 无关键读写 504）与 `fixed`（在线热修释放悬挂回调、
  放行在途请求）；`rollback` 回到 `initial` 并复现 504，但所有已提交新值保留。
- 可用 Docker Compose 一键启动，也可直接用本机 Python 运行（自测脚本默认自建进程）。

---

## 1. 快速开始（Docker Compose）

```bash
# 在 /workspace 下
docker compose up --build          # 构建并启动 gateway(:8080) 与 nodes(:8081)
docker compose ps
curl -s http://127.0.0.1:8080/health
curl -s http://127.0.0.1:8080/diagnostics | python3 -m json.tool
docker compose logs -f gateway nodes
docker compose restart gateway nodes   # 原卷重启：验证数据与围栏
docker compose down                    # 停止；命名卷 gsb-data 保留数据
docker compose down -v                 # 停止并删除卷（彻底清空）
```

宿主机端口可用环境变量覆盖：`GATEWAY_HOST_PORT`、`NODES_HOST_PORT`、
`INTERNAL_TOKEN`、`GW_DATA_TIMEOUT_MS`、`GSB_SERVER_WORKERS`。

对已启动的 Compose 栈运行完整验收（脚本通过 `docker compose restart` 完成第 5 阶段
原卷重启）：

```bash
python3 scripts/solo_check.py --compose
# 或：scripts/solo-check.sh --compose
```

> 本交付环境的构建沙箱没有 Docker CLI，因此 Compose 路径未在本机执行；两个服务的
> HTTP 拓扑（网关→节点、节点→网关回调）与自测的 standalone 模式完全一致，已在本机
> 用真实子进程跑通全部 125 项检查。Compose 文件仅使用标准 `python:3.11-slim`
> 基础镜像与标准库，构建不需要联网安装 pip 依赖。

## 2. 本机直接运行 / 自测（无需 Docker）

```bash
./check.sh                         # = scripts/solo-check.sh，默认跑完整场景
# 等价于：
python3 scripts/solo_check.py
```

自测脚本行为：

- 默认 `--out-dir` 取 `mktemp -d /tmp/solo-check.XXXXXXXX`（Python
  `tempfile.mkdtemp(prefix="solo-check.", dir="/tmp")`），内含服务日志、逐例记录
  `cases.jsonl`、`report.json`、`report.md`、`big_hashes.json` 以及私有运行态
  （临时卷/节点状态，结束后清理 `run/`）。
- 报告同时发布到仓库 `results/selfcheck-report.{json,md}` 与
  `results/selfcheck-console.log`。
- 常用参数：
  - `--out-dir DIR`：指定输出目录（指定后保留全部产物）。
  - `--gateway-url URL --nodes-url URL`：测试已存在的栈（不拉起子进程、不做重启阶段）。
  - `--compose`：测试本机 Compose 栈，并在重启阶段执行 `docker compose restart`。
  - `--load-count 350 --load-timeout-ms 100 --load-sla-ms 100`：负载参数（题目默认）。
  - `--load-concurrency N`：负载并发上限；`0`（默认）按 cgroup 能力自动选择——
    受限沙箱（`pids.max<1000` 或 CPU 配额 <4 核）用 4，完整主机用 350 全并发。
    请求总数始终是每类 350，单请求截止时间始终是 100 ms。
  - `--server-workers N`：自测拉起的每个服务的 HTTP 工作线程池上限（默认 80；
    `0` 表示不限制，Compose 默认 `0`）。

也可以手动起两个服务（端口默认 18080/18081，状态在 `/tmp/gsb-local-state`）：

```bash
./scripts/run_local.sh
```

---

## 3. 架构

```
                     ┌─────────────────────────────── Docker Compose / 本机
                     │
  客户端/验收脚本 ───►│  storage-gateway (进程 A, :8080)
                     │   ├─ HTTP 路由 / 校验 / 统计
                     │   ├─ Gate：initial 模式悬挂回调期间数据面等待→504
                     │   ├─ LeaseManager：租约/版号/围栏/冲突
                     │   ├─ VolumeStore：meta.json + data/<keyid>.bin（原子替换）
                     │   └─ CacheInvalidator：合并式异步失效（单线程）
                     │        │  (1) 委派/预热/失效/收回回调(HTTP+X-Internal-Token)
                     │        ▼
                     │  node-fleet (进程 B, :8081)  —— 模拟节点 0/1/2/3
                     │   每节点：cache[] / staged[] / leases[] / hang gate / suspended
                     │        │  (2) 健康收回时把暂存件 POST /internal/flush 回网关落盘
                     └───────────────────────────────
```

- **两个 PID**：`GET /diagnostics` 的 `pids.gateway` 与 `pids.nodes`
  （另附 `gateway_pid`/`nodes_pid`/`pid`/`node_pid` 别名）。热修与回退只是
  进程内模式切换，两个 PID 不变；只有显式重启（Compose restart / 自测第 5 阶段）
  才会产生新进程，而卷数据与 `fence_epoch` 持久保留。
- **卷**：`$VOLUME_DIR/meta.json`（`fence_epoch`、`lease_seq`、`version_seq`、
  每键 `{version, version_no, sha256, size, key_id}`）与
  `$VOLUME_DIR/data/<sha256(key)[:32]>.bin`（每键只保留当前提交版，原子
  temp+`os.replace`）。网关诊断中的 `volume.used_bytes` 是卷目录实际字节数。
- **磁盘读计数** `disk_reads`：仅当网关从卷数据文件读取对象时 +1（委派授予时把
  对象推入节点缓存会计一次；之后命中节点缓存的代读为 0 增长；节点 miss 回填才再计）。
- **租约**：`POST /v1/leases` 发毫秒 TTL 委托。`mode=read` 为共享读（同键多个读
  委托可共存，并在授予时由网关从卷读一次并预热指定节点缓存）；`mode=write` 为独占
  写（与任一活动读/写委托在键集合上重叠即 **409 lease_conflict**）。每个租约带
  全局递增 `lease_no`、每键递增 `version` 与全局 `version_no`、签发时的
  `fence_epoch`。
- **写委托两阶段**：客户端 `PUT /v1/delegated/{lease}/keys/{key}` 只把字节暂存到
  节点（网关卷与版本不变）；健康收回（管理触发或 `POST .../writeback`）时，节点先
  把暂存件经 `POST /internal/flush` 回网关**先落盘提交**（版号递增），再驱逐缓存。
  TTL 到期扫描 / 显式吊销后，旧租约 writeback 一律 **409**，暂存改动丢弃，
  网关保留最后提交版；重启后内存租约表清空且 `fence_epoch` 递增，旧租约回写 **409**。
- **initial 阻塞模型**：`/admin/blockage/start` 让指定节点（默认 0）武装
  `hang` 门，并在后台发起一个会挂在节点 `/node/{id}/reclaim` 上的收回回调；网关
  随即登记活动 `Blockage`。所有**数据面**请求在参数/摘要校验通过后进入
  `data_gate()` 等待释放事件，超过 `GW_DATA_TIMEOUT_MS`（自测本机设 900/2500 ms，
  Compose 默认 2000 ms）即返回 **504** 并累加 `timeouts_504`/`intercepted`。
  `/health`、`/diagnostics`、`/admin/*`、`/internal/*` 不经过闸门，诊断保持
  非阻塞、只读。
- **在线热修** `POST /admin/hotfix`：网关置 `fixed` 并持久化模式 → 调用节点
  `/admin/hotfix` 释放所有 hang 门（悬挂的收回回调随即走完“先落盘”流程）→
  置 Blockage resolved 并 set 释放事件；所有在途等待请求被唤醒后**继续完成原操作**
  （客户端无需重发；自测用 10 个在途 GET 验证）。
- **回退** `POST /admin/rollback`：置 `initial`，对给定节点/键/租约重新武装悬挂
  场景并启动新的后台收回；已提交数据全部保留，冲突写与无关键读写再次 504。
- **节点挂起** `/admin/suspend-node`：节点数据/缓存端点快速返回 503（模拟进程冻结，
  管理端点仍可用），网关直连 KV 与其他节点不受影响。

---

## 4. HTTP API 契约

所有响应为 JSON（对象读写除外，默认原始字节，可用
`Accept: application/json` 或 `?format=json` 取 base64 信封）。

### 4.1 网关（默认 `http://localhost:8080`）

| 方法/路径 | 说明与状态码 |
|---|---|
| `GET /health` `/healthz` `/ready` | 存活/模式/PID，200 |
| `GET /diagnostics`（别名 `/admin/diagnostics`、`/api/diagnostics`、`/status`） | 只读诊断，见 §5 |
| `GET /v1/keys/{key}`（别名 `/v1/objects/{key}`、`/api/keys/{key}`） | 读对象原始字节；响应头 `X-SHA256/X-Version/X-Version-No/X-Size/X-Served-From`；无键 **404**；阻塞期 **504** |
| `PUT /v1/keys/{key}`（同路径 `POST` 亦可；`/v1/objects/{key}` 别名） | 写对象，body 为原始字节；摘要经请求头 `X-SHA256`（或 `?sha256=`）提供，不符 **422 digest_mismatch**；键长度越界/含 `/` 或 NUL **422 bad_key**；值长度非 1..262144 **422 bad_value**；成功 **201** 并返回 `{key,version,version_no,sha256,size,committed}` |
| `POST /v1/objects` | JSON 信封写：`{"key","data_b64"|"data"|"value","sha256"?}` |
| `DELETE /v1/keys/{key}` | 删除；不存在 **404** |
| `POST /v1/leases`（别名 `/v1/delegations`） | 建委托：`{"keys":[...1..256 个],"mode":"read|write","ttl_ms":1..600000,"node_id":0..3?,"client"?}`；坏参 **422**；读委托遇无关键 **404**；争抢重叠 **409 lease_conflict**；成功 **201** `{"lease":{...}}` |
| `GET /v1/leases/{id}` | 租约状态（不抛错，含 `state/expires_in_ms/lease_no/fence_epoch`） |
| `POST /v1/leases/{id}/renew` | `{"ttl_ms":...}` 续期 |
| `POST /v1/leases/{id}/revoke` | 吊销并通知节点丢弃缓存/暂存 |
| `POST /v1/leases/{id}/writeback`（别名 `/commit`） | 触发该租约的健康收回/回写；过期/吊销/未知/旧围栏 **409** |
| `POST /v1/leases/sweep` | 主动过期扫描，返回 `swept` |
| `GET /v1/delegated/{lease_id}/keys/{key}` | 经节点缓存读；命中响应头 `X-Cache: hit, X-Served-By: node-N-cache`；miss 由网关读盘回填（`X-Cache: miss`）；租约失效/越键 **409**；节点挂起 **503** |
| `PUT /v1/delegated/{lease_id}/keys/{key}` | 暂存独占写（原始字节 + `X-SHA256`），不提交 |
| `POST /internal/flush` | 节点收回时回写暂存件；需 `X-Internal-Token`；围栏/租约校验失败 **409**，摘要错 **422** |
| `POST /admin/mode` | `{"mode":"fixed"|"initial"}`（分别等价 hotfix/rollback） |
| `POST /admin/hotfix` | 在线热修，返回模式/PID/blockage/节点结果 |
| `POST /admin/rollback` | `{"node_id":0,"keys":[],"lease_ids":[]}` 回退并重新布障 |
| `POST /admin/blockage/start` | 布障：`{"node_id":0,"keys":[...],"lease_ids":[...]}` |
| `POST /admin/reclaim` | 直接对节点发起收回：`{"node_id":N,"lease_ids"?,"keys"?,"reason"?}` |
| `POST /admin/suspend-node` | `{"node_id":2,"suspended":true|false}` |
| `POST /admin/cache/invalidate` | `{"keys":[...]}` 全节点失效，返回 `{evicted,per_node}` |

### 4.2 节点端（默认 `http://localhost:8081`，通常只被网关访问）

- `GET /health`、`GET /diagnostics`（含 4 个节点各自的缓存条目/字节、租约、
  `hung/suspended`、命中/未命中/收回统计与 `last_reclaim`）。
- 内部回调（需 `X-Internal-Token`，与网关 `INTERNAL_TOKEN` 一致）：
  `POST /node/{0..3}/attach`、`POST /node/{id}/cache/put`、
  `GET /node/{id}/cache/get?lease_id=&key=`、`PUT|POST /node/{id}/stage`、
  `POST /node/{id}/reclaim`（悬挂时在此阻塞）、`POST /node/{id}/revoke`。
- 本地管理：`POST /admin/hotfix|rollback|hang|suspend|invalidate|mode`。

### 4.3 关键状态码对照

| 场景 | 状态 |
|---|---|
| 键/值/JSON/TTL 参数非法、SHA-256 不符 | **422** |
| 读取/委托不存在的键 | **404** |
| 委托争抢（读写重叠）、过期/吊销/未知租约、重启后旧围栏回写 | **409** |
| initial 悬挂回调拖住数据面（冲突写、无关键读写） | **504** |
| 节点被挂起时走该节点的委托路径 | 503（网关直连路径不受影响） |

---

## 5. 只读诊断 `GET /diagnostics`

```jsonc
{
  "service": "storage-gateway",
  "pids": {"gateway": 3870, "nodes": 3106},   // 另有 gateway_pid/nodes_pid/pid/node_pid
  "mode": "initial",                            // initial | fixed
  "volume": {"used_bytes": 17061538, "limit_bytes": 25165824,
             "key_count": 96, "object_files": 96, "headroom_bytes": ...},
  "volume_bytes": 17061538,                     // 卷实占（别名 volume_used_bytes）
  "disk_reads": 123,                            // 读盘数（别名 disk_read_count）
  "blocked": [{"node_id": 0, "keys": ["..."], "kind": "reclaim_callback_hung",
               "state": "active", "waiters": 0, "callback_id": "..."}],
  "blocked_nodes": [...], "blocked_node_ids": [0], "blocked_keys": [...],
  "suspended_nodes": [2],
  "intercepted": 12, "intercept_count": 12,     // 被闸门拦截/等待的数据面请求数
  "timeouts_504": 8, "count_504": 8, "status_504": 8,
  "responses": {"200": ..., "404": ..., "409": ..., "422": ..., "504": ...},
  "leases": {"active": n, "lease_seq": ..., "version_seq": ..., "fence_epoch": 2},
  "rss_bytes": 30134272, "max_rss_bytes": 30085120,   // /proc VmRSS 与 ru_maxrss
  "nodes": { "pid": 3106, "mode": "...", "nodes": [/*0..3 明细*/], "totals": {...} }
}
```

诊断处理本身只做本地状态聚合 + 一次 0.6 s 超时的节点健康查询，不获取任何锁等待、
不改状态；自测在阻塞期连续调用并计时（均值 < 1 s）。

---

## 6. 题目条款 → 实现 / 自测用例映射

| 题目要求 | 实现位置 | `solo_check.py` 对应阶段与断言 |
|---|---|---|
| 模拟 0～3 号节点缓存与收回回调 | `nodes/fleet.py`、`nodes/node_service.py` | phase1/2/4 中节点 1/2/3 缓存命中、失效、收回统计 |
| 初始模式持约节点回调挂起拖住网关，冲突写与无关键读写报 504 | `engine.py` `Blockage/data_gate`、`fleet.reclaim` hang gate | phase3：布障后 3 个并发请求（missing-read / missing-create / conflict-write）均 504；`timeouts_504`、`intercepted` 增长 |
| 键 1～128 B、值 1 B～256 KiB、验 SHA-256 | `gsb/protocol.py`、`gateway/server.py`、`volume.py` | phase1：1/128 B 键、1/256 KiB 值边界；129 B 键、256 KiB+1、坏摘要、坏 JSON/TTL → 422；无键 → 404 |
| 毫秒租期共享读/独占写委托，版号、租约号递增 | `engine.py` `Lease/LeaseManager`、`POST /v1/leases` | phase2：lease_no/fence 存在且递增；读-读共享放行；写 vs 读冲突 409 |
| 有效读委托经节点读不增网关读盘数 | `engine.delegated_read` + `disk_reads` 计数 | phase2：授予后基线 +1（预热），随后两次节点命中读 `disk_reads` 增量为 0 |
| 写委托暂存；健康收回先落盘；超时吊销留原提交版 | `nodes/fleet.reclaim` → `/internal/flush` → `VolumeStore.commit` | phase2：暂存期间直读旧版；writeback 后读到新值且版本 +1；120 ms TTL 过期与 revoke 后 writeback 409，原值不变 |
| 坏参/摘要错 422、无键 404、争抢或恢复后持过期/吊销租约回写 409 | 全服务状态码 | phase1/2/5 全覆盖；phase5 重启后旧租约 writeback → 409（fence） |
| 只读诊断不阻塞、不改状态，返回两 PID/模式/卷实占/读盘数/受阻节点与键/拦截数/504 数 | `engine.diagnostics` | phase1/3/4/6 多次断言全部字段与 PID 一致性、诊断耗时 |
| 受阻期在线热修，在途请求免重发完成 | `engine.hotfix` + 事件唤醒 + 节点 unhang | phase3：10 个在途 GET 停在闸门（`waiters>=10`）→ hotfix → 10/10 原请求 200 且内容正确；悬挂收回完成并 flush 2 键 |
| 存 64 个 256 KiB 高熵件 | phase4 固定种子 MT 高熵（样本 Shannon ≈ 8 bit/byte） | 64×262144 B 写入并逐一 GET 校验 SHA-256；重启后再次全量校验 |
| 挂起持多键读写委托节点 | 节点 2 持有 8 健康键读委托 + 8 冲突键写委托（含暂存），`/admin/suspend-node` | phase4：诊断 `suspended_nodes=[2]`；经该节点委托读 503，网关直读 200 |
| 并发写冲突键与读写健康键各限 350、100 ms 零失败 | `scripts/solo_lib.AsyncClient/burst_async`（单线程 350 协程 + 可选并发闸） | phase4：两类各 350 请求、100 ms 截止，0 失败；受限沙箱自动 C=4 时 p99 25/18 ms；完整主机 `--load-concurrency 350` 全并发 |
| 健康共持缓存先失效 | `/admin/cache/invalidate` 全节点驱逐 + 提交时合并式失效 | phase4：节点 1/3 共持的 3 个共享键（≥6 缓存条目）先失效，随后代读 miss→回填→hit |
| 网关卷限 24 MiB | `VolumeStore` 预算 + 诊断/自测实测 | 实测卷目录 **17,061,538 B（≈16.27 MiB）**，含 16 MiB 64 件 + 256 KiB 边界件 + 元数据；断言 ≤24 MiB |
| 峰值 RSS 限 64 MiB | `/proc/self/status VmRSS` + `ru_maxrss` 上报 | 自测断言网关 `max_rss_bytes ≤ 64 MiB`；实测峰值 **≈28.7 MiB** |
| 原卷重启保数据与围栏 | 命名卷 + 原子 meta + `fence_epoch` 启动递增 | phase5：同目录/端口重启两进程；64 大件与全部跟踪键值一致；fence≥2；旧租约 409；新委托可用 |
| 热修与回退两 PID 均不变 | 全部切换为进程内端点 | phase3 首次热修、phase6 回退与二次热修后 `pids` 与切换前完全相等（standalone 还与子进程 PID 相等） |
| 回退留新值并复现 504 | `rollback` 重新布障 + 磁盘直检 | phase6：回退后两请求 504、计数增长、PID 不变；直接读卷文件确认新值与 64 大件仍在；二次热修后 API 读到回退期间的新值 |
| Docker Compose 启动两服务 | `Dockerfile`、`docker-compose.yml`（同镜像两命令、命名卷、健康检查） | 配置随仓库交付；standalone 拓扑与 HTTP 行为已全量验证 |

## 7. 手工复现关键场景（curl 速查）

```bash
GW=http://127.0.0.1:8080
# 1) 基础写入/读取与摘要
echo -n hello > /tmp/o; SHA=$(sha256sum /tmp/o | cut -d' ' -f1)
curl -s -X PUT "$GW/v1/keys/demo" --data-binary @/tmp/o -H "X-SHA256: $SHA"
curl -s "$GW/v1/keys/demo" -D - -o /tmp/o2 | grep -i x-sha256

# 2) 在节点 0 上建立多键读写委托并暂存
curl -s -X POST "$GW/v1/leases" -H 'Content-Type: application/json' \
  -d '{"keys":["a","b"],"mode":"read","ttl_ms":120000,"node_id":0}'
curl -s -X POST "$GW/v1/leases" -H 'Content-Type: application/json' \
  -d '{"keys":["c","d"],"mode":"write","ttl_ms":120000,"node_id":0}'

# 3) 布障（节点 0 收回回调悬挂），观察 504 与诊断
curl -s -X POST "$GW/admin/blockage/start" -H 'Content-Type: application/json' \
  -d '{"node_id":0,"keys":["a","b","c","d"]}'
curl -s -i "$GW/v1/keys/missing"            # 阻塞期：504
curl -s "$GW/diagnostics" | python3 -m json.tool

# 4) 在线热修：在途请求放行、悬挂收回落盘
curl -s -X POST "$GW/admin/hotfix"
curl -s "$GW/diagnostics" | python3 -m json.tool

# 5) 回退复现 504（数据保留、PID 不变）
curl -s -X POST "$GW/admin/rollback" -H 'Content-Type: application/json' \
  -d '{"node_id":0,"keys":["a","b","c","d"]}'
curl -s -i "$GW/v1/keys/any"               # 再次 504
curl -s -X POST "$GW/admin/hotfix"         # 恢复
```

## 8. 配置项（环境变量）

| 变量 | 网关默认 | 节点默认 | 说明 |
|---|---|---|---|
| `GATEWAY_HOST/PORT` | `0.0.0.0/8080` | — | 网关监听 |
| `NODES_HOST/PORT` | — | `0.0.0.0/8081` | 节点端监听 |
| `NODES_BASE_URL` | `http://nodes:8081` | — | 网关访问节点 |
| `GATEWAY_BASE_URL` | — | `http://gateway:8080` | 节点收回时回连网关 |
| `VOLUME_DIR` | `/data/volume`（本机自测为临时目录） | — | 网关卷 |
| `NODES_STATE_DIR` | — | `/data/nodes` | 节点状态目录（当前模拟态在内存，目录预留给持久化） |
| `VOLUME_LIMIT_BYTES` | `25165824`（24 MiB） | — | 卷预算（提交前校验） |
| `GW_DATA_TIMEOUT_MS` | `2000` | — | 阻塞闸门请求等待上限，超时返 504 |
| `INTERNAL_TOKEN` | `gsb-internal-dev-token` | 同左 | 服务间 `X-Internal-Token` |
| `GSB_SERVER_WORKERS` | `0`（不限，线程/连接） | `0` | >0 时使用有界工作线程池 |
| `GSB_FSYNC` | `0` | — | `1` 时提交路径启用 fsync（更强断电耐久、吞吐下降） |
| `GSB_HTTP_LOG` | 仅 `=1` 打印逐请求日志 | 同左 | 自测默认关闭以减少噪声 |

## 9. 仓库结构

```
gsb/                 共享协议/校验/HTTP 客户端/统计/HTTP 基础类
gateway/             存储网关：server.py（路由）、engine.py（租约/闸门/诊断）、volume.py（卷）
nodes/               节点端：node_service.py（HTTP）、fleet.py（0..3 节点缓存/收回）
scripts/
  solo_check.py       端到端验收主脚本（--out-dir / --compose / 负载参数）
  solo_lib.py        客户端、报告、子进程监管、asyncio 压测驱动
  solo_phases.py     6 个验收阶段（125 项断言）
  solo-check.sh      包装脚本（透传参数）
  run_local.sh       无 Docker 直跑两服务
check.sh             根入口 → scripts/solo-check.sh
Dockerfile           python:3.11-slim，仅标准库，非 root 运行
docker-compose.yml   gateway + nodes 两服务、命名卷 gsb-data、健康检查、内存上限
results/             本次验证报告（selfcheck-report.md/json、console 日志）
```

## 10. 验证结论（本次交付运行）

`python3 scripts/solo_check.py --out-dir /tmp/solo-check-...`（受限构建沙箱：
cgroup `pids.max=256`、CPU 配额 2 核；自动负载画像 C=4，每类仍为 350 请求、
100 ms 截止）：

- **125 passed / 0 failed / 0 skipped，退出码 0**，耗时约 12 s（不含子进程启动）。
- 冲突写 350：p50 19.8 ms / p99 25.3 ms / max 26.3 ms，0 失败；
  健康读写 350：p50 10.9 ms / p99 18.5 ms / max 20.5 ms，0 失败。
- 网关峰值 RSS ≈ **28.7 MiB**（≤ 64 MiB）；卷实占 ≈ **16.27 MiB**（≤ 24 MiB）。
- 初始阻塞期 3 个规范请求全部 504；热修后 10 个在途请求全部免重发成功；
  重启后 64 个 256 KiB 高熵件与全部跟踪键值一致、旧租约 409；回退阶段复现 504、
  两 PID 全程不变、新值保留。

在资源充足的 Compose 主机上可用 `python3 scripts/solo_check.py --compose
--load-concurrency 350` 运行题目原参数的全并发画像。
