# 纽约 01:30 CronJob 补跑演练（FastAPI + SQLite + Docker Compose）

控制器恢复后，值班员需要补跑**纽约当地每天 01:30** 的 Kubernetes 巡检。
本仓库用 FastAPI + SQLite 在本地做了一个可反复演练的 CronJob 补跑台：

- 在 `/docs` 填写**停摆区间**与**补跑时限**，然后**推进虚拟时钟**；
- 正确处理 2026 年纽约秋季拨回日（**2026-11-01**）的**两个 01:30**，它们对应
  两个不同的 UTC 瞬间，分别建一个 Job；
- 每个计划时刻**最多建一个 Job**（确定性命名 + 数据库唯一键 + 先查后建对账）；
- **Job 归属按命名空间判断**：名称与 `drill/slot-uid` 都只在**同一命名空间内**
  判重，跨命名空间同名 Job 互不冲突；409 必须核实占用者归属后才决定记建成还是报冲突；
- 超过补跑时限仍未建成的计划点**跳过**；已发出创建、只等查证归属的
  **待核查点不过期**，过了时限也要把已发生的冲突核实清楚；
- 可注入两类故障并重启控制器：
  1. 创建请求**未落库就断开**；
  2. Job **建成后丢失回执**；
- 恢复按**轮（round）**进行，每轮可设 **API Server 调用额度**，查询与创建都扣额度，
  用尽即停、下一轮继续；
- 查询接口展示**各计划点是否实际建成**以及**每一轮的逐次调用台账**。

---

## 一、做成了什么（交付内容）

### 1. 双 01:30 的时区建模（本题核心）

美国夏令时在 11 月第一个周日 02:00（EDT, UTC-4）拨回 01:00（EST, UTC-5）。
2026-11-01 当天纽约挂钟 `01:30` 出现两次，`app/timeplan.py` 用标准库 `zoneinfo`
（PEP 495 `fold`）把它们映射为两个不同的 UTC 瞬间：

| 纽约本地 01:30 | 时区 | UTC 偏移 | fold | 对应 UTC 瞬间 | 稳定 Job 名 |
|---|---|---|---|---|---|
| 第一次（拨回前） | EDT | UTC-4（-240 分钟） | 0 | **2026-11-01 05:30:00Z** | `inspect-ny-20261101t0530z` |
| 第二次（拨回后） | EST | UTC-5（-300 分钟） | 1 | **2026-11-01 06:30:00Z** | `inspect-ny-20261101t0630z` |

每个瞬间生成稳定的 `slot_uid`（如 `0130-20261101T0530Z`）与 Job 名；
多日计划（如 `2026-10-31 / 11-01 / 11-02`）共 4 个时刻，相邻日偏移也正确
（10-31 仍 EDT 05:30Z，11-02 已是 EST 06:30Z）。

### 2. 两个 FastAPI 服务、两个 SQLite 库（对应“控制器 ↔ API Server”）

| 服务 | 入口 | 端口 | 数据库 | 职责 |
|---|---|---|---|---|
| `api`（模拟 Kubernetes API Server） | `app/api_server.py` | 8001 | `/data/k8s_api.db` | 实现 Batch/v1 Job 的 `GET 列表（labelSelector）/ POST 创建 / GET 单个`；Job 表 `(namespace, name)` 与 `(namespace, slot-uid)` 双唯一（**命名空间内判重**，旧卷自动迁移）；409 响应携带占用者 name/slot-uid/namespace 归属证据；记录 API 请求日志；提供 `/sim/jobs`、`/sim/requests`、`/sim/reset`、`/sim/sparse-409`、`/sim/hide-from-list` |
| `controller`（演练控制器） | `app/main.py` | 8000 | `/data/controller.db` | `/docs` 操作面；场景配置、虚拟时钟、故障注入、轮次执行、重启、全部查询与 Markdown 报告 |

控制器通过真实 HTTP（`httpx`）调用 API 服务，Compose 内地址为
`http://api:8001`，本地双进程为 `http://127.0.0.1:8001`。
**控制器重启不触碰 API 库**——这是“建成后丢回执，重启后靠查询对账去重”的基础。

控制器 SQLite 表：`config`（场景参数）、`clock_state`（虚拟时钟）、
`schedule_slots`（计划点与状态）、`rounds`（轮次与额度用量）、
`api_calls`（逐次调用台账：查询/创建、HTTP 状态、结果、是否实际发出、扣费）、
`fault_state`（故障武装状态）、`controller_events`（启动/重启/配置/时钟事件）。
所有状态落盘，进程重启后完整恢复。

### 3. 轮次、额度与过期规则（`app/reconcile.py`）

每轮 `POST /api/controller/round {"quota": N}`：

1. **过期清扫（本地决策，不扣 API 额度）**：已到点但未建成、且当前虚拟时钟
   `now > catchup_deadline` 的计划点标记 `skipped_expired`；尚未到点的不处理。
   **`verification_pending`（待核查）点不过期**——创建已经发出并拿到过 409，
   即使过了补跑时限，也要把“到底建成没有 / 名字被谁占了”核实清楚。
2. 按 UTC 顺序取到点且可重试（`scheduled/failed/uncertain`）的计划点；
   **待核查点排在最前，且只查证、绝不再次 POST**。
3. 每个普通计划点**先查询**（按 `drill/slot-uid` 标签，作用域为本命名空间）：
   - 查到属于本 slot 的 Job → 直接对账为 `created`（`reconciled_by_query`），不再创建；
   - 查不到 → **再创建**；
   - 每次查询/查证/创建尝试都扣 1 额度（失败调用也记录、也扣费）；
   - 每次调用前检查额度，用尽立即结束本轮，轮次状态 `quota_exhausted`，
     未完成动作下一轮（可设新额度）继续。
4. **409 归属判断（本次修复核心）**，不再“见 409 即记建成”：
   - 409 响应自带充分凭据（占用者 `slot-uid` + 命名空间）且占用者**就是本 slot**
     → 记 `created`（`created_via_409`），`job_name_actual` 显示占用者实际名称；
     即使这个 409 恰好用完本轮额度，也凭响应凭据**当轮定案**，不需要额外查证调用；
   - 凭据充分但占用者是**别的计划点**（同命名空间内名字被占）→ 记终态
     `conflict_name_taken`（报冲突，展示实际占用名），**其他计划点照剩余额度继续补跑**；
   - 409 响应证据不足（标准 K8s Status，无 details）→ 记
     `verification_pending`（待核查），下轮处理该点时**只发 GET 查证、不再 POST**：
     先按 slot-uid 标签查、再按 Job 名 GET，查证同样计入当轮额度；
     查证确认属于本 slot → `created`，确认被别的 slot 占名 → `conflict_name_taken`，
     两者都查不到则维持待核查（不自动重建）。

### 4. 两类故障注入与重启恢复（`app/k8s_client.py`）

| 故障模式 | 精确语义 | 控制器状态流转 | 重启后行为 |
|---|---|---|---|
| `disconnect_before_write` | 下一次创建在**发出请求之前**模拟连接断开（台账 `request_sent=0`）；API 收不到请求、无 Job、无 POST 日志 | 该点 `failed` | 重启后下轮查询为空 → 重新创建成功；API 中最终只有 2 个 Job，无重复 |
| `drop_response_after_commit` | 下一次创建的 POST **真实到达 API 并 201 落库**，但成功回执被丢弃，客户端抛“回执丢失”（台账保留 `http_status=201`） | 该点 `uncertain` | 重启后下轮只发 1 次查询即 `ok_found` → 对账 `created`；**不再 POST**，每时刻仍只有 1 个 Job |

重启方式有两种，状态都在 SQLite：

- `/docs` 调 `POST /api/controller/restart`（进程内重载运行时并写事件）；
- 真实进程重启：`docker compose restart controller`（或自测脚本在本地
  kill 并重新拉起控制器 uvicorn 进程，已实测）。

### 5. 查询视图

- `GET /api/overview`：配置 + 时钟/停摆状态 + 各状态计数 + 全部计划点 + 轮次 + 故障 + 事件；
- `GET /api/slots`：每个计划点的 UTC 瞬间、时区缩写/fold、Job 名、状态、实际 Job、所属轮次；
- `GET /api/rounds` 与 `GET /api/rounds/{id}`：每轮额度、已用调用数、查询/创建分项、逐次台账；
- `GET /api/calls?round_id=&slot_uid=`：全部 API 调用明细；
- `GET /api/report`：直接返回中文 Markdown 演练报告（计划点表 + 每轮调用表）；
- 模拟 API 侧 `GET http://localhost:8001/sim/jobs`、`/sim/requests` 可独立核对“是否真的建成/请求是否到达”。

---

## 二、用 Docker Compose 启动（推荐交付方式）

前置：安装 Docker Engine 与 Compose v2（`docker compose` 子命令）。

```bash
# 在仓库根目录 /workspace
docker compose up --build          # 首次构建并启动 api(:8001) + controller(:8000)
```

启动后：

- 控制器演练台（**值班员操作入口**）：<http://localhost:8000/docs>
- 模拟 Kubernetes API 的 Swagger：<http://localhost:8001/docs>
- 健康检查：`curl http://localhost:8000/api/health`（控制器会顺带检查 api 可达性）

常用运维命令：

```bash
docker compose logs -f controller   # 看控制器日志
docker compose restart controller  # 真实重启控制器（SQLite 卷 drill-data 保留状态）
docker compose down                # 停止；数据卷保留
docker compose down -v             # 停止并删除演练数据库（彻底重置）
```

两个服务共用同一个镜像（`Dockerfile`，基于 `python:3.11-slim` + 锁版本依赖），
仅启动命令不同；两个 SQLite 文件都在命名卷 `drill-data` 的 `/data` 下
（`controller.db` 与 `k8s_api.db` 分离）。`api` 配置了 healthcheck，
`controller` 通过 `depends_on: condition: service_healthy` 等待 API 就绪。

---

## 三、没有 Docker 时的本地运行（本仓库自测采用的方式）

需要 Python 3.11+（系统自带 3.11 即可，时区数据用系统 `zoneinfo`）。

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

**方式 A：一键端到端自测（推荐先跑这个）**——脚本会自动用当前 Python 拉起
模拟 API 与控制器两个 uvicorn 进程（临时 SQLite 目录、随机端口），
并在故障场景中**真实 kill/重启控制器进程**：

```bash
.venv/bin/python scripts/self_test.py
# 可选：--docker 改用 docker compose；--base-url/--api-base 对接已运行的栈
```

**方式 B：手动起双进程，再按第四节在 /docs 操作**：

```bash
PYTHON=.venv/bin/python ./scripts/run_local.sh
# 控制器 http://127.0.0.1:8000/docs ，模拟 API http://127.0.0.1:8001
```

随后可对常驻栈跑远程模式自测（重启走 `/api/controller/restart` 端点）：

```bash
.venv/bin/python scripts/self_test.py --base-url http://127.0.0.1:8000 \
    --api-base http://127.0.0.1:8001 --report /tmp/selftest-remote.md
```

单元/逻辑测试（不依赖网络与 Docker，用临时 SQLite + 内存 Fake API）：

```bash
PYTHONPATH=. .venv/bin/python -m pytest tests/ -q
```

---

## 四、在 `/docs` 里的值班操作剧本（逐步）

打开 <http://localhost:8000/docs>（本地方式为对应端口的 `/docs`）。
`POST /api/drill/config` 的请求体已内置两个 Swagger 示例，默认示例就是
2026-11-01 拨回双时刻场景，可直接 Execute，也可改停摆区间与补跑时限。

### 步骤 1：填停摆区间与补跑时限，生成计划

`POST /api/drill/config`（默认值如下，等价于 Swagger 预填示例）：

```json
{
  "timezone": "America/New_York",
  "local_time": "01:30",
  "dates": ["2026-11-01"],
  "initial_clock": "2026-11-01T04:00:00Z",
  "outage_start": "2026-11-01T05:00:00Z",
  "outage_end": "2026-11-01T07:30:00Z",
  "catchup_deadline": "2026-11-01T12:00:00Z",
  "namespace": "inspection"
}
```

- `outage_start/outage_end`：控制器停摆区间（UTC），覆盖两个计划点
  （05:30Z、06:30Z）；
- `catchup_deadline`：补跑时限（UTC 绝对截止时刻）；
- 提交后返回两个 `slots`，含各自 UTC、`tz_abbr`、`fold` 与 Job 名；
  同时会清空上一轮演练在模拟 API 中的残留 Job。

> 若要演示“过期未建跳过”，把 `catchup_deadline` 改成早于恢复时刻，
> 例如 `2026-11-01T06:00:00Z`（Swagger 第二个示例）。

### 步骤 2：推进时钟到恢复时刻

`POST /api/clock/advance`：

```json
{ "to": "2026-11-01T07:30:00Z" }
```

也可用 `{"minutes": 120}` 相对推进。返回会提示是否跨过 `outage_end`、
哪些计划点变为到点。**时钟未到 `outage_end` 时跑轮次会被 409 拒绝**
（控制器仍在停摆区间）。

### 步骤 3（可选）：注入故障

- 模拟“创建请求未落库就断开”：`POST /api/fault`
  `{"mode": "disconnect_before_write", "one_shot": true}`
- 模拟“建成后丢回执”：`{"mode": "drop_response_after_commit", "one_shot": true}`
- 关闭：`{"mode": "off"}`

故障是一次性的，只作用于下一次创建；`GET /api/fault` 可查武装状态。

### 步骤 4：按额度跑恢复轮次

`POST /api/controller/round`，例如 `{"quota": 2, "note": "恢复第一轮"}`。
响应包含 `round`（状态、`calls_used`、摘要）、`calls`（逐次调用）、
`outcomes`（每个计划点的动作与结果）。

推荐节奏（与自测 S1 一致）：

1. 先 `quota=2` 跑第一轮：第一个时刻的“查询 + 创建”恰好用满 2 次，
   轮次 `quota_exhausted`，第二个时刻未开始；
2. 再 `quota=2` 跑第二轮：第二个时刻建成；
3. `GET /api/slots` 确认两个 `created`；`GET /api/overview` 看全貌；
   或直接 `GET /api/report` 看 Markdown 报告。

### 步骤 5：故障演练中的重启与补跑

- **断开场景**：武装 `disconnect_before_write` → 跑 `quota=4`
  （第一个点查询成功、创建断开记 `failed`；第二个点正常建成）→
  `POST /api/controller/restart`（或 `docker compose restart controller`）→
  再跑 `quota=2`：查询发现第一个点无 Job → 创建补跑成功。
- **丢回执场景**：武装 `drop_response_after_commit` → 跑 `quota=4`
  （第一个点 `uncertain`，但 API 侧 Job 已存在）→ 重启控制器 →
  跑 `quota=3`：只发 1 次查询即对账命中，不重复创建。

### 步骤 6：核对

```bash
curl -s http://localhost:8000/api/slots | python -m json.tool
curl -s http://localhost:8000/api/rounds | python -m json.tool
curl -s http://localhost:8000/api/rounds/1 | python -m json.tool
curl -s http://localhost:8000/api/report        # Markdown
curl -s http://localhost:8001/sim/jobs         # 模拟 API 中实际建成的 Job
curl -s http://localhost:8001/sim/requests     # API 收到的请求日志（佐证断开的 POST 未到达）
```

### 步骤 7（可选）：Job 归属与 409 冲突演练

模拟 API 的 `/sim/*` 开关只用于演练核对，控制器本身无需改动：

```bash
# A. 跨命名空间同名不冲突：在别的命名空间预置同名 Job，控制器在 inspection 内仍正常建成
curl -s -X POST http://localhost:8001/apis/batch/v1/namespaces/other-ns/jobs \
  -H 'Content-Type: application/json' -d '{
    "metadata": {"name":"inspect-ny-20261101t0530z","namespace":"other-ns",
                 "labels":{"drill/slot-uid":"0130-20261101T0530Z"}}}'

# B. 本命名空间占名：用别的 slot-uid 占用第一个点的 Job 名，
#    控制器创建收到 409 -> conflict_name_taken（不会误记建成），第二个点照常补跑
curl -s -X POST http://localhost:8001/apis/batch/v1/namespaces/inspection/jobs \
  -H 'Content-Type: application/json' -d '{
    "metadata": {"name":"inspect-ny-20261101t0530z","namespace":"inspection",
                 "labels":{"drill/slot-uid":"foreign-uid"}}}'

# C. 证据不足的 409（标准 K8s Status 不带 details）-> verification_pending，
#    下轮只查证不创建；再用 hide-from-list 制造“查空->创建撞 409”的竞态
curl -s -X POST 'http://localhost:8001/sim/sparse-409?enabled=true'
curl -s -X POST 'http://localhost:8001/sim/hide-from-list?enabled=true'
# 跑完轮次后关闭开关，让后续查证能看到真实对象
curl -s -X POST 'http://localhost:8001/sim/hide-from-list?enabled=false'
```

`GET /api/slots` 中可观察到 `verification_pending`（待核查）与
`conflict_name_taken`（占名冲突终态）两个新状态；`/api/calls` 里查证动作的
`op` 为 `verify_slot_job` / `verify_job_by_name`，与普通 `list_jobs` 区分。

---

## 五、实测结果（本环境真实执行）

实测环境：Linux 7.0（x86_64）、Python 3.11.2、FastAPI 0.115.6、
Uvicorn 0.34.0、httpx 0.28.1、Pydantic 2.10.4、pytest 8.3.4；
系统带 `America/New_York` 时区数据。

### 1. 自动化测试

- `pytest tests/ -q`：**19 passed**
  - `tests/test_timeplan.py`（7 项）：拨回日双瞬间/偏移/fold、Job 名稳定、
    相邻日偏移、多日排序、2025 年拨回同样双时刻、ISO 解析；
  - `tests/test_reconcile.py`（12 项）：双时刻额度跨轮、额度 1 卡在查询后、
    断开+重启+补跑、丢回执+重启对账去重、过期跳过、分阶段时钟部分过期，
    以及本次新增的 6 项归属判断：跨命名空间同名不冲突、本命名空间占名报冲突且
    其余点续跑、409 耗尽额度凭证据当轮定案、稀疏 409 转待核查后只查证不创建、
    待核查查证计额度且过时限仍可核实、待核查查证为自己 Job 后记建成。
  - 其中“重启”用关闭并重新打开同一 SQLite 文件模拟进程重启，
    内存 Fake API 跨重启保留 Job；Fake API 按 `(namespace, name)` 与
    `(namespace, slot-uid)` 判重，与修复后的模拟 API 语义一致。

### 2. 端到端自测（真实 HTTP + 真实进程重启）

`scripts/self_test.py` 默认 `spawn-local` 模式自动拉起两个 uvicorn 进程，
**72/72 项检查全部通过**（退出码 0），覆盖 S0–S8：

| 场景 | 验证点 | 结果 |
|---|---|---|
| S0 | `/docs` 200 且含 Swagger；`/openapi.json` 含全部 10 个端点 | ✅ |
| S1 | 双 01:30 = 05:30Z(EDT,-240,f0)/06:30Z(EST,-300,f1)；额度 2 两轮续跑；API 恰 2 Job；重复轮次 0 调用不重建 | ✅ 15 项 |
| S2 | 截止 06:00、07:30 恢复：两点均 `skipped_expired`，0 调用、0 Job | ✅ |
| S3 | 截止 06:15/06:20 恢复：05:30 点过期跳过、06:30 点未到点保持 scheduled；推进后第二个也过期 | ✅ |
| S4 | **断开未落库**：台账 `request_sent=0`、API 仅 1 Job、POST 日志仅 1 条；**真实 kill 控制器进程并重启**；重启后状态恢复；补跑先 `ok_empty` 再 `ok`；最终 2 Job 无重复 | ✅ 13 项 |
| S5 | **建成丢回执**：失败调用保留 HTTP 201；API 侧已有 2 Job、2 条 POST；**真实重启**；对账轮仅 1 次 `query/ok_found`；第一点全程仅 1 次创建调用 | ✅ 11 项 |
| S6 | 三日 4 时刻；每轮额度 3 经 4 轮（3/3/3/2 次调用）全部建成；Job 名含 `20261031t0530z / 20261101t0530z / 20261101t0630z / 20261102t0630z`；每轮不超额度 | ✅ |
| S7 | **跨命名空间同名不冲突**：另一命名空间预置同名/同 slot-uid Job 后本命名空间仍正常建成；本命名空间内名字被 foreign-uid 占用 → `conflict_name_taken` 且显示实际占用名；同轮第二点照剩余额度建成；冲突点终态后 0 调用、全程仅 1 次 409 POST | ✅ 9 项 |
| S8 | **稀疏 409（无归属证据）→ `verification_pending`**：下轮只发 GET 查证（`verify_slot_job`+`verify_job_by_name`）、零 POST，查证计额度；过补跑时限后待核查点不过期且仍核实为冲突；**409 恰耗尽额度但证据充分时当轮定案 `created`**，无需额外查证调用 | ✅ 11 项 |

证据文件：

- 逐项结果表（脚本生成）：[`docs/selftest-report.md`](docs/selftest-report.md)
- 完整控制台输出（含两次真实重启的 PID 与全部 PASS 明细）：
  [`docs/selftest-console.log`](docs/selftest-console.log)
- 另以 `scripts/run_local.sh` 起常驻栈、用 `--base-url/--api-base` 远程模式
  跑同一套脚本：**72/72 通过**（该模式重启走 `POST /api/controller/restart`）。
- 手工边界检查：错误停摆顺序/空推进/`quota=0`/非法故障模式均 422，
  未到恢复时刻跑轮次 409，未知轮次 404，`GET /api/report` 返回中文 Markdown；
  `docker-compose.yml` 通过 YAML 解析与服务/依赖/环境变量结构校验。

**题目点名的修复均已实测通过**：跨命名空间同名 Job 不再误报 409（S7），
本命名空间名字被别的计划点占用时报 `conflict_name_taken` 而非误记建成（S7/S8），
409 耗尽额度时凭充分凭据当轮定案、证据不足转待核查且下轮只查证不创建（S8）；
原双时刻建成（S1/S6）、断开后重启补跑不重复（S4）、丢回执重启对账（S5）均保持通过。

---

## 六、本次修复：Job 归属判断的两处缺陷

### 缺陷 1：模拟 API 在**全局**范围内对名称/slot-uid 判重

旧表用 `name TEXT PRIMARY KEY` 与 `slot_uid TEXT UNIQUE`，唯一性作用于整个
数据库而非单个命名空间。于是**换一个命名空间创建同名巡检 Job 也会收到 409**，
与真实 Kubernetes（对象身份是 `(namespace, name)`）不符。

修复（`app/k8s_store.py`、`app/api_server.py`）：

- 表结构改为代理主键 + `UNIQUE(namespace, name)` 与 `UNIQUE(namespace, slot_uid)`，
  名称与 slot-uid 各自**在命名空间内判重**；跨命名空间允许同名、同 slot-uid；
- `insert_job` 冲突时分别按本命名空间的 name / slot-uid 回查占用者，
  区分 `conflict_kind="name"|"slot_uid"`；`get_job/find_by_slot/list_jobs`
  全部带命名空间作用域；
- **旧 SQLite 卷自动迁移**：检测到旧结构（无代理主键 `id`）即重建表并把
  原有 Job 一行不丢地写回，命名空间取自清单 `metadata.namespace`，
  迁移后旧 Job 仍按原命名空间查到（`tests` 与临时脚本均覆盖，迁移动作写入请求日志）；
- 409 响应体新增 `details`（占用者 `name/namespace/existing_slot_uid/conflict_kind`），
  给控制器提供归属凭据；GET 单个 Job 改为按 `(namespace, name)` 查询。

### 缺陷 2：控制器把任何 409 都记成“建成”，不核实 Job 归属

旧逻辑在 `AlreadyExists` 分支无条件把计划点置为 `created`。若同名 Job 在本命名空间
内**属于另一个计划点**，控制器会把别人的 Job 当成自己的建成，真正的计划点被静默吞掉。

修复（`app/k8s_client.py`、`app/reconcile.py`）：

- 客户端解析 409 的 `details`，用 `has_evidence` 标明凭据是否充分，并保留
  占用者实际名称/slot-uid/命名空间；新增 `get_job_by_name` 查证方法；
- 凭据充分且占用者**就是本 slot**（同命名空间、同 slot-uid）→ 才记 `created`，
  并把 `job_name_actual` 记为占用者**实际名称**；
- 凭据充分但占用者是**别的计划点** → 记终态 `conflict_name_taken`（报冲突、
  显示实际占用名），同轮其他计划点**照剩余额度继续补跑**；
- 409 **恰好用完本轮额度**时，只要响应自带充分凭据就**当轮定案**，
  不需要再额外出查证调用；
- 凭据不足（如标准 K8s Status 无 `details`）→ 记新状态
  **`verification_pending`（待核查）**，绝不猜成建成；
- 下轮处理待核查点时**只查证、不再发创建请求**：先按 slot-uid 标签 GET、
  再按 Job 名 GET，两步查证都**计入当轮额度**；查证命中自己的 Job → `created`，
  确认被别的 slot 占名 → `conflict_name_taken`，都查不到则维持待核查（不自动重建）；
- 待核查点**不参与过期清扫**：即使虚拟时钟已过 `catchup_deadline`，
  已发生的 409/冲突仍可在后续轮次核实。

新增计划点状态：`verification_pending`（待核查，可流转到 created /
conflict_name_taken）、`conflict_name_taken`（占名冲突，终态）。
模拟 API 另加两个演练核对开关：`POST /sim/sparse-409`（409 不携带归属证据）
与 `POST /sim/hide-from-list`（列表查询暂时为空，制造“查空→创建撞 409”竞态）。

---

## 七、交付文件清单与改动核对

```
/workspace
├── Dockerfile                  # python:3.11-slim + requirements；两服务共用镜像
├── docker-compose.yml          # api + controller 两服务、健康检查、depends_on、命名卷
├── requirements.txt            # fastapi/uvicorn[standard]/httpx/pydantic（实测版本锁定）
├── requirements-dev.txt        # pytest
├── .dockerignore / .gitignore
├── README.md                   # 本说明（做成 / 实测 / 待补）
├── app/
│   ├── settings.py             # 环境变量与默认演练场景
│   ├── timeplan.py             # 纽约 DST 双 01:30 -> UTC 瞬间（含往返校验）
│   ├── schemas.py              # /docs 请求模型与校验
│   ├── controller_db.py        # 控制器 SQLite（config/clock/slots/rounds/calls/fault/events）
│   ├── k8s_store.py            # 模拟 API SQLite：命名空间内双唯一 + 旧卷自动迁移
│   ├── k8s_client.py           # httpx 客户端、两类故障注入、409 归属解析、按名查证
│   ├── reconcile.py            # 轮次引擎：过期/额度/先查后建/409 归属/待核查只查证
│   ├── api_server.py           # 模拟 K8s API FastAPI（:8001，409 带归属证据 + 演练开关）
│   └── main.py                 # 控制器 FastAPI（:8000，/docs 与全部查询端点）
├── scripts/
│   ├── self_test.py            # 72 项 E2E S0–S8（spawn 双进程+真实重启 / remote / --docker）
│   └── run_local.sh            # 本地双进程一键启动
├── tests/
│   ├── test_timeplan.py        # 7 项时区测试
│   └── test_reconcile.py       # 12 项轮次/故障/重启/归属判断测试
└── docs/
    ├── selftest-report.md      # 最近一次 E2E 逐项报告（72/72）
    └── selftest-console.log    # 最近一次 E2E 完整控制台日志
```

交付前已核对：`python -m compileall` 与两应用导入均通过；
`pytest` 19/19；E2E 72/72；工作区无残留测试进程与临时数据库
（自测数据在 `/tmp/cron-drill-selftest-*`，脚本结束后已清理，仓库内不产生 `data/`）。

---

## 八、待补事项与已知限制（如实说明）

1. **Docker Compose 未在本沙箱实际执行**：该环境没有 `docker`/`docker-compose`
   二进制、当前用户非 root 且无 sudo，`unshare -Ur` 被内核拒绝
   （无法 rootless Docker）。因此 `docker compose up --build` 尚未在此机器实跑；
   已完成的等价验证是：用与 Compose 完全相同的 uvicorn 启动命令、相同的
   环境变量语义（仅 API 地址由容器名 `api:8001` 换为 `127.0.0.1:端口`）
   跑通双进程全链路与真实进程重启；`docker-compose.yml` 已通过 YAML 与结构校验，
   依赖版本与本地实测安装一致，本次改动不涉及 compose/Dockerfile 变更。
   在有 Docker 的环境请执行 `docker compose up --build` 后运行
   `python scripts/self_test.py --docker`（脚本的 Docker 模式已实现，
   会自动 `compose up --build -d` 并用 `docker compose restart controller`
   做重启，但该路径在本机未能验证）。
2. **故障是确定性的传输层模拟**：`disconnect_before_write` 采用“不发出请求 +
   抛出模拟断连”的方式（台账与 API 请求日志可证明未到达/未落库），
   没有制造真实 TCP RST、半开连接或网络分区；`drop_response_after_commit`
   则是真实 HTTP 提交成功后丢弃客户端回执。若需要更强保真，可在模拟 API 侧
   加断连中间件或引入 toxiproxy。
3. **虚拟时钟手动推进、轮次显式触发**：这是题目“推进时钟 + 每轮设额度”的
   演练形态，没有后台定时 worker 自动跑轮；接入真实 CronJob 控制器时，
   `run_round` 的对账逻辑可直接复用，时钟换成真实时间与 `startingDeadlineSeconds`。
4. **模拟 K8s API 只覆盖 Job 最小表面**（list/create/get + 等值标签选择器、
   K8s 风格 409/404 响应），不执行容器、不涉及 RBAC/etcd/真实 CronJob 控制器；
   Job 清单中的 `bitnami/kubectl` 巡检命令不会真正拉取执行。
5. 未配置 ruff/mypy/CI；未做浏览器级 Swagger 点击自动化（已校验 `/docs`
   返回 200、OpenAPI 含端点与预填示例）。
6. 默认剧本固定在 **2026-11-01**（2026 年拨回日）；`timezone/local_time/dates`
   均已参数化，其他年份/时区可在配置中直接改；春季跳变日 01:30 等边界由
   `timeplan` 的 UTC 往返校验处理（01:30 本身在春令跳变 02:00 之前，不受缺失小时影响）。
7. 本次改动按惯例保留在工作区未自动提交 git；如需落库可在确认后提交。
