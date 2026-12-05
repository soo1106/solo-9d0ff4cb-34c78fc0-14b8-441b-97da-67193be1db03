# 图片站 CPU 限额试跑台（Flask + Docker Compose）

图片站把**在线预览**和**批量缩图**放在同一个单核容器里。运维在调 CPU 限额
（cgroup `cpu.cfs_quota_us / cpu.cfs_period_us`）之前，可以用这个试跑页：

- 直接改两类任务的**到达时刻**和**所需 CPU 毫秒**，给每个预览填**截止时刻**；
- 用**同一批任务**同时试跑**两组「每周期额度 / 周期」**（页面上即方案 A / B）；
- 两类任务**共享每周期额度**，用满就停跑等下一周期，**已算进度跨周期保留**；
- 预览到截止时刻还没完成就**在该时刻终止**，**已用掉的额度照扣**；
- 策略可切换：**给预览留额度**（EDF 优先 + 每周期硬预留 R）或**让批任务先用**（缩图 FIFO 严格优先）；
- 留额度策略且 `0 < R < Q` 时可勾选 **回收预留额度**：把预览用不完的硬预留（含晚到预览到达前的空闲、周期剩余 CPU）借给缩图，预览可在截止内推迟；原方案按时的预览回收后仍按时、每项缩图完工不晚于原方案，页面**并排显示回收前后结果并逐周期标出借用的 CPU 毫秒**；
- 逐项显示每个任务的**完成 / 超时时刻**，甘特图与时间带上**标出额度耗尽后停跑的时段**、周期边界与预览截止线，并给出两组对比和相对“无限额度基线”的缩图变慢百分比。

## 快速开始（Docker Compose，推荐）

```bash
# 在本目录（含 docker-compose.yml 的目录）执行
docker compose up --build
# 看到 gunicorn listening on 0.0.0.0:8000 后，浏览器打开
open http://localhost:8000        # Linux: xdg-open http://localhost:8000
```

- 服务：`preview-cpu-trial`，宿主机端口 **8000** → 容器 8000；
- 镜像基于 `python:3.11-slim`，启动命令为
  `gunicorn -w 1 -b 0.0.0.0:8000 app.web:app`（仿真为请求内无状态计算，单 worker 足够）；
- 带健康检查 `/api/health`；停止：`docker compose down`。

> 本仓库的开发/核对环境没有 Docker 守护进程，因此 Compose 未能在该沙箱内实跑；
> 同一 gunicorn 入口与全部路由已在本机用同版本依赖验证，详见
> [`docs/VERIFICATION.md`](docs/VERIFICATION.md)。

## 本地直接运行（不用 Docker）

需要 Python 3.11+：

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt

# 方式一：gunicorn（与容器一致）
gunicorn -w 1 -b 127.0.0.1:8000 app.web:app

# 方式二：Flask 自带服务器（开发）
python -m app.web            # 或 flask --app app.web run --debug
```

打开 http://127.0.0.1:8000 。页面加载后会自动用内置示例批次试跑一次。

## 页面怎么用

1. **第 1 步 · 同一批任务**：表格每行一个任务，可选类型「预览 / 缩图」，
   编辑名称、到达时刻 ms、所需 CPU ms；预览行还要填截止 ms。
   可增删行、「恢复示例」。
2. **第 2 步 · 两组限额与周期**：每张方案卡填 `周期 period_ms` 与
   `每周期额度 quota_ms`（卡上实时显示等效单核 CPU 上限百分比），
   选策略；「预览留额」策略下可填 `预览硬预留 reserve_ms`。
   单核容器要求 `quota ≤ period`（如 800/1000 = 80%），前端与 API 都会校验。
3. **点「开始试跑 A / B」**：下方出现
   - 顶部两张结论卡 + 12 行指标对比表（预览达标/超时、缩图 makespan、
     基线、变慢 ms 与 %、停跑总时长等）；
   - 每个方案一块：统一时间量程的甘特图（停跑斜纹带、截止虚线、执行段、
     ✓/◆ 标记）、逐任务结果表（状态、完成/超时时刻、已用 CPU、执行段数、
     跨周期标记、较基线额外耗时）、逐周期额度使用条与停跑时段清单。

改任意输入后再次点击即可重跑；两组始终使用当前表格里的同一批任务。

## 仿真模型口径

- 时间单位为**整数毫秒**；单核上 1 ms CPU 工作 = 1 ms 执行。
- 周期 `[p·P, (p+1)·P)` 内两类任务合计最多消耗 `Q` ms 额度
  （对应 CFS quota/period）。额度按执行毫秒扣减；用满后本周期剩余时间
  停跑，跳到下一周期边界发放新额度；任务剩余工作量与已完成段保留。
- 调度以 1 ms 切片为记账粒度、可抢占；引擎用分块事件推进，结果与
  `tests/test_simulator.py` 中的 1ms 逐拍参考实现经 60 个随机场景比对一致。
- 策略：
  - `preview_reserve`：预览按**最早截止优先（EDF）**调度；`R` 为硬预留，
    缩图每周期最多用 `Q−R`，预留部分只给预览，预览用不完也不借给缩图
    （保守口径，便于看预留代价）。
    - **回收预留额度（可选，仅 `0 < R < Q`）**：勾选后引擎先跑一遍原硬预留
      方案，把其中预览实际执行的 CPU 拍作为“保留槽位”；回收方案里这些槽位
      在对应预览仍待完成期间强制留给预览（未到达也留空等待、不借出去），
      其余拍（含原硬预留造成的空闲拍、周期剩余 CPU）在有缩图可跑时全部借给
      FIFO 缩图头，缩图不再受每周期 `Q−R` 上限、可用到本周期 `Q`。预览可以
      在自身截止内被推迟，但**原方案按时的每项预览回收后仍按时；每项缩图
      完工不晚于原方案**。引擎对每次回收都核对这两条不变量，并逐周期标出
      缩图实际超出原缩图额度上限（`Q−R`）的 CPU 毫秒。任一试跑触及仿真安全
      上限被截断时，标记“无法核实回收效果”，但原方案结果仍完整返回可查看。
  - `batch_first`：缩图按到达 FIFO **严格优先**，无缩图可跑时预览才按 EDF 填空。
- 预览在 `deadline_ms` 时刻仍未完成即终止于该时刻（`status=timeout`），
  已执行 CPU 照常计入周期用量；恰好在截止时刻完成算按时。
- 每组方案附带一次**同任务、同策略顺序、无限额度**的基线仿真，
  缩图完成时刻之差即限额导致的额外耗时。
- 模型不含调度开销、IO/解码、内存与网络；用于限额档位的**相对比较**，
  不替代真实压测。

## HTTP API

### `GET /api/defaults`

返回内置示例批次与两组默认方案（即页面“恢复示例”的数据）。

### `POST /api/simulate`

请求体：

```json
{
  "tasks": [
    {"id": "pv-1", "type": "preview", "name": "首页预览",
     "arrive_ms": 0, "cpu_ms": 180, "deadline_ms": 400},
    {"id": "th-1", "type": "thumb", "name": "相册批次1",
     "arrive_ms": 0, "cpu_ms": 500}
  ],
  "profiles": [
    {"id": "A", "name": "60%+预览留额", "period_ms": 1000, "quota_ms": 600,
     "policy": "preview_reserve", "reserve_ms": 240},
    {"id": "B", "name": "90%+批优先", "period_ms": 1000, "quota_ms": 900,
     "policy": "batch_first", "reserve_ms": 0}
  ]
}
```

`policy` 取 `preview_reserve` 或 `batch_first`；留额度方案可带布尔字段
`reclaim: true` 开启回收（仅当 `0 < reserve_ms < quota_ms`，否则返回 400）。
API 支持 1–4 组方案，页面固定两组。勾选回收时，响应 `runs[]` 中该方案额外含
`reclaim` 对象：`eligible/enabled`、`verification`（`invariants_hold`、
`verifiable`、`truncated`、`total_borrowed_ms`、`period_borrow[]` 逐周期借用、
违反明细）以及并排的 `original`（原硬预留）与 `reclaimed`（回收后）两套完整
结果；顶层 `tasks[]/periods[]/summary` 默认展示回收后的结果。响应其余字段：

- `tasks[]`：`status`（`done`/`timeout`/`capped`）、`finish_ms`、
  `timeout_ms`、`executed_ms`、`remaining_ms`、`segments`（合并后的执行区间）、
  `baseline_finish_ms`；
- `throttle_intervals`：额度耗尽停跑区间 `[[start,end), ...]`；
- `periods[]`：逐周期 `used_ms / preview_used_ms / thumb_used_ms /
  thumb_cap_ms / thumb_over_cap_ms（缩图超原缩图上限的借用毫秒）/
  throttle_ms / utilization_pct`；
- `summary`：预览/缩图达标与超时计数、缩图 makespan 与基线、变慢百分比、
  停跑总时长等；
- 顶层 `comparison` 为两组的扁平对比指标。

校验失败返回 `400 {"error": "中文原因"}`。示例：

```bash
curl -s http://localhost:8000/api/defaults | curl -s -X POST \
  http://localhost:8000/api/simulate -H 'Content-Type: application/json' \
  -d @- | python3 -m json.tool | less
```

## 目录结构

```
.
├── Dockerfile              # python:3.11-slim + gunicorn，含健康检查
├── docker-compose.yml      # 一键启动，映射 8000
├── requirements.txt        # Flask 3.1.3 / gunicorn 27.0.1
├── app/
│   ├── __init__.py
│   ├── simulator.py        # 核心仿真引擎（校验 + 分块事件调度 + 基线 + 汇总）
│   ├── scenario.py         # 内置示例批次与默认 A/B 方案
│   ├── web.py              # Flask 路由：/、/api/health、/api/defaults、/api/simulate
│   ├── templates/index.html
│   └── static/{app.js,style.css}
├── tests/test_simulator.py # 12 个用例：跨周期、超时、策略、预留、60 例随机等价、API
├── scripts/run_tests.sh
└── docs/VERIFICATION.md    # 实测结果与余项
```

## 测试

```bash
pip install -r requirements.txt
bash scripts/run_tests.sh
# 或：python3 -m unittest discover -s tests -v
```

实测 18 个用例全部通过（含回收口径的晚到预览、混合跨周期借用、120 例随机
不变量、勾选校验、截断标记）；关键实测数字、jsdom 前端冒烟与对照实验见
[`docs/VERIFICATION.md`](docs/VERIFICATION.md)。

## 已知边界 / 余项

- 本仓库交付时所在沙箱无 Docker，Compose 未在该处实跑（入口已用同版本
  gunicorn 验证）；在有 Docker 的主机上 `docker compose up --build` 即可。
- 仿真为确定性毫秒模型，未建模真实调度/IO 开销；结论用于档位相对比较。
- 硬预留默认是“不借用”保守口径；勾选“回收预留额度”后改为保留槽位 + 工作
  保持借用（预览可在截止内推迟、原按时预览不劣化、缩图不晚完工），仅支持
  `0 < reserve < quota` 的留额度方案；`reserve=0` 或 `reserve=quota` 时勾选
  会被前后端共同拒绝。
- 页面固定两组方案编辑卡（API 已支持最多 4 组），暂无结果导出/存档。
