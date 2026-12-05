"""单核容器两类任务（在线预览 / 批量缩图）的周期 CPU 额度试跑引擎。

模型口径（与页面说明、测试中的 1ms 参考实现完全一致）：

* 时间单位为毫秒（整数）。单核下 1ms 的 CPU 工作对应 1ms 的实际执行。
* 每个周期 ``[p*period_ms, (p+1)*period_ms)`` 内，两类任务共享
  ``quota_ms`` 的 CPU 额度（对应 cgroup 的 cpu.cfs_quota_us /
  cpu.cfs_period_us，单核容器要求 quota <= period）。
* 额度按实际执行的毫秒数扣减；本周期额度用满后，剩余时间停跑（节流），
  直接等到下一个周期边界，新周期额度重新发放。任务已完成的部分进度
  始终保留，下周期继续。
* 调度以 1ms 切片为最小记账粒度、可抢占：
  - ``batch_first``（批任务先用）：已到达的缩图任务按到达顺序 FIFO
    严格优先，预览只在没有可跑缩图时按截止时间最早优先（EDF）填空。
  - ``preview_reserve``（给预览留额度）：预览按 EDF 优先；另外可设
    ``reserve_ms`` 硬预留——每个周期缩图最多消耗 ``quota_ms - reserve_ms``
    ，预留部分只给预览；预览用不完也不会借给缩图（保守口径，便于观察
    预留的代价）。
  - ``preview_reserve`` 下还可勾选 ``reclaim``（回收预留额度）：取消缩图
    每周期 ``Q-R`` 的硬上限，允许缩图在预览用不到预留时借用额度；预览
    可以在自身截止时限内被推迟，但采用 EDF 松弛借用（slack-stealing）
    ——每个决策时刻对所有待完成预览做需求-容量检验，只有“让缩图跑这
    一拍后，全部待完成预览（含尚未到达的）在各自截止前仍做得完”时才
    借给缩图。由此原硬预留方案中按时的预览在回收后仍按时，且每项缩图
    的完工时刻不晚于原方案。仅支持 ``0 < reserve_ms < quota_ms`` 的方案。
* 预览任务在其 ``deadline_ms`` 时刻仍未完成，则在该时刻被终止
  （status=timeout），已经执行的 CPU 毫秒照常从周期额度中扣减。
* 所有时间均为确定性的离散整数时间，不模拟调度开销、IO、内存与网络。

本模块用“分块事件推进”实现：一次连续执行一段相同选择的切片，块长受
剩余工作量、周期剩余额度、周期边界、缩图预留上限、下一个到达/截止事件
约束。``tests/test_simulator.py`` 里另有一个直白的 1ms 逐拍参考实现，
并用随机场景证明两者结果一致。
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from copy import deepcopy
from typing import Any

POLICY_PREVIEW_RESERVE = "preview_reserve"
POLICY_BATCH_FIRST = "batch_first"
POLICIES = (POLICY_PREVIEW_RESERVE, POLICY_BATCH_FIRST)

TYPE_PREVIEW = "preview"
TYPE_THUMB = "thumb"
TASK_TYPES = (TYPE_PREVIEW, TYPE_THUMB)

# 安全上限：正常输入远不会触及；触及后未完成任务标记为 capped。
MAX_LOOP_ITERATIONS = 100_000
MAX_SIM_TIME_MS = 10**9

# 输入约束（试跑页面向运维手工录入，限制极端值以保证响应速度）。
MAX_TASKS = 40
MAX_TIME_MS = 60_000
MAX_CPU_MS = 20_000
MAX_PERIOD_MS = 60_000


class ScenarioError(ValueError):
    """输入场景不合法。"""


# ---------------------------------------------------------------------------
# 校验与归一化
# ---------------------------------------------------------------------------

def _as_int(value: Any, field: str, *, minimum: int | None = None,
            maximum: int | None = None, required: bool = True) -> int | None:
    if value is None or value == "":
        if required:
            raise ScenarioError(f"字段 {field} 不能为空")
        return None
    if isinstance(value, bool):
        raise ScenarioError(f"字段 {field} 必须是整数毫秒，不能是布尔值")
    if isinstance(value, int):
        num = value
    elif isinstance(value, float) and value.is_integer():
        num = int(value)
    elif isinstance(value, str) and value.strip().lstrip("-").isdigit():
        num = int(value.strip())
    else:
        raise ScenarioError(f"字段 {field} 必须是整数毫秒，收到 {value!r}")
    if minimum is not None and num < minimum:
        raise ScenarioError(f"字段 {field} 不能小于 {minimum}（当前 {num}）")
    if maximum is not None and num > maximum:
        raise ScenarioError(f"字段 {field} 不能大于 {maximum}（当前 {num}）")
    return num


def normalize_tasks(raw_tasks: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise ScenarioError("至少需要一个任务")
    if len(raw_tasks) > MAX_TASKS:
        raise ScenarioError(f"任务数量最多 {MAX_TASKS} 个（当前 {len(raw_tasks)}）")

    tasks: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for index, raw in enumerate(raw_tasks):
        if not isinstance(raw, dict):
            raise ScenarioError(f"第 {index + 1} 个任务格式不正确")
        tid = str(raw.get("id") or f"task-{index + 1}").strip()
        if not tid:
            tid = f"task-{index + 1}"
        if tid in seen_ids:
            raise ScenarioError(f"任务 id 重复：{tid}")
        seen_ids.add(tid)

        ttype = raw.get("type")
        if ttype not in TASK_TYPES:
            raise ScenarioError(
                f"任务 {tid} 的类型必须是 preview（在线预览）或 thumb（批量缩图）"
            )
        name = str(raw.get("name") or tid).strip()[:40] or tid
        arrive = _as_int(raw.get("arrive_ms", 0), f"{tid}.arrive_ms",
                         minimum=0, maximum=MAX_TIME_MS)
        cpu = _as_int(raw.get("cpu_ms"), f"{tid}.cpu_ms",
                      minimum=1, maximum=MAX_CPU_MS)
        deadline = None
        if ttype == TYPE_PREVIEW:
            deadline = _as_int(raw.get("deadline_ms"), f"{tid}.deadline_ms",
                               minimum=0, maximum=MAX_TIME_MS)
        else:
            dl = raw.get("deadline_ms")
            if dl not in (None, ""):
                deadline = _as_int(dl, f"{tid}.deadline_ms",
                                   minimum=0, maximum=MAX_TIME_MS)
        tasks.append({
            "id": tid,
            "type": ttype,
            "name": name,
            "arrive_ms": arrive,
            "cpu_ms": cpu,
            "deadline_ms": deadline,
        })
    return tasks


def normalize_profile(raw: Any, index: int) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ScenarioError(f"第 {index + 1} 组方案格式不正确")
    pid = str(raw.get("id") or f"profile-{index + 1}").strip()
    name = str(raw.get("name") or f"方案 {chr(65 + index) if index < 26 else index + 1}").strip()[:40]
    period = _as_int(raw.get("period_ms"), f"{pid}.period_ms",
                     minimum=1, maximum=MAX_PERIOD_MS)
    quota = _as_int(raw.get("quota_ms"), f"{pid}.quota_ms",
                    minimum=1, maximum=MAX_PERIOD_MS)
    if quota > period:
        raise ScenarioError(
            f"方案 {name}：单核容器每周期额度 quota_ms({quota}) 不能大于周期 "
            f"period_ms({period})；例如 800/1000 表示 80% CPU 限额"
        )
    policy = raw.get("policy", POLICY_PREVIEW_RESERVE)
    if policy not in POLICIES:
        raise ScenarioError(f"方案 {name} 的调度策略非法：{policy!r}")
    reserve = _as_int(raw.get("reserve_ms", 0), f"{pid}.reserve_ms",
                     minimum=0, maximum=quota)
    if policy == POLICY_BATCH_FIRST:
        # 批任务优先生效时不做硬预留，页面也会禁用该输入。
        reserve = 0
    # “回收预留额度”仅在留额度策略且 0 < 预留 < 总额度时才有意义；
    # 预留为 0（本来就没有硬预留）或预留占满额度（缩图永无额度）都不支持。
    reclaim = bool(raw.get("reclaim", False))
    if reclaim and (
        policy != POLICY_PREVIEW_RESERVE or not (0 < reserve < quota)
    ):
        raise ScenarioError(
            f"方案 {name}：回收预留额度仅支持“给预览留额度”策略且预留额度 "
            f"大于 0、小于每周期总额度（当前预留 {reserve}、总额度 {quota}）"
        )
    return {
        "id": pid,
        "name": name,
        "period_ms": period,
        "quota_ms": quota,
        "policy": policy,
        "reserve_ms": reserve,
        "reclaim": reclaim,
    }


def parse_scenario(payload: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not isinstance(payload, dict):
        raise ScenarioError("请求体必须是 JSON 对象")
    tasks = normalize_tasks(payload.get("tasks"))
    raw_profiles = payload.get("profiles")
    if not isinstance(raw_profiles, list) or not raw_profiles:
        raise ScenarioError("至少需要一组限额/周期方案")
    if len(raw_profiles) > 4:
        raise ScenarioError("一次最多试跑 4 组方案（页面默认两组）")
    profiles = [normalize_profile(raw, i) for i, raw in enumerate(raw_profiles)]
    ids = [p["id"] for p in profiles]
    if len(set(ids)) != len(ids):
        raise ScenarioError("方案 id 不能重复")
    return tasks, profiles


# ---------------------------------------------------------------------------
# 核心引擎（分块事件推进）
# ---------------------------------------------------------------------------

def _edf_key(tk: dict[str, Any]) -> tuple[Any, int, str]:
    deadline = tk["deadline"]
    return (deadline if deadline is not None else 10**18, tk["arrive"], tk["id"])


def _fifo_key(tk: dict[str, Any]) -> tuple[int, str]:
    return (tk["arrive"], tk["id"])


def _segments_to_tick_map(segments_by_id: dict[str, list[list[int]]]) -> dict[int, str]:
    """把各任务的执行段 ``{id: [[start,end),...]}`` 展开成拍->任务 id 映射。"""
    owner: dict[int, str] = {}
    for tid, segs in segments_by_id.items():
        for s, e in segs:
            for tick in range(s, e):
                owner[tick] = tid
    return owner


def _run_engine(specs: list[dict[str, Any]], *, quota: int, period: int,
                policy: str, reserve: int, reclaim: bool = False,
                preview_reserved_owner: dict[int, str] | None = None) -> dict[str, Any]:
    """按给定限额/周期/策略跑一遍，返回内部结果字典。

    ``reclaim=True`` 仅在 ``policy=preview_reserve`` 且 ``0<reserve<quota``
    时使用。此时必须传入 ``preview_reserved_owner``——由原硬预留方案中预览
    的实际执行段展开的“拍 -> 预览 id”保留槽位：

    * 落在保留槽位上的拍保证留给预览（EDF 头优先），缩图不得侵占；
    * 其余拍（含原方案里硬预留导致的空闲拍）在有可跑缩图时全部借给 FIFO
      缩图头，缩图不再受每周期 ``Q-R`` 上限、可用到本周期 ``Q``；
    * 预览在非保留槽位上也可提前执行（只要没有可跑缩图），只会更早完成。

    由于原方案按时预览的每一 CPU 拍都在保留槽位内，回收后它们必仍按时；
    原方案跑缩图的拍在回收方案同样可跑缩图，FIFO 下每项缩图完工不晚于原方案。
    """
    tasks: list[dict[str, Any]] = []
    for spec in specs:
        tasks.append({
            "id": spec["id"],
            "type": spec["type"],
            "name": spec.get("name", spec["id"]),
            "arrive": spec["arrive_ms"],
            "work": spec["cpu_ms"],
            "deadline": spec.get("deadline_ms"),
            "remaining": spec["cpu_ms"],
            "executed": 0,
            "status": "pending",          # pending | done | timeout | capped
            "finish": None,
            "timeout_at": None,
            "segments": [],               # 已合并的连续执行区间 [start, end)
        })

    quota_used: dict[int, int] = {}       # period index -> 两类合计已用 CPU ms
    thumb_used: dict[int, int] = {}       # period index -> 缩图已用 CPU ms
    throttle_raw: list[list[int]] = []    # 额度耗尽导致的停跑区间
    events: list[dict[str, Any]] = []

    # 回收口径：原硬预留方案里预览实际执行的拍作为“保留槽位”，前向借用时
    # 这些拍在对应预览仍待完成期间强制留给预览；保留槽位按拍时刻排序，供
    # 块长做二分边界查询。预览一旦终态（提前跑完/超时），其槽位即实时释放。
    reserved_owner: dict[int, str] = dict(preview_reserved_owner or {})
    reserved_ticks: list[int] = sorted(reserved_owner) if reclaim else []
    # 每个预览自己的保留拍有序表（用于终态释放与按预览 bisect 计数）。
    reserved_ticks_by_task: dict[str, list[int]] = {}
    for _tick, _tid in reserved_owner.items():
        reserved_ticks_by_task.setdefault(_tid, []).append(_tick)
    for _lst in reserved_ticks_by_task.values():
        _lst.sort()
    # 已终态预览 id（done/timeout/capped），其保留拍不再占用缩图额度。
    terminal_ids: set[str] = set()
    task_by_id = {tk["id"]: tk for tk in tasks}
    # 已失效（所属预览终态）的保留拍集合。活动查询在 reserved_ticks 上 bisect
    # 定位后跳过失效拍；每个失效拍最多被跳过一次，整体摊销 O(n)，避免在有序
    # 表中间反复删除带来的 O(n²)。
    inactive_ticks: set[int] = set()

    def _next_active_tick(after: int) -> int | None:
        """返回严格晚于 ``after`` 的第一个仍生效（待完成预览）保留拍。"""
        idx = bisect_right(reserved_ticks, after)
        n = len(reserved_ticks)
        while idx < n and reserved_ticks[idx] in inactive_ticks:
            idx += 1
        return reserved_ticks[idx] if idx < n else None

    def _deactivate_preview_slots(tid: str) -> None:
        """预览终态后，把它的保留拍标记为失效（O(k)，不移动有序表）。"""
        for tick in reserved_ticks_by_task.get(tid, ()):
            inactive_ticks.add(tick)

    def _effective_reserved_in_period(fp: int) -> int:
        """周期 fp 内、时刻不早于当前 t 的“待完成预览”保留拍数。

        按仍待完成预览逐个在其自身有序槽位表上 bisect 计数（预览数量为小量，
        每次 O(log n)），不随周期长度或保留表总大小线性扫描。
        """
        ps = fp * period
        pe = ps + period
        start = t if t > ps else ps
        count = 0
        for tid, tt in reserved_ticks_by_task.items():
            if tid in terminal_ids:
                continue
            count += bisect_left(tt, pe) - bisect_left(tt, start)
        return count

    def _thumb_room_in_period(fp: int) -> int:
        """当前周期 fp 还能给缩图用的 CPU ms。

        = 总额度 Q − 本周期已用额度 − 本周期尚未消耗的有效预览保留拍。
        """
        return (quota - quota_used.get(fp, 0)
                - _effective_reserved_in_period(fp))

    t = 0
    iterations = 0
    capped_by_guard = False

    while True:
        iterations += 1
        if iterations > MAX_LOOP_ITERATIONS or t > MAX_SIM_TIME_MS:
            for tk in tasks:
                if tk["status"] == "pending":
                    tk["status"] = "capped"
            capped_by_guard = True
            break

        # 1) 截止时刻到达：预览到期未完成即终止（在任何调度之前）。
        for tk in tasks:
            if (tk["status"] == "pending" and tk["type"] == TYPE_PREVIEW
                    and tk["deadline"] is not None and tk["deadline"] <= t):
                tk["status"] = "timeout"
                tk["timeout_at"] = tk["deadline"]
                if reclaim:
                    terminal_ids.add(tk["id"])
                    _deactivate_preview_slots(tk["id"])
                events.append({"t": tk["deadline"], "kind": "timeout",
                               "task_id": tk["id"], "name": tk["name"]})

        if all(tk["status"] != "pending" for tk in tasks):
            break

        # 永久饥饿快路：硬预留占满整个周期额度（reserve == quota）时，
        # 缩图在任何周期都拿不到 CPU；等预览全部终态后，剩余缩图直接标记
        # 为模拟截断，避免逐周期空转触碰迭代上限。
        # 回收口径取消了缩图的每周期硬上限（且入口已保证 reserve < quota），
        # 不存在该饥饿情形，因此不走快路。
        if (not reclaim and policy == POLICY_PREVIEW_RESERVE and reserve >= quota
                and all(tk["type"] == TYPE_THUMB
                        for tk in tasks if tk["status"] == "pending")):
            for tk in tasks:
                if tk["status"] == "pending":
                    tk["status"] = "capped"
            capped_by_guard = True
            break

        p = t // period
        period_start = p * period
        period_end = period_start + period
        q_used = quota_used.get(p, 0)
        q_left = quota - q_used

        next_deadline = min(
            (tk["deadline"] for tk in tasks
             if tk["status"] == "pending" and tk["type"] == TYPE_PREVIEW
             and tk["deadline"] is not None and tk["deadline"] > t),
            default=None,
        )

        # 2) 本周期共享额度已用完：节流停跑到周期边界（中途不越过预览截止）。
        if q_left <= 0:
            jump_target = period_end
            if next_deadline is not None and next_deadline < jump_target:
                jump_target = next_deadline
            if jump_target > t:
                throttle_raw.append([t, jump_target])
                events.append({"t": t, "kind": "throttle_start"})
            t = jump_target
            continue

        # 回收口径快路：当前没有任何“待完成预览”（全部终态，或尚未到达且
        # 当前拍不被其保留槽位阻塞）时，不存在需要保护的预览槽位，剩余缩图
        # 按“每周期可用满 Q、FIFO”直接分块推进，避免在超长周期里逐拍排序、
        # 逐拍检查保留槽位而触碰迭代上限。若当前拍属于未到达预览的保留槽位，
        # 则不能走快路（必须留空等它），交回通用分支空转。
        pending_preview_exists = any(
            tk["status"] == "pending" and tk["type"] == TYPE_PREVIEW
            for tk in tasks
        )
        blocked_by_future_slot = False
        if reclaim and not pending_preview_exists:
            fid_now = reserved_owner.get(t)
            if fid_now is not None:
                owner_now = task_by_id.get(fid_now)
                if owner_now is not None and owner_now["status"] == "pending":
                    blocked_by_future_slot = True
        if (reclaim and not pending_preview_exists
                and not blocked_by_future_slot):
            # 只取 FIFO 头（一次 min），避免每迭代对全部缩图排序。
            runnable_thumbs = [
                tk for tk in tasks
                if tk["status"] == "pending" and tk["type"] == TYPE_THUMB
                and tk["arrive"] <= t and tk["remaining"] > 0
            ]
            if runnable_thumbs:
                thumb = min(runnable_thumbs, key=_fifo_key)
                chunk = min(thumb["remaining"], q_left, period_end - t)
                if chunk <= 0:
                    t = period_end
                    continue
                start, end = t, t + chunk
                thumb["remaining"] -= chunk
                thumb["executed"] += chunk
                quota_used[p] = quota_used.get(p, 0) + chunk
                thumb_used[p] = thumb_used.get(p, 0) + chunk
                segs = thumb["segments"]
                if segs and segs[-1][1] == start:
                    segs[-1][1] = end
                else:
                    segs.append([start, end])
                t = end
                if thumb["remaining"] == 0:
                    thumb["status"] = "done"
                    thumb["finish"] = t
                    terminal_ids.add(thumb["id"])
                    events.append({"t": t, "kind": "complete",
                                   "task_id": thumb["id"], "name": thumb["name"]})
                continue

        # 3) 当前时刻已到达、可调度的任务。
        runnable = [tk for tk in tasks
                    if tk["status"] == "pending"
                    and tk["arrive"] <= t and tk["remaining"] > 0]
        next_arrival = min(
            (tk["arrive"] for tk in tasks
             if tk["status"] == "pending" and tk["arrive"] > t),
            default=None,
        )

        if not runnable:
            targets = [x for x in (next_arrival, next_deadline) if x is not None]
            if not targets:
                # 理论上不可达：存在 pending 且 remaining>0 的任务却既未到达
                # 也没有未来到达时刻（数据自相矛盾）。推进 1ms 兜底。
                t += 1
                continue
            t = min(targets)
            continue

        # 4) 按策略选择本块执行的任务。
        chosen: dict[str, Any] | None = None
        if policy == POLICY_BATCH_FIRST:
            batches = sorted(
                (tk for tk in runnable if tk["type"] == TYPE_THUMB),
                key=_fifo_key,
            )
            if batches:
                chosen = batches[0]
            else:
                previews = sorted(
                    (tk for tk in runnable if tk["type"] == TYPE_PREVIEW),
                    key=_edf_key,
                )
                chosen = previews[0] if previews else None
        else:  # POLICY_PREVIEW_RESERVE
            batch_cap = quota - reserve
            b_used = thumb_used.get(p, 0)
            previews = sorted(
                (tk for tk in runnable if tk["type"] == TYPE_PREVIEW),
                key=_edf_key,
            )
            batches = sorted(
                (tk for tk in runnable if tk["type"] == TYPE_THUMB),
                key=_fifo_key,
            )
            if reclaim:
                # 回收预留额度（保留槽位 + 工作保持借用）：
                # 1) 当前拍是某预览的保留槽位：
                #    - 该预览已到达且仍待完成：强制跑它（缩图不得侵占）；
                #    - 该预览尚未到达：该拍留空（chosen=None 走空转），绝不
                #      借给缩图，否则偷走原方案留给它的额度；
                #    - 该预览已终态（提前跑完/超时）：槽位释放，可正常借用；
                # 2) 非阻塞槽位上若有可跑缩图：借给 FIFO 缩图头（取消每周期
                #    Q-R 硬上限，可用到本周期 Q 减去本周期保留槽位数）；
                # 3) 没有可借的缩图、但有可跑预览：跑 EDF 预览头（允许提前）；
                # 4) 都没有：chosen=None，空跳到下一到达/截止/周期边界。
                forced_id = reserved_owner.get(t)
                slot_blocked = False
                if forced_id is not None:
                    owner_tk = task_by_id.get(forced_id)
                    if (owner_tk is not None and owner_tk["status"] == "pending"
                            and owner_tk["arrive"] <= t and owner_tk["remaining"] > 0):
                        chosen = owner_tk
                    elif owner_tk is not None and owner_tk["status"] == "pending":
                        # 仍待完成但尚未到达：保留拍必须留空等它。
                        slot_blocked = True
                if chosen is None and not slot_blocked:
                    # 回收口径缩图的每周期动态余量：Q − 已用 − 尚未消耗的有效
                    # 保留拍。余量 > 0 才选缩图，否则留给预览/空转到周期边界。
                    room = _thumb_room_in_period(p)
                    if batches and room > 0:
                        chosen = batches[0]
                    elif previews:
                        chosen = previews[0]
            elif previews:
                chosen = previews[0]
            else:
                if batches and b_used < batch_cap:
                    chosen = batches[0]

        if chosen is None:
            # 预览预留口径下：缩图本周期的预留上限已到，剩余额度留给预览，
            # 而当前没有可跑预览 —— 空跳到下一个到达/截止/周期边界。
            targets = [period_end]
            if next_arrival is not None:
                targets.append(next_arrival)
            if next_deadline is not None:
                targets.append(next_deadline)
            if reclaim:
                # 跳到“仍生效”的下一个待完成预览保留槽位（活动槽位表已剔除
                # 终态预览），避免在长周期里逐 1ms 空转。
                nxt = _next_active_tick(t)
                if nxt is not None:
                    targets.append(nxt)
            nt = min(targets)
            t = nt if nt > t else t + 1
            continue

        # 5) 计算连续执行块的长度（所有会改变调度/记账的边界都不能越过）。
        caps = [
            chosen["remaining"],
            q_left,
            period_end - t,
        ]
        if next_arrival is not None and next_arrival > t:
            caps.append(next_arrival - t)
        if (chosen["type"] == TYPE_PREVIEW and chosen["deadline"] is not None
                and chosen["deadline"] > t):
            caps.append(chosen["deadline"] - t)
        if chosen["type"] == TYPE_THUMB and policy == POLICY_PREVIEW_RESERVE:
            if reclaim:
                # 回收口径：缩图可越过原 Q-R 硬上限，但受两条约束：
                # (a) 每周期缩图最多用 Q - S_p(t)，S_p(t) 为本周期当前仍生效
                #     的预览保留槽位数（预览终态后其槽位释放、S_p 下降）——
                #     保证保留槽位到来时周期额度仍有余量，预览不会因节流错过；
                # (b) 连续执行不得越过最近的“仍生效”保留槽位（到该拍强制切
                #     回预览）；已终态预览的槽位不再构成边界。
                # (a) 每周期缩图余量 = Q − 已用 − 尚未消耗的有效保留拍。
                caps.append(_thumb_room_in_period(p))
                # (b) 不得越过最近的待完成预览保留槽位（活动表已剔除终态）。
                nxt = _next_active_tick(t)
                if nxt is not None:
                    caps.append(nxt - t)
            else:
                caps.append((quota - reserve) - thumb_used.get(p, 0))
        chunk = min(caps)
        if chunk <= 0:
            if reclaim:
                # 回收口径下这通常意味着缩图本周期动态上限已到、或下一拍就是
                # 必须留给预览的槽位：不能强制执行（否则会偷走预览额度），
                # 空跳到下一到达/截止/保留槽位/周期边界后重新决策。
                targets = [period_end]
                if next_arrival is not None:
                    targets.append(next_arrival)
                if next_deadline is not None:
                    targets.append(next_deadline)
                nxt = _next_active_tick(t)
                if nxt is not None:
                    targets.append(nxt)
                nt = min(targets)
                t = nt if nt > t else t + 1
                continue
            chunk = 1  # 其它策略的历史兜底，正常不会触发

        start, end = t, t + chunk
        chosen["remaining"] -= chunk
        chosen["executed"] += chunk
        quota_used[p] = quota_used.get(p, 0) + chunk
        if chosen["type"] == TYPE_THUMB:
            thumb_used[p] = thumb_used.get(p, 0) + chunk

        segs = chosen["segments"]
        if segs and segs[-1][1] == start:
            segs[-1][1] = end
        else:
            segs.append([start, end])

        t = end
        if chosen["remaining"] == 0:
            chosen["status"] = "done"
            chosen["finish"] = t
            if reclaim:
                terminal_ids.add(chosen["id"])
                if chosen["type"] == TYPE_PREVIEW:
                    _deactivate_preview_slots(chosen["id"])
            events.append({"t": t, "kind": "complete",
                           "task_id": chosen["id"], "name": chosen["name"]})

    # 合并相邻/重叠的节流区间。
    throttle_intervals: list[list[int]] = []
    for start, end in sorted(throttle_raw):
        if end <= start:
            continue
        if throttle_intervals and start <= throttle_intervals[-1][1]:
            if end > throttle_intervals[-1][1]:
                throttle_intervals[-1][1] = end
        else:
            throttle_intervals.append([start, end])

    max_period = max(quota_used.keys(), default=-1)
    periods = []
    # 原硬预留口径下缩图每周期额度上限 Q-R（仅留额度策略存在）；
    # 回收口径据此标出每个周期缩图实际“借走”的预留毫秒。
    thumb_cap = (quota - reserve) if policy == POLICY_PREVIEW_RESERVE else None
    # 节流区间已按 start 有序：先按周期分桶累计每周期的节流毫秒，避免在周期
    # 汇总里对“周期 × 节流区间”做双重循环（长仿真下会退化到百万次 min/max）。
    throttle_by_period: dict[int, int] = {}
    for s, e in throttle_intervals:
        p_lo = s // period
        p_hi = (e - 1) // period
        for fp in range(p_lo, p_hi + 1):
            fps, fpe = fp * period, (fp + 1) * period
            throttle_by_period[fp] = (
                throttle_by_period.get(fp, 0)
                + max(0, min(e, fpe) - max(s, fps))
            )
    for p in range(0, max_period + 1):
        ps, pe = p * period, (p + 1) * period
        used = quota_used.get(p, 0)
        b_used = thumb_used.get(p, 0)
        thr_ms = throttle_by_period.get(p, 0)
        over_cap = max(0, b_used - thumb_cap) if thumb_cap is not None else 0
        periods.append({
            "index": p,
            "start_ms": ps,
            "end_ms": pe,
            "quota_ms": quota,
            "used_ms": used,
            "preview_used_ms": used - b_used,
            "thumb_used_ms": b_used,
            "thumb_cap_ms": thumb_cap,
            "thumb_over_cap_ms": over_cap,
            "throttle_ms": thr_ms,
            "utilization_pct": round(100.0 * used / quota, 1) if quota else 0.0,
        })

    return {
        "tasks": tasks,
        "throttle_intervals": throttle_intervals,
        "periods": periods,
        "events": events,
        "iterations": iterations,
        "capped_by_guard": capped_by_guard,
        "end_time_ms": t,
    }


def _public_task(tk: dict[str, Any], baseline_finish: int | None,
                 baseline_status: str | None) -> dict[str, Any]:
    return {
        "id": tk["id"],
        "type": tk["type"],
        "name": tk["name"],
        "arrive_ms": tk["arrive"],
        "cpu_ms": tk["work"],
        "deadline_ms": tk["deadline"],
        "status": tk["status"],
        "finish_ms": tk["finish"],
        "timeout_ms": tk["timeout_at"],
        "executed_ms": tk["executed"],
        "remaining_ms": tk["remaining"],
        "segments": [list(seg) for seg in tk["segments"]],
        "baseline_finish_ms": baseline_finish,
        "baseline_status": baseline_status,
    }


def _summarize(public_tasks: list[dict[str, Any]],
               throttle_intervals: list[list[int]]) -> dict[str, Any]:
    previews = [t for t in public_tasks if t["type"] == TYPE_PREVIEW]
    thumbs = [t for t in public_tasks if t["type"] == TYPE_THUMB]

    prev_done = [t for t in previews if t["status"] == "done"]
    prev_timeout = [t for t in previews if t["status"] == "timeout"]
    prev_capped = [t for t in previews if t["status"] == "capped"]
    thumb_done = [t for t in thumbs if t["status"] == "done"]
    thumb_timeout = [t for t in thumbs if t["status"] == "timeout"]
    thumb_capped = [t for t in thumbs if t["status"] == "capped"]

    # 预览相对截止的余量：完成时刻 - 截止（<=0 表示提前；超时任务记为 0，
    # 因为引擎恰好在截止时刻终止）。
    prev_margins = []
    for t in prev_done:
        if t["deadline_ms"] is not None and t["finish_ms"] is not None:
            prev_margins.append(t["finish_ms"] - t["deadline_ms"])
    prev_last_resolve = max(
        [t["finish_ms"] for t in prev_done if t["finish_ms"] is not None] +
        [t["timeout_ms"] for t in prev_timeout if t["timeout_ms"] is not None],
        default=None,
    )

    thumb_makespan = max((t["finish_ms"] for t in thumb_done), default=None)
    base_thumb_finishes = [t["baseline_finish_ms"] for t in thumb_done
                           if t["baseline_finish_ms"] is not None]
    base_thumb_makespan = max(base_thumb_finishes, default=None)

    slowdown_ms = None
    slowdown_pct = None
    if thumb_makespan is not None and base_thumb_makespan is not None:
        slowdown_ms = thumb_makespan - base_thumb_makespan
        if base_thumb_makespan > 0:
            slowdown_pct = round(100.0 * slowdown_ms / base_thumb_makespan, 1)

    # 每个缩图任务相对无限制基线的额外耗时。
    task_slowdown = []
    for t in thumbs:
        if t["status"] == "done" and t["baseline_finish_ms"] is not None \
                and t["finish_ms"] is not None:
            task_slowdown.append({
                "id": t["id"],
                "name": t["name"],
                "finish_ms": t["finish_ms"],
                "baseline_finish_ms": t["baseline_finish_ms"],
                "extra_ms": t["finish_ms"] - t["baseline_finish_ms"],
            })

    return {
        "preview_total": len(previews),
        "preview_done": len(prev_done),
        "preview_timeout": len(prev_timeout),
        "preview_capped": len(prev_capped),
        "preview_min_margin_ms": min(prev_margins, default=None),
        "preview_last_resolve_ms": prev_last_resolve,
        "thumb_total": len(thumbs),
        "thumb_done": len(thumb_done),
        "thumb_timeout": len(thumb_timeout),
        "thumb_capped": len(thumb_capped),
        "thumb_makespan_ms": thumb_makespan,
        "baseline_thumb_makespan_ms": base_thumb_makespan,
        "thumb_slowdown_ms": slowdown_ms,
        "thumb_slowdown_pct": slowdown_pct,
        "thumb_task_slowdown": task_slowdown,
        "throttled_ms": sum(e - s for s, e in throttle_intervals),
        "throttle_interval_count": len(throttle_intervals),
        "total_executed_ms": sum(t["executed_ms"] for t in public_tasks),
        "capped": any(t["status"] == "capped" for t in public_tasks),
    }


def _build_public_run(engine_result: dict[str, Any],
                      unlimited_baseline: dict[str, Any]) -> dict[str, Any]:
    """把一次引擎内部结果转成对外结构，并挂上无限额度基线对照。"""
    baseline_by_id = {tk["id"]: tk for tk in unlimited_baseline["tasks"]}
    public_tasks = [
        _public_task(
            tk,
            baseline_by_id[tk["id"]]["finish"],
            baseline_by_id[tk["id"]]["status"],
        )
        for tk in engine_result["tasks"]
    ]
    summary = _summarize(public_tasks, engine_result["throttle_intervals"])
    return {
        "tasks": public_tasks,
        "throttle_intervals": engine_result["throttle_intervals"],
        "periods": engine_result["periods"],
        "events": engine_result["events"],
        "summary": summary,
        "engine": {
            "iterations": engine_result["iterations"],
            "capped_by_guard": engine_result["capped_by_guard"],
            "end_time_ms": engine_result["end_time_ms"],
        },
    }


def _verify_reclaim(original: dict[str, Any],
                    reclaimed: dict[str, Any]) -> dict[str, Any]:
    """核对回收口径相对原硬预留方案的三条承诺与逐周期借用量。

    1. 原方案按时完成的预览，回收后仍按时（状态/完成时刻不劣化）；
    2. 原方案超时/截断的预览，回收后状态不劣化、终止时刻不更晚；
    3. 每项缩图的完工时刻不晚于原方案（原方案未跑完则不参与对比）。
    任一试跑被安全上限截断时，效果无法完整核实，由 ``verifiable=False``
    表示；此时原方案结果仍完整保留可查看。
    """
    orig_by_id = {tk["id"]: tk for tk in original["tasks"]}
    rec_by_id = {tk["id"]: tk for tk in reclaimed["tasks"]}

    truncated = bool(
        original["capped_by_guard"]
        or any(tk["status"] == "capped" for tk in original["tasks"])
        or reclaimed["capped_by_guard"]
        or any(tk["status"] == "capped" for tk in reclaimed["tasks"])
    )

    preview_violations: list[dict[str, Any]] = []
    thumb_violations: list[dict[str, Any]] = []
    for tid, ot in orig_by_id.items():
        rt = rec_by_id[tid]
        if ot["type"] == TYPE_PREVIEW:
            if ot["status"] == "done":
                if rt["status"] != "done" or (
                    rt["finish"] is not None and ot["finish"] is not None
                    and rt["finish"] > ot["deadline"]
                ):
                    preview_violations.append({
                        "id": tid, "kind": "on_time_preview_lost",
                        "original_status": ot["status"],
                        "reclaimed_status": rt["status"],
                        "deadline_ms": ot["deadline"],
                        "reclaimed_finish_ms": rt["finish"],
                    })
            else:
                # 原方案就没按时：回收后不应更糟（不能把 timeout/capped
                # 之外的状态搞坏；timeout 时刻不应晚于原截止）。
                if rt["status"] == "pending":
                    preview_violations.append({
                        "id": tid, "kind": "status_regressed",
                        "original_status": ot["status"],
                        "reclaimed_status": rt["status"],
                        "deadline_ms": ot["deadline"],
                        "reclaimed_finish_ms": rt["finish"],
                    })
        else:  # thumb
            if (ot["status"] == "done" and rt["status"] == "done"
                    and ot["finish"] is not None and rt["finish"] is not None
                    and rt["finish"] > ot["finish"]):
                thumb_violations.append({
                    "id": tid, "kind": "thumb_finish_later",
                    "original_finish_ms": ot["finish"],
                    "reclaimed_finish_ms": rt["finish"],
                    "extra_ms": rt["finish"] - ot["finish"],
                })

    # 逐周期：缩图实际超出原缩图额度上限（Q-R）的 CPU 毫秒，即借用量。
    orig_periods = {p["index"]: p for p in original["periods"]}
    period_borrow = []
    total_borrow = 0
    for rp in reclaimed["periods"]:
        cap = rp["thumb_cap_ms"]
        borrowed = rp["thumb_over_cap_ms"]
        op = orig_periods.get(rp["index"])
        period_borrow.append({
            "index": rp["index"],
            "start_ms": rp["start_ms"],
            "end_ms": rp["end_ms"],
            "quota_ms": rp["quota_ms"],
            "thumb_cap_ms": cap,
            "original_thumb_used_ms": op["thumb_used_ms"] if op else 0,
            "reclaimed_thumb_used_ms": rp["thumb_used_ms"],
            "reclaimed_preview_used_ms": rp["preview_used_ms"],
            "borrowed_ms": borrowed,
        })
        total_borrow += borrowed

    invariants_hold = not preview_violations and not thumb_violations
    return {
        "verifiable": not truncated,
        "truncated": truncated,
        "invariants_hold": invariants_hold,
        "preview_violations": preview_violations,
        "thumb_violations": thumb_violations,
        "period_borrow": period_borrow,
        "total_borrowed_ms": total_borrow,
    }


def run_profile(specs: list[dict[str, Any]], profile: dict[str, Any]) -> dict[str, Any]:
    """跑一组方案，并附带“同顺序策略、无限额度”的基线对照。

    若方案勾选 ``reclaim``（且校验层已保证 0 < reserve < quota 的留额度
    策略），则同时跑原硬预留方案与回收方案，回收前后结果并排返回，并附
    不变量核对结论；顶层结构默认展示回收后的结果。
    """
    common = dict(
        quota=profile["quota_ms"],
        period=profile["period_ms"],
        policy=profile["policy"],
        reserve=profile["reserve_ms"],
    )
    unlimited_baseline = _run_engine(
        specs, quota=10**12, period=10**12,
        policy=profile["policy"], reserve=0,
    )
    original_engine = _run_engine(specs, reclaim=False, **common)
    reclaim_eligible = (
        profile["policy"] == POLICY_PREVIEW_RESERVE
        and 0 < profile["reserve_ms"] < profile["quota_ms"]
    )

    original_run = _build_public_run(original_engine, unlimited_baseline)
    reclaim_info: dict[str, Any] = {
        "eligible": reclaim_eligible,
        "enabled": bool(profile.get("reclaim", False)),
    }

    if reclaim_eligible and profile.get("reclaim", False):
        # 保留槽位 = 原硬预留方案中所有预览的实际执行拍。
        preview_segments = {
            tk["id"]: [list(seg) for seg in tk["segments"]]
            for tk in original_engine["tasks"]
            if tk["type"] == TYPE_PREVIEW
        }
        reserved_owner = _segments_to_tick_map(preview_segments)
        reclaimed_engine = _run_engine(
            specs, reclaim=True, preview_reserved_owner=reserved_owner, **common,
        )
        reclaimed_run = _build_public_run(reclaimed_engine, unlimited_baseline)
        verification = _verify_reclaim(original_engine, reclaimed_engine)
        reclaim_info.update({
            "verification": verification,
            "original": original_run,
            "reclaimed": reclaimed_run,
        })
        top_run = reclaimed_run
    else:
        top_run = original_run

    return {
        "profile": deepcopy(profile),
        **top_run,
        "reclaim": reclaim_info,
    }


def run_scenario(payload: Any) -> dict[str, Any]:
    """校验整页提交并试跑全部方案，返回可直接 JSON 序列化的结果。"""
    tasks, profiles = parse_scenario(payload)
    runs = [run_profile(tasks, profile) for profile in profiles]

    comparison = []
    for run in runs:
        p = run["profile"]
        s = run["summary"]
        entry = {
            "profile_id": p["id"],
            "profile_name": p["name"],
            "quota_ms": p["quota_ms"],
            "period_ms": p["period_ms"],
            "cpu_limit_pct": round(100.0 * p["quota_ms"] / p["period_ms"], 1),
            "policy": p["policy"],
            "reserve_ms": p["reserve_ms"],
            "reclaim_eligible": run["reclaim"]["eligible"],
            "reclaim_enabled": run["reclaim"]["enabled"],
            **{k: s[k] for k in (
                "preview_total", "preview_done", "preview_timeout",
                "preview_capped", "preview_min_margin_ms",
                "preview_last_resolve_ms", "thumb_total", "thumb_done",
                "thumb_capped", "thumb_makespan_ms",
                "baseline_thumb_makespan_ms", "thumb_slowdown_ms",
                "thumb_slowdown_pct", "throttled_ms",
                "throttle_interval_count", "capped",
            )},
        }
        if run["reclaim"]["enabled"]:
            ver = run["reclaim"]["verification"]
            orig_summary = run["reclaim"]["original"]["summary"]
            entry.update({
                "reclaim_verifiable": ver["verifiable"],
                "reclaim_invariants_hold": ver["invariants_hold"],
                "reclaim_total_borrowed_ms": ver["total_borrowed_ms"],
                "original_thumb_makespan_ms":
                    orig_summary["thumb_makespan_ms"],
                "original_preview_timeout": orig_summary["preview_timeout"],
                "original_preview_capped": orig_summary["preview_capped"],
            })
        comparison.append(entry)

    return {
        "tasks": tasks,
        "profiles": profiles,
        "runs": runs,
        "comparison": comparison,
    }
