"""控制器调和循环：以“轮（round）”为单位推进补跑。

每一轮：

1. 先做**本地过期清扫**：已到点但未建成、且当前虚拟时钟已超过补跑截止时刻的
   计划点，直接标记 ``skipped_expired``（不消耗 API 额度）。
   **例外**：已经发出过创建、只等查证归属的计划点（``verification_pending``）
   不过期——即使过了补跑时限，也要把已经发生的 409/冲突核实清楚。
2. 按 UTC 顺序取出到点且可重试的计划点。其中 ``verification_pending``
   （待核查）排在最前，并且**只查证、绝不再次 POST 创建**。
3. 普通计划点先 ``查询``（按 slot-uid 标签，作用域为本命名空间）再决定是否
   ``创建``；每一次 API 调用（查询/查证/创建）都计入本轮 ``quota``，
   额度用尽立即停止，剩余动作留到下一轮。
4. 故障与冲突语义：
   - 创建前断开        -> 计划点 ``failed``，下轮重新查询后创建；
   - 建成后丢回执      -> 计划点 ``uncertain``，下轮先查询对账，发现已存在即
                          标记 ``created``，不再创建（每时刻最多一个 Job）；
   - 409 且凭据充分、占用者就是本 slot -> 记 ``created``，展示占用者实际名称；
   - 409 且凭据充分、占用者是**别的计划点** -> 记 ``conflict_name_taken``
                          （终态，报冲突），其余计划点照剩余额度继续补跑；
   - 409 但响应证据不足 -> 记 ``verification_pending``（待核查），
                          下轮只做 GET 查证，不再发创建请求；
   - 409 恰好把额度用完：只要 409 响应自带充分凭据，当轮即可定案，
                          不需要再额外出查证调用。
"""

from __future__ import annotations

import json
from typing import Any, Protocol

from .controller_db import ControllerStore
from .k8s_client import (
    AlreadyExists,
    K8sClientError,
    ReceiptLostAfterCommit,
    SimulatedDisconnect,
    build_job_manifest,
)
from .timeplan import parse_iso_utc, to_iso_utc

# 终态：不会再被任何轮次处理
TERMINAL_STATUSES = {"created", "skipped_expired", "conflict_name_taken"}
# 可重试：正常“先查后建”流程
RETRYABLE_STATUSES = {"scheduled", "failed", "uncertain"}
# 待核查：只查证、绝不再次创建（409 证据不足时进入）
VERIFY_ONLY_STATUSES = {"verification_pending"}


class K8sClientProtocol(Protocol):
    def find_slot_job(self, slot: dict[str, Any], namespace: str) -> dict[str, Any] | None: ...

    def get_job_by_name(self, name: str, namespace: str) -> dict[str, Any] | None: ...

    def create_job(self, slot: dict[str, Any], namespace: str,
                   manifest: dict[str, Any] | None = ...) -> dict[str, Any]: ...


def _config_deadline(config: dict[str, Any]) -> Any:
    return parse_iso_utc(config["catchup_deadline_utc"])


def run_round(
    store: ControllerStore,
    client: K8sClientProtocol,
    quota: int,
    now: Any,
    note: str | None = None,
) -> dict[str, Any]:
    """执行一轮调和，返回轮次详情（含调用台账与各计划点结果）。"""
    if quota < 1:
        raise ValueError("quota 必须 >= 1")
    now_dt = parse_iso_utc(now) if not hasattr(now, "tzinfo") else now
    now_iso = to_iso_utc(now_dt)
    config = store.get_config()
    if config is None:
        raise RuntimeError("演练尚未初始化：请先 POST /api/drill/config")
    namespace = config.get("namespace", "inspection")
    deadline = _config_deadline(config)

    round_id = store.create_round(quota=quota, virtual_start=now_iso, note=note)
    used = 0
    outcomes: list[dict[str, Any]] = []
    counts = {"created": 0, "reconciled": 0, "skipped_expired": 0,
              "failed": 0, "uncertain": 0, "conflict": 0,
              "verification_pending": 0, "waiting_quota": 0}
    round_status = "completed"

    def new_seq() -> int:
        return used + 1

    # ------------------------------------------------- 1) 过期清扫（本地决策）
    for slot in store.list_slots():
        if slot["status"] in TERMINAL_STATUSES:
            continue
        # 待核查点不过期：已经发出过创建并拿到 409，即使过了补跑时限
        # 也要把“到底建成没有 / 名字被谁占了”核实清楚。
        if slot["status"] in VERIFY_ONLY_STATUSES:
            continue
        sched = parse_iso_utc(slot["utc_scheduled"])
        if sched <= now_dt and now_dt > deadline:
            store.update_slot(
                slot["slot_uid"],
                status="skipped_expired",
                last_result="expired",
                last_error=f"当前虚拟时间 {now_iso} 已超过补跑截止 {to_iso_utc(deadline)}",
            )
            counts["skipped_expired"] += 1
            outcomes.append({
                "slot_uid": slot["slot_uid"],
                "job_name": slot["job_name"],
                "utc_scheduled": slot["utc_scheduled"],
                "action": "expire_without_api_call",
                "status": "skipped_expired",
                "calls_in_slot": 0,
            })

    # ------------------------------------------------- 2) 逐点查询/创建/查证
    # 待核查点优先（只查证、不创建），其次才是普通可重试点；各自按 UTC 排序。
    all_slots = store.list_slots()
    verify_candidates = sorted(
        (s for s in all_slots
         if parse_iso_utc(s["utc_scheduled"]) <= now_dt
         and s["status"] in VERIFY_ONLY_STATUSES),
        key=lambda s: s["utc_scheduled"],
    )
    retry_candidates = sorted(
        (s for s in all_slots
         if parse_iso_utc(s["utc_scheduled"]) <= now_dt
         and s["status"] in RETRYABLE_STATUSES),
        key=lambda s: s["utc_scheduled"],
    )
    candidates = verify_candidates + retry_candidates

    for slot in candidates:
        if used >= quota:
            round_status = "quota_exhausted"
            counts["waiting_quota"] += 1
            outcomes.append({
                "slot_uid": slot["slot_uid"],
                "job_name": slot["job_name"],
                "utc_scheduled": slot["utc_scheduled"],
                "action": "not_started_due_to_quota",
                "status": slot["status"],
                "calls_in_slot": 0,
            })
            continue

        if slot["status"] in VERIFY_ONLY_STATUSES:
            outcome = _verify_slot(
                store=store, client=client, slot=slot, namespace=namespace,
                round_id=round_id, quota=quota, used_holder=[used], now_iso=now_iso,
            )
        else:
            outcome = _process_slot(
                store=store, client=client, slot=slot, namespace=namespace,
                round_id=round_id, quota=quota, used_holder=[used], now_iso=now_iso,
            )
        used = outcome.pop("_calls_used")
        outcomes.append(outcome)
        if outcome.get("outcome") == "waiting_for_quota":
            round_status = "quota_exhausted"
        key = outcome.get("count_key")
        if key:
            counts[key] = counts.get(key, 0) + 1

    summary = (
        f"quota={quota} calls_used={used} "
        f"created={counts['created']} reconciled={counts['reconciled']} "
        f"skipped_expired={counts['skipped_expired']} "
        f"failed={counts['failed']} uncertain={counts['uncertain']} "
        f"conflict={counts['conflict']} verification_pending={counts['verification_pending']} "
        f"waiting_quota={counts['waiting_quota']} status={round_status}"
    )
    store.finish_round(round_id, status=round_status, calls_used=used,
                       summary=summary, virtual_end=now_iso)

    return {
        "round": store.get_round(round_id),
        "calls": store.list_calls(round_id),
        "outcomes": outcomes,
        "counts": counts,
        "summary": summary,
    }


def _process_slot(
    *,
    store: ControllerStore,
    client: K8sClientProtocol,
    slot: dict[str, Any],
    namespace: str,
    round_id: int,
    quota: int,
    used_holder: list[int],
    now_iso: str,
) -> dict[str, Any]:
    """处理单个计划点；通过 ``used_holder[0]`` 回写本轮已用调用数。"""
    uid = slot["slot_uid"]
    query_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"

    def used() -> int:
        return used_holder[0]

    def bump() -> int:
        used_holder[0] += 1
        return used_holder[0]

    # ---------------------------------------------------------- 查询
    if used() >= quota:
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": slot["status"],
            "calls_in_slot": 0, "_calls_used": used(), "count_key": "waiting_quota",
        }

    seq = bump()
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="query", op="list_jobs", slot_uid=uid,
        method="GET", path=query_path, request_body=None, virtual_time=now_iso,
    )
    existing: dict[str, Any] | None = None
    try:
        existing = client.find_slot_job(slot, namespace)
        store.finish_call(call_id, result="ok_found" if existing else "ok_empty", http_status=200)
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "query_failed", "status": "failed",
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }

    if existing is not None:
        actual_name = (existing.get("metadata", {}) or {}).get("name", slot["job_name"])
        store.update_slot(
            uid, status="created", job_name_actual=actual_name,
            created_round_id=round_id, last_result="reconciled_by_query",
            last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "created_reconciled", "status": "created",
            "job_name_actual": actual_name, "calls_in_slot": 1,
            "_calls_used": used(), "count_key": "reconciled",
        }

    # ---------------------------------------------------------- 创建
    if used() >= quota:
        # 查询恰好花掉最后一个额度：创建留到下一轮
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": slot["status"],
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "waiting_quota",
        }

    seq = bump()
    manifest = build_job_manifest(slot, store.get_config() or {})
    create_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="create", op="create_job", slot_uid=uid,
        method="POST", path=create_path,
        request_body=json.dumps(manifest, ensure_ascii=False), virtual_time=now_iso,
    )
    try:
        job = client.create_job(slot, namespace, manifest)
        name = (job.get("metadata", {}) or {}).get("name", slot["job_name"])
        store.finish_call(call_id, result="ok", http_status=201)
        store.update_slot(
            uid, status="created", job_name_actual=name, created_round_id=round_id,
            attempts=slot["attempts"] + 1, last_result="created", last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "created", "status": "created", "job_name_actual": name,
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "created",
        }
    except SimulatedDisconnect as exc:
        store.finish_call(
            call_id, result=exc.code, http_status=None, detail=str(exc), request_sent=False,
        )
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "disconnect_before_persist", "status": "failed",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }
    except ReceiptLostAfterCommit as exc:
        store.finish_call(
            call_id, result=exc.code, http_status=exc.http_status or 201, detail=str(exc),
        )
        store.update_slot(
            uid, status="uncertain", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "receipt_lost_uncertain", "status": "uncertain",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "uncertain",
            "error": str(exc),
        }
    except AlreadyExists as exc:
        store.finish_call(
            call_id, result="already_exists", http_status=409, detail=str(exc),
        )
        return _decide_on_409(
            store=store, client=client, slot=slot, namespace=namespace,
            round_id=round_id, exc=exc, used=used(), calls_in_slot=2,
        )
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        store.update_slot(
            uid, status="failed", attempts=slot["attempts"] + 1,
            last_error=str(exc), last_result=exc.code,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "create_failed", "status": "failed",
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "failed",
            "error": str(exc),
        }


def _slot_uid_of(job: dict[str, Any] | None) -> str | None:
    if not job:
        return None
    labels = (job.get("metadata", {}) or {}).get("labels", {}) or {}
    return labels.get("drill/slot-uid")


def _name_of(job: dict[str, Any] | None, fallback: str) -> str:
    if not job:
        return fallback
    return (job.get("metadata", {}) or {}).get("name", fallback) or fallback


def _decide_on_409(
    *,
    store: ControllerStore,
    client: K8sClientProtocol,
    slot: dict[str, Any],
    namespace: str,
    round_id: int,
    exc: AlreadyExists,
    used: int,
    calls_in_slot: int,
) -> dict[str, Any]:
    """根据 409 携带的占用者证据决定归属；证据不足则转待核查。

    定案只依赖 409 响应自带凭据（不需要额外额度）：

    * 占用者 slot-uid == 本 slot，且命名空间一致 -> 本计划点确已建成；
    * 占用者是别的 slot-uid，或占用发生在别的命名空间之外的同名冲突
      （本模拟中 409 只会来自本命名空间）-> 名字被别的计划点占用，报冲突。
    """
    uid = slot["slot_uid"]
    base = {
        "slot_uid": uid, "job_name": slot["job_name"],
        "utc_scheduled": slot["utc_scheduled"], "_calls_used": used,
    }
    if not exc.has_evidence:
        # 凭据不足：绝不猜成“建成”，转待核查，下轮只查证、不再 POST
        store.update_slot(
            uid, status="verification_pending", attempts=slot["attempts"] + 1,
            last_result="already_exists_unverified",
            last_error=(
                f"创建收到 409 但响应缺少占用者归属信息：{exc}；"
                "已转为待核查，下轮只做 GET 查证，不再发创建请求"
            ),
        )
        return {
            **base,
            "outcome": "conflict_unverified_pending", "status": "verification_pending",
            "calls_in_slot": calls_in_slot, "count_key": "verification_pending",
            "error": str(exc),
        }

    evidence_ns = exc.existing_namespace or namespace
    if exc.existing_slot_uid == uid and evidence_ns == namespace:
        actual_name = exc.existing_name or slot["job_name"]
        store.update_slot(
            uid, status="created", job_name_actual=actual_name,
            created_round_id=round_id, attempts=slot["attempts"] + 1,
            last_result="created_via_409", last_error=None,
        )
        return {
            **base,
            "outcome": "created_already_exists", "status": "created",
            "job_name_actual": actual_name,
            "calls_in_slot": calls_in_slot, "count_key": "reconciled",
        }

    # 名字被别的计划点（或别的 slot-uid）占用：报冲突，终态
    actual_name = exc.existing_name or slot["job_name"]
    detail = (
        f"Job 名 {slot['job_name']} 在命名空间 {namespace} 内已被别的计划点占用："
        f"actual_name={actual_name}, existing_slot_uid={exc.existing_slot_uid}, "
        f"namespace={evidence_ns}"
    )
    store.update_slot(
        uid, status="conflict_name_taken", job_name_actual=actual_name,
        attempts=slot["attempts"] + 1,
        last_result="conflict_name_taken", last_error=detail,
    )
    return {
        **base,
        "outcome": "conflict_name_taken", "status": "conflict_name_taken",
        "job_name_actual": actual_name,
        "existing_slot_uid": exc.existing_slot_uid,
        "calls_in_slot": calls_in_slot, "count_key": "conflict",
        "error": detail,
    }


def _verify_slot(
    *,
    store: ControllerStore,
    client: K8sClientProtocol,
    slot: dict[str, Any],
    namespace: str,
    round_id: int,
    quota: int,
    used_holder: list[int],
    now_iso: str,
) -> dict[str, Any]:
    """待核查计划点的**只查证**流程：任何情况下都不再发 POST 创建。

    查证调用同样扣 1 额度。先按 slot-uid 标签查（判断本计划点是否已建成），
    再按 Job 名 GET（判断名字被谁占用）；两者都查不到则保持待核查，下轮再查。
    """
    uid = slot["slot_uid"]
    query_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"

    def used() -> int:
        return used_holder[0]

    def bump() -> int:
        used_holder[0] += 1
        return used_holder[0]

    if used() >= quota:
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": slot["status"],
            "calls_in_slot": 0, "_calls_used": used(), "count_key": "waiting_quota",
        }

    # 1) 按 slot-uid 标签查证：本命名空间内是否已有本计划点的 Job
    seq = bump()
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="query", op="verify_slot_job", slot_uid=uid,
        method="GET", path=query_path, request_body=None, virtual_time=now_iso,
    )
    try:
        own_job = client.find_slot_job(slot, namespace)
        store.finish_call(call_id, result="ok_found" if own_job else "ok_empty", http_status=200)
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        # 查证本身失败：保持待核查，下轮继续只查证
        store.update_slot(
            uid, status="verification_pending", last_result=exc.code,
            last_error=f"查证查询失败：{exc}",
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "verify_query_failed", "status": "verification_pending",
            "calls_in_slot": 1, "_calls_used": used(),
            "count_key": "verification_pending", "error": str(exc),
        }

    if own_job is not None and _slot_uid_of(own_job) == uid:
        actual_name = _name_of(own_job, slot["job_name"])
        store.update_slot(
            uid, status="created", job_name_actual=actual_name,
            created_round_id=round_id, last_result="reconciled_by_verification",
            last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "verified_own_job_created", "status": "created",
            "job_name_actual": actual_name,
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "reconciled",
        }

    # 2) slot-uid 查不到本计划点的 Job：按名字 GET，看名字被谁占用
    if used() >= quota:
        # 额度已尽：名字占用留到下轮查证，状态维持待核查
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "waiting_for_quota", "status": "verification_pending",
            "calls_in_slot": 1, "_calls_used": used(), "count_key": "waiting_quota",
        }

    seq = bump()
    name_path = f"{query_path}/{slot['job_name']}"
    call_id = store.add_call(
        round_id=round_id, seq=seq, kind="query", op="verify_job_by_name", slot_uid=uid,
        method="GET", path=name_path, request_body=None, virtual_time=now_iso,
    )
    try:
        named_job = client.get_job_by_name(slot["job_name"], namespace)
        store.finish_call(
            call_id,
            result="ok_found" if named_job else "not_found_404",
            http_status=200 if named_job else 404,
        )
    except K8sClientError as exc:
        store.finish_call(call_id, result=exc.code, http_status=exc.http_status, detail=str(exc))
        store.update_slot(
            uid, status="verification_pending", last_result=exc.code,
            last_error=f"按名查证失败：{exc}",
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "verify_name_query_failed", "status": "verification_pending",
            "calls_in_slot": 2, "_calls_used": used(),
            "count_key": "verification_pending", "error": str(exc),
        }

    if named_job is None:
        # 名字与 slot-uid 都查不到：409 的现场已不存在（例如对象被外部清理），
        # 仍保持待核查——本流程不允许重新 POST，交给人工/后续策略处置。
        store.update_slot(
            uid, status="verification_pending", last_result="verify_found_nothing",
            last_error=(
                "查证时按 slot-uid 与 Job 名都查不到对象；409 现场已消失，"
                "维持待核查且不会自动重建"
            ),
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "verify_found_nothing", "status": "verification_pending",
            "calls_in_slot": 2, "_calls_used": used(),
            "count_key": "verification_pending",
        }

    holder_uid = _slot_uid_of(named_job)
    actual_name = _name_of(named_job, slot["job_name"])
    if holder_uid == uid:
        # 标签查询为空但按名查到了自己的 Job（标签异常等边缘情况）：确属本计划点
        store.update_slot(
            uid, status="created", job_name_actual=actual_name,
            created_round_id=round_id, last_result="reconciled_by_verification",
            last_error=None,
        )
        return {
            "slot_uid": uid, "job_name": slot["job_name"],
            "utc_scheduled": slot["utc_scheduled"],
            "outcome": "verified_own_job_created", "status": "created",
            "job_name_actual": actual_name,
            "calls_in_slot": 2, "_calls_used": used(), "count_key": "reconciled",
        }

    # 名字确实被别的计划点占用：核实冲突，终态
    detail = (
        f"查证确认 Job 名 {slot['job_name']} 在命名空间 {namespace} 内属于别的计划点："
        f"actual_name={actual_name}, holder_slot_uid={holder_uid}"
    )
    store.update_slot(
        uid, status="conflict_name_taken", job_name_actual=actual_name,
        last_result="verified_conflict_name_taken", last_error=detail,
    )
    return {
        "slot_uid": uid, "job_name": slot["job_name"],
        "utc_scheduled": slot["utc_scheduled"],
        "outcome": "verified_conflict_name_taken", "status": "conflict_name_taken",
        "job_name_actual": actual_name, "existing_slot_uid": holder_uid,
        "calls_in_slot": 2, "_calls_used": used(), "count_key": "conflict",
        "error": detail,
    }
