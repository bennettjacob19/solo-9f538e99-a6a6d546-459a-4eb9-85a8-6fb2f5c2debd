"""轮次调和逻辑测试：额度、双时刻、两类故障 + 控制器重启后的补跑/对账/去重，
以及 Job 归属判断（跨命名空间同名、409 占用者核查、待核查只查证、额度耗尽定案）。

这里用内存 FakeK8sAPI 模拟独立 API Server（Job 状态跨“控制器重启”保留），
控制器侧用真实 ControllerStore（SQLite 临时文件）；重启通过关闭并重新打开
同一个 SQLite 文件来模拟进程重启后的状态恢复。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from app.controller_db import ControllerStore
from app.k8s_client import (
    AlreadyExists,
    ReceiptLostAfterCommit,
    SimulatedDisconnect,
    build_job_manifest,
)
from app.reconcile import run_round
from app.timeplan import build_plan, parse_iso_utc

CANONICAL_CFG = {
    "timezone": "America/New_York",
    "local_time": "01:30",
    "dates": ["2026-11-01"],
    "namespace": "inspection",
    "initial_clock_utc": "2026-11-01T04:00:00+00:00",
    "outage_start_utc": "2026-11-01T05:00:00+00:00",
    "outage_end_utc": "2026-11-01T07:30:00+00:00",
    "catchup_deadline_utc": "2026-11-01T12:00:00+00:00",
}
RECOVERY_NOW = "2026-11-01T07:30:00+00:00"


class FakeK8sAPI:
    """模拟独立的 K8s API Server：Job 与 slot 索引在控制器重启后仍保留。

    判重作用域为单个命名空间：key 为 ``(namespace, name)`` 与
    ``(namespace, slot_uid)``，与修复后的模拟 API / 真实 K8s 语义一致。
    """

    def __init__(self) -> None:
        # (namespace, name) -> manifest
        self.jobs: dict[tuple[str, str], dict] = {}
        # (namespace, slot_uid) -> name
        self.slot_index: dict[tuple[str, str], str] = {}
        self.query_count = 0
        self.create_count_by_slot: dict[str, int] = {}
        self.fault: str | None = None  # 'disconnect' | 'receipt_lost'
        self.fault_armed = False
        # 置 True 时 409 不带归属 details（模拟标准 K8s 错误体）
        self.sparse_409 = False
        # 置 True 时 label 查询一律返回空（模拟“查询为空 -> 创建时已被别人占用”的竞态，
        # 这是真实环境收到 409 的典型来源）；按名 GET 仍能查到占用者
        self.hide_from_list = False

    def arm(self, mode: str) -> None:
        self.fault = mode
        self.fault_armed = True

    def seed_job(self, manifest: dict) -> None:
        """直接落一个 Job（模拟集群里别的控制器/计划点先占名）。"""
        meta = manifest["metadata"]
        ns, name = meta["namespace"], meta["name"]
        uid = meta["labels"]["drill/slot-uid"]
        self.jobs[(ns, name)] = manifest
        self.slot_index[(ns, uid)] = name

    def find_slot_job(self, slot: dict, namespace: str) -> dict | None:
        self.query_count += 1
        if self.hide_from_list:
            return None
        name = self.slot_index.get((namespace, slot["slot_uid"]))
        return self.jobs[(namespace, name)] if name else None

    def get_job_by_name(self, name: str, namespace: str) -> dict | None:
        self.query_count += 1
        return self.jobs.get((namespace, name))

    def create_job(self, slot: dict, namespace: str, manifest: dict | None = None) -> dict:
        uid = slot["slot_uid"]
        self.create_count_by_slot[uid] = self.create_count_by_slot.get(uid, 0) + 1
        if self.fault_armed and self.fault == "disconnect":
            # 请求未落库：不写任何 Job
            self.fault_armed = False
            raise SimulatedDisconnect("fake: disconnect before persist")
        manifest = manifest or build_job_manifest(slot, CANONICAL_CFG)
        name = slot["job_name"]

        # 命名空间内判重 -> 409（携带占用者证据，sparse 模式下不携带）
        holder = self.jobs.get((namespace, name))
        holder_by_uid = self.slot_index.get((namespace, uid))
        if holder is not None or holder_by_uid is not None:
            if holder is not None:
                h_meta = holder["metadata"]
                h_name, h_uid, h_ns = (
                    h_meta["name"], h_meta["labels"]["drill/slot-uid"], h_meta["namespace"]
                )
            else:
                h_name = holder_by_uid
                h_job = self.jobs[(namespace, h_name)]
                h_uid = h_job["metadata"]["labels"]["drill/slot-uid"]
                h_ns = namespace
            if self.sparse_409:
                raise AlreadyExists(name)
            raise AlreadyExists(
                name,
                existing_name=h_name,
                existing_slot_uid=h_uid,
                existing_namespace=h_ns,
                has_evidence=True,
            )

        self.jobs[(namespace, name)] = manifest
        self.slot_index[(namespace, uid)] = name
        if self.fault_armed and self.fault == "receipt_lost":
            # 已提交落库，但回执丢失
            self.fault_armed = False
            raise ReceiptLostAfterCommit("fake: receipt lost after commit")
        return manifest


@pytest.fixture()
def store(tmp_path: Path):
    db = ControllerStore(tmp_path / "controller.db")
    cfg = dict(CANONICAL_CFG)
    plan = build_plan(cfg["timezone"], cfg["local_time"], cfg["dates"])
    db.save_config(cfg, cfg["initial_clock_utc"])
    db.set_clock(RECOVERY_NOW)
    db.replace_slots(plan)
    yield db
    db.close()


def restart_controller(db: ControllerStore, tmp_path: Path) -> ControllerStore:
    """模拟控制器进程重启：关闭旧连接，用同一 DB 文件新建 store。"""
    db.close()
    return ControllerStore(tmp_path / "controller.db")


def test_dual_moments_created_with_quota_continuation(store: ControllerStore):
    api = FakeK8sAPI()
    plan = store.list_slots()
    assert [s["utc_scheduled"] for s in plan] == [
        "2026-11-01T05:30:00+00:00",
        "2026-11-01T06:30:00+00:00",
    ]

    # 第一轮额度 2：只够第一个时刻的 查询+创建
    r1 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "quota_exhausted"
    assert r1["round"]["calls_used"] == 2
    assert [c["kind"] for c in r1["calls"]] == ["query", "create"]
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    first_uid = plan[0]["slot_uid"]
    second_uid = plan[1]["slot_uid"]
    assert slots[first_uid]["status"] == "created"
    assert slots[first_uid]["job_name_actual"] == "inspect-ny-20261101t0530z"
    assert slots[second_uid]["status"] == "scheduled"
    assert {name for (ns, name) in api.jobs} == {"inspect-ny-20261101t0530z"}

    # 第二轮额度 2：第二个时刻建成
    r2 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r2["round"]["status"] == "completed"
    assert r2["round"]["calls_used"] == 2
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    assert slots[second_uid]["status"] == "created"
    assert slots[second_uid]["job_name_actual"] == "inspect-ny-20261101t0630z"

    # 两个 UTC 时刻各一个 Job，名字不同
    assert len(api.jobs) == 2
    assert api.slot_index[("inspection", first_uid)] != api.slot_index[("inspection", second_uid)]

    # 再跑一轮：全部已建成，0 调用、不重复创建
    r3 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    assert r3["round"]["calls_used"] == 0
    assert r3["round"]["status"] == "completed"
    assert len(api.jobs) == 2
    assert api.create_count_by_slot[first_uid] == 1
    assert api.create_count_by_slot[second_uid] == 1


def test_quota_one_stops_between_query_and_create(store: ControllerStore):
    api = FakeK8sAPI()
    r1 = run_round(store, api, quota=1, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "quota_exhausted"
    assert r1["round"]["calls_used"] == 1
    assert r1["calls"][0]["kind"] == "query"
    # 查询花光额度，创建留到下轮；计划点仍未建成
    slot = store.list_slots()[0]
    assert slot["status"] == "scheduled"
    assert api.jobs == {}

    r2 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r2["round"]["calls_used"] == 2
    assert store.list_slots()[0]["status"] == "created"
    assert len(api.jobs) == 1


def test_disconnect_before_persist_then_restart_catchup(store: ControllerStore, tmp_path: Path):
    api = FakeK8sAPI()
    api.arm("disconnect")

    # 额度 4：第一个时刻 查询成功 -> 创建时断开（未落库）；第二个时刻正常建成
    r1 = run_round(store, api, quota=4, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "completed"
    calls = store.list_calls(r1["round"]["id"])
    failed_create = [c for c in calls if c["result"] == "error_disconnect_before_persist"]
    assert len(failed_create) == 1
    assert failed_create[0]["request_sent"] == 0

    slots = {s["slot_uid"]: s for s in store.list_slots()}
    first_uid = store.list_slots()[0]["slot_uid"]
    second_uid = store.list_slots()[1]["slot_uid"]
    assert slots[first_uid]["status"] == "failed"
    assert slots[second_uid]["status"] == "created"
    # 断开发生在落库前：API 里只有第二个 Job
    assert {name for (ns, name) in api.jobs} == {"inspect-ny-20261101t0630z"}
    assert api.create_count_by_slot[first_uid] == 1

    # 模拟控制器重启：状态从 SQLite 恢复，API Server 原样保留
    store2 = restart_controller(store, tmp_path)
    try:
        persisted = {s["slot_uid"]: s for s in store2.list_slots()}
        assert persisted[first_uid]["status"] == "failed"
        assert persisted[second_uid]["status"] == "created"
        assert len(store2.list_rounds()) == 1

        # 重启后下一轮：查询发现第一个时刻仍无 Job -> 创建成功（补跑）
        r2 = run_round(store2, api, quota=2, now=RECOVERY_NOW)
        assert r2["round"]["calls_used"] == 2
        kinds = [(c["kind"], c["result"]) for c in r2["calls"]]
        assert kinds[0] == ("query", "ok_empty")
        assert kinds[1] == ("create", "ok")

        final = {s["slot_uid"]: s for s in store2.list_slots()}
        assert final[first_uid]["status"] == "created"
        assert final[first_uid]["job_name_actual"] == "inspect-ny-20261101t0530z"
        # 每个时刻最多一个 Job：第一个时刻总共只创建成功一次
        assert len(api.jobs) == 2
        assert api.create_count_by_slot[first_uid] == 2  # 第一次失败尝试 + 补跑成功
        assert api.slot_index[("inspection", first_uid)] == "inspect-ny-20261101t0530z"

        # 再来一轮不重复
        r3 = run_round(store2, api, quota=5, now=RECOVERY_NOW)
        assert r3["round"]["calls_used"] == 0
        assert len(api.jobs) == 2
    finally:
        store2.close()


def test_receipt_lost_after_commit_then_restart_reconciles(store: ControllerStore, tmp_path: Path):
    api = FakeK8sAPI()
    api.arm("receipt_lost")

    # 第一轮：第一个时刻 POST 真实落库但回执丢失 -> uncertain；第二个正常
    r1 = run_round(store, api, quota=4, now=RECOVERY_NOW)
    lost = [c for c in store.list_calls(r1["round"]["id"])
            if c["result"] == "error_receipt_lost_after_commit"]
    assert len(lost) == 1
    assert lost[0]["http_status"] == 201  # 服务端确实建成

    first_uid = store.list_slots()[0]["slot_uid"]
    second_uid = store.list_slots()[1]["slot_uid"]
    slots = {s["slot_uid"]: s for s in store.list_slots()}
    assert slots[first_uid]["status"] == "uncertain"
    assert slots[second_uid]["status"] == "created"
    # 关键：丢回执时 Job 已经在 API Server 中
    assert ("inspection", "inspect-ny-20261101t0530z") in api.jobs
    assert len(api.jobs) == 2

    # 重启控制器
    store2 = restart_controller(store, tmp_path)
    try:
        # 恢复轮次：uncertain 的第一个时刻先查询 -> 找到已建成 Job -> 对账，不再创建
        r2 = run_round(store2, api, quota=3, now=RECOVERY_NOW)
        assert r2["round"]["calls_used"] == 1
        assert r2["calls"][0]["kind"] == "query"
        assert r2["calls"][0]["result"] == "ok_found"
        slot = {s["slot_uid"]: s for s in store2.list_slots()}[first_uid]
        assert slot["status"] == "created"
        assert slot["last_result"] == "reconciled_by_query"

        # 没有重复 POST：第一个时刻只发生过 1 次 create 调用（丢回执那次）
        assert api.create_count_by_slot[first_uid] == 1
        assert len(api.jobs) == 2
        assert {j["metadata"]["name"] for j in api.jobs.values()} == {
            "inspect-ny-20261101t0530z",
            "inspect-ny-20261101t0630z",
        }
    finally:
        store2.close()


def test_expired_uncreated_slots_are_skipped(store: ControllerStore):
    cfg = dict(CANONICAL_CFG)
    cfg["catchup_deadline_utc"] = "2026-11-01T06:00:00+00:00"
    store.save_config(cfg, cfg["initial_clock_utc"])
    store.set_clock(RECOVERY_NOW)  # 07:30 已过 06:00 截止

    api = FakeK8sAPI()
    r = run_round(store, api, quota=10, now=RECOVERY_NOW)
    assert r["round"]["calls_used"] == 0  # 过期清扫是本地决策，不扣 API 额度
    for s in store.list_slots():
        assert s["status"] == "skipped_expired"
        assert "超过补跑截止" in (s["last_error"] or "")
    assert api.jobs == {}


def test_partial_expiry_by_staged_clock(store: ControllerStore):
    """截止 06:15、06:20 恢复：05:30 的第一次 01:30 过期；06:30 的第二次尚未到点。"""
    cfg = dict(CANONICAL_CFG)
    cfg["outage_end_utc"] = "2026-11-01T06:20:00+00:00"
    cfg["catchup_deadline_utc"] = "2026-11-01T06:15:00+00:00"
    store.save_config(cfg, cfg["initial_clock_utc"])
    store.set_clock("2026-11-01T06:20:00+00:00")

    api = FakeK8sAPI()
    r1 = run_round(store, api, quota=5, now="2026-11-01T06:20:00+00:00")
    slots = store.list_slots()
    assert slots[0]["utc_scheduled"] == "2026-11-01T05:30:00+00:00"
    assert slots[0]["status"] == "skipped_expired"
    assert slots[1]["utc_scheduled"] == "2026-11-01T06:30:00+00:00"
    assert slots[1]["status"] == "scheduled"  # 还没到点，本轮不处理
    assert r1["round"]["calls_used"] == 0

    # 时钟推进到 07:30 后，第二个时刻到点但已过全局截止 -> 也跳过
    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    assert store.list_slots()[1]["status"] == "skipped_expired"
    assert api.jobs == {}


# ---------------------------------------------------------------- 归属判断修复

def _make_manifest(name: str, namespace: str, slot_uid: str) -> dict:
    return {
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {"drill/slot-uid": slot_uid},
        }
    }


def test_cross_namespace_same_name_is_not_a_conflict(store: ControllerStore):
    """别的命名空间里已有同名 Job / 同 slot-uid：本命名空间创建应成功，不得 409。"""
    api = FakeK8sAPI()
    slots = store.list_slots()
    first = slots[0]
    # 模拟“另一个命名空间的同名巡检 Job 已存在”（名称与 slot-uid 都相同）
    api.seed_job(_make_manifest(first["job_name"], "other-namespace", first["slot_uid"]))

    r = run_round(store, api, quota=2, now=RECOVERY_NOW)
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "created"
    assert cur[first["slot_uid"]]["job_name_actual"] == first["job_name"]
    # 两个命名空间各有一个同名 Job
    assert ("other-namespace", first["job_name"]) in api.jobs
    assert ("inspection", first["job_name"]) in api.jobs
    # 本命名空间这次创建真的发出了 POST（先查为空 -> 再建）
    kinds = [(c["kind"], c["result"]) for c in r["calls"]]
    assert kinds == [("query", "ok_empty"), ("create", "ok")]


def test_same_namespace_name_taken_by_other_slot_is_conflict(store: ControllerStore):
    """本命名空间内同名 Job 属于别的计划点：409 记 conflict_name_taken，不误记建成。"""
    api = FakeK8sAPI()
    slots = store.list_slots()
    first, second = slots[0], slots[1]

    # 别的计划点（slot-uid=foreign-uid）在本命名空间占用了第一个点想用的名字
    api.seed_job(_make_manifest(first["job_name"], "inspection", "foreign-uid"))

    r = run_round(store, api, quota=4, now=RECOVERY_NOW)
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    # 第一个点：报冲突终态，并显示占用者的实际名称
    assert cur[first["slot_uid"]]["status"] == "conflict_name_taken"
    assert cur[first["slot_uid"]]["job_name_actual"] == first["job_name"]
    assert cur[first["slot_uid"]]["last_result"] == "conflict_name_taken"
    # 第二个点：照剩余额度继续补跑、正常建成（没有被第一个点的冲突拖死）
    assert cur[second["slot_uid"]]["status"] == "created"
    # 本轮 4 次调用：点1 查询(空)+POST(409)，点2 查询(空)+POST(ok)
    assert r["round"]["calls_used"] == 4
    results = [(c["kind"], c["result"]) for c in r["calls"]]
    assert ("create", "already_exists") in results
    # 冲突点是终态，后续轮次不再处理、不再发创建
    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    assert r2["round"]["calls_used"] == 0
    creates_for_first = [
        c for c in store.list_calls(limit=1000)
        if c["slot_uid"] == first["slot_uid"] and c["kind"] == "create"
    ]
    assert len(creates_for_first) == 1  # 只有那次 409 的 POST，之后再不创建


def test_409_exhausting_quota_with_evidence_is_decided_in_round(store: ControllerStore):
    """409 恰好花光本轮最后一个额度：响应证据充分时当轮即可定案，无需额外查证调用。"""
    api = FakeK8sAPI()
    first = store.list_slots()[0]
    # 占用者就是本计划点（模拟“查询为空、创建瞬间已被别的途径建成”的竞态）
    api.seed_job(_make_manifest(first["job_name"], "inspection", first["slot_uid"]))
    api.hide_from_list = True  # label 查询返回空，创建时才撞 409

    # 额度 2：查询 + 创建(409) 恰好耗尽；409 自带充分凭据，当轮定案为建成
    r = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r["round"]["status"] == "quota_exhausted"
    assert r["round"]["calls_used"] == 2
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "created"
    assert cur[first["slot_uid"]]["last_result"] == "created_via_409"
    assert cur[first["slot_uid"]]["job_name_actual"] == first["job_name"]
    # 下轮没有待核查动作：其余点正常处理，不会为第一个点再发任何调用
    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    first_calls_r2 = [c for c in r2["calls"] if c["slot_uid"] == first["slot_uid"]]
    assert first_calls_r2 == []


def test_sparse_409_becomes_verification_pending_then_verify_only(store: ControllerStore):
    """409 缺少归属证据 -> 待核查；下轮只查证不创建，查证计入额度，核实为占名冲突。"""
    api = FakeK8sAPI()
    api.sparse_409 = True
    api.hide_from_list = True
    first = store.list_slots()[0]
    # 名字实际被别的计划点占用，但 409 响应不告诉控制器
    api.seed_job(_make_manifest(first["job_name"], "inspection", "foreign-uid"))

    r1 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert r1["round"]["calls_used"] == 2
    assert cur[first["slot_uid"]]["status"] == "verification_pending"
    assert cur[first["slot_uid"]]["last_result"] == "already_exists_unverified"

    # 下轮处理这个点：只查证（GET），绝不再次 POST
    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    verify_calls = [c for c in r2["calls"] if c["slot_uid"] == first["slot_uid"]]
    assert all(c["kind"] == "query" for c in verify_calls)
    assert {c["op"] for c in verify_calls} == {"verify_slot_job", "verify_job_by_name"}
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "conflict_name_taken"
    assert cur[first["slot_uid"]]["last_result"] == "verified_conflict_name_taken"
    # 全程该点只有一次 POST（最初那次 409），查证阶段零创建
    all_creates = [
        c for c in store.list_calls(limit=1000)
        if c["slot_uid"] == first["slot_uid"] and c["kind"] == "create"
    ]
    assert len(all_creates) == 1


def test_verification_pending_counts_against_quota_and_survives_deadline(store: ControllerStore):
    """待核查点：查证扣额度；即使过了补跑时限也不过期，仍能核实已发生的冲突。"""
    api = FakeK8sAPI()
    first = store.list_slots()[0]
    api.sparse_409 = True
    api.hide_from_list = True
    api.seed_job(_make_manifest(first["job_name"], "inspection", "foreign-uid"))

    # 第一轮：查询 + 稀疏 409 -> 待核查（额度恰好用完）
    r1 = run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert r1["round"]["status"] == "quota_exhausted"
    assert {s["slot_uid"]: s["status"] for s in store.list_slots()}[first["slot_uid"]] == \
        "verification_pending"

    # 把虚拟时钟推到补跑时限之后
    later = "2026-11-01T13:00:00+00:00"
    store.set_clock(later)

    # 额度只够第一次查证（按 slot-uid 查为空）：本轮 quota_exhausted，状态仍待核查
    r2 = run_round(store, api, quota=1, now=later)
    assert r2["round"]["calls_used"] == 1
    assert r2["round"]["status"] == "quota_exhausted"
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "verification_pending"  # 没有被过期清扫
    assert r2["calls"][0]["op"] == "verify_slot_job"

    # 竞态窗口解除：按名 GET 可以看到占用者
    api.hide_from_list = False

    # 再给额度完成查证 -> 即使已过时限，冲突仍被核实定案
    r3 = run_round(store, api, quota=2, now=later)
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "conflict_name_taken"
    verify_ops = [c["op"] for c in r3["calls"] if c["slot_uid"] == first["slot_uid"]]
    # 查证每轮从 label 查询重新开始：label 命中的是 foreign-uid（非本 slot），
    # 再按名 GET 确认占用者，两步核实冲突
    assert verify_ops == ["verify_slot_job", "verify_job_by_name"]
    assert r3["calls"][-1]["result"] == "ok_found"
    # 待核查点全程没有再次创建
    creates = [
        c for c in store.list_calls(limit=1000)
        if c["slot_uid"] == first["slot_uid"] and c["kind"] == "create"
    ]
    assert len(creates) == 1


def test_verification_pending_resolves_to_own_job(store: ControllerStore):
    """稀疏 409 后查证发现本 slot 的 Job 确实存在：核实为建成，显示实际名称。"""
    api = FakeK8sAPI()
    api.sparse_409 = True
    api.hide_from_list = True
    first = store.list_slots()[0]
    # 占用者其实就是本计划点自己
    api.seed_job(_make_manifest(first["job_name"], "inspection", first["slot_uid"]))

    run_round(store, api, quota=2, now=RECOVERY_NOW)
    assert {s["slot_uid"]: s["status"] for s in store.list_slots()}[first["slot_uid"]] == \
        "verification_pending"
    # 竞态窗口已过：后续查证应当能看到已落库的 Job
    api.hide_from_list = False

    r2 = run_round(store, api, quota=5, now=RECOVERY_NOW)
    # 第一次查证（按 slot-uid）即命中自己的 Job，无需再按名查
    verify_calls = [c for c in r2["calls"] if c["slot_uid"] == first["slot_uid"]]
    assert len(verify_calls) == 1 and verify_calls[0]["op"] == "verify_slot_job"
    cur = {s["slot_uid"]: s for s in store.list_slots()}
    assert cur[first["slot_uid"]]["status"] == "created"
    assert cur[first["slot_uid"]]["last_result"] == "reconciled_by_verification"
    assert cur[first["slot_uid"]]["job_name_actual"] == first["job_name"]
