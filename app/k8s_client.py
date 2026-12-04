"""控制器访问“模拟 Kubernetes API Server”的 HTTP 客户端。

调用语义与真实 K8s 客户端一致：先按幂等键（标签 ``drill/slot-uid``）查询，
不存在再创建；创建返回 409 时**不能直接当成自己的 Job 建成**，要先看
409 里的占用者归属（namespace/name/slot-uid），凭据不足则转待核查、
下轮只查证不再 POST。

判重作用域是单个命名空间：不同命名空间允许同名 Job、同一 slot-uid
也允许在不同命名空间各有一个 Job。

故障注入（演练专用，由 /api/fault 控制，一次性触发）：

* ``disconnect_before_write``：下一次创建在**发出请求之前**模拟连接断开，
  模拟 API 不会收到请求、更不会落库；控制器记录一次失败调用并在下轮重试。
* ``drop_response_after_commit``：下一次创建的 POST 真实到达模拟 API 并**提交
  落库**，但客户端丢弃成功回执、抛出“回执丢失”；控制器把计划点置为 uncertain，
  重启后靠查询对账发现 Job 已存在，绝不重复创建。
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from . import settings
from .controller_db import ControllerStore


class K8sClientError(Exception):
    code = "error_client"
    http_status: int | None = None

    def __init__(self, message: str = "", *, http_status: int | None = None):
        super().__init__(message or self.__class__.__name__)
        if http_status is not None:
            self.http_status = http_status


class SimulatedDisconnect(K8sClientError):
    """创建请求未落库即断开（本模拟中请求未发出）。"""

    code = "error_disconnect_before_persist"


class ReceiptLostAfterCommit(K8sClientError):
    """创建已在 API Server 落库，但成功回执丢失。"""

    code = "error_receipt_lost_after_commit"

    def __init__(self, message: str = "", *, http_status: int = 201):
        super().__init__(message, http_status=http_status)


class AlreadyExists(K8sClientError):
    """创建收到 409。

    占用者信息全部来自 409 响应体（可能缺失）：

    * ``existing_name``：占用该名字的 Job 实际名称；
    * ``existing_slot_uid``：占用 Job 的 ``drill/slot-uid``；
    * ``existing_namespace``：占用 Job 所在命名空间；
    * ``has_evidence``：响应里是否带了足够做归属判断的 details。
    """

    code = "already_exists"

    def __init__(self, name: str, *, existing_name: str | None = None,
                 existing_slot_uid: str | None = None,
                 existing_namespace: str | None = None,
                 has_evidence: bool = False):
        super().__init__(
            f"Job {name} already exists"
            + (f" (existing slot={existing_slot_uid})" if existing_slot_uid else ""),
            http_status=409,
        )
        self.name = name
        self.existing_name = existing_name
        self.existing_slot_uid = existing_slot_uid
        self.existing_namespace = existing_namespace
        self.has_evidence = has_evidence


def build_job_manifest(slot: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    """根据计划点构造 K8s Job 清单；name 与 slot-uid 都是稳定幂等键。"""
    local_desc = (
        f"{slot['local_date']} {slot['local_clock']} {slot['tz_abbr']} "
        f"(UTC{slot['utc_offset_minutes'] // 60:+d}, fold={slot['fold']})"
    )
    inspect_script = (
        "set -e; "
        "echo '[cron-drill] New York 01:30 inspection start'; "
        "echo 'scheduled_utc=" + slot["utc_scheduled"] + "'; "
        "echo 'slot_uid=" + slot["slot_uid"] + "'; "
        "kubectl get nodes -o wide; "
        "kubectl get pods -A; "
        "kubectl get events -A --sort-by=.lastTimestamp | tail -n 50; "
        "echo '[cron-drill] inspection done'"
    )
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": slot["job_name"],
            "namespace": config.get("namespace", "inspection"),
            "labels": {
                "app.kubernetes.io/name": "cron-inspection",
                "app.kubernetes.io/managed-by": "cron-drill-controller",
                "drill/schedule": "new-york-daily-0130",
                "drill/timezone": config.get("timezone", "America/New_York"),
                "drill/local-time": config.get("local_time", "01:30"),
                "drill/slot-uid": slot["slot_uid"],
                "drill/utc-scheduled": slot["utc_scheduled"],
                "drill/fold": str(slot["fold"]),
            },
            "annotations": {
                "drill/local-occurrence": local_desc,
                "drill/round": "catch-up-reconcile",
            },
        },
        "spec": {
            # 对应原始 CronJob：纽约当地每天 01:30（时区由 timeZone 声明）
            "schedule": "30 1 * * *",
            "timeZone": config.get("timezone", "America/New_York"),
            "backoffLimit": 0,
            "ttlSecondsAfterFinished": 86400,
            "template": {
                "metadata": {"labels": {"app.kubernetes.io/name": "cron-inspection"}},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "inspector",
                            "image": "bitnami/kubectl:1.31",
                            "command": ["/bin/sh", "-c", inspect_script],
                            "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}},
                        }
                    ],
                },
            },
        },
    }


class DrillK8sClient:
    """带故障注入钩子的同步 HTTP 客户端。"""

    def __init__(self, base_url: str | None = None, store: ControllerStore | None = None):
        self.base_url = (base_url or settings.K8S_API_BASE_URL).rstrip("/")
        self.store = store
        self._http = httpx.Client(base_url=self.base_url, timeout=settings.HTTP_TIMEOUT_SECONDS)

    def close(self) -> None:
        self._http.close()

    def health(self) -> dict[str, Any]:
        resp = self._http.get("/health")
        resp.raise_for_status()
        return resp.json()

    def sim_reset(self) -> dict[str, Any]:
        """清空模拟 API 的 Job 与请求日志（每次演练初始化时调用）。"""
        resp = self._http.post("/sim/reset")
        resp.raise_for_status()
        return resp.json()

    def _jobs_path(self, namespace: str) -> str:
        return f"/apis/batch/v1/namespaces/{namespace}/jobs"

    def find_slot_job(self, slot: dict[str, Any], namespace: str) -> dict[str, Any] | None:
        """按幂等标签在**本命名空间内**查询计划点对应的 Job；不存在返回 None。"""
        selector = f"drill/slot-uid={slot['slot_uid']}"
        resp = self._http.get(
            self._jobs_path(namespace), params={"labelSelector": selector}
        )
        if resp.status_code >= 500:
            raise K8sClientError(
                f"API Server {resp.status_code}: {resp.text[:200]}",
                http_status=resp.status_code,
            )
        if resp.status_code >= 400:
            raise K8sClientError(
                f"查询 Job 失败 {resp.status_code}: {resp.text[:200]}",
                http_status=resp.status_code,
            )
        data = resp.json()
        items = data.get("items", []) or []
        if not items:
            return None
        # 理论上 (namespace, slot-uid) 唯一；若出现多条取第一条并在详情中可见
        return items[0]

    def get_job_by_name(self, name: str, namespace: str) -> dict[str, Any] | None:
        """按名字在本命名空间查证 409 的占用者；404 视为名字当前不存在（返回 None）。"""
        resp = self._http.get(f"{self._jobs_path(namespace)}/{name}")
        if resp.status_code == 404:
            return None
        if resp.status_code >= 400:
            raise K8sClientError(
                f"按名查证 Job 失败 {resp.status_code}: {resp.text[:200]}",
                http_status=resp.status_code,
            )
        return resp.json()

    def create_job(self, slot: dict[str, Any], namespace: str,
                   manifest: dict[str, Any] | None = None) -> dict[str, Any]:
        manifest = manifest or build_job_manifest(slot, {"namespace": namespace})

        # 故障 1：请求发出前断开（未落库）
        if self.store is not None and self.store.consume_fault_if_armed(
            "disconnect_before_write"
        ):
            raise SimulatedDisconnect(
                "模拟故障：创建请求在写入 API Server 之前连接断开（请求未发出）"
            )

        path = self._jobs_path(namespace)
        try:
            resp = self._http.post(path, json=manifest)
        except httpx.HTTPError as exc:
            raise K8sClientError(f"连接 API Server 失败: {exc!r}") from exc

        if resp.status_code == 409:
            existing_name = existing_slot_uid = existing_ns = None
            has_evidence = False
            try:
                body = resp.json()
                details = body.get("details") or {}
                existing_name = details.get("name")
                existing_slot_uid = details.get("existing_slot_uid")
                existing_ns = details.get("namespace")
                # 只有响应同时给出占用者 slot-uid 与命名空间，才算凭据充分
                has_evidence = bool(existing_slot_uid and existing_ns)
            except Exception:  # noqa: BLE001
                pass
            raise AlreadyExists(
                slot["job_name"],
                existing_name=existing_name,
                existing_slot_uid=existing_slot_uid,
                existing_namespace=existing_ns,
                has_evidence=has_evidence,
            ) from None

        if resp.status_code >= 400:
            raise K8sClientError(
                f"创建 Job 失败 {resp.status_code}: {resp.text[:300]}",
                http_status=resp.status_code,
            )

        try:
            job = resp.json()
        except json.JSONDecodeError as exc:
            raise K8sClientError(f"API 响应不是合法 JSON: {resp.text[:200]}") from exc

        # 故障 2：服务端已提交（201），但回执在返回途中丢失
        if self.store is not None and self.store.consume_fault_if_armed(
            "drop_response_after_commit"
        ):
            raise ReceiptLostAfterCommit(
                "模拟故障：Job 已在 API Server 建成并落库，但成功回执丢失"
            )

        return job
