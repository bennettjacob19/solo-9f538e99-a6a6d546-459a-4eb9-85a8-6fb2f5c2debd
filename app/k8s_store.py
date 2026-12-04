"""模拟 Kubernetes API Server 的 SQLite 存储（Job 对象 + 请求日志）。

与控制器数据库是**两个独立的 SQLite 文件**，对应两个容器/进程：
控制器重启不会清空这里已经“建成”的 Job —— 这正是丢回执场景下
控制器重启后能通过查询对账、避免重复创建的基础。

判重语义（与真实 K8s 一致，作用域是**单个命名空间**）：

* ``(namespace, name)`` 唯一：不同命名空间可以有同名 Job；
* ``(namespace, slot_uid)`` 唯一：同一计划点在同一命名空间最多一个 Job；
* 旧版卷里的表是全局 ``name`` 主键 / 全局 ``slot_uid`` 唯一，
  启动时自动迁移为命名空间内唯一，原有 Job 数据原样保留并仍按
  其原命名空间可查（见 :meth:`K8sStore._migrate_legacy_schema`）。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def now_real_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class JobAlreadyExists(Exception):
    """409 冲突：携带占用者信息，供控制器判断 Job 归属。

    ``conflict_kind`` 区分两种占用：

    * ``name``：本命名空间内该 **name** 已被另一个 slot_uid 占用；
    * ``slot_uid``：本命名空间内该 **slot_uid** 已有 Job（name 可能不同）。
    """

    def __init__(self, name: str, slot_uid: str, namespace: str = "default",
                 conflict_kind: str = "name"):
        super().__init__(
            f"Job {name} already exists in namespace {namespace} (slot={slot_uid})"
        )
        self.name = name
        self.slot_uid = slot_uid
        self.namespace = namespace
        self.conflict_kind = conflict_kind


class K8sStore:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self.init_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def init_schema(self) -> None:
        with self._lock:
            self._migrate_legacy_schema()
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS k8s_jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    namespace TEXT NOT NULL,
                    slot_uid TEXT NOT NULL,
                    manifest TEXT NOT NULL,
                    created_real TEXT NOT NULL,
                    UNIQUE(namespace, name),
                    UNIQUE(namespace, slot_uid)
                );

                CREATE TABLE IF NOT EXISTS k8s_request_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    real_time TEXT NOT NULL,
                    method TEXT NOT NULL,
                    path TEXT NOT NULL,
                    status INTEGER,
                    detail TEXT
                );
                """
            )

    def _migrate_legacy_schema(self) -> None:
        """把旧版（全局 name 主键 / 全局 slot_uid 唯一）的卷迁移到命名空间内唯一。

        旧表里的 Job 一行不丢：重建表后按原样写回，后续按其 ``namespace``
        列查询仍然命中；新旧表结构差异仅在于唯一性作用域与一个代理主键。
        """
        row = self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='k8s_jobs'"
        ).fetchone()
        if row is None:
            return
        cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(k8s_jobs)")}
        # 新表带代理主键 id；旧表是 name PRIMARY KEY + 全局 slot_uid UNIQUE（无 id 列）
        if "id" in cols:
            return
        legacy_rows = self._conn.execute(
            "SELECT name, slot_uid, manifest, created_real FROM k8s_jobs"
        ).fetchall()
        self._conn.execute("DROP TABLE k8s_jobs")
        self._conn.executescript(
            """
            CREATE TABLE k8s_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                namespace TEXT NOT NULL,
                slot_uid TEXT NOT NULL,
                manifest TEXT NOT NULL,
                created_real TEXT NOT NULL,
                UNIQUE(namespace, name),
                UNIQUE(namespace, slot_uid)
            );
            """
        )
        for r in legacy_rows:
            # 旧清单本身带 metadata.namespace；缺失时按 default 兜底
            try:
                manifest = json.loads(r["manifest"])
                namespace = (manifest.get("metadata", {}) or {}).get("namespace", "default")
            except (ValueError, TypeError):
                namespace = "default"
            self._conn.execute(
                "INSERT INTO k8s_jobs(name, namespace, slot_uid, manifest, created_real) "
                "VALUES (?,?,?,?,?)",
                (r["name"], namespace, r["slot_uid"], r["manifest"], r["created_real"]),
            )
        if self._table_exists("k8s_request_log"):
            self._conn.execute(
                "INSERT INTO k8s_request_log(real_time, method, path, status, detail) "
                "VALUES (datetime('now'), 'MIGRATE', '/k8s_jobs', 200, "
                "'legacy global-unique schema migrated to namespace-scoped uniqueness')"
            )

    def _table_exists(self, name: str) -> bool:
        return self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone() is not None

    # ---------------------------------------------------------------- jobs
    def insert_job(self, manifest: dict[str, Any]) -> dict[str, Any]:
        meta = manifest.get("metadata", {}) or {}
        name = meta.get("name")
        namespace = meta.get("namespace", "default")
        labels = meta.get("labels", {}) or {}
        slot_uid = labels.get("drill/slot-uid")
        if not name:
            raise ValueError("metadata.name is required")
        if not slot_uid:
            raise ValueError("metadata.labels['drill/slot-uid'] is required for drill jobs")
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO k8s_jobs(name, namespace, slot_uid, manifest, created_real) "
                    "VALUES (?,?,?,?,?)",
                    (name, namespace, slot_uid, json.dumps(manifest, ensure_ascii=False),
                     now_real_iso()),
                )
            except sqlite3.IntegrityError as exc:
                # 判重作用域仅限本命名空间：先查同名，再查同 slot-uid
                row = self._conn.execute(
                    "SELECT name, namespace, slot_uid FROM k8s_jobs "
                    "WHERE namespace=? AND name=?",
                    (namespace, name),
                ).fetchone()
                if row:
                    raise JobAlreadyExists(
                        row["name"], row["slot_uid"], row["namespace"], conflict_kind="name"
                    ) from exc
                row = self._conn.execute(
                    "SELECT name, namespace, slot_uid FROM k8s_jobs "
                    "WHERE namespace=? AND slot_uid=?",
                    (namespace, slot_uid),
                ).fetchone()
                if row:
                    raise JobAlreadyExists(
                        row["name"], row["slot_uid"], row["namespace"], conflict_kind="slot_uid"
                    ) from exc
                raise JobAlreadyExists(name, slot_uid, namespace) from exc
        return self.get_job(name, namespace)  # type: ignore[return-value]

    def get_job(self, name: str, namespace: str | None = None) -> dict[str, Any] | None:
        with self._lock:
            if namespace is None:
                # 兼容旧调用方；新代码应显式传 namespace
                row = self._conn.execute(
                    "SELECT * FROM k8s_jobs WHERE name=? ORDER BY id LIMIT 1", (name,)
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM k8s_jobs WHERE namespace=? AND name=?",
                    (namespace, name),
                ).fetchone()
        return self._row_to_job(row) if row else None

    def find_by_slot(self, slot_uid: str, namespace: str | None = None) -> dict[str, Any] | None:
        with self._lock:
            if namespace is None:
                row = self._conn.execute(
                    "SELECT * FROM k8s_jobs WHERE slot_uid=? ORDER BY id LIMIT 1", (slot_uid,)
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM k8s_jobs WHERE namespace=? AND slot_uid=?",
                    (namespace, slot_uid),
                ).fetchone()
        return self._row_to_job(row) if row else None

    def list_jobs(self, namespace: str | None = None,
                  label_selector: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM k8s_jobs WHERE 1=1"
        params: list[Any] = []
        if namespace:
            sql += " AND namespace=?"
            params.append(namespace)
        with self._lock:
            rows = self._conn.execute(sql + " ORDER BY name", params).fetchall()
        jobs = [self._row_to_job(r) for r in rows]
        if label_selector:
            jobs = [j for j in jobs if self._match_selector(j, label_selector)]
        return jobs

    def count(self) -> int:
        with self._lock:
            return int(self._conn.execute("SELECT COUNT(*) AS c FROM k8s_jobs").fetchone()["c"])

    def reset(self) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM k8s_jobs")
            self._conn.execute("DELETE FROM k8s_request_log")

    # ------------------------------------------------------------- request log
    def log_request(self, method: str, path: str, status: int | None,
                    detail: str | None = None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO k8s_request_log(real_time, method, path, status, detail) "
                "VALUES (?,?,?,?,?)",
                (now_real_iso(), method, path, status, detail),
            )

    def list_requests(self, limit: int = 500) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM k8s_request_log ORDER BY id ASC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    # -------------------------------------------------------------- helpers
    @staticmethod
    def _row_to_job(row: sqlite3.Row) -> dict[str, Any]:
        manifest = json.loads(row["manifest"])
        created = row["created_real"]
        manifest.setdefault("metadata", {})["creationTimestamp"] = created
        # 演练中的巡检 Job 创建后即视为成功
        manifest["status"] = {
            "phase": "Succeeded",
            "active": 0,
            "succeeded": 1,
            "failed": 0,
            "completionTime": created,
        }
        return manifest

    @staticmethod
    def _match_selector(job: dict[str, Any], selector: str) -> bool:
        """支持简单的 ``key=value``（可逗号分隔多个，按 AND）标签选择器。"""
        labels = (job.get("metadata", {}) or {}).get("labels", {}) or {}
        for clause in selector.split(","):
            clause = clause.strip()
            if not clause:
                continue
            if "=" not in clause:
                # 仅处理等值；存在性选择器可按需扩展
                if clause not in labels:
                    return False
                continue
            key, value = clause.split("=", 1)
            if labels.get(key.strip()) != value.strip():
                return False
        return True
