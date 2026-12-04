"""模拟 Kubernetes API Server（Batch/v1 Job）。

仅实现演练需要的最小表面：

* ``GET  /health``
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs``（支持 ``labelSelector``）
* ``POST /apis/batch/v1/namespaces/{ns}/jobs``（按 name 与 slot 标签双重去重）
* ``GET  /apis/batch/v1/namespaces/{ns}/jobs/{name}``
* ``POST /sim/reset``、``GET /sim/jobs``、``GET /sim/requests``（演练核对用）

它是**独立进程/容器**，控制器通过 HTTP 调用它；调用额度由控制器每轮计数。
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from . import settings
from .k8s_store import JobAlreadyExists, K8sStore

_LABEL_SLOT = "drill/slot-uid"
_NAME_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

store = K8sStore(settings.API_DB)

# 演练核对开关：置 True 后，409 只回标准 K8s Status（不含 details 归属证据），
# 用于实测控制器“证据不足 -> 待核查 -> 下轮只查证不创建”的恢复路径。
sparse_409_mode: dict[str, bool] = {"on": False}
# 演练核对开关：置 True 后，Job 列表（labelSelector 查询）返回空，但按名 GET
# 与创建判重仍看到真实数据，用于制造“查询为空 -> 创建瞬间撞 409”的竞态现场。
hide_from_list_mode: dict[str, bool] = {"on": False}


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_schema()
    store.log_request("STARTUP", "/", 200, f"simulated k8s api ready, db={settings.API_DB}")
    yield


app = FastAPI(
    title="模拟 Kubernetes API Server — CronJob 补跑演练",
    version="1.0.0",
    description=(
        "本地演练用的 K8s Batch/v1 Job API 替身。控制器（app.main）通过 HTTP 调用本服务；"
        "所有请求与 Job 持久化在独立 SQLite 文件中。"
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    try:
        response = await call_next(request)
        status = response.status_code
    except Exception as exc:  # noqa: BLE001
        store.log_request(request.method, request.url.path, 500, repr(exc))
        raise
    if request.url.path.startswith(("/apis/", "/sim/")):
        store.log_request(request.method, request.url.path, status)
    return response


def _k8s_error(status: int, reason: str, message: str, code: int | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "reason": reason,
            "message": message,
            "code": code or status,
        },
    )


@app.get("/health", tags=["模拟 API"])
def health() -> dict[str, Any]:
    return {"status": "ok", "service": "simulated-k8s-api", "jobs": store.count()}


@app.get("/sim/state", tags=["演练核对"])
def sim_state() -> dict[str, Any]:
    return {"jobs_count": store.count(), "jobs": store.list_jobs(), "requests": store.list_requests()}


@app.get("/sim/jobs", tags=["演练核对"])
def sim_jobs(namespace: str | None = None) -> dict[str, Any]:
    jobs = store.list_jobs(namespace=namespace)
    return {"count": len(jobs), "items": jobs}


@app.get("/sim/requests", tags=["演练核对"])
def sim_requests() -> dict[str, Any]:
    reqs = store.list_requests()
    return {"count": len(reqs), "items": reqs}


@app.post("/sim/reset", tags=["演练核对"])
def sim_reset() -> dict[str, Any]:
    store.reset()
    sparse_409_mode["on"] = False
    hide_from_list_mode["on"] = False
    store.log_request("POST", "/sim/reset", 200, "all jobs and request logs cleared")
    return {"reset": True, "jobs_count": store.count()}


@app.post("/sim/sparse-409", tags=["演练核对"])
def set_sparse_409(enabled: bool = True) -> dict[str, Any]:
    """开关：on=True 时 409 仅返回标准 K8s Status，不带归属 details（演练用）。"""
    sparse_409_mode["on"] = bool(enabled)
    store.log_request("POST", "/sim/sparse-409", 200, f"sparse_409={sparse_409_mode['on']}")
    return {"sparse_409": sparse_409_mode["on"]}


@app.get("/sim/sparse-409", tags=["演练核对"])
def get_sparse_409() -> dict[str, Any]:
    return {"sparse_409": sparse_409_mode["on"]}


@app.post("/sim/hide-from-list", tags=["演练核对"])
def set_hide_from_list(enabled: bool = True) -> dict[str, Any]:
    """开关：on=True 时 Job 列表查询返回空（制造查空->创建撞 409 的竞态，演练用）。"""
    hide_from_list_mode["on"] = bool(enabled)
    store.log_request(
        "POST", "/sim/hide-from-list", 200, f"hide_from_list={hide_from_list_mode['on']}"
    )
    return {"hide_from_list": hide_from_list_mode["on"]}


@app.get("/sim/hide-from-list", tags=["演练核对"])
def get_hide_from_list() -> dict[str, Any]:
    return {"hide_from_list": hide_from_list_mode["on"]}


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"])
def list_jobs(namespace: str, labelSelector: str | None = None) -> dict[str, Any]:
    if hide_from_list_mode["on"]:
        # 演练用竞态开关：列表暂时为空；按名 GET 与 POST 判重仍见真实数据
        return {
            "apiVersion": "batch/v1",
            "kind": "JobList",
            "metadata": {"resourceVersion": "1"},
            "items": [],
        }
    items = store.list_jobs(namespace=namespace, label_selector=labelSelector)
    return {
        "apiVersion": "batch/v1",
        "kind": "JobList",
        "metadata": {"resourceVersion": "1"},
        "items": items,
    }


@app.post("/apis/batch/v1/namespaces/{namespace}/jobs", tags=["K8s API"])
async def create_job(namespace: str, request: Request) -> JSONResponse:
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001
        return _k8s_error(400, "BadRequest", "request body must be JSON")

    metadata = body.get("metadata") or {}
    name = metadata.get("name")
    if not name or not _NAME_RE.match(name) or len(name) > 63:
        return _k8s_error(
            422, "Invalid",
            f"Job name {name!r} 不符合 K8s 命名规则（小写字母/数字/连字符，<=63）",
        )
    if metadata.get("namespace") and metadata["namespace"] != namespace:
        return _k8s_error(422, "Invalid", "metadata.namespace 与路径 namespace 不一致")
    labels = metadata.get("labels") or {}
    if not labels.get(_LABEL_SLOT):
        return _k8s_error(422, "Invalid", f"缺少标签 {_LABEL_SLOT}（演练幂等键）")

    # 以路径 namespace 为准落库
    body.setdefault("metadata", {})["namespace"] = namespace
    try:
        job = store.insert_job(body)
    except JobAlreadyExists as exc:
        if sparse_409_mode["on"]:
            # 标准 K8s 风格：仅 reason/message，不含占用者 details，
            # 控制器拿不到足够凭据时必须转“待核查”，不能直接记建成。
            return _k8s_error(
                409, "AlreadyExists",
                f"jobs.batch {exc.name!r} already exists",
            )
        # 409 里带上占用者的 name / slot_uid / namespace，控制器据此判断
        # 这个 Job 到底属不属于当前计划点，而不是把任何 409 都当“建成”。
        return JSONResponse(
            status_code=409,
            content={
                "kind": "Status",
                "apiVersion": "v1",
                "metadata": {},
                "status": "Failure",
                "reason": "AlreadyExists",
                "message": (
                    f"jobs.batch {exc.name!r} already exists in namespace {exc.namespace!r} "
                    f"(existing slot-uid={exc.slot_uid})"
                ),
                "code": 409,
                "details": {
                    "kind": "Job",
                    "name": exc.name,
                    "namespace": exc.namespace,
                    "conflict_kind": exc.conflict_kind,
                    "existing_slot_uid": exc.slot_uid,
                },
            },
        )
    except ValueError as exc:
        return _k8s_error(422, "Invalid", str(exc))

    return JSONResponse(status_code=201, content=job)


@app.get("/apis/batch/v1/namespaces/{namespace}/jobs/{name}", tags=["K8s API"])
def get_job(namespace: str, name: str) -> JSONResponse:
    job = store.get_job(name, namespace)
    if job is None:
        return _k8s_error(404, "NotFound", f"Job {name} not found in namespace {namespace}")
    return JSONResponse(status_code=200, content=job)
