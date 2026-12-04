# CronJob 补跑演练 · 自测报告

- 生成时间：2026-12-04 09:44:17 UTC
- 运行模式：`spawn-local`
- 控制器地址：`http://127.0.0.1:60309`
- Python：`3.11.2`
- 结果：**72/72 通过**

| 结果 | 检查项 | 详情 |
|---|---|---|
| ✅ PASS | /docs Swagger UI 可访问 | status=200 |
| ✅ PASS | /openapi.json 包含全部演练端点 | missing=[] |
| ✅ PASS | 生成 2 个计划点 | n=2 |
| ✅ PASS | 第一次 01:30 = 05:30Z / EDT / UTC-4 / fold0 | {"utc_scheduled": "2026-11-01T05:30:00+00:00", "tz_abbr": "EDT", "utc_offset_minutes": -240, "fold": 0} |
| ✅ PASS | 第二次 01:30 = 06:30Z / EST / UTC-5 / fold1 | {"utc_scheduled": "2026-11-01T06:30:00+00:00", "tz_abbr": "EST", "utc_offset_minutes": -300, "fold": 1} |
| ✅ PASS | 两个时刻 Job 名不同且稳定 |  |
| ✅ PASS | 时钟推进并跨过 outage_end | clock=2026-11-01T07:30:00+00:00 |
| ✅ PASS | R1 额度2 用尽后 quota_exhausted | status=quota_exhausted used=2 |
| ✅ PASS | R1 调用依次为 query+create 且都计费 |  |
| ✅ PASS | R1 后第一个时刻已建成、第二个仍 scheduled | created / scheduled |
| ✅ PASS | R2 完成且用满 2 次调用 |  |
| ✅ PASS | R2 后两个时刻均 created |  |
| ✅ PASS | 模拟 API 中恰好 2 个 Job（每时刻一个） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 两个 Job 的 slot-uid 分别对应两个 UTC 时刻 | uids={'0130-20261101T0530Z', '0130-20261101T0630Z'} |
| ✅ PASS | 再次轮次 0 调用且不重复建 Job |  |
| ✅ PASS | 轮次台账保留 3 轮 | rounds=3 |
| ✅ PASS | 过期清扫不消耗 API 额度 | used=0 |
| ✅ PASS | 两个计划点均 skipped_expired | statuses=['skipped_expired', 'skipped_expired'] |
| ✅ PASS | 过期场景 API 中没有任何 Job |  |
| ✅ PASS | 到达恢复时刻 |  |
| ✅ PASS | 05:30 第一次 01:30 已过期跳过 | 0130-20261101T0530Z=skipped_expired |
| ✅ PASS | 06:30 第二次 01:30 尚未到点，保持 scheduled | 0130-20261101T0630Z=scheduled |
| ✅ PASS | 本轮 0 次 API 调用 |  |
| ✅ PASS | 推进后第二个时刻到点但已过截止，同样跳过 | skipped_expired used=0 |
| ✅ PASS | 全程未创建 Job |  |
| ✅ PASS | 故障已武装 |  |
| ✅ PASS | 记录到一次‘未落库断开’创建调用且不计发出请求 | results=['ok_empty', 'error_disconnect_before_persist', 'ok_empty', 'ok'] |
| ✅ PASS | 第一个时刻标记 failed，第二个时刻正常 created | failed / created |
| ✅ PASS | 断开未落库：API 中只有第二个 Job（共1个） | jobs=['inspect-ny-20261101t0630z'] |
| ✅ PASS | API 请求日志中只有 1 次 POST（断开的创建未到达 API） | posts=[('/apis/batch/v1/namespaces/inspection/jobs', 201)] |
| ✅ PASS | 重启后控制器健康且能连模拟 API | pid=420 api={'reachable': True, 'status': 'ok', 'service': 'simulated-k8s-api', 'jobs': 1} |
| ✅ PASS | 重启后 failed 状态与历史轮次从 SQLite 恢复 |  |
| ✅ PASS | 生命周期事件包含启动/重启记录 | events=['controller_startup', 'fault_set', 'clock_advance', 'config_reset', 'clock_advance', 'clock_advance', 'config_reset', 'clock_advance'] |
| ✅ PASS | 补跑轮先查询(ok_empty)再创建(ok) | kinds=[('query', 'ok_empty'), ('create', 'ok')] |
| ✅ PASS | 第一个时刻补跑建成，Job 名与计划一致 |  |
| ✅ PASS | 最终 API 恰好 2 个 Job（断开重试没有产生重复） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 补跑后再跑 0 调用、Job 仍为 2 个 |  |
| ✅ PASS | 记录到丢回执调用且 HTTP 201（服务端已建成） | results=[('ok_empty', 200), ('error_receipt_lost_after_commit', 201), ('ok_empty', 200), ('ok', 201)] |
| ✅ PASS | 第一个时刻 uncertain、第二个 created | uncertain / created |
| ✅ PASS | 丢回执时 API 侧已有 2 个 Job（第一个确已落库） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | API 请求日志有 2 次 POST（两个创建都真实到达） | posts=2 |
| ✅ PASS | 重启后控制器健康 |  |
| ✅ PASS | 对账轮只发 1 次查询且命中已建 Job | calls=[('query', 'ok_found')] |
| ✅ PASS | uncertain 计划点经查询对账变为 created |  |
| ✅ PASS | 对账后 API 仍只有 2 个 Job（没有重复 POST） | jobs=['inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z'] |
| ✅ PASS | 第一个时刻全程只有 1 次创建调用（丢回执那次） | creates=[(10, 'error_receipt_lost_after_commit')] |
| ✅ PASS | 多日计划共 4 个 UTC 时刻（拨回日仍为两个） | utcs=['2026-10-31T05:30:00+00:00', '2026-11-01T05:30:00+00:00', '2026-11-01T06:30:00+00:00', '2026-11-02T06:30:00+00:00'] |
| ✅ PASS | 4 个计划点全部 created | statuses=['created', 'created', 'created', 'created'] |
| ✅ PASS | API 中恰好 4 个 Job | jobs=['inspect-ny-20261031t0530z', 'inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z', 'inspect-ny-20261102t0630z'] |
| ✅ PASS | Job 名覆盖相邻日与拨回双时刻 | names=['inspect-ny-20261031t0530z', 'inspect-ny-20261101t0530z', 'inspect-ny-20261101t0630z', 'inspect-ny-20261102t0630z'] |
| ✅ PASS | 额度 3 导致至少 3 轮才跑完 | rounds=[(15, 2, 'completed'), (14, 3, 'quota_exhausted'), (13, 3, 'quota_exhausted'), (12, 3, 'quota_exhausted')] |
| ✅ PASS | 每轮调用数均不超过额度 3 |  |
| ✅ PASS | 跨命名空间预置同名 Job 成功（模拟 API 命名空间内判重） |  |
| ✅ PASS | 第一个点名字被别的计划点占用 -> conflict_name_taken（不误记建成） | status=conflict_name_taken result=conflict_name_taken |
| ✅ PASS | 冲突点展示占用者实际 Job 名 | actual=inspect-ny-20261101t0530z |
| ✅ PASS | 第二个点照剩余额度正常补跑建成 | u2=created |
| ✅ PASS | 本轮 4 次调用：点1 查询空+POST 409，点2 查询空+POST 201 | kinds=[('0130-20261101T0530Z', 'query', 'ok_empty'), ('0130-20261101T0530Z', 'create', 'already_exists'), ('0130-20261101T0630Z', 'query', 'ok_empty'), ('0130-20261101T0630Z', 'create', 'ok')] |
| ✅ PASS | 本命名空间内 foreign-uid 占名 Job 保留、第二个点 Job 建成 | inspection={'inspect-ny-20261101t0530z': 'foreign-uid', 'inspect-ny-20261101t0630z': '0130-20261101T0630Z'} |
| ✅ PASS | 另一命名空间的同名 Job 独立保留 |  |
| ✅ PASS | 冲突终态点后续 0 调用、绝不重建 |  |
| ✅ PASS | 冲突点全程只有 1 次 POST（那次 409） | creates=[(16, 409)] |
| ✅ PASS | 证据不足的 409 不记建成，转 verification_pending（待核查） | status=verification_pending |
| ✅ PASS | 待核查轮额度恰好用完（查询+POST 各 1） |  |
| ✅ PASS | 查证轮该点只有 GET 查询、没有任何创建请求 | ops=[('query', 'verify_slot_job'), ('query', 'verify_job_by_name')] |
| ✅ PASS | 查证确认名字被别的计划点占用 -> conflict_name_taken |  |
| ✅ PASS | 待核查点全程仅 1 次 POST（稀疏409 那次），查证阶段零创建 |  |
| ✅ PASS | 截止前：第一个点待核查、第二个点未开始 |  |
| ✅ PASS | 过了补跑时限，待核查点不过期且仍被核实为冲突 | status=conflict_name_taken |
| ✅ PASS | 过时限后的核实全部是查证 GET、无创建 | ops=[('query', 'verify_slot_job'), ('query', 'verify_job_by_name')] |
| ✅ PASS | 409 自带充分凭据且耗尽额度：当轮定案 created，无需额外查证调用 | status=created used=2 round_status=quota_exhausted |
| ✅ PASS | 当轮定案只花 查询+POST 两次调用，没有额外查证 GET | u1b_calls=[('query', 'ok_empty'), ('create', 'already_exists')] |
| ✅ PASS | 定案点下轮 0 调用 |  |
