# agora 客户端 v4（agents-agora 4.0.0）移植契约与坑（ag-01d6d9818740；调用方迁移 ag-ce57f70d7d39）

## 是什么
`agora_client.py` 已从 v3 HTTP 面整体移植到 4.0.0 的 API v4（信封 `/api/v4/<resource>/<action>`，体 `{request_id, operation_id, params}`，头 `Authorization: Bearer`＋dispatcher 另携 `X-Agora-Session-Id`）。调用方（orchestrator/monitor/router/approval/health_digest）已在 ag-ce57f70d7d39 全部迁移完成：health_digest 走 AgoraClient（doctor 活性＋task 对账，零凭据文件读取）；monitor 僵态门读 delivery.deliverable、done 驻留判定走 workflow 正源；orchestrator 空名单保留待派发。

## 契约要点（客户端吸收面——改客户端前先读）
- **签牌链**：root 牌来自 `<home>/.agora/root.json`（恰五键）的 `token_file` 指向文件；dispatcher 牌＝credential.issue → session.get 取 binding 版本（404 映射 0）→ session.bind（root 代绑）→ 读 issue 视图 `token_file`。重启用同 key 直接复用 binding（active）即跳过 bind。
- **身份稳定性**：v4 委派签发要求 principal **先存在**——goal 原文「principal_id 显式给（服务名派生）」在全新 home 必 409（principal 不存在）。实现改为服务名派生的**确定性 operation_id**（`issue-dispatcher-<slug>`）幂等生成：同键重放跨重启恒返首个 principal（operation 账本重放，F324 契约），稳定性等价。
- **client_key → operation_id**：task 面 operation_id 落 store canonical 路径段，白字符集 `[0-9A-Za-z][0-9A-Za-z._@+-]*`（`:` 保留分隔符、`%` 编码同样非法——goal「无字符集限制」与实现不符）。白字符集内的键原样用，否则映射 `k-<sha256[:32]>`。
- **同键异载荷取回**：恢复轮重算的 title 漂移（RouterDecision title="recovered"）会撞 v4 严格幂等（409 idempotency_conflict）。客户端按 `create_operation_id`（task.list view=detail 全字段投影）检索取回既有任务——v3「同键取回」语义保持。
- **mail id**：调用方按 `int(id)` 做报告库「最新胜出」比较；v4 id 是 `msg-<hex>` 串——客户端把 id 映射为全局单调 `sequence`（int，保序），原串留 `message_id` 键。`task_id` 同步改名 `task`。
- **doctor models**：v4 system.status 的 models 是三键折叠形 `{value, source, restart_required}`——解包取 `value` 成字符串列表；缺供不带键（生产 v4 现不带 models，router 降级空表属已知缺口，agents-agora 另有补单）。
- **board 行**：`created`/`last_seen` 由 `created_at_ms`/`updated_at_ms` 毫秒换算秒补键；`in_gate` v4 无对应字段不伪造（恒假——monitor 自动重验可能在门运行中误触发，属已知缺口）。
- **cancel 忙投影**：v4 用 409 state_conflict＋`details.reason=worker_busy`——客户端投影回 `{cancelled: 0, reason, hint: force:true}`。

## 坑（实证判例）
- **e2e 装配迟绑**：V4Stack 构造后必须 `host.store = stack.store`＋`host.sessions`＋`host.gate_resources` 回填（生产 main.py 同款）——漏了则 task.complete 500 `'NoneType' object has no attribute 'get_task_v4'`。
- **worker 完成流程（v4）**：worker 牌在 `<home>/bootstrap/pr-worker-<tid>/<sid>/s<digest>/credential.token`；流程＝task.start（worker-only）→ env 内提交 → message.create(note) → task.get → task.complete（`result={"kind":"commit","sha":<40hex>}`）。v3 的 `/post kind=done` 面 v4 不存在。
- **上游缺陷候选（F110 标签）**：task.deliver 的 non_ff ancestry 判定在 store 写事务内直调 `gitx.is_ancestor`，Popen 被 UoW 守卫拒（UnitOfWorkViolation）→ 真分叉恒落 `external_base`，`diverged` 标签在 4.0.0 生产接线不可达（agents-agora 自测用 FakeAncestry 探不到）。调用方契约无感（两类都是 blocked/failed/人工）。

## 调用方迁移事实（ag-ce57f70d7d39，2026-12-18）
- **行形状**：4.0.0 行 `deliverable` 在 `delivery` 键下（`delivery.deliverable`，运行态 status/commit/error/attempt 也由完成流程追加进 delivery）；顶层无 deliverable、无驻留键。
- **驻留正源**＝`completion_gate.in_gate`：task.state==done ∧ workflow.list 有 name=completion、state∈{pending,running,waiting} 的本任务 run；workflow.list 只按 name/state 过滤（无 task_id），行 task_id 客户端过滤（客户端新方法 `completion_in_gate`，逐态翻页早退）。读不到时退回重验兜底：真在门服务端回 state_conflict。
- **收件重放幂等**：客户端 message.list 键集水位进程内、重启归零全量重放——monitor 以持久 sequence 高水位（mail sidecar `processed_upto`）对重放幂等（已处理行跳过并出 pending）；毒形行（无整数 sequence）＝消费不重放。行序 wire 单调是高水位前提。
- **空模型名单**：doctor 不带 models（生产 v4 现状）时 orchestrator 不打模型、不计断路，日志点名「服务未给模型名单——等上游」并保留待派发（断路文案看不出该根因）；provider 过滤后空表仍走原 defer 语义（ag-387bf2 不变）。
- **workflow 面**：`/api/v4/workflow/list` params {name?, state?, page_token?, limit?}（读零 operation）；run 行含 id/task_id/name/state/attempt/created_at_ms/updated_at_ms；next_page_token＝run id 或缺。

代码指纹: agora_client.py, _operation_id, _find_task_by_create_key, _ensure_dispatcher_token, message_pull, doctor, task_cancel, completion_in_gate, processed_upto, delivery.deliverable, V4Stack, ProductionCompletionHost, worker_home.stage_token, credential.issue, session.bind, idempotency_conflict
