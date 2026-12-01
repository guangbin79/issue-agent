# LLM 通道粘性轮换（gpt-load 四通道）— 短设计

日期：2026-12-01 ｜ 状态：已确认（方案 B） ｜ 规模：小改动 ｜ 仓：issue-agent

## 意图与动机

gpt-load 容器（宿主 127.0.0.1:13579）提供 4 个 OpenAI 兼容通道
（proxy/zhangqingwen、qinchuan、tianzengchun、wangfaxin，各 1 个上游 key，
同模型）。两个生产实例（hxnativeapp / titannavi）均 agora 模式，希望
**每个 issue 稳定使用其中一个通道**（iid 取模粘性），分摊配额/限速；
推送后的评审会话一并纳入。

## 目标 / 非目标

- 目标：dispatch 决策与评审会话的 providerID 按 `iid % len(列表)` 粘性轮换；
  modelID 保留 Router 档位选择。
- 非目标：自动摘除死通道（failover）、健康检查、legacy 模式 worker 路径
  （两实例均为 agora）、Router 档位决策逻辑改动、install.sh 改动。

## 已确认决策

- 方案 B（代码侧确定性轮换）胜出：A（Router 提示词）非确定且盖不到评审
  会话；C（env 注入）到不了 agorad 派生的 worker。
- 增删通道 = opencode.json 加/删 provider 块 + config.json 列表加/删一项 +
  restart，零代码改动。
- 已知代价（用户知悉）：列表变长粘性映射洗牌（在途回合不受影响，账本
  持久化的 router_model 优先）；死通道需手工摘除。

## 设计

### issue-agent 代码（任务交付物）

- `config.py`：新键 `worker_providers`（providerID 列表，非 list/tuple 类型
  → ConfigError 点名字段——同 approvers/commanders 纪律；缺省空表＝特性
  关）、`review_model`（providerID/modelID 字符串，缺省空）。两键由用户
  手编进 `~/.config/<service>/config.json`——install.sh 的 F-merge 未知键
  存活规则保证重装不丢（install.sh 零改动）。
- `orchestrator.py`：
  - `_rotated_decision(iid, decision, available_models)`：dispatch 决策用；
    `self.worker_providers` 空表或 `decision.model` 无 "/" → 原样返回；
    否则 `rotated = f"{providers[iid % len(providers)]}/{decision.model.split('/', 1)[1]}"`；
    rotated 不在 available_models（provider 注册缺位/拼写）→ journal 一条
    warning（含 rotated 与原 model）并回落 Router 原选择（失败方向＝安全
    方向）；在 → `dataclasses.replace(decision, model=rotated)` 返回。
  - `_agora_route`：把 decide() 调用里的 `available_models` 提升为局部变量
    （doctor() 调用保持原 try 范围内）；dispatch 分支在持久化
    `entry["router_model"]` 之前先过 `_rotated_decision`——中断恢复复用
    路径（§8.1 持久化 goal/model 重建）天然拿到改写后模型。
  - `review_turn_model(self, iid)`：`self.worker_providers` 与
    `self.review_model` 任一为空 → None；否则
    `f"{providers[iid % len]}/{self.review_model.split('/', 1)[-1]}"`。
  - `_run_review_phase`：`runner.new_session_publishing_sid(...)` 调用增
    `model=self.review_turn_model(iid)`。
  - `__init__` 增 kwargs `worker_providers: tuple = ()`、
    `review_model: str = ""`，赋 self 属性。
- `runner.py`：`new_session_publishing_sid` 增 `model=None` 参数——argv
  构造同 `new_session`（model 非空时 `["opencode","run","--format","json"]`
  后插 `["--model", model]`，再接 `["--title", title, message]`）；None 时
  argv 与历史逐字节一致。
- `daemon.py`：Orchestrator 构造处接线
  `worker_providers=config.worker_providers, review_model=config.review_model`。

### 外部配置（用户手工，非任务范围）

`~/.config/opencode/opencode.json` 注册 4 个 openai-compatible provider
（baseURL=`http://localhost:13579/proxy/<组名>/v1`），每个 provider 暴露
两个模型 ID：`glm-5.3` 与 `glm-5.3-flash`（gpt-load 侧做名字兼容）。
档位纪律沿用 Router 既有判据：flash 为主，长程复杂用 glm-5.3——轮换只改
provider（通道），不动 Router 的档位选择。

## 测试（TDD：先写测试看红，再实现转绿）

- tests/test_config.py：缺省空表＋列表解析；坏类型（字符串）ConfigError
  点名 worker_providers；review_model 缺省空＋解析。
- tests/test_runner.py：TestNewSessionPublishingSid 内新增 model 透传
  （recording_popen 断言 argv 含 `--model p2/gpt-4.1`）。
- tests/test_orch.py（用 agora_harness + FakeRouter/FakeAgoraClient）：
  ① 轮换 happy path：doctor models 含 p1..p4/m1+strong/m2，Router 决策
  model="strong/m2"，worker_providers=("p1","p2","p3","p4")，iid=7 →
  create_calls[0]["model"]=="p4/m2" 且 entry["router_model"]=="p4/m2"；
  ② 回落：doctor 只有 strong/m2 → create 用原模型＋journal 含 warning；
  ③ 缺省 inert：不传 worker_providers → 决策模型逐字透传；
  ④ review_turn_model 单元（双键齐备→iid 取模；任一缺席→None）；
  ⑤ 评审 seam：FakeRunner.fake_new_sid 签名增 model=None 并记录，
  agora_harness(worker_providers=("p1","p2"), review_model="anywhere/gpt-4.1")
  下 review#8 调用 records["model"]=="p1/gpt-4.1"。

## 验收断言清单

1. `python3 -m pytest tests/test_config.py -q` 0 failed，新增 3 测试在列
2. `python3 -m pytest tests/test_runner.py -q` 0 failed，--model 透传测试在列
3. `python3 -m pytest tests/test_orch.py -q` 0 failed，轮换三态＋评审模型测试在列
4. `python3 -m pytest tests/ -q` 全量 0 failed
5. 设计文档落 `docs/superpowers/specs/2026-12-01-llm-channel-rotation-design.md`
6. `git diff --stat` 触点仅：config.py / orchestrator.py / runner.py /
   daemon.py / tests/{test_config,test_runner,test_orch}.py / 新设计文档
