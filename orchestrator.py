"""Turn orchestrator + reconcile for the GitLab issue agent (plan task 7).

Wires the six sibling modules (http listener / fsm / state ledger / api /
runner / gitop) into ONE serial turn pipeline with claim-before-run race
protection.

Design invariants (binding, from the plan's dual review):
- the daemon is a thin guarantee layer: per turn it does baseline fetch
  (agent-remote ref, in the main repo) -> run the agent (cwd = main repo;
  the agent builds its OWN worktree per its global rules) -> detect
  issue/<iid>-fix commits -> push -> reply. It NEVER checks out, creates
  worktrees, or commits anywhere. After a pushed fix turn (task 8) it
  spawns ONE fresh review# session running the REAL /review-loop with an
  explicit agent-remote..issue/<iid>-fix scope (non-blocking; the daemon
  re-pushes any Trivial fixes the reviewer commits). ONE worker thread
  consumes webhook events; a process-wide turn lock guarantees two
  opencode turns NEVER overlap.
- claim-before-run: status=pending + claimed_at + this turn's note ids are
  marked processed in ONE in-memory mutation and ONE atomic save_state,
  inside the ledger lock, so a concurrent reconcile can neither double-run
  the same note nor start a second session for the issue.
- finalize is CAS: only writes "active" when the current on-disk status is
  not "done" — a close that landed mid-turn is never rolled back.
- reply first, finalize after: a kill -9 between the two replays at most one
  duplicate reply (bounded, and filtered by the agent marker downstream).
- the listener opens its port at startup BEFORE the baseline reconcile runs
  (so GitLab hook deliveries succeed even while the reconcile works
  through a backlog of turns); the worker thread still starts consuming
  events only AFTER the baseline note-id snapshot, preserving the
  #RQ|  advisory-2 no-double-processing guarantee; periodic reconciles run from
#NN|  the worker loop, replay open issues' notes through the SAME fsm +
#VS|  per-note-id path as webhooks, close ledger entries whose issue left
#QH|  the open set (advisory-1), retry deferred issues, and — after the one-
#XW|  time "baselined" marker — turn untracked open issues that APPEARED since
#YB|  the baseline into synthetic "opened" events (polling fallback: new issues
#ZM|  get full turns even when the server blocks webhook delivery).

The listener is injected (anything with .queue/.start()/.stop()) because
http.py must be loaded under its importlib alias by the daemon.
"""

import dataclasses
import json
import os
import queue as _queue
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional

import api
from api import NOTE_MARKER as _DEFAULT_NOTE_MARKER
import approval
import fsm
import gitop
import router
from agora_client import AgoraProtocolError, AgoraRejected, AgoraUnavailable
import runner
import state

DEFAULT_RECONCILE_INTERVAL_S = 600
DEFAULT_OPENCODE_TIMEOUT_S = 1800
DEFAULT_REVIEW_TIMEOUT_S = 3600
DEFAULT_CLAIM_TIMEOUT_S = 5500  # ≥ review+opencode 全回合预算+余量(3600+1800+100)；防止 >1900s 的回合被误判 recycled stale claim 刷 defer_count(defer_limit=6)
DEFAULT_DEFER_LIMIT = 6
# gt-9f24: an abnormally-terminated review phase arms ONE delayed re-push;
# reconcile only acts once the review session had this long to land its
# late commits (2026-10-20 outage: reviewer committed 55min after the crash).
DEFAULT_REVIEW_PUSH_GRACE_S = 1800
DEFAULT_HEARTBEAT_INTERVAL_S = 600  # 0 = off: long-turn liveness note cadence
DEFAULT_SWEEP_INTERVAL_S = 1800  # 0 = off: 欠账巡检 (debt sweep) cadence
# ag-a9af5e: sweep report-repost probe budget — an armed issue is probed at
# most this many sweeps before the flag clears (retry window for a missing
# report / failed push probe: two sweeps, then journal + give up).
MAX_REPORT_PROBES = 2
# ag-21ea9f B4: steady-state reconcile pulls since the last success minus
# this margin; the overlap is deduped by is_note_processed (harmless).
RECONCILE_SINCE_OVERLAP_S = 660  # 600s reconcile cadence + 60s margin
# ag-1b0e6f: a wall longer than MAX_PAGES×PAGE_LIMIT (>2500 comments) blows
# the pagination guard; degrade ONLY on that signal — re-pull a short window
# through list_issue_comments' since seam (a server that ignores since
# behaves exactly as before the fallback: empty notes / held budget).
WALL_FALLBACK_SINCE_S = 7 * 86400
# 双机认领协议 v2（第 3 条）：发认领评论后等的裁决窗——窗内他机可同场
# 认领，窗后重读全部认领评论按 id 定胜负。测试经模块属性改 0。
ARBITRATION_WINDOW_S = 60

# F160 二段⑧（任务页规格面）：goal 超过该长度（复杂 issue——长断言清单）
# 时整篇溢写 wiki 规格页 issue-specs/<owner-repo>-<iid>.md，goal 换成
# ≤10 行短指针（规格页指针＋F160 契约句＋验收口径），对冲长 goal 上下文
# 膨胀致 worker 僵死的根因；模块常量调用时读，测试可 monkeypatch。
GOAL_SPEC_SPILL_CHARS = 2400

# Global experience-draft store (the agent-experience capture flow the
# protocol's 沉淀 step writes to): the post-push capture verification
# scans it for this issue's draft. Module constant read at CALL time, so
# tests can monkeypatch it per-harness.
EXPERIENCES_DIR = Path.home() / ".dotfiles/.agent-experiences/experiences"
# E2BIG guard: one argv entry is capped at 128 KiB by the kernel, and an
# oversized issue/comment body used to surface as a bare OSError outside
# the runner's mapped failures. Truncate the message (UTF-8 aware, so the
# byte bound holds for CJK too) at ~64 KiB and mark the cut; the title
# keeps its existing 40-char cap.
MAX_MESSAGE_BYTES = 64 * 1024
_TRUNCATED_MARK = "\n…[内容过长，已截断]"

# Synthetic retry job on the worker queue (a Gitea payload never has keys
# starting with "__", so this cannot collide with a real webhook event).
# starting with "__", so this cannot collide with a real webhook event).
_REQUEUE = "__requeue__"

RETRY_MESSAGE = "(系统重试) 请继续处理本 issue 的未尽事项。"

# ag-af6e1a fix4：连续 no-op 确认取消的回炉上限（issue#5/6/7 空转判例）。
NOOP_REQUEUE_CAP = 2

# no-op 申报标记（判据按问题头部窗口匹配，容忍措辞漂移）。
_NOOP_DECLARATION_PREFIX = "no-op"
UNPAUSE_NOTE = "✅ 收到「恢复」，这个 issue 已恢复自动处理。"
SESSION_INVALID_NOTE = "⚠️ 原来的工作会话失效了，已自动开启新会话继续处理。"
REVIEW_FAILED_NOTE = ("⚠️ 改动已推送，但推送后的自动检查没跑完（超时或"
                      "崩溃）。下一步：建议你人工看一眼这次的改动。")
REPOST_NOT_FOUND_NOTE = ("⚠️ 没找到可补发的汇报（当时没有留下完整汇报"
                         "记录）。下一步：如需汇报，回复评论让 AI 重新"
                         "处理一遍；或人工核对相关提交。")
# ag-1c7315: panel disposal ack for 「重试」 — the human must see the new
# round semantics (new worker/credentials, fail streak reset, env rebuilt
# from the current remote tip) on the issue panel. ag-c683cd: 人话首行＋
# 技术细节收进 <details>（F160 契约句是 worker 进度可见性锚，测试依赖）。
REDISPATCH_NOTE = ("✅ 已按「重试」重新开一轮：新 AI 正在处理任务 {tid}。"
                   "不用你操作，后续进展会自动发到本 issue。\n\n"
                   "<details><summary>展开查看：技术细节</summary>\n"
                   "重派 agora 任务 {tid}：新 worker／新凭据、失败计数清零、"
                   "环境按当前远端 tip 重建，后续评论直达新 worker。"
                   "worker 契约（F160）：里程碑 post(kind=note) 一句话汇报；"
                   "收到催办后必须回报自检结论。\n</details>")

# task 8: prompt for the post-push review phase. The spawned headless child
# runs the REAL /review-loop command (resolved via its own user-level
# opencode config — the command and module matrix are NOT restated here).
# Adaptations over a plain interactive review:
# - the scope is EXPLICIT (never derived from .last-reviewed);
# - all review-loop evidence goes to the persistent per-instance dir
#   (<repo>/.omo/evidence/<service_name>/...) because the reviewer's
#   worktree is ephemeral;
# - the reviewer may fix only Trivial findings, never push (the daemon
#   pushes after the phase returns), never touch the main working copy.
# Placeholders {evidence_dir}/{verify_command} are instance data threaded
# from config by the orchestrator (service_name/verify_command fields).
# - step 0: the orchestrator streams the session ID into
#   <evidence_dir>/session-id.txt while the review session is still
#   starting; the reviewer reads it (before /review-loop step 1) instead
#   of guessing its own ID — the command's own sqlite lookup is fallback.
# - final step: the reviewer deletes its own review worktree (keep the fix branch) before the summary.
# - one-shot process discipline——lanes parallel but collected in-turn, ending the turn exits the process and kills the lanes;
REVIEW_PROMPT = """第 0 步（本会话 ID 获取）：本会话的 ID 已由编排方流式写入 {evidence_dir}/session-id.txt（会话启动后数秒内出现，原子落盘）。执行 /review-loop 第 1 步之前，先读取该文件取得本会话 ID（若文件尚未出现则等待重读，累计 ≤15 秒）；该 ID 用于防重入标记与证据文件命名；若等待后仍取不到，才退回命令自带的会话 ID 获取法。

本轮为 bot 修复推送后的自动评审（issue#{iid}）。请执行 /review-loop 命令（真实命令与模块矩阵，按你的用户级配置自行解析，勿在此复述模块内容），评审范围显式指定为：

refs/remotes/agent-remote/{default_branch}..issue/{iid}-fix

范围以上述显式 diff 区间为准，禁止使用 .last-reviewed 推导。

评审执行方式（遵循你自己的全局 worktree 规则）：在主仓同级父目录建临时 worktree 并检出 issue/{iid}-fix 分支，在该 worktree 内运行项目门禁：{verify_command}。但所有 review-loop 证据文件一律改写到持久目录：{evidence_dir}/（不要写 worktree 本地的 .review-loop/，worktree 是临时的，结束即清）。

一次性进程纪律：本会话由一次性 headless opencode run 进程承载，结束回合即进程退出，所有后台任务随之湮灭。评审巷道照常并行发射，但收集必须在本回合内以 background_output(block=true) 逐条阻塞收齐（单次超时便再次 block 续收）；严禁以结束回合等待系统通知来收束收集。

委派边界：仅当发现处于 Trivial 界内（≤1 个文件且 ≤20 行改动）时，才可在同一分支 issue/{iid}-fix 上以最小提交修复，提交信息前缀 review(issue-agent): 并带 trailer Issue: #{iid}；超出 Trivial 界内的发现只上报不修复（升级人工处理）；严禁推送（推送统一由 daemon 执行）；严禁触碰主工作副本、git 默认分支与基线分支 {default_branch}。

收尾清理（无论评审结论如何、是否有 Trivial 修复）：删除本次评审 worktree——在主仓执行 git worktree remove <本次评审 worktree 路径>（保留 issue/{iid}-fix 分支与提交，严禁删分支）；若因未跟踪构建产物（如 build.log/ctest.log/build.exit）阻删，改用 git worktree remove --force。

最后以简明中文评审总结收尾（发现、修复、门禁结果、豁免/限度），该总结将作为 issue 评论发出。"""

# Generic gate wording when the instance config carries no verify_command.
DEFAULT_VERIFY_COMMAND = ("运行项目自带的验证手段（测试/lint/构建；若均无则做语法级自检），"
                          "例如 python3 -m pytest tests/ -q")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _truncate_utf8(text, max_bytes):
    """Clip *text* to at most *max_bytes* of UTF-8, appending the truncation
    mark when a cut happened (mid-character splits are dropped)."""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore") + _TRUNCATED_MARK


def _empty_entry() -> dict:
    """A fresh ledger entry (schema documented as stable in state.py)."""
    return {
        "status": "active",
        "session_id": None,
        "branch": None,
        "processed_note_ids": [],
        "last_note_id": None,
        "claimed_at": None,
        "defer_count": 0,
        "review_push_pending_at": None,
        "report_probe_pending": False,
        "report_probe_count": 0,
        # P2-12：goal-gate 待澄清挂起时间戳（健康摘要超龄清单；新回合清除）
        "clarify_pending_at": None,
        # agora 七字段（设计 §9.6，与 state._new_issue 同步）
        "agora_task_id": None,
        "agora_status": None,
        "delivery_commit": None,
        "agora_pending": False,
        "router_goal": None,
        "router_model": None,
        "router_deliverable": None,
        # F160 二段⑦：worker 提问呈面记录（{tid, body, time}，最新一条
        # 覆盖；人工回评经 relay 直达 worker 后由人清视野，不自动消解）
        "agora_question": None,
        # 双机认领 v2（与 state._new_issue 同步）
        "owner": {"machine": None, "claim_comment_id": None},
        "claim_state": "none",
    }


class Orchestrator:
    """Turn pipeline over the injected listener queue and API client.

    Concurrency model: max_parallel worker threads consume the queue; a
    BOUNDED slot semaphore caps in-flight turns, and a per-issue lock keeps
    every same-issue event sequence strictly serial. max_parallel=1 (the
    default) reproduces the historical one-worker turn lock exactly."""

    def __init__(self, *, project, api, journal, listener=None, state_path,
                 repo_path,
                 remote_url, protocol_path, ssl_verify=True,
                 default_branch="master",
                 note_marker="", service_name="issue-agent", verify_command="",
                 reconcile_interval=DEFAULT_RECONCILE_INTERVAL_S,
                 opencode_timeout=DEFAULT_OPENCODE_TIMEOUT_S,
                 review_enabled=True, review_timeout=DEFAULT_REVIEW_TIMEOUT_S,
                 claim_timeout_s=DEFAULT_CLAIM_TIMEOUT_S,
                 defer_limit=DEFAULT_DEFER_LIMIT,
                 review_push_grace_s=DEFAULT_REVIEW_PUSH_GRACE_S,
                 heartbeat_interval: int = DEFAULT_HEARTBEAT_INTERVAL_S,
                 sweep_interval: int = DEFAULT_SWEEP_INTERVAL_S,
                 max_parallel: int = 1,
                 review_cmd: str = "",
                 verify_base_prefix: str = "",
                 callback_url: str = "",
                 worktree_path: str = "",
                 machine_id: str = "",
                 approvers: tuple = (),
                 commanders: tuple = (),
                 worker_providers: tuple = (),
                 review_model: str = "",
                 gitea_user: str = "",
                 teardown: Optional[Callable[[], None]] = None,
                 agora_client=None,
                 router=None,
                 agora_monitor=None,
                 ledger_lock=None):
        self.project = project
        self.api = api
        self.listener = listener
        # 协议 v2 纯轮询：daemon 不再注入 webhook listener——队列改由本类
        # 自持（worker/scan/reconcile 仍共用同一 job 面）。
        self.queue = listener.queue if listener is not None else _queue.Queue()
        # 双机认领 v2：本机身份（空＝不参与认领，只对账——老 config 过渡）
        self.machine_id = machine_id
        self.state_path = state_path
        self.repo_path = repo_path
        self._journal = journal if journal is not None else (lambda message: None)
        self.worktree_path = worktree_path  # DEPRECATED: kept for config
        # compat; the agent manages its own worktrees now. Only logged.
        if worktree_path:
            self._journal(
                "config: worktree_path is deprecated and ignored "
                "(the agent creates/manages its own worktrees)")
        self.remote_url = remote_url
        self.protocol_path = protocol_path
        self.ssl_verify = ssl_verify
        self.default_branch = default_branch
        # Instance identity: the note marker filters the fsm (injected into
        # every decide() call) and mirrors what the api client stamps on
        # every posted note; service_name namespaces evidence dirs.
        self.note_marker = note_marker or _DEFAULT_NOTE_MARKER
        self._fsm_markers = (self.note_marker,)
        # ag-464a1b 作者域闸注入面：整行命令白名单追加（config.commanders，
        # issue 提出人为缺省白名单）＋bot 自身身份（config.gitea_user——
        # 一律拒发命令）——随每一次 fsm.decide 注入。
        self._commanders = tuple(c for c in (commanders or ()) if c)
        self._gitea_user = gitea_user or ""
        # ag-f5cf97：LLM 通道粘性轮换（dispatch 决策与评审会话共用）；
        # 空表/空串＝特性关，零行为变化。退化项（空串/空白）不入取模序列
        # （终闸 B 册 S-1：防 ` /model` 形态直进 --model argv）。
        self.worker_providers = tuple(p for p in (worker_providers or ())
                                      if p and str(p).strip())
        self.review_model = review_model or ""
        self.service_name = service_name
        self.verify_command = verify_command or DEFAULT_VERIFY_COMMAND
        self.reconcile_interval = reconcile_interval
        # ag-af6e1a fix3：启动对账瞬断短重试面（间隔/次数实例属性＝测试注入点）；
        # _baseline_unbuilt＝重试耗尽后的「基线无效」标记（本 boot 内存面），
        # 扫描循环据此每轮先重建基线——正常首跑（启动即建成）零行为变化。
        self._startup_retry_interval_s = 5.0
        self._startup_reconcile_retries = 3
        self._baseline_unbuilt = False
        # F114 门审命令（config.review_cmd 透传；空＝协议锚路径）
        self.review_cmd = review_cmd
        # ag-fb9e5a 缺陷2：基线领先防护模板（config.verify_base_prefix
        # 透传；空＝不动，_verify_base_guard 消费）
        self.verify_base_prefix = verify_base_prefix
        self.opencode_timeout = opencode_timeout
        self.review_enabled = review_enabled
        self.review_timeout = review_timeout
        self.claim_timeout_s = claim_timeout_s
        self.defer_limit = defer_limit
        self.review_push_grace_s = max(1, int(review_push_grace_s))
        # heartbeat (A+C): A side (runner on_event) only writes memory; the
        # C side heartbeat thread is the SOLE comment outlet, so the note
        # rate is hard-capped at one per interval per in-flight turn no
        # matter how fast the activity description churns.
        self.heartbeat_interval = max(0, int(heartbeat_interval))
        self._in_flight = {}  # iid -> {start, activity, last_post} (guard below)
        self._hb_guard = threading.Lock()
        self._hb_thread = None
        # 欠账巡检 (debt sweep): one thread re-pushing fix branches that lead
        # origin and re-posting replies owed by the blocked path. The debt
        # store lives BESIDE the ledger as an orchestrator-owned file: the
        # sweep records reply text + swept head shas, which state.py's frozen
        # schema has no room for.
        self.sweep_interval = max(0, int(sweep_interval))
        self._sweep_path = os.fspath(state_path) + ".sweep.json"
        self._sweep_guard = threading.Lock()
        self._sweep_thread = None
        # ag-21ea9f B4: orchestrator-owned store beside the ledger (as _sweep_path).
        self._since_path = os.fspath(state_path) + ".since.json"
        self.callback_url = callback_url
        self._teardown = teardown
        # agora 服务客户端（计划 Task 1 只注入保存；Task 3 的 _run_turn 才
        # 消费——pre-flight 裁定本单不动执行路径）。legacy 恒 None。
        self.agora_client = agora_client
        # 语义 Router（P1-5 每次新会话；计划 Task 2 只注入保存；Task 3
        # decide 才消费）。legacy 恒 None。
        self.router = router
        # ag-af6e1a fix2：注入 Router 的决策等待收敛到 Router 预算（缺省
        # 180s，env 覆盖）——daemon 传入的 worker 预算不再外溢到决策路径；
        # 超时 TurnTimeout 由 _agora_route 既有 defer 分支消化。
        if router is not None:
            router._timeout_s = runner.router_decision_timeout_s()
        # agora 任务监视器（计划 Task 3）：登记派发后的活动任务并轮询；
        # start/stop 随本类生命周期。legacy 恒 None。
        self.agora_monitor = agora_monitor
        self.max_parallel = max(1, int(max_parallel))
        # ledger lock: every load-mutate-save sequence (and decide+claim) runs
        # under it, so worker and a concurrent reconcile never interleave
        # writes. daemon（agora 模式）注入与 SemanticRouter persist 共用的
        # 同一把可重入锁——Router 落 sid 与本类写账本互斥（计划 Task 2）。
        # 缺省回退也必须可重入：_agora_route 持锁内调 _defer/_blocked 会
        # 同线程再取锁，普通 Lock 确定性自锁（评审环 F1）。
        self._ledger_lock = (ledger_lock if ledger_lock is not None
                             else threading.RLock())
        # monitor 交付上下文接线（Task 4）：daemon 构造面不变（T3 wiring
        # 锁定），此处把 git 交付原语与共享账本锁一并交给 monitor——
        # delivery_commit 落账与回合侧账本写互斥。
        if self.agora_monitor is not None:
            self.agora_monitor.attach_delivery(
                repo_path=self.repo_path, remote_url=self.remote_url,
                ssl_verify=self.ssl_verify, state_path=self.state_path,
                ledger_lock=self._ledger_lock,
                branch_lock=self._branch_lock)  # P2-10 分支 ref 单写者锁
            # 会话面接线（Task 5）：issue 评论通道（终态汇报/worker 进度
            # 镜像/提问呈面/心跳共用）与心跳间隔。F160 二段⑦起 worker
            # 提问不再自动作答（answer_question 回调与 Router 答复回路
            # 退役）。daemon 构造面依旧不变。
            self.agora_monitor.attach_conversation(
                post_note=self._post_note,
                heartbeat_interval=self.heartbeat_interval)
            self.agora_monitor.attach_slot_callback(self._on_slots_freed)
            # ag-72646a：评论批准执行器（「批准 <裁定id>」面板指令 → root
            # task_update）。构造在 monitor 接线之后（消费其裁定 store）；
            # approvers 白名单来自 config（缺省 [gitea_user]）。纯代码零
            # LLM——router 不入本链路。
            self.approval = approval.CommentApproval(
                api=api, project=project, agora_client=agora_client,
                monitor=self.agora_monitor, approvers=approvers,
                journal=self._journal, post_note=self._post_note)
        else:
            self.approval = None
        # bounded turn slots + per-issue locks replace the historical process-
        # wide turn lock: at most max_parallel turns in flight, and a given
        # issue's turns never overlap (same-issue events queue behind the lock).
        self._turn_slots = threading.BoundedSemaphore(self.max_parallel)
        self._iid_locks = {}
        self._iid_locks_guard = threading.Lock()
        # P2-10：分支 ref 单写者锁——issue/<iid>-fix 本地 ref 的全部写路径
        # （monitor 拨正/close-push/sweep 补推/legacy 回合推送）过同一把
        # per-branch 锁，消「同时刻两写者」竞态（a2153c2 yield 的残余面）
        self._branch_locks = {}
        self._branch_locks_guard = threading.Lock()
        self._stop = threading.Event()
        self._workers = []
        # queue-wait budget invariant: a same-issue event claimed and queued
        # behind another turn of that issue ages its claim for up to one full
        # turn budget (opencode + review). If the recycle threshold is below
        # that, the recycle fires mid-wait and requeues a duplicate retry —
        # deterministic config check, journaled once at startup.
        if self.opencode_timeout + self.review_timeout + 100 > self.claim_timeout_s:
            self._journal(
                f"config: claim_timeout_s ({self.claim_timeout_s}) is below the "
                f"full turn budget (opencode {self.opencode_timeout} + review "
                f"{self.review_timeout} + margin) — a long turn can outlive a "
                "queued same-issue claim and trigger a spurious recycle retry; "
                "raise claim_timeout_s")
        self._last_reconcile = time.monotonic()
        self._poll_s = min(1.0, self.reconcile_interval)
        self._repo_misses = 0
        # 双机认领 v2：扫描循环（恒跑；认领唯一入口）与裁决窗内勿扰旗
        self._scan_interval = self.reconcile_interval
        self._last_scan = 0.0
        self._scan_thread = None
        if not self.machine_id:
            self._journal("config: machine_id 缺失——本机不参与认领"
                          "（只对账不发起），重跑 install.sh 生成")

    # ------------------------------------------------------------------ setup

    def start(self):
        """Orphan cleanup -> listener (port opens EARLY, F17: hook deliveries
        must succeed even while the reconcile below grinds through backlog
        turns that each run up to opencode_timeout) -> baseline reconcile ->
        worker LAST. The listener only enqueues, so events queue up during
        the reconcile and are consumed after the baseline snapshot — the
        advisory-2 ordering (snapshot before any webhook consumption) holds.

        agora monitor FIRST（ocr R1 #1）：monitor.start() 内含账本恢复——
        必须先于 listener/baseline reconcile 的评论重放，否则重启窗口内
        注册表为空、直通门控失灵，会为在飞任务重复建单。
        """
        if self.agora_monitor is not None:
            self.agora_monitor.start()
        self._startup_orphan_cleanup()
        # 协议 v2：listener 可缺省（纯轮询；daemon 不再构造）。注入时照旧
        # 先开端口（F17 语义保留给测试/过渡部署）。
        port = self.listener.start() if self.listener is not None else None
        # D1: the startup reconcile is the one call not yet behind a guard —
        # a failure (API down at boot) must journal, never crash the daemon;
        # the worker retries it on the interval via the same path.
        self._startup_reconcile()
        self._workers = [
            threading.Thread(
                target=self._worker_loop, name=f"issue-agent-worker-{n}", daemon=True)
            for n in range(self.max_parallel)]
        for worker in self._workers:
            worker.start()
        self._scan_thread = threading.Thread(
            target=self._scan_loop, name="issue-agent-scan", daemon=True)
        self._scan_thread.start()
        if self.heartbeat_interval:
            self._hb_thread = threading.Thread(
                target=self._heartbeat_loop, name="issue-agent-heartbeat",
                daemon=True)
            self._hb_thread.start()
        if self.sweep_interval:
            self._sweep_thread = threading.Thread(
                target=self._sweep_loop, name="issue-agent-sweep", daemon=True)
            self._sweep_thread.start()
        if port is not None:
            self._journal(f"startup: listener up (port={port})")
        self._journal(f"startup: baseline reconciled, workers running "
                      f"(max_parallel={self.max_parallel}), scan loop on "
                      f"(machine={self.machine_id or 'N/A'})")
        return port

    def stop(self):
        self._stop.set()
        if self.listener is not None:
            try:
                self.listener.stop()
            except Exception as exc:  # listener teardown must not mask shutdown
                self._journal(f"shutdown: listener stop failed: {exc!r}")
        for worker in self._workers:
            worker.join(timeout=10)
        self._workers = []
        if self._scan_thread is not None:
            self._scan_thread.join(timeout=10)
            self._scan_thread = None
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=5)
            self._hb_thread = None
        if self._sweep_thread is not None:
            self._sweep_thread.join(timeout=5)
            self._sweep_thread = None
        if self.agora_monitor is not None:
            self.agora_monitor.stop()

    def _startup_orphan_cleanup(self):
        """No worker thread exists yet, so every pending claim is an orphan
        (kill -9 between claim and finalize): recycle to defer and requeue."""
        with self._ledger_lock:  # recycle 自带 load→mutate→save：不得绕锁
            recycled = state.claim_timeout_recycle(
                self.state_path, datetime.now(timezone.utc), 0)
        for iid in recycled:
            self._journal(f"startup: orphan pending issue#{iid} recycled to defer, requeued")
            self.queue.put({_REQUEUE: int(iid), "reason": "orphan-pending"})

    # ------------------------------------------------------------------ worker

    def _worker_loop(self):
        while not self._stop.is_set():
            try:
                job = self.queue.get(timeout=self._poll_s)
            except _queue.Empty:
                # claim the pacing window BEFORE running: with max_parallel>1
                # several workers hit this branch simultaneously and the
                # check-then-act would double-fire reconcile without it
                if time.monotonic() - self._last_reconcile >= self.reconcile_interval:
                    self._last_reconcile = time.monotonic()
                    self._safe_reconcile()
                continue
            try:
                self._dispatch(job)
            except Exception as exc:  # the worker must never die
                self._journal(f"worker: unhandled error processing job: {exc!r}")

    def _dispatch(self, job):
        if isinstance(job, dict) and _REQUEUE in job:
            self._handle_requeue(int(job[_REQUEUE]))
        else:
            self._handle_event(job)

    def _safe_reconcile(self):
        try:
            self.reconcile()
        except Exception as exc:
            self._journal(f"reconcile: failed: {exc!r}")

    def _startup_reconcile(self):
        """ag-af6e1a fix3：启动对账瞬断短重试——以「账本基线是否建成」为
        成败判据（reconcile 内部吞 ApiTransientError 早退），失败重试 ×3
        （间隔可注入）；耗尽仍败置 _baseline_unbuilt 标记，扫描循环每轮
        先重建基线、成功即恢复认领（107 判例：开机竞态 9 分钟才自愈）。"""
        attempts = 1 + self._startup_reconcile_retries
        for attempt in range(attempts):
            self._safe_reconcile()
            with self._ledger_lock:
                built = state.load_state(
                    self.state_path, warn=self._journal).get("baselined") is True
            if built:
                return
            if attempt < attempts - 1:
                self._journal(f"startup: baseline not built (attempt "
                              f"{attempt + 1}/{attempts}), retrying")
                time.sleep(self._startup_retry_interval_s)
        self._baseline_unbuilt = True
        self._journal("startup: baseline still unbuilt after retries — "
                      "scan loop will rebuild it each round")

    # ------------------------------------------------------------- scan (v2)

    def _scan_loop(self):
        """扫描循环（协议 v2 第 2 条）：恒跑；空槽才认领，满槽不预占。"""
        while not self._stop.is_set():
            if time.monotonic() - self._last_scan >= self._scan_interval:
                self._last_scan = time.monotonic()
                try:
                    self._scan_once()
                except Exception as exc:  # 扫描线程永不死
                    self._journal(f"scan: failed: {exc!r}")
            self._stop.wait(min(1.0, self._scan_interval))

    def _scan_once(self):
        """一次扫描：空槽两级分配（triggered 池优先，池空才认领新 issue）。
        认领的唯一入口——reconcile 只对账不认领（协议第 1/2 条）。"""
        if not self.machine_id:
            return
        # ag-af6e1a fix3：本 boot 启动重试耗尽（基线无效标记）→ scan 每轮
        # 先重建基线，成功即恢复认领，仍败本轮不认领；正常首跑零变化。
        if self._baseline_unbuilt:
            self._journal("scan: baseline unbuilt — rebuilding before claiming")
            self._safe_reconcile()
            with self._ledger_lock:
                built = state.load_state(
                    self.state_path, warn=self._journal).get("baselined") is True
            if built:
                self._baseline_unbuilt = False  # 基线重建成功：恢复认领
            else:
                return
        try:
            issues = self.api.list_open_issues(self.project)
        except api.ApiAuthError as exc:
            self._journal(f"CRITICAL: scan cannot read the API: {exc}")
            return
        except api.ApiTransientError as exc:
            self._journal(f"scan: aborted, API transient failure: {exc}")
            return
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            # 一级 triggered 池需求（pending 未消/停靠/defer 待重试）＋在飞
            # 占用（agora 注册面）同口径折算空槽；满槽即返回（不预占）。
            demand = sum(
                1 for e in ledger["issues"].values()
                if e.get("claim_state") != "yielded"
                and (e["status"] in ("pending", "defer")
                     or e.get("claim_state") == "candidate"))
            occupied = (len(self.agora_monitor.tasks())
                        if self.agora_monitor is not None else 0)
            # 二级候选：无主 open issue——未跟踪（新 issue）／认输后他方
            # 认领评论已被人工删除（孤儿恢复，协议第 7 条）；adopted 存量
            # 仅当被人类新评论唤醒（存量唤醒同样走认领面，双机不双吃）
            candidates = []
            for issue in issues:
                iid = issue.get("number")
                if iid is None:
                    continue
                entry = ledger["issues"].get(str(int(iid)))
                if entry is None \
                        or entry.get("claim_state") == "yielded" \
                        or (entry.get("claim_state") == "none"
                            and entry.get("status") == "adopted"):
                    candidates.append((int(iid), issue, dict(entry or {})))
        free = self.max_parallel - max(demand, occupied)
        for iid, issue, entry in sorted(candidates, key=lambda c: c[0]):
            if free <= 0:
                break
            wake = None
            if entry.get("claim_state") == "none" \
                    and entry.get("status") == "adopted":
                wake = self._fresh_human_notes(iid, entry)
                if not wake:
                    continue  # 静默存量：无人类新评论，不认领
            if self._claim_new_issue(iid, issue, wake_notes=wake):
                free -= 1  # 接手开工＝占一槽；认输不占

    def _claim_new_issue(self, iid, issue, wake_notes=None) -> bool:
        """认领协议（第 3/4 条）：复核→发认领评论→裁决窗→id 定胜负。
        返回 True＝我赢并已接手开工（占槽）。*wake_notes*＝存量唤醒场景的
        未消费人类评论（接管回合直通，不再二次重放）。"""
        # 认领前复核：已有任何他机认领评论＝有主（最早认领终身有效）
        claims = self._read_claims(iid)
        if claims is None:
            return False
        others = [(cid, m) for cid, m in claims if m != self.machine_id]
        if others:
            self._record_other_owner(iid, min(others))
            self._journal(f"claim: issue#{iid} 已被他机 {min(others)[1]} "
                          f"认领（comment#{min(others)[0]}），本机不参与")
            return False
        try:
            note = self.api.post_claim(self.project, iid, self.machine_id)
        except Exception as exc:
            self._journal(f"claim: issue#{iid} 认领评论发送失败: {exc!r}")
            return False
        my_id = (note or {}).get("id")
        if my_id is None:
            self._journal(f"claim: issue#{iid} 认领评论无 id，放弃本轮")
            return False
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].setdefault(
                str(int(iid)), _empty_entry())
            if entry["status"] == "active" and not entry["session_id"] \
                    and not entry["processed_note_ids"]:
                entry["status"] = "adopted"  # 新入账候选：未开工过
            entry["claim_state"] = "candidate"
            entry["owner"] = {"machine": self.machine_id,
                              "claim_comment_id": int(my_id)}
            state.save_state(self.state_path, ledger)
        self._journal(f"claim: issue#{iid} 认领评论已发（comment#{my_id}），"
                      f"等 {ARBITRATION_WINDOW_S}s 裁决窗")
        time.sleep(ARBITRATION_WINDOW_S)
        return self._arbitrate(iid, issue, wake_notes)

    def _arbitrate(self, iid, issue, wake_notes=None) -> bool:
        """裁决窗后重读全部认领评论：自己的 id 最小则接手；否则认输
        （owner=other 不再重试）。candidate 态崩溃后由 reconcile 复算。"""
        claims = self._read_claims(iid)
        if claims is None:
            return False  # candidate 留账，下轮对账复算
        mine = [cid for cid, m in claims if m == self.machine_id]
        others = [(cid, m) for cid, m in claims if m != self.machine_id]
        if mine and (not others or min(mine) < min(others)[0]):
            with self._ledger_lock:
                ledger = state.load_state(self.state_path, warn=self._journal)
                entry = ledger["issues"].setdefault(
                    str(int(iid)), _empty_entry())
                if entry["status"] == "pending":
                    # 裁决窗内 reconcile 的 candidate 恢复已派发（B 册终闸
                    # 双派发竞态）——本轮不再复派，回合归恢复路径
                    self._journal(f"claim: issue#{iid} 已在裁决窗内被接管"
                                  "派发，跳过重复开工")
                    return True
                entry["claim_state"] = "owned"
                entry["owner"] = {"machine": self.machine_id,
                                  "claim_comment_id": min(mine)}
                self._claim(iid, [c["id"] for c in wake_notes or []
                                  if c.get("id") is not None], ledger)
            self._journal(f"claim: issue#{iid} 裁决胜出（comment#"
                          f"{min(mine)}），接手开工")
            self._dispatch_owned(iid, issue, wake_notes)
            return True
        if others:
            self._record_other_owner(iid, min(others))
            self._journal(f"claim: issue#{iid} 裁决认输（对方 comment#"
                          f"{min(others)[0]} 更早），不再重试")
            return False
        # 我的认领评论被删且无人认领：回 none，下轮重新认领
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is not None:
                entry["claim_state"] = "none"
                entry["owner"] = {"machine": None, "claim_comment_id": None}
                state.save_state(self.state_path, ledger)
        return False

    def _read_claims(self, iid):
        """该 issue 全部认领评论 [(id, machine)]；失败返回 None（下轮再试）。"""
        try:
            return fsm.claim_comments(
                self.api.list_issue_comments(self.project, int(iid)))
        except Exception as exc:
            self._journal(f"claim: issue#{iid} 认领评论读取失败: {exc!r}")
            return None

    def _record_other_owner(self, iid, other):
        """他机持有记账（认输/复核发现同归）：owner=other、claim_state=yielded。"""
        cid, machine = other
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].setdefault(str(int(iid)), _empty_entry())
            entry["claim_state"] = "yielded"
            entry["owner"] = {"machine": machine, "claim_comment_id": int(cid)}
            state.save_state(self.state_path, ledger)

    def _dispatch_owned(self, iid, issue, wake_notes=None):
        """认领接管开工：直接进回合管线（非 fsm 事件面——认领是 daemon 决策）。
        首回合消息＝issue 标题＋正文（与 opened 事件同构）；存量唤醒场景
        追加未消费人类评论正文（已随 claim 记账，不再二次重放）。"""
        record = {"issue": {"number": int(iid),
                            "title": issue.get("title") or "",
                            "body": issue.get("body") or "", "state": "open"}}
        message, title = self._message_and_title(record, iid)
        bodies = [c.get("body") or "" for c in (wake_notes or [])]
        if bodies:
            message = _truncate_utf8(
                message + "\n\n人类新评论：\n" + "\n".join(bodies),
                MAX_MESSAGE_BYTES)
        self._run_turn(iid, message=message, title=title, session_id=None,
                       action="new", event={"kind": "claim-takeover",
                                            "issue": record["issue"]},
                       note_id=0)

    def _fresh_human_notes(self, iid, entry):
        """adopted 存量的未消费人类评论（无 🤖 机器标记）；读失败返回 []
        ——下轮扫描再判（宁可迟认领不可错认领）。"""
        try:
            comments = self.api.list_issue_comments(self.project, int(iid))
        except Exception as exc:
            self._journal(f"scan: issue#{iid} 存量唤醒探测失败: {exc!r}")
            return []
        processed = set(entry.get("processed_note_ids") or [])
        return [c for c in comments
                if c.get("id") is not None and c["id"] not in processed
                and "\U0001f916" not in (c.get("body") or "")]

    # ------------------------------------------------------------------ events

    def _handle_event(self, event):
        """One webhook-shaped event -> fsm decision -> side effects."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            decision = fsm.decide(event, ledger["issues"],
                                  markers=self._fsm_markers,
                                  commanders=self._commanders,
                                  bot_user=self._gitea_user)
            action, iid = decision["action"], decision["iid"]
            if action == "ignore":
                self._journal(f"event ignored: {decision['reason']} (iid={iid})")
                return
            if action in ("new", "continue", "repost"):
                note_ids = self._note_ids(event)
                pre_entry = ledger["issues"].get(str(int(iid)))
                pre_status = pre_entry.get("status") if isinstance(pre_entry, dict) else None
                self._claim(iid, note_ids, ledger)
                session_id = ledger["issues"][str(int(iid))].get("session_id")
                message, title = self._message_and_title(event, iid)
        # ack/gates/opencode run OUTSIDE the ledger lock
        if action == "repost":
            # same-issue serialization as a real turn (the export sweep and
            # note post must never interleave with an in-flight turn)
            with self._iid_lock(iid), self._turn_slots:
                reposted = self._repost_report(iid, session_id, pre_status)
            if reposted:
                return
            if pre_status == "paused":
                # 暂停纪律：降级绝不对 paused issue 派工——保持暂停、闭环认领
                with self._ledger_lock:
                    ledger = state.load_state(self.state_path, warn=self._journal)
                    entry = ledger["issues"].get(str(int(iid)))
                    if entry is not None:
                        if entry["status"] == "pending":  # close 落在探测期间则不回卷
                            entry["status"] = "paused"
                        entry["claimed_at"] = None
                        state.save_state(self.state_path, ledger)
                self._journal(f"repost: issue#{iid} paused, no fallback turn")
                return
            action = "continue"
        if action in ("new", "continue"):
            self._run_turn(iid, message=message, title=title,
                           session_id=session_id, action=action, event=event,
                           note_id=note_ids[-1] if note_ids else 0)
            return
        # ag-1c7315: panel disposal commands for a blocked agora task
        # (whole-line 重试/取消任务 — classified by the fsm)
        if action in ("redispatch", "cancel_task"):
            self._agora_disposal_command(iid, action, event)
            return
        # ag-72646a: panel approval command (whole-line 批准 <裁定id>)
        if action == "approve":
            self._approval_command(iid, event)
            return
        # pause / unpause / close / reopen: ledger mutation inside the lock
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            key = str(int(iid))
            entry = ledger["issues"].get(key)
            if entry is None:
                self._journal(f"{action} for untracked issue#{iid}: tolerated, ignored")
                return
            note_ids = self._note_ids(event)
            if note_ids:
                state.mark_processed(ledger, iid, note_ids)
                entry = ledger["issues"][key]
            entry["status"] = {"pause": "paused", "unpause": "active",
                               "close": "done", "reopen": "active"}[action]
            if action == "reopen":
                # ag-af6e1a fix4：重开＝人工续办指令，no-op 连续计数归零
                entry.pop("noop_cancel_count", None)
            if action == "close":
                entry["claimed_at"] = None
                # close-push owns the branch from here; a surviving mark
                # would auto-push post-close manual work after a reopen
                entry.pop("review_push_pending_at", None)
                # ag-a9af5e: close ownership — no report probe past a close
                entry.pop("report_probe_pending", None)
                entry.pop("report_probe_count", None)
            state.save_state(self.state_path, ledger)
        self._journal(f"ledger: issue#{iid} -> {entry['status']} ({decision['reason']})")
        if action == "close":
            self._agora_cancel_on_close(iid, entry.get("agora_task_id"))
            # the PRIMARY close channel (webhook delivered): a fix branch that
            # only gained commits after the last turn (TUI takeover, manual
            # work) would otherwise never reach the remote (issue#139)
            self._push_on_close(int(iid))
        if action == "unpause":
            self._post_note(iid, UNPAUSE_NOTE)

    def _repost_report(self, iid, session_id, pre_status=None):
        """「重发汇报」轻量补发回合：零派工/零提交/零推送。

        agora 模式（Task 5，设计 §9.5）：直接复用 monitor 持久化的 worker
        报告；无报告只发事实型未找到评论（同样零派工零推送，不打扰
        worker）。

        Preconditions (legacy): the fix branch is verifiably on the remote
        (nothing to push) AND the issue's review loop ran (<repo>/.review-loop/
        present). Anything else — including a failed probe — journals and
        returns False so the caller degrades to a normal continue turn
        (never for a paused issue — the caller gates that).
        On success the last session report (export sweep) goes up as-is,
        or REPOST_NOT_FOUND_NOTE when no report is found, and the claim is
        closed (claimed_at None; status active — EXCEPT a paused issue
        keeps its pause: 重发汇报 must never silently resume automation).
        """
        if self.agora_client is not None and self.agora_monitor is not None:
            return self._repost_agora(iid, pre_status)
        try:
            pushed = gitop.fix_branch_pushed(self.repo_path, iid, self.remote_url,
                                             self.ssl_verify)
        except gitop.GitopError as exc:
            self._journal(f"repost: issue#{iid} skipped, push probe failed: {exc}")
            return False
        review_ran = os.path.isdir(os.path.join(self.repo_path, ".review-loop"))
        if not pushed or not review_ran:
            self._journal(f"repost: issue#{iid} skipped "
                          f"(pushed={pushed}, review_loop_dir={review_ran})")
            return False
        report = None
        if session_id:
            report = runner.export_last_report(session_id, self.repo_path)
        if not self._post_note(iid, report or REPOST_NOT_FOUND_NOTE):
            return False  # transient channel failure: degrade to a full turn
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            # CAS: only the claim's own in-flight "pending" may be finalized;
            # a close (done) / pause / unpause landing mid-repost survives
            # (same gate as the caller's degradation rollback)
            if entry["status"] == "pending":
                entry["status"] = "paused" if pre_status == "paused" else "active"
            entry["claimed_at"] = None
            state.save_state(self.state_path, ledger)
        note_kind = "report re-posted" if report else "not-found note posted"
        suffix = "" if entry["status"] == "active" else f" (status={entry['status']})"
        self._journal(f"repost: issue#{iid} {note_kind}{suffix}")
        return True

    def _repost_agora(self, iid, pre_status=None):
        """agora 重发汇报（Task 5）：复用 monitor 持久化报告，零派工/零
        提交/零推送；无报告发事实型未找到评论。claim 闭环与 legacy 同
        口径（paused 保持暂停，绝不静默恢复自动化）。"""
        report = self.agora_monitor.report_for(iid)
        text = report if report else \
            (f"⚠️ 没找到可补发的汇报（issue#{iid} 还没有留下汇报记录）。"
             "\n下一步：如需汇报，回复评论让 AI 重新处理一遍。")
        if not self._post_note(iid, text):
            return False  # 瞬断：沿用 legacy 降级口径（continue 回合）
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            # CAS：只在 claim 自己的 pending 上收口（与 legacy 同门）
            if entry["status"] == "pending":
                entry["status"] = "paused" if pre_status == "paused" \
                    else "active"
            entry["claimed_at"] = None
            state.save_state(self.state_path, ledger)
        self._journal(f"repost: issue#{iid} agora persisted report "
                      f"{'re-posted' if report else 'missing (noted)'}")
        return True

    # ------------------------------------------------------------------ turns

    def _mark_review_push_pending(self, iid):
        """gt-9f24: the review phase terminated abnormally, but its session
        may still be alive on the opencode service side and land commits on
        the branch LATER — mark the entry so reconcile owes the branch ONE
        delayed re-push after the grace period. ONLY this path may set the
        flag (manual/TUI work must never be swept into an automatic push)."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None:
                return
            entry["review_push_pending_at"] = _now_iso()
            state.save_state(self.state_path, ledger)
        self._journal(f"review: issue#{iid} marked for delayed re-push "
                      f"(grace {self.review_push_grace_s}s)")

    def _arm_report_probe(self, iid):
        """ag-a9af5e: the fix reply posted WITHOUT a §5 report — the turn may
        have ended before the report was produced, so the sweep owes this
        issue a budget-bounded report re-post probe. ONLY the turn's reply
        path may arm it (PushFailed/blocked/defer have their own delivery
        surfaces; the review phase never arms)."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None:
                return
            entry["report_probe_pending"] = True
            entry["report_probe_count"] = 0  # 不依赖 _claim 先 pop 的隐式排序
            state.save_state(self.state_path, ledger)
        self._journal(f"probe: issue#{iid} armed (fix reply was not a report)")

    def _mark_clarify_pending(self, iid):
        """P2-12：goal-gate/澄清类回复上墙后置位挂起时间戳——健康摘要
        超龄清单读它；新评论（_claim）清除。幂等：已有标记不刷新（挂起
        时长自首次求助起算）。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None or entry.get("clarify_pending_at"):
                return
            entry["clarify_pending_at"] = _now_iso()
            state.save_state(self.state_path, ledger)
        self._journal(f"clarify: issue#{iid} marked pending-clarification")

    def _claim(self, iid, note_ids, ledger):
        """Claim-before-run: pending + claimed_at + this turn's note ids in
        ONE in-memory mutation and ONE save_state (same-transaction feel)."""
        issues = ledger.setdefault("issues", {})
        key = str(int(iid))
        if note_ids:
            state.mark_processed(ledger, iid, note_ids)  # creates the entry if absent
        if key not in issues:
            issues[key] = _empty_entry()
        entry = issues[key]
        entry["status"] = "pending"
        entry["claimed_at"] = _now_iso()
        # agora 回合边界（Task 3）：消费新 note ids 的 claim＝新回合——上一
        # 回合未完成的建单意图与 goal/model 不再属于本回合（恢复复用只认
        # 不经过 _claim 的 requeue 重试，那条路径才代表同回合重放）。
        entry.pop("agora_pending", None)
        entry.pop("router_goal", None)
        entry.pop("router_model", None)
        # the turn's own post-turn/post-review pushes own the branch now
        entry.pop("review_push_pending_at", None)
        # ag-a9af5e: the new turn's own reply absorbs any report debt —
        # clear the probe flag and its consumed budget (ownership transfer)
        entry.pop("report_probe_pending", None)
        entry.pop("report_probe_count", None)
        # P2-12：新评论即作者回应——待澄清挂起出账
        entry.pop("clarify_pending_at", None)
        state.save_state(self.state_path, ledger)
        self._journal(f"claim: issue#{iid} -> pending ({len(note_ids)} note id(s) consumed)")

    def _push_on_close(self, iid):
        """A close that lands outside a turn (webhook closed event, reconcile
        set-difference, TUI takeover, manual branch commits) must still land
        the branch: push issue/<iid>-fix when it holds commits beyond the
        agent baseline. Best-effort — the issue is already closed by a human,
        so ANY failure journals + one comment and never breaks the caller
        (a raised error here would abort the reconcile close loop and skip
        the remaining issues' pushes)."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is not None and entry.get("claim_state") == "yielded":
                # 协议 v2 让位停推送：他机持有的 issue 不推本机分支
                self._journal(
                    f"close: issue#{iid} skipped close-push (yielded to "
                    f"{(entry.get('owner') or {}).get('machine')})")
                return
        try:
            with self._branch_lock(iid):  # P2-10 单写者
                gitop.fetch_base(self.repo_path, self.remote_url,
                                 self.default_branch, self.ssl_verify)
                if gitop.has_new_commits_vs_ref(
                        self.repo_path, iid,
                        gitop.agent_tracking_ref(self.default_branch)):
                    gitop.push_fix_branch_resilient(self.repo_path, iid, self.remote_url,
                                                    self.ssl_verify)
                    self._journal(f"reconcile: issue#{iid} close-push "
                                  f"{gitop.fix_branch(iid)}")
        except gitop.GitopError as exc:
            self._journal(f"warning: issue#{iid} close-push failed: {exc}")
            self._close_push_note(iid, exc)
        except Exception as exc:  # api errors must not abort a close batch
            self._journal(f"warning: issue#{iid} close-push failed: {exc!r}")

    def _close_push_note(self, iid, exc):
        try:
            self._post_note(iid, f"⚠️ issue#{iid} 已关单，但分支 "
                                 f"{gitop.fix_branch(iid)} 还有提交没推上去"
                                 f"（推送失败）。\n卡点：{exc}\n下一步：需要"
                                 "你在后台把这个分支推上去。")
        except Exception as exc2:
            self._journal(f"warning: issue#{iid} close-push comment failed: {exc2!r}")

    def _iid_lock(self, iid):
        """The per-issue serialization lock (one Lock per issue ever touched —
        trivial memory; a same-issue event waits here while another turn of
        the SAME issue holds it)."""
        with self._iid_locks_guard:
            return self._iid_locks.setdefault(str(int(iid)), threading.Lock())

    def _branch_lock(self, iid):
        """issue/<iid>-fix 本地 ref 写锁（P2-10 单写者面；与 monitor 共享）。"""
        with self._branch_locks_guard:
            return self._branch_locks.setdefault(str(int(iid)),
                                                 threading.Lock())

    def _yielded(self, iid) -> bool:
        """让位态读检（协议第 6 条停推送守卫，B 册终闸）：回合收尾推送、
        sweep 欠账补推、评审延迟补推共用此门——他机持有的 issue 不推
        本机分支（提交留在本地，不丢）。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            return entry is not None and entry.get("claim_state") == "yielded"

    def _run_turn(self, iid, *, message, title, session_id, action,
                  event=None, note_id=None):
        # bounded concurrency: at most max_parallel turns process-wide, and
        # this issue's own turns strictly serialize (iid lock held across the
        # whole turn so a queued same-issue comment can never interleave).
        # A same-issue event may therefore wait on the lock for up to one
        # full turn budget while its claim ages — claim_timeout_s must stay
        # above that budget (checked at __init__, warning) or the recycle
        # can requeue a duplicate retry mid-wait.
        if self.agora_client is not None:
            return self._run_turn_agora(
                iid, message=message, title=title, session_id=session_id,
                action=action, event=event, note_id=note_id)
        with self._iid_lock(iid), self._turn_slots:
            self._journal(f"turn: issue#{iid} start ({action}, session={session_id or 'new'})")
            # ack BEFORE the gates: humans get instant feedback even when the
            # turn is going to be deferred by a failed baseline fetch
            if not self._post_note(iid, f"🔧 已接手 issue#{iid}，开始处理。"):
                self._defer(iid, session_id)
                return
            self._heartbeat_register(iid)
            try:
                # thin guarantee layer step 1: baseline fetch IN the main repo
                # (agent-remote ref only — no checkout, no worktree, no gate on
                # the user's working copy; the agent branches off this ref in
                # its OWN worktree)
                try:
                    gitop.fetch_base(self.repo_path, self.remote_url,
                                     self.default_branch, self.ssl_verify)
                except gitop.GitopError as exc:
                    self._journal(f"turn: issue#{iid} deferred (baseline fetch failed): {exc}")
                    self._defer(iid, session_id)
                    return

                prompt = runner.build_prompt(self.protocol_path, message)
                result = self._run_opencode(iid, prompt, title, session_id)
                if result is None:  # failure mapping already applied (defer/blocked)
                    return

                # post-turn observability: the agent must never touch the main
                # working copy (its protocol forbids it). Journal CRITICAL only —
                # no automatic action; a dirty tree is the agent's own violation.
                try:
                    if gitop.tracked_dirty(self.repo_path):
                        self._journal(
                            f"CRITICAL: issue#{iid} agent modified the main working "
                            "copy (protocol violation) — observability note, no action taken")
                except gitop.GitopError as exc:
                    self._journal(f"warning: issue#{iid} main-copy probe failed: {exc}")

                # steps 2+3: detect commits the agent landed on issue/<iid>-fix
                # (vs the agent-remote baseline ref) and push them from the main
                # repo — refs are global, so this works even while the branch is
                # still checked out in the agent's own worktree.
                pushed = False
                try:
                    if self._yielded(iid):  # 让位停推送（协议第 6 条）
                        self._journal(
                            f"turn: issue#{iid} 让位后跳过推送 "
                            f"{gitop.fix_branch(iid)}（提交留本地）")
                    else:
                        with self._branch_lock(iid):  # P2-10 单写者
                            pushed = gitop.has_new_commits_vs_ref(
                                self.repo_path, iid,
                                gitop.agent_tracking_ref(self.default_branch))
                            if pushed:
                                gitop.push_fix_branch_resilient(self.repo_path, iid, self.remote_url,
                                                                self.ssl_verify)
                            else:
                                self._journal(
                                    f"turn: issue#{iid} no new commits on "
                                    f"{gitop.fix_branch(iid)}; push skipped")
                except gitop.PushFailed as exc:
                    # 缺陷A: the blocked exit would drop the turn's reply —
                    # store it for the sweep's deferred delivery first (a
                    # store write failure must not skip the blocked finalize)
                    if result.reply_text:
                        try:
                            self._sweep_owe_note(iid, result.reply_text)
                        except Exception as store_exc:
                            self._journal(
                                f"warning: issue#{iid} reply store failed "
                                f"(debt lost): {store_exc!r}")
                    self._blocked(iid, result.session_id or session_id,
                                  f"推送 issue/{iid}-fix 失败，需要人工处理：{exc}")
                    return
                except gitop.GitopError as exc:
                    self._blocked(iid, result.session_id or session_id,
                                  f"turn 收尾失败，需要人工处理 issue#{iid}：{exc}")
                    return

                # post-push capture verification (read-only observability): a
                # missing knowledge ingest / experience draft is a journal
                # warning only, never a block (Trivial turns legitimately skip)
                if pushed:
                    self._verify_capture(iid)

                reply = result.reply_text
                if not reply:
                    self._blocked(iid, result.session_id or session_id,
                                  f"issue#{iid} 本轮未产生回复文本，需要人工查看")
                    return
                if not self._post_note(iid, reply):
                    # transient: the turn result stays in the ledger, reply deferred
                    self._defer(iid, result.session_id or session_id)
                    return
                # B6: 「范围外」判定（out_of_scope，与置位面同口径）→ 评论已
                # 投递后关单；fail-open 只 journal，回复送达优先。
                out_of_scope = reply.lstrip().startswith("范围外")
                if out_of_scope:
                    try:
                        self.api.close_issue(self.project, iid)
                    except Exception as exc:
                        self._journal(
                            f"warning: issue#{iid} out-of-scope close failed: {exc!r}")
                # ag-a9af5e 置位面（唯一）：回复上墙了但不是三段式汇报——
                # 回合可能收队于汇报产出前，交给 sweep 预算内探测补发。
                # 「范围外」开头（协议第 0 步）与 goal-gate 三失败出口
                # （协议第 1 步，75faf86：无法达成/需明确验收/建议拆分）
                # 都是合法无汇报回复，不欠汇报；gate 出口不探测补发也
                # 顺带防住多轮共用 session 把过期汇报重发到等澄清 issue。
                goal_gate_exit = reply.lstrip().startswith(
                    ("无法达成", "需明确验收", "建议拆分"))
                if goal_gate_exit:  # P2-12：待澄清挂起记账
                    self._mark_clarify_pending(iid)
                if (result.session_id and not runner.is_report(reply)
                        and not out_of_scope and not goal_gate_exit):
                    self._arm_report_probe(iid)
                # task 8: post-push review phase — ONLY for turns that pushed
                # bot fix commits; this is the single call site (no review-of-
                # review), and its failures are mapped NON-blocking inside.
                if pushed and self.review_enabled:
                    if not self._run_review_phase(iid, title,
                                                   result.session_id or session_id):
                        return
                # reply FIRST, finalize after: kill -9 in between replays at most
                # one duplicate reply (bounded, marker-filtered downstream)
                self._finalize(iid, result.session_id or session_id,
                               gitop.fix_branch(iid))
            finally:
                self._heartbeat_unregister(iid)

    # ------------------------------------------------------------ agora turns

    def _run_turn_agora(self, iid, *, message, title, session_id, action,
                        event, note_id):
        """agora 模式回合（计划 Task 3，设计 §9.2）：同一 issue 锁＋接手
        评论 → fetch 基线＋ensure_fix_branch → 账本锁临界区内 Router 决策
        （goal/model 首次 create 前持久化）→ client_key 幂等建单 →
        agora_task_id 先落账再 dispatch → 登记监视器后立即返回释放锁。

        绝不同步等待 worker（monitor 异步轮询）；legacy session_id 不被
        本路径改写；agora 不可用保留待派发，绝不降级 legacy opencode run。

        名额（F3 原子 check-and-reserve，T3 移交）：reserve 占位后任何
        未 register 的出口都经 finally release 归还；register 成功即
        monitor 交付状态机接管（终态才释放）。
        """
        with self._iid_lock(iid), self._turn_slots:
            self._journal(f"turn: issue#{iid} start ({action}, agora)")
            if not self._post_note(iid, f"🔧 已接手 issue#{iid}，开始处理。"):
                self._defer(iid, None)
                return
            # 持续对话/建前门控（P1-6 单源判定）：注册表与账本 tid 统一
            # 经 board 实时态一处分流——relay（评论直达在案 worker）／
            # new_round（建新回合）／recover_pending（client_key 恢复通道）／
            # cancel_stale（blocked/交付失败旧单先取消）／defer（保守重试）。
            action, tid, source, _why = self._agora_live_state(iid)
            if action == "relay":
                if self._agora_relay_comment(
                        iid, tid, message, note_id,
                        defer_on_fail=(source == "ledger")):
                    return
            elif action == "cancel_stale":
                if self._agora_cancel_stale_round(iid, tid):
                    return
            elif action == "defer":
                self._defer(iid, None)
                return
            # new_round/recover_pending 放行：建单或 client_key 恢复通道接管
            # 活动名额（monitor 侧，与 max_parallel turn 槽双重限制）：满员
            # 保留待派发（claim 留存，claim-timeout 回收后 requeue 重试），
            # 绝不超额建单。reserve 是原子 check-and-reserve——并发回合不
            # 会双双通过（F3）。
            if self.agora_monitor is not None \
                    and not self.agora_monitor.reserve(iid):
                self._agora_keep_pending(iid, "monitor at capacity")
                return
            registered = False
            try:
                try:
                    gitop.fetch_base(self.repo_path, self.remote_url,
                                     self.default_branch, self.ssl_verify)
                    branch_tip = gitop.ensure_fix_branch(
                        self.repo_path, iid, self.default_branch,
                        self.remote_url, self.ssl_verify)
                except gitop.GitopError as exc:
                    self._journal(
                        f"turn: issue#{iid} deferred (baseline fetch failed): {exc}")
                    self._defer(iid, None)
                    return
                decision = self._agora_route(iid, event=event, message=message)
                if decision is None:  # 失败路径已处置（保留待派发/defer）
                    return
                if decision.action != "dispatch":
                    self._agora_out_of_band(iid, decision)
                    return
                payload = dict(
                    goal=self._agora_goal(iid, decision),
                    project_dir=self.repo_path,
                    target_branch=gitop.fix_branch(iid),
                    verify_cmd=self._verify_base_guard(
                        self._round_verify_cmd(decision, branch_tip),
                        branch_tip),
                    verify_base_exempt=(True if decision.deliverable_hint
                                        == "out_of_band" else None),
                    model=decision.model,
                    # ag-da7410 A：三分流——需勘察的验证/解答类建零提交
                    # review-only 任务（done body=结论文本），代码修复类
                    # external_branch 缺省不动。
                    deliverable=decision.deliverable_hint or "external_branch",
                    review_cmd=(self.review_cmd or None),  # F114 门审全量接线
                    # 看板可辨 issue：确定性拼前缀，不依赖 Router LLM 自觉
                    title=f"issue#{iid}: {decision.title}"[:40],
                    client_key=f"{self.service_name}:issue-{iid}:note-{note_id or 0}",
                    after=self._agora_previous_tid(iid),
                )
                tid = self._agora_create(iid, payload)
                if tid is None:  # 保留待派发（超时重试后仍不可达）
                    return
                # agora_task_id 先落账再 dispatch：dispatch 前崩溃的恢复面。
                # agora_pending 保持 True 直到 dispatch+register 成功——中断窗口
                # 内任何重放都靠同 client_key 取回原任务。
                with self._ledger_lock:
                    ledger = state.load_state(self.state_path, warn=self._journal)
                    entry = ledger["issues"].setdefault(str(int(iid)), _empty_entry())
                    entry["agora_task_id"] = tid
                    state.save_state(self.state_path, ledger)
                try:
                    self.agora_client.dispatch(tid)
                except (AgoraUnavailable, AgoraRejected, AgoraProtocolError) as exc:
                    # 恢复路径与建单超时同构：同 client_key 取回原任务再派。
                    self._journal(
                        f"turn: issue#{iid} dispatch failed, kept pending: {exc}")
                    self._agora_keep_pending(iid, "dispatch failed")
                    return
                if self.agora_monitor is not None:
                    self.agora_monitor.register(iid, tid)
                registered = True  # 名额自此归 monitor 交付状态机管辖
                with self._ledger_lock:
                    ledger = state.load_state(self.state_path, warn=self._journal)
                    ledger["issues"].setdefault(
                        str(int(iid)), _empty_entry())["agora_pending"] = False
                    state.save_state(self.state_path, ledger)
                self._finalize(iid, None, gitop.fix_branch(iid))
            finally:
                if self.agora_monitor is not None and not registered:
                    self.agora_monitor.release(iid)

    def _agora_goal(self, iid, decision):
        """⑧ F160 二段（任务页规格面）：goal 短指针面。长 goal（复杂
        issue）经 agora wiki_write 溢写规格页 issue-specs/<owner-repo>-
        <iid>.md（wiki/tasks/ 前缀服务独占拒写，勿用），goal 换成 ≤10 行
        指针——worker 开工前先 wiki_read 规格页（需求分析/断言清单/契约
        全在页内）。溢写失败（不可达/被拒/旧版服务无此路由的 404）回退
        原文：规格页是上下文瘦身优化，不是派发前提，绝不因它丢派发。
        中断恢复走同 client_key 幂等取回原任务，重复溢写同路径覆盖，
        幂等无害。"""
        goal = decision.goal
        if len(goal) <= GOAL_SPEC_SPILL_CHARS:
            return goal
        path = f"issue-specs/{self.project.replace('/', '-')}-{int(iid)}.md"
        page = (f"# issue-specs：{self.project}#{int(iid)} 任务规格\n\n"
                f"- 生成：{_now_iso()}；服务：{self.service_name}\n"
                "- 来源：Router 决策 goal 全文（本页为任务规格唯一权威，"
                "任务 goal 只携带指针）\n"
                "- 本页由 issue-agent 自动生成，同 issue 新回合派发时整页"
                "覆盖\n\n---\n\n" + goal)
        try:
            self.agora_client.wiki_write(path, page)
        except (AgoraUnavailable, AgoraRejected, AgoraProtocolError) as exc:
            self._journal(f"turn: issue#{iid} spec spill failed, "
                          f"full goal kept: {exc}")
            return goal
        self._journal(f"turn: issue#{iid} goal spilled to wiki/{path} "
                      f"({len(goal)} chars)")
        return (
            f"任务规格全文：wiki/{path}——开工前先 wiki_read 该页（需求"
            "分析、改动范围、断言清单与环境/沉淀/汇报契约都在页内，本 "
            "goal 只是指针）。\n"
            f"issue：{self.project}#{int(iid)}；在派发 env（worktree 副本）"
            f"内工作，交付分支 {gitop.fix_branch(iid)} 由外部统一推送，"
            "禁止自行 push、禁止动共享分支。\n"
            "验收口径：任务页登记的 verify 命令必须绿灯；规格页断言清单"
            "逐条给出 pass/fail＋证据一行。\n"
            "门审证据：done 前跑评审环，`.review-loop/` 下留评审过程文件，"
            "证据须逐文件提及每个改动文件（文件名或词干）——缺证据或缺"
            "覆盖会被门审打回重跑评审环。\n"
            f"提交信息含 trailer `Issue: #{int(iid)}`。\n"
            "worker 契约（F160）：里程碑（开工、关键节点完成、受阻或转向）"
            "一律 post(kind=note) 一句话汇报；收到 nudge 后必须 post 自检"
            "结论（仍在做/已完成即重报 done/受阻转 question），板面零活动"
            "会被僵态阶梯判僵误重派，禁静默。")

    def _agora_disposal_command(self, iid, action, event):
        """面板评论指令处置 blocked（ag-1c7315，用户裁定：处置面搬到
        issue 面板）：「重试／解决冲突／重派」→ 基线刷新（fetch_base＋
        ensure_fix_branch，ag-92fc36：读父分支前必刷）→ 以 dispatcher
        凭据对同任务 task_dispatch（重派＝新凭据新 worker、fail_streak
        清零、env 按刷新后基线重建）→ 回评确认；「取消任务／取消」→
        task_cancel → 回评取消事实（与 result-mail 收口回评同 mark 幂等）。
        仅当任务实时处于 blocked 才执行：账本 agora_status 是缓存口径，
        常停在 done（「done/failed」后缀的书写/读取两侧不齐，ag-ac5771
        缺陷1实证）——门控对账本 tid 实时 board 重读定夺（state==blocked
        即可执行，quality/delivery 不分）；board 读不到才退回缓存口径
        （现状保真，服务端拒绝与失败回评兜底）。其余情形（无 agora 任务、
        legacy 模式、paused 不派工纪律）忽略并 journal，绝不误触
        running/在飞。重派与正常回合同受 monitor 容量闸（F3）。指令评论
        消费即记 note id。"""
        verb = "重试" if action == "redispatch" else "取消任务"
        with self._iid_lock(iid):  # 与同 issue 回合串行（同回合锁序）
            with self._ledger_lock:
                ledger = state.load_state(self.state_path,
                                          warn=self._journal)
                key = str(int(iid))
                entry = ledger["issues"].get(key)
                note_ids = self._note_ids(event)
                if entry is not None and note_ids:
                    state.mark_processed(ledger, iid, note_ids)
                    entry = ledger["issues"][key]
                    state.save_state(self.state_path, ledger)
                tid = (entry or {}).get("agora_task_id")
                head = ((entry or {}).get("agora_status") or "").split(
                    "/", 1)[0]
                paused = bool(entry) and entry.get("status") == "paused"
            if entry is None or self.agora_client is None or not tid \
                    or (action == "redispatch" and paused):
                self._journal(
                    f"disposal: issue#{iid} 「{verb}」 ignored "
                    f"(agora_status={head or 'none'}, task={tid or 'none'}, "
                    f"paused={paused})")
                return
            # ag-ac5771 缺陷1：不信任缓存态——board 实时重读，state==blocked
            # 即可执行；读不到实时态退回缓存口径（现状保真）
            try:
                task = self.agora_client.board(tid).get("task")
                realtime = task.get("state") if isinstance(task, dict) else None
                blocked = realtime == "blocked"
                why = f"board={realtime}"
            except (AgoraUnavailable, AgoraRejected,
                    AgoraProtocolError) as exc:
                blocked = head == "blocked"
                why = f"agora_status={head or 'none'}, board unreadable ({exc})"
            if not blocked:
                self._journal(
                    f"disposal: issue#{iid} 「{verb}」 ignored "
                    f"({why}, task={tid}, paused={paused})")
                return
            if action == "redispatch" and self.agora_monitor is not None \
                    and not self.agora_monitor.reserve(iid):
                # F3 同款容量闸（ag-1c7315 评审 R1 o-2）：满员不派工——
                # 绝不超额建单；评论已消费，重发「重试」即重试通道
                self._journal(f"disposal: issue#{iid} 「重试」 deferred "
                              "(monitor at capacity)")
                self._post_note(iid, "⚠️ 现在处理名额已满（同时在处理的任务"
                                      "到了上限），本次「重试」没有执行。"
                                      "下一步：稍后再发一条「重试」评论即可。")
                return
            if action == "redispatch":
                # ag-92fc36 三轮判例：重派路径曾零 fetch——env 按陈旧
                # 父分支引用重建，worker 对旧视图解冲突、交付时再撞真
                # tip。用户裁定（规则②）：读父分支的每个时机，读之前
                # 先 fetch；重派即新一轮「建立」起点，ensure_fix_branch
                # 同回合流语义刷新交付分支 tip＋无损对账。失败绝不带病重派。
                try:
                    gitop.fetch_base(self.repo_path, self.remote_url,
                                     self.default_branch, self.ssl_verify)
                    gitop.ensure_fix_branch(
                        self.repo_path, iid, self.default_branch,
                        self.remote_url, self.ssl_verify)
                except gitop.GitopError as exc:
                    if self.agora_monitor is not None:
                        self.agora_monitor.release(iid)  # 归还 reserve 占位
                    self._journal(
                        f"disposal: issue#{iid} 「重试」 aborted "
                        f"(baseline sync failed): {exc}")
                    self._post_note(iid, "⚠️ 代码基线同步失败（没拉到最新"
                                          "代码），本次「重试」没有执行。"
                                          "下一步：稍后再发一条「重试」"
                                          "评论即可。")
                    return
            try:
                if action == "redispatch":
                    self.agora_client.dispatch(tid)
                else:
                    self.agora_client.task_cancel(tid)
            except (AgoraRejected, AgoraUnavailable,
                    AgoraProtocolError) as exc:
                if action == "redispatch" and self.agora_monitor is not None:
                    self.agora_monitor.release(iid)  # 归还 reserve 占位（未转正）
                self._journal(f"disposal: issue#{iid} 「{verb}」 for {tid} "
                              f"failed: {exc}")
                self._post_note(iid, f"⚠️ 「{verb}」没有执行成功（任务 "
                                      f"{tid}）。\n卡点：{exc}\n下一步：稍后"
                                      f"重新评论「{verb}」即可重试。")
                return
            if action == "redispatch":
                if self.agora_monitor is not None:
                    self.agora_monitor.redispatched(iid, tid)
                    # ag-da7410 D：前手 delivery_commit 在案时给新 worker
                    # 注入 handoff 上下文（免从头考古）
                    self.agora_monitor.inject_handoff_context(iid, tid)
                self._post_note(iid, REDISPATCH_NOTE.format(tid=tid))
                self._journal(f"disposal: issue#{iid} task {tid} "
                              "redispatched by panel command")
            else:
                if self.agora_monitor is not None:
                    self.agora_monitor.announce_cancelled(iid, tid)
                self._journal(f"disposal: issue#{iid} task {tid} cancelled "
                              "by panel command")

    def _approval_command(self, iid, event):
        """ag-72646a：面板批准指令「批准 <裁定id>」→ 评论授权执行器。
        消费即记 note id（同 disposal 口径）；未接线（legacy/缺 monitor）
        journal 忽略。白名单/正文回读/裁定 store/consumed/幂等复核与
        root task_update 执行全在执行器（approval.CommentApproval）——
        本方法零 LLM，永不触 Router。"""
        comment = event.get("comment") or {}
        note_ids = self._note_ids(event)
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            if note_ids:
                state.mark_processed(ledger, iid, note_ids)
            state.save_state(self.state_path, ledger)
        if self.approval is None:
            self._journal(f"approval: issue#{iid} 「批准」 ignored "
                          "(approval executor not wired)")
            return
        with self._iid_lock(iid):  # 与同 issue 回合串行（同回合锁序）
            self.approval.handle(iid, comment.get("id"))

    def _agora_relay_comment(self, iid, tid, message, note_id,
                             defer_on_fail=False):
        """活动任务评论直通（Task 5）：post(kind=question) 给在案 worker
        （body 带 issue/note id）。AgoraRejected（注册表陈旧竞态——board
        已终态而 poll 未及释放）返回 False 交调用方回落 Router 新回合；
        不可达保留待派发重试（绝不丢评论、绝不降级 legacy）。
        defer_on_fail（ag-ee0c29 preflight 路径）＝瞬断/被拒但任务活着时
        改走 defer：置 agora_pending 会让重试落进旧 router_goal 的中断恢复
        通道（评论被旧 goal 顶替），注册表失联窗口的重试必须重跑 preflight。"""
        body = (f"issue#{iid} 新评论（note {note_id or 0}）需要你处理："
                f"\n\n{message}")
        # ag-af6e1a fix5：resume 回合的 worker 上下文带 issue 标题+正文
        # （与首轮同源，_issue_context）——worker 只见答复评论会称
        # 「原始需求缺失」被迫重复提问（issue#459）。与首轮同限幅
        # （_truncate_utf8/MAX_MESSAGE_BYTES）；best-effort：拉不到维持
        # 纯评论直通，绝不因上下文缺失阻塞。
        issue = self._issue_context(iid)
        if isinstance(issue, dict):
            body = _truncate_utf8(
                f"issue#{iid}「{issue.get('title') or ''}」原始需求：\n"
                f"{issue.get('body') or ''}",
                MAX_MESSAGE_BYTES) + f"\n\n---\n\n{body}"
        # 取消传播窗口（2026-11-16 #360 判例：任务已 cancelled 而注册表/
        # poll 未及释放，post 给死任务 200 吞评论）：发帖前 board 实判
        # 终态，终态直接回落 Router 新回合（读失败按存活处置＝旧行为）。
        if self._agora_task_terminal(tid):
            self._journal(f"turn: issue#{iid} relay to {tid} skipped; "
                          "task terminal, falling back to router")
            return False
        try:
            self.agora_client.post(tid, "question", body)
        except AgoraRejected as exc:
            # 终闸 B-1：4xx ≠ 终态专有（限流/校验同样 4xx）——回落 Router
            # 前必须 board 确认任务确已终态；仍存活则保留待派发重试
            # （为在飞任务建新回合会孤儿化旧任务＋断其 mailbox）。
            if not self._agora_task_terminal(tid):
                self._journal(f"turn: issue#{iid} relay to {tid} rejected "
                              f"but task alive ({exc}); retry scheduled")
                self._relay_retry_later(iid, "comment relay rejected",
                                        defer_on_fail)
                return True
            self._journal(f"turn: issue#{iid} relay to {tid} rejected "
                          f"({exc}); task terminal, falling back to router")
            return False
        except (AgoraUnavailable, AgoraProtocolError) as exc:
            self._journal(f"turn: issue#{iid} relay to {tid} unreachable, "
                          f"retry scheduled: {exc}")
            self._relay_retry_later(iid, "comment relay unavailable",
                                    defer_on_fail)
            return True
        self._journal(f"turn: issue#{iid} comment relayed to worker "
                      f"({tid}, note {note_id or 0})")
        self._finalize(iid, None, None)
        return True

    def _relay_retry_later(self, iid, why, defer_on_fail):
        """直通失败的重试通道选择：活动门控路径＝保留待派发（claim 留存）；
        preflight 路径＝defer（重试重跑 preflight，防旧 goal 顶替评论）。
        通道与原因在此留痕（ocr R1：defer 分支不得吞 why）。"""
        if defer_on_fail:
            self._journal(f"turn: issue#{iid} {why}; deferred (preflight "
                          "recheck on retry)")
            self._defer(iid, None)
        else:
            self._agora_keep_pending(iid, why)

    def _agora_task_terminal(self, tid) -> bool:
        """board 重读判定任务终态（merged/closed/cancelled——与
        agora_monitor._TERMINAL_STATES 同源的 board 契约）。读失败按存活
        处置（保守方向：不建新任务）。"""
        try:
            board = self.agora_client.board(tid)
        except Exception:
            return False
        task = board.get("task") if isinstance(board, dict) else None
        return isinstance(task, dict) \
            and task.get("state") in ("merged", "closed", "cancelled")

    def _agora_cancel_on_close(self, iid, tid):
        """issue 关闭回收在飞任务（2026-11-16 #203 判例：issue 已关、
        问答任务空跑心跳 3 小时无人取消）。board 实时态属 worker 活跃面
        （todo/dispatched/running/reopened/blocked）才取消——done＝交付
        窗口（awaiting_external）放行已验证交付；终态 noop。F28 忙碌闸
        直透应答（cancelled=0+worker_busy）→ close 是人的显式意图，按
        hint 携 force 重试一次；一切失败只留痕，绝不破关单流程。
        """
        if self.agora_client is None or not tid:
            return
        try:
            board = self.agora_client.board(tid)
            task = board.get("task") if isinstance(board, dict) else None
        except Exception as exc:
            self._journal(f"close: issue#{iid} task {tid} board read "
                          f"failed, in-flight cancel skipped: {exc!r}")
            return
        task_state = (task or {}).get("state")
        if task_state not in ("todo", "dispatched", "running",
                              "reopened", "blocked"):
            return
        try:
            resp = self.agora_client.task_cancel(tid)
            if isinstance(resp, dict) and resp.get("cancelled") == 0 \
                    and resp.get("reason") == "worker_busy":
                resp = self.agora_client.task_cancel(tid, force=True)
            self._journal(f"close: issue#{iid} in-flight task {tid} "
                          f"(state={task_state}) cancelled: {resp}")
        except Exception as exc:
            self._journal(f"close: issue#{iid} in-flight task {tid} "
                          f"cancel failed (state={task_state}): {exc!r}")

    def _agora_live_state(self, iid):
        """任务实时状态单源判定（P1-6）：注册表（monitor）与账本 tid 统一到
        一处 board 实时读取，返回 (action, tid, source, why)。

        action：
        - new_round＝放行建新轮（无 tid，或旧单已终态 merged/closed/cancelled）
        - relay＝旧单活着（含 done＋awaiting_external 交付窗口）——评论直通
          在案 worker；source=registry 时 defer_on_fail=False（保留待派发），
          source=ledger 时 True（defer 重跑本判定，防旧 goal 顶替评论）
        - recover_pending＝账本 agora_pending 且 board 仍 todo——client_key
          幂等恢复通道接管（建单点确定性撞同键）
        - cancel_stale＝blocked 或 delivery.failed（无自动推进的终局）——
          先取消旧单再开新轮（处置内聚，消除重复单/孤儿，#182）
        - defer＝board 不可读/被拒但任务生死未明——保守重试，绝不赌旧单
          死活建新轮

        判定只依赖 board 实时态；账本 agora_status 缓存（「done/failed」
        后缀书写/读取两侧不齐的前科，ag-ac5771）不参与决策。"""
        tid, source, pending = None, None, False
        if self.agora_monitor is not None:
            tid = self.agora_monitor.active_task(iid)
            if tid is not None:
                source = "registry"
        if tid is None:
            with self._ledger_lock:
                ledger = state.load_state(self.state_path, warn=self._journal)
                entry = ledger["issues"].get(str(int(iid))) or {}
            tid = entry.get("agora_task_id")
            pending = bool(entry.get("agora_pending"))
            if tid:
                source = "ledger"
        if not tid:
            return ("new_round", None, None, "")
        try:
            board = self.agora_client.board(tid)
        except AgoraRejected as exc:
            # 终闸 B-1 教义：4xx ≠ 终态专有（限流/校验同 4xx）——恢复通道与
            # 复核终态放行，其余生死未明保守 defer，绝不为可能活着的旧单建新轮
            if pending:
                return ("recover_pending", tid, source, str(exc))
            if self._agora_task_terminal(tid):
                return ("new_round", tid, source, str(exc))
            return ("defer", tid, source, f"board rejected: {exc}")
        except Exception as exc:
            return ("defer", tid, source, f"board unreadable: {exc!r}")
        task = board.get("task") if isinstance(board, dict) else None
        task_state = task.get("state") if isinstance(task, dict) else None
        delivery = task.get("delivery") if isinstance(task, dict) else None
        dstatus = delivery.get("status") if isinstance(delivery, dict) else None
        if task_state in ("merged", "closed", "cancelled"):
            return ("new_round", tid, source, "")
        if pending and task_state == "todo":
            return ("recover_pending", tid, source, "")
        if task_state == "blocked" or dstatus == "failed":
            return ("cancel_stale", tid, source, "")
        return ("relay", tid, source, "")

    def _agora_cancel_stale_round(self, iid, tid) -> bool:
        """blocked/delivery-failed 旧单自动收口（daemon 派发方身份）：
        task_cancel 旧单后放行新轮。取消不可达→defer 重试（不赌旧单
        状态建新单）；确定性被拒且任务仍非终态→blocked 求助（人工处置）。"""
        try:
            self.agora_client.task_cancel(tid)
        except AgoraRejected as exc:
            if self._agora_task_terminal(tid):
                self._journal(f"turn: issue#{iid} cancel stale {tid} "
                              f"rejected but terminal ({exc}); new round")
                return False
            self._blocked(iid, None,
                          f"旧任务 {tid} 取消被拒，需要人工处理 "
                          f"issue#{iid}：{exc}")
            return True
        except (AgoraUnavailable, AgoraProtocolError) as exc:
            self._journal(f"turn: issue#{iid} cancel stale {tid} "
                          f"unreachable, deferred: {exc}")
            self._defer(iid, None)
            return True
        self._journal(f"turn: issue#{iid} stale task {tid} cancelled "
                      "(blocked/delivery failed); new round may start")
        return False

    def _rotated_decision(self, iid, decision, available_models):
        """ag-f5cf97 通道粘性轮换：providerID 按 iid % len(worker_providers)
        轮换（gpt-load 四通道分摊配额），modelID 保留 Router 档位选择。
        空表或 decision.model 无 "/" → 原样返回；rotated 不在 doctor
        models（通道注册缺位/拼写）→ journal warning 并回落 Router 原选择
        ——失败方向＝安全方向（不派工到不存在的模型）。"""
        providers = self.worker_providers
        if not providers or "/" not in decision.model:
            return decision
        rotated = (f"{providers[iid % len(providers)]}/"
                   f"{decision.model.split('/', 1)[1]}")
        if rotated not in available_models:
            self._journal(
                f"warning: issue#{iid} rotated model {rotated} not in doctor "
                f"models, keeping router choice {decision.model}")
            return decision
        return dataclasses.replace(decision, model=rotated)

    def _agora_route(self, iid, *, event, message):
        """账本锁临界区内的 Router 决策与 goal/model 持久化（T2 共享 RLock
        可重入，persist 嵌套获取不自锁）。

        返回可执行的 RouterDecision：新决策（dispatch/ignore/question）、或
        中断恢复复用（由持久化 goal/model 重建的 dispatch）；失败已处置并
        返回 None——agora 不可用→保留待派发（doctor 在调用点取可用模型，
        models 缺席即空表，dispatch 决策被拒是安全方向）；Router 坏决策/
        会话故障→defer（不执行）。
        """
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            if entry.get("agora_pending") and entry.get("router_goal") \
                    and entry.get("router_model"):
                # 本回合已持久化建单意图但未完成 dispatch（容量/建单/派发
                # 中断）：原样复用同一 payload——§8.1 同键异 payload 会被
                # 拒，重新路由生成的 goal 必然不同。
                self._journal(
                    f"turn: issue#{iid} recovering persisted router payload")
                return router.RouterDecision(
                    # 占位 title：经建单点统一加 issue#N 前缀，故不自带前缀
                    action="dispatch", title="recovered",
                    goal=entry["router_goal"], model=entry["router_model"],
                    reason="recovered", raw={},
                    deliverable_hint=entry.get("router_deliverable") or None)
            issue_ctx_title = ""
            if isinstance(event, dict) and isinstance(event.get("issue"), dict):
                issue_ctx_title = event["issue"].get("title") or ""
            try:
                available_models = router.available_models_from_doctor(
                    self.agora_client.doctor())
                if not available_models:
                    # 4.0.0 生产缺口（上游另单）：服务不带 models——空名单
                    # 时打模型必被校验拒、白烧一次往返并计入断路，操作者
                    # 只会看到「路由连续失败已断路」看不出根因。不打模型、
                    # 不计断路：记日志点名根因并保留待派发，等上游补名单。
                    self._journal(
                        f"turn: issue#{iid} 服务未给模型名单（doctor 未带 "
                        "models）——等上游；kept pending")
                    entry["agora_pending"] = True
                    state.save_state(self.state_path, ledger)
                    return None
                if self.worker_providers:
                    # ag-387bf2：kimi 等非通道 provider 不给 Router——
                    # 过滤后空表是合法安全态（dispatch 决策被拒 → defer）。
                    providers = set(self.worker_providers)
                    available_models = [m for m in available_models
                                        if m.split("/", 1)[0] in providers]
                decision = self.router.decide(
                    iid=iid, event=event or {"kind": "requeue-retry"},
                    issue_context={"title": issue_ctx_title, "body": message},
                    available_models=available_models)
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                # 协议错乱（200 非 JSON）与不可达同处置：保留待派发重试，
                # 不降级 legacy（评审环 F2——顶层兜底会让 issue 静默挂 claim
                # 5500s）。
                self._journal(
                    f"turn: issue#{iid} agora unavailable, kept pending: {exc}")
                entry["agora_pending"] = True
                state.save_state(self.state_path, ledger)
                return None
            except AgoraRejected as exc:
                # doctor 的确定性 4xx（如牌轮换）：人工介入，不无限重试。
                self._blocked(iid, None,
                              f"agora doctor 被拒，需要人工处理 issue#{iid}：{exc}")
                return None
            except router.RouterCircuitOpen as exc:
                # P1-5：断路器开路＝连续失败达上限——人工介入，不再无限重试
                self._blocked(iid, None,
                              f"Router 连续失败已断路，需要人工处理 "
                              f"issue#{iid}：{exc}")
                return None
            except (router.RouterDecisionError, runner.SessionInvalid,
                    runner.TurnTimeout, runner.TurnCrash) as exc:
                self._journal(
                    f"turn: issue#{iid} deferred (router decision failed): {exc}")
                self._defer(iid, None)  # RLock 可重入：锁内调用安全
                return None
            if decision.action == "dispatch":
                # 首次 create 前持久化 goal/model/deliverable＋建单意图
                # （§8.1/§9.6）。deliverable 入 payload：恢复必须逐键同构。
                # ag-f5cf97：持久化前先过通道粘性轮换——中断恢复复用路径
                # （§8.1 持久化 goal/model 重建）天然拿到改写后模型。
                decision = self._rotated_decision(iid, decision,
                                                  available_models)
                entry["router_goal"] = decision.goal
                entry["router_model"] = decision.model
                entry["router_deliverable"] = decision.deliverable_hint
                entry["agora_pending"] = True
                state.save_state(self.state_path, ledger)
            return decision

    def _round_verify_cmd(self, decision, branch_tip):
        """F107 base-red 探针适配（2026-11-16 判例 ag-1a5335/ag-b04e3f/
        ag-6bd209/ag-c02f63：实例 verify 在任务起点 base 上必绿，全形态
        撞探针死循环）。提交产出轮＝冻结起点锚点＋实例门组合——探针在
        base 上零新提交必红（test 短路不跑门），done 上有提交才跑全量
        实例门。out_of_band 零提交轮＝零提交断言（起点 tip 锚，
        rev-list --count 恰为 0——ag-e5d62a：实例门在零提交单上 6-7
        分钟纯门税，13 张账本在案；秒级断言即收口），交豁免旗（payload
        侧 verify_base_exempt——断言在 base 恒绿无判别力，F107 探针必
        拒收，跳过）。验收命令仍只出自实例可信配置＋起点 sha，Router
        七键硬过滤不变。锚点取 ensure_fix_branch 对账后的本地 tip；本地
        与远端真分叉时 env 的远端 tip 可能领先锚点致探针假绿——该形态
        由 F107 拒信人工处置，不在此自动对齐。
        """
        if decision.deliverable_hint == "out_of_band":
            return f'test "$(git rev-list --count {branch_tip}..HEAD)" -eq 0'
        return (f'test "$(git rev-list --count {branch_tip}..HEAD)"'
                f' -ge 1 && {self.verify_command}')

    def _verify_base_guard(self, verify_cmd, branch_tip):
        """ag-fb9e5a 缺陷2：建单基线领先防护——env 基线（target_branch
        tip）含 origin/master 之外的存量提交（上轮交付/他人提交落在 fix
        分支）时，check 型门的改动域基点 merge-base(HEAD, origin/master)
        低于基线，diff 被基线存量提交污染而必红。已配置 verify_base_prefix
        模板且基线领先/分叉（merge-base(基线, agent-remote/<default>) !=
        基线——基线有 master 之外的提交）→ {BASE}=基线 commit 展开后作
        前缀建单；未配置/不领先/已带前缀/git 失败 → 原样（降级＋日志，
        不阻塞建单）。

        shortcut: 判别取 daemon 侧 agent-remote/<default>（fetch_base 刚
        刷的 master 权威位）而非 env 内 origin/master 快照——env 侧 ref
        更旧的残余偏差由此兜住；要彻底消除需 env 建后 ref 对账，另案。
        """
        if not self.verify_base_prefix:
            return verify_cmd
        prefix = self.verify_base_prefix.replace("{BASE}", branch_tip)
        if prefix in verify_cmd:
            return verify_cmd
        try:
            mb = gitop.merge_base(
                self.repo_path, branch_tip,
                gitop.agent_tracking_ref(self.default_branch))
        except gitop.GitopError as exc:
            self._journal(f"turn: verify base guard git failed, "
                          f"verify_cmd unchanged: {exc}")
            return verify_cmd
        if mb != branch_tip:
            return f"{prefix} {verify_cmd}"
        return verify_cmd

    def _agora_create(self, iid, payload):
        """client_key 幂等建单＋超时恢复：create 成功但客户端超时
        （AgoraUnavailable，含 200 非 JSON 的协议错乱——同按不可达处置，
        服务端可能已提交）→ 同 client_key＋同 payload 原地重试一次，服务
        端已提交的任务按键取回，不重复建单；两次失败→保留待派发。"""
        for attempt in (1, 2):
            try:
                return self.agora_client.create_task(**payload)
            except AgoraRejected as exc:
                # 确定性拒绝（含同键异 payload）：人工介入
                self._blocked(iid, None,
                              f"agora 建单被拒，需要人工处理 issue#{iid}：{exc}")
                return None
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                if attempt == 2:
                    self._journal(
                        f"turn: issue#{iid} create unreachable twice, "
                        f"kept pending: {exc}")
                    self._agora_keep_pending(iid, "create unreachable")
                    return None
                self._journal(
                    f"turn: issue#{iid} create timeout (server may have "
                    f"committed), retrying same client_key: {exc}")

    def _agora_previous_tid(self, iid):
        """同 issue 上轮 tid（在账即链，作 after）；无则 None（body 不含键）。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            return (entry or {}).get("agora_task_id") or None

    def _agora_keep_pending(self, iid, why):
        """保留待派发：agora_pending=True 落账，claim（pending）留存——
        claim-timeout 回收→requeue 即重试通道；不降级 legacy。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            issues[key]["agora_pending"] = True
            state.save_state(self.state_path, ledger)
        self._journal(f"turn: issue#{iid} kept pending for dispatch ({why})")

    def _on_slots_freed(self, count):
        """slot-freed 补位（ag-6f53fa）：monitor 轮末释放回调——回收等量
        parked 单 requeue。exclude＝在案活回合（宽限窗盖不住慢 git/create）。"""
        if self.agora_monitor is None:
            return
        live = {iid for iid, _tid in self.agora_monitor.tasks()}
        with self._ledger_lock:  # recycle 自带 load→mutate→save：不得绕锁
            recycled = state.recycle_parked_dispatch(
                self.state_path, count, exclude=live)
        for iid in recycled:
            self._journal(f"slot-freed: requeue parked issue#{iid}")
            self.queue.put({_REQUEUE: int(iid), "reason": "slot-freed"})

    def _agora_out_of_band(self, iid, decision):
        """Router 不建单处置（ag-da7410 A 起 action=answer 同归）：answer＝
        纯解答类，goal 本体即答案文本，直接回评 issue（不建任务不占配额
        不建 env）；ignore 走现有范围外评论＋关单策略（关单＝终态暂停
        语义）；question 只发澄清评论。三者按回合完成收尾。"""
        if decision.action == "answer":
            text = f"解答：\n\n{decision.goal}"
        elif decision.action == "ignore":
            text = f"范围外：{decision.reason or '不属于本仓库处理范围'}"
        else:
            text = f"需要人工澄清：{decision.reason or '信息不足'}"
        if not self._post_note(iid, text):
            self._defer(iid, None)
            return
        if decision.action == "question":  # P2-12：待澄清挂起记账
            self._mark_clarify_pending(iid)
        if decision.action == "ignore":
            try:
                self.api.close_issue(self.project, iid)
            except Exception as exc:  # fail-open：评论已送达优先
                self._journal(
                    f"warning: issue#{iid} out-of-scope close failed: {exc!r}")
        self._finalize(iid, None, None)

    def _run_opencode(self, iid, prompt, title, session_id):
        """Run one opencode turn with the runner's failure mapping.

        Returns TurnResult, or None when the failure path already applied
        (defer/blocked) inside here. A SessionInvalid fallback to a fresh
        session happens at most ONCE (iterative loop, not recursion — a
        session-less run that reports SessionInvalid again is mapped to
        blocked instead of recursing to RecursionError, F18). Partial edits
        from an interrupted turn live in the AGENT's own worktree — the
        daemon writes nothing into any working copy (F19's daemon-side WIP
        commit is retired with the delegated-worktree architecture).
        """
        effective_session = session_id
        on_event = self._heartbeat_events(iid)
        # Task 2 回合发牌：composed ONCE before the loop so both paths AND
        # the SessionInvalid degrade to a fresh session all carry the prefix.
        cred_prefix = runner.credential_prefix(iid, self.repo_path)
        while True:
            try:
                if effective_session:
                    return runner.continue_session(
                        self.repo_path, effective_session, prompt,
                        self.opencode_timeout, on_event=on_event,
                        cred_prefix=cred_prefix)
                return runner.new_session(
                    self.repo_path, title, prompt, self.opencode_timeout,
                    on_event=on_event, cred_prefix=cred_prefix)
            except runner.SessionInvalid as exc:
                if effective_session is None:
                    self._journal(f"turn: fresh session also rejected, blocking: {exc}")
                    self._blocked(iid, session_id,
                                  f"opencode 新建会话也被拒绝，需要人工介入：{exc}")
                    return None
                self._journal(f"turn: session invalid, starting fresh: {exc}")
                self._post_note(iid, SESSION_INVALID_NOTE)
                effective_session = None
            except runner.TurnTimeout as exc:
                self._journal(f"turn: deferred (opencode timeout): {exc}")
                self._defer(iid, session_id)
                return None
            except runner.TurnCrash as exc:
                self._journal(f"turn: opencode crash: {exc}")
                self._blocked(iid, session_id, f"opencode 连续崩溃，需要人工介入：{exc}")
                return None

    def review_turn_model(self, iid):
        """ag-f5cf97：评审会话的粘性通道模型（providerID 按 iid 取模轮换，
        modelID 取 review_model "/" 后段）；worker_providers 与 review_model
        任一缺席 → None——new_session_publishing_sid 的 argv 保持逐字历史。"""
        if not self.worker_providers or not self.review_model:
            return None
        return (f"{self.worker_providers[iid % len(self.worker_providers)]}/"
                f"{self.review_model.split('/', 1)[-1]}")

    def _run_review_phase(self, iid, title, fix_session_id):
        """Task 8: deterministic post-push review of bot fix commits.

        Spawns a FRESH headless opencode session (review# title prefix —
        the issue's ledger session_id is never touched by it) instructed to
        run the REAL /review-loop command with an EXPLICIT diff scope,
        persistent evidence, and Trivial-only fix delegation. Review
        failures are NON-blocking: the fix phase already succeeded, so a
        timeout/crash only journals + ONE human-review comment. After the
        phase returns (success or not) the branch is re-checked and pushed
        again in case the reviewer committed Trivial fixes — the daemon, not
        the reviewer, owns pushing. Returns False only when the caller must
        skip finalize (post-review push failed -> blocked).
        """
        self._journal(
            f"review: issue#{iid} start "
            f"(scope agent-remote/{self.default_branch}..issue/{iid}-fix)")
        evidence_dir = (f"{self.repo_path}/.omo/evidence/{self.service_name}"
                        f"/review-{iid}-"
                        f"{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}")
        os.makedirs(evidence_dir, exist_ok=True)
        sid_path = os.path.join(evidence_dir, "session-id.txt")
        prompt = REVIEW_PROMPT.format(
            iid=iid, default_branch=self.default_branch,
            verify_command=self.verify_command,
            evidence_dir=evidence_dir)
        cred_prefix = runner.credential_prefix(iid, self.repo_path)
        try:
            review = runner.new_session_publishing_sid(
                self.repo_path, f"review#{iid}: {title}"[:40], prompt,
                self.review_timeout, sid_path,
                on_event=self._heartbeat_events(iid), cred_prefix=cred_prefix,
                model=self.review_turn_model(iid))
        except (runner.TurnTimeout, runner.TurnCrash, runner.SessionInvalid) as exc:
            self._journal(f"review: issue#{iid} 未完成 ({type(exc).__name__}): {exc}")
            self._post_note(iid, REVIEW_FAILED_NOTE)
            self._mark_review_push_pending(iid)
            review = None
        if review is not None:
            if review.reply_text:
                self._post_note(iid, review.reply_text)
            else:
                self._journal(f"review: issue#{iid} produced no summary text")
        # the reviewer may have committed Trivial fixes on the same branch:
        # re-check + push again (same pattern as the fix push; an idempotent
        # no-op push when the reviewer committed nothing new)
        try:
            if self._yielded(iid):  # 让位停推送（协议第 6 条）
                self._journal(f"review: issue#{iid} 让位后跳过评审后推送")
            elif gitop.has_new_commits_vs_ref(
                    self.repo_path, iid,
                    gitop.agent_tracking_ref(self.default_branch)):
                with self._branch_lock(iid):  # P2-10 单写者
                    gitop.push_fix_branch_resilient(self.repo_path, iid, self.remote_url,
                                                    self.ssl_verify)
            else:
                self._journal(
                    f"review: issue#{iid} no new commits after review; push skipped")
        except gitop.PushFailed as exc:
            self._blocked(iid, fix_session_id,
                          f"⚠️ issue#{iid} 检查后的改动推送失败，需要你处理。"
                          f"\n卡点：{exc}\n下一步：请人工在后台推送 "
                          f"issue/{iid}-fix 分支。")
            return False
        except gitop.GitopError as exc:
            self._blocked(iid, fix_session_id,
                          f"⚠️ issue#{iid} 检查阶段收尾失败，需要你处理。"
                          f"\n卡点：{exc}\n下一步：请人工检查后台日志。")
            return False
        return True

    def _verify_capture(self, iid):
        """Post-push read-only capture verification: did the turn leave the
        protocol's 沉淀 artifacts (knowledge ingest on the fix branch + an
        experience draft in the global store)?

        Observability ONLY: one journal line
        `capture: issue#<iid> knowledge=ok|missing experience=ok|missing`
        plus a warning when either is missing. Trivial/exempt turns
        legitimately skip capture, so a miss never blocks, defers, or
        posts. Any failure (GitopError, missing store dir, scan error)
        degrades to the corresponding missing — this never raises.
        """
        knowledge = experience = "missing"
        try:
            if gitop.knowledge_changes_present(
                    self.repo_path, iid,
                    gitop.agent_tracking_ref(self.default_branch)):
                knowledge = "ok"
        except Exception as exc:  # read-only probe: degrade, never raise
            self._journal(f"warning: issue#{iid} knowledge probe failed: {exc}")
        try:
            # same-file double gate: `issue#<iid>` with 双侧词边界
            # (trailing-digit guard: issue#8 must not match issue#80;
            # left `(?<!\w)` guard: `myissue#62`/`sub-issue#62` letter-run
            # prefixes cannot match) AND the exact frontmatter line
            # `project: <owner/repo>` (line-anchored so `project:
            # owner/repo2` cannot substring-match owner/repo; the store
            # is shared across projects)
            pattern = re.compile(rf"(?<!\w)issue#{iid}(?!\d)")
            project_gate = re.compile(
                rf"^project:\s*{re.escape(str(self.project))}\s*$",
                re.MULTILINE)
            for draft in EXPERIENCES_DIR.glob("*.md"):
                text = draft.read_text(encoding="utf-8", errors="replace")
                if pattern.search(text) and project_gate.search(text):
                    experience = "ok"
                    break
        except Exception as exc:  # missing dir / scan failure: degrade
            self._journal(f"warning: issue#{iid} experience draft scan failed: {exc}")
        self._journal(
            f"capture: issue#{iid} knowledge={knowledge} experience={experience}")
        if "missing" in (knowledge, experience):
            self._journal(
                f"warning: issue#{iid} capture incomplete "
                f"(knowledge={knowledge}, experience={experience})")

    # ------------------------------------------------------------- outcomes

    def _defer(self, iid, session_id):
        deferred = False
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            key = str(int(iid))
            issues = ledger.setdefault("issues", {})
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            if session_id:
                entry["session_id"] = session_id
            entry["claimed_at"] = None
            entry["defer_count"] += 1
            if entry["defer_count"] > self.defer_limit:
                entry["status"] = "blocked"
                deferred = "blocked"
            else:
                entry["status"] = "defer"
            count = entry["defer_count"]
            state.save_state(self.state_path, ledger)
        if deferred == "blocked":
            self._journal(f"defer: issue#{iid} hit the retry limit ({count}), blocked")
            self._post_note(iid, f"⚠️ issue#{iid} 已连续 {count} 次重试失败，"
                                  "我先暂停自动处理。下一步：需要你人工介入。")
        else:
            self._journal(f"defer: issue#{iid} -> defer ({count}/{self.defer_limit})")

    def _blocked(self, iid, session_id, help_text):
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            entry["status"] = "blocked"
            entry["claimed_at"] = None
            # blocked = human intervention: no automatic re-push may fire later
            entry.pop("review_push_pending_at", None)
            # ag-a9af5e: human takeover — no automatic report probe later either
            entry.pop("report_probe_pending", None)
            entry.pop("report_probe_count", None)
            if session_id:
                entry["session_id"] = session_id
            state.save_state(self.state_path, ledger)
        self._journal(f"blocked: issue#{iid}: {help_text}")
        self._post_note(iid, help_text)

    def _finalize(self, iid, session_id, branch):
        """CAS write-back: only set active when the current status is not
        'done' (a close that landed mid-turn must not be rolled back)."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            issues = ledger.setdefault("issues", {})
            key = str(int(iid))
            if key not in issues:
                issues[key] = _empty_entry()
            entry = issues[key]
            if session_id:
                entry["session_id"] = session_id
            if branch:
                entry["branch"] = branch
            entry["claimed_at"] = None
            if entry["status"] != "done":
                entry["status"] = "active"
                entry["defer_count"] = 0
            final_status = entry["status"]
            state.save_state(self.state_path, ledger)
        self._journal(f"turn: issue#{iid} finalized (status={final_status})")

    def _post_note(self, iid, text):
        """Post a marked note. Returns False ONLY on a transient failure (the
        caller defers); an auth-dead channel is journaled CRITICAL and returns
        True so a finished turn is not derailed by a missing comment."""
        try:
            self.api.post_note(self.project, iid, self.api.build_note_body(text))
            return True
        except api.ApiAuthError as exc:
            self._journal(f"CRITICAL: comment channel unavailable: {exc}")
            return True
        except api.ApiTransientError as exc:
            self._journal(f"warning: comment post failed transiently: {exc}")
            return False

    # --------------------------------------------------------------- heartbeat

    def _heartbeat_register(self, iid):
        """Track one in-flight turn for the heartbeat thread (no-op when the
        heartbeat is off)."""
        if not self.heartbeat_interval:
            return
        now = time.monotonic()
        with self._hb_guard:
            self._in_flight[iid] = {"start": now, "activity": "",
                                    "last_post": now}

    def _heartbeat_unregister(self, iid):
        with self._hb_guard:
            self._in_flight.pop(iid, None)

    def _heartbeat_note(self, iid, activity):
        """A side: quote the latest describable activity into the registry
        (memory only — never posts)."""
        with self._hb_guard:
            entry = self._in_flight.get(iid)
            if entry is not None:
                entry["activity"] = activity

    def _heartbeat_scan(self, now=None):
        """Pure bookkeeping: for every in-flight turn whose interval has
        elapsed, produce (iid, note text) and re-arm last_post — a scan
        books itself, so repeats before the next interval find nothing."""
        now = time.monotonic() if now is None else now
        due = []
        with self._hb_guard:
            for iid, entry in self._in_flight.items():
                if now - entry["last_post"] < self.heartbeat_interval:
                    continue
                entry["last_post"] = now
                text = f"仍在进行：已运行 {int((now - entry['start']) // 60)} 分钟"
                if entry["activity"]:
                    text += f"，当前正在：{entry['activity']}"
                due.append((iid, text))
        return due

    def _heartbeat_deliver(self, iid, text):
        """Post one heartbeat note — unless the turn finalized since the
        scan produced it (scan-then-post race). The guard NARROWS, not
        closes, the stale window: the turn can still finalize between the
        membership re-check and the HTTP post completing; closing it fully
        would mean posting inside _hb_guard — not worth it (bounded ≤1
        note per interval, ledger unaffected)."""
        with self._hb_guard:
            if iid not in self._in_flight:
                return
        if not self._post_note(iid, text):
            self._journal(f"heartbeat: issue#{iid} note failed transiently")

    def _heartbeat_loop(self):
        """C side — the ONLY comment outlet for heartbeats: cadence is
        bounded by the scan's interval bookkeeping (one note per in-flight
        turn per interval at most), whatever the activity stream does.
        The thread must never die: _post_note's exception surface is not
        closed (api re-raises cert errors raw; resp.read() can raise bare
        OSErrors) — same discipline as _worker_loop."""
        while not self._stop.wait(1.0):
            try:
                for iid, text in self._heartbeat_scan():
                    self._heartbeat_deliver(iid, text)
            except Exception as exc:  # the heartbeat thread must never die
                self._journal(f"heartbeat: unhandled error: {exc!r}")

    def _heartbeat_events(self, iid):
        """on_event seam for runner turns: feed describable NDJSON lines into
        the registry. Returns None when the heartbeat is off, so the runner
        keeps its historical blocking path unchanged."""
        if not self.heartbeat_interval:
            return None

        def on_event(line_text):
            # 契约：回调不可炸 select 循环（会杀整回合）——activity_from_event
            # 的 except 面不含 RecursionError（超深嵌套行的理论路径），在此兜底
            try:
                activity = runner.activity_from_event(line_text)
            except Exception:
                return
            if activity:
                self._heartbeat_note(iid, activity)

        return on_event

    # ------------------------------------------------------------------ sweep

    def _sweep_loop(self):
        """欠账巡检线程：每 sweep_interval 醒一次，补推本地领先 origin 的 fix
        分支、补投 blocked 路径存下的 reply。全部动作只打 journal；评论纪律见
        _sweep_issue（纯空操作零评论）。The thread must never die — same
        discipline as _worker_loop/_heartbeat_loop."""
        while not self._stop.wait(self.sweep_interval):
            try:
                self._sweep_once()
            except Exception as exc:  # the sweep thread must never die
                self._journal(f"sweep: unhandled error: {exc!r}")

    def _sweep_once(self):
        """One sweep pass over every local issue/*-fix branch."""
        branches = self._sweep_local_branches()
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
        for iid, sha in branches:
            try:
                self._sweep_issue(iid, sha, ledger)
            except Exception as exc:  # one bad issue must not stop the sweep
                self._journal(f"sweep: issue#{iid} failed: {exc!r}")
        self._sweep_report_probes()

    def _sweep_issue(self, iid, sha, ledger):
        """Debt check + payoff for one issue branch (skip rules per the spec:
        in-flight -> closed -> sha debounce -> push/count>0 + pending flush;
        a comment only when origin was rewritten or a flush landed)."""
        key = str(int(iid))
        # 单写者让位（ag-8d6a70）：agora env 与主仓共享 ref 库，worker 推进
        # 共享 issue/N-fix 即 daemon-local 分支前进；同时 external_branch 交付
        # 经 monitor 精确推送同一 origin 分支——两写者必撞车（2026-11-14 变基
        # 轮双路径交付竞速）。账本登记未终态 agora 任务（agora_status 头段非
        # merged/closed/cancelled——从未同步的按未终态，安全方向；与
        # agora_monitor._TERMINAL_STATES 同源的 board 契约）时 sweep 让位，
        # 终态后外部交付路径收口，才可清欠账。
        entry = ledger["issues"].get(key) or {}
        if entry.get("agora_task_id") and \
                (entry.get("agora_status") or "").split("/", 1)[0] \
                not in ("merged", "closed", "cancelled"):
            self._journal(
                f"sweep: issue#{iid} skip(agora task "
                f"{entry['agora_task_id']} non-terminal; external "
                f"delivery owns {gitop.fix_branch(iid)})")
            return
        # in-flight: live heartbeat registry first, then the ledger snapshot's
        # pending claim (covers heartbeat_interval=0 deployments whose
        # registry stays empty)
        if int(iid) in self._in_flight or \
                (ledger["issues"].get(key) or {}).get("status") == "pending":
            self._journal(f"sweep: issue#{iid} skip(in-flight)")
            return
        # running turns hold this lock for their whole duration: taking it
        # non-blocking makes the in-flight gate race-free even with the
        # heartbeat off (a turn that claims mid-sweep queues behind us and
        # runs after the sweep released it)
        lock = self._iid_lock(iid)
        if not lock.acquire(blocking=False):
            self._journal(f"sweep: issue#{iid} skip(in-flight)")
            return
        try:
            self._sweep_payoff(iid, sha, ledger)
        finally:
            lock.release()

    def _sweep_payoff(self, iid, sha, ledger):
        """The gated body of _sweep_issue: closed-probe -> debounce ->
        push (count>0; rewrite-unsafe tips skipped once escalated,
        issue#264) -> pending flush -> sha/ledger bookkeeping."""
        key = str(int(iid))
        try:
            if self.api.issue_state(self.project, iid) != "open":
                self._journal(f"sweep: issue#{iid} skip(closed)")
                return
        except Exception as exc:  # 网络失败按 open 处理，下轮再试
            self._journal(f"sweep: issue#{iid} state probe failed "
                          f"(treated open): {exc}")
        with self._sweep_guard:
            store = self._sweep_store_load()
        pending = list(store["pending_notes"].get(key) or [])
        if sha == store["swept_shas"].get(key) and not pending:
            # 防抖：this exact head was already paid off and nothing is owed
            self._journal(f"sweep: issue#{iid} skip(no-debt)")
            return
        count = self._sweep_commit_count(iid)
        changed_origin = False
        push_ok = True  # no push owed counts as paid
        unsafe = False  # rewrite-unsafe escalated: tip flagged, help sent
        if count > 0 and store["unsafe_flags"].get(key) == sha:
            # issue#264 空转根因：rewrite-unsafe 拒绝是确定性的（同链同果），
            # 同 tip 重试永不可能成功——求助留言已投，本轮只留痕
            self._journal(f"sweep: issue#{iid} skip(unsafe tip, help note sent)")
            push_ok = False
        elif count > 0:
            if self._yielded(iid):  # 让位停推送（协议第 6 条，B 册终闸）
                self._journal(f"sweep: issue#{iid} skip push (yielded to "
                              f"peer machine)")
                push_ok = False
            else:
                try:
                    remote_tip = gitop.remote_branch_tip(
                        self.repo_path, self.remote_url, gitop.fix_branch(iid),
                        self.ssl_verify)
                    with self._branch_lock(iid):  # P2-10 单写者
                        push_result = gitop.push_fix_branch_resilient(
                            self.repo_path, iid,
                            self.remote_url, self.ssl_verify)
                    if push_result == "behind-remote":
                        # issue#393：本地陈旧落后非债——gitop 已自愈 FF 本地
                        # （best-effort：分支被 worktree 持有则降级不动），
                        # 远端未变；禁发「补推」留言（changed_origin 保持
                        # False）
                        self._journal(
                            f"sweep: issue#{iid} local {gitop.fix_branch(iid)} "
                            f"behind remote (stale ref); self-heal is "
                            f"best-effort (FF or worktree-held no-op), "
                            f"no push owed")
                    else:
                        changed_origin = remote_tip != sha
                        self._journal(
                            f"sweep: issue#{iid} push {gitop.fix_branch(iid)} "
                            f"({count} ahead, origin "
                            f"{'updated' if changed_origin else 'unchanged'})")
                except gitop.PermanentPushFailed as exc:
                    # 确定性失败：投一条求助留言（留言落地才记旗，否则下轮连
                    # 留言一起重试）并把 sha 记入 unsafe_flags，同 sha 不再推
                    self._journal(f"sweep: issue#{iid} push permanently failed, "
                                  f"escalating to issue board: {exc}")
                    try:
                        self.api.post_note(self.project, iid,
                                           self.api.build_note_body(
                                                f"⚠️ issue#{iid} 的修复分支"
                                                "推送一直失败，我停止了自动"
                                                "重推。\n卡点：分支 issue/"
                                                f"{iid}-fix 与远端分叉（分支"
                                                "历史被改写，远端已有不同的"
                                                "提交）。\n下一步：请人工在"
                                                "本地把分支变基到远端最新"
                                                "（rebase 到 origin tip）后"
                                                "重新推送。"))
                        unsafe = True
                        self._journal(f"sweep: issue#{iid} help note posted; "
                                      f"auto-repush stopped for tip {sha[:12]}")
                    except api.ApiTransientError as exc2:
                        self._journal(f"sweep: issue#{iid} help note failed, "
                                      f"will retry next round: {exc2}")
                    except api.ApiAuthError as exc2:
                        self._journal(f"CRITICAL: sweep: issue#{iid} comment "
                                      f"channel unavailable, no flag recorded, "
                                      f"push and note retry next round: {exc2}")
                    push_ok = False
                except (gitop.PushFailed, gitop.GitopError) as exc:
                    self._journal(f"sweep: issue#{iid} push failed, "
                                  f"retry next round: {exc}")
                    push_ok = False
        flushed = False
        if pending:
            if changed_origin:
                head = (f"🔧 issue#{iid} 之前有 {count} 个提交没推上去，"
                        "现在补推了。原回复正文：")
            else:
                head = f"🔧 issue#{iid} 之前有条留言没发出去，现在补发："
            # 直连 api.post_note 而非 _post_note：auth 死道时 _post_note 会
            # 返回 True（为回合主路径不脱轨），这里照单全收会把永远发不出去
            # 的欠账静默清掉——sweep 的账只有真的落到 issue 上才清
            body = head + "\n\n" + "\n\n".join(pending)
            try:
                self.api.post_note(self.project, iid,
                                   self.api.build_note_body(body))
                flushed = True
                self._journal(f"sweep: issue#{iid} flushed {len(pending)} note(s)")
            except api.ApiTransientError as exc:
                self._journal(f"sweep: issue#{iid} note flush failed, "
                              f"kept for next round: {exc}")
            except api.ApiAuthError as exc:
                self._journal(f"CRITICAL: sweep: issue#{iid} comment channel "
                              f"unavailable, debt kept: {exc}")
        elif changed_origin:
            self._post_note(iid, f"🔧 issue#{iid} 之前有 {count} 个提交没推"
                                 "上去，现在补推了。")
        # 已投递欠账的清账与 push 成败无关：push 失败只挡 swept_shas 记账，
        # 不得挡 pending 清账——否则已落到 issue 的留言每轮原样重发（#119/#264）
        if flushed or push_ok or unsafe:
            with self._sweep_guard:
                store = self._sweep_store_load()
                if flushed:
                    remaining = store["pending_notes"].get(key)
                    if remaining is not None:
                        # 只清本次已投递的快照条目：flush 期间并发
                        # _sweep_owe_note 追加的 reply 只会在尾部，必须保留
                        del remaining[:min(len(pending), len(remaining))]
                        if not remaining:
                            store["pending_notes"].pop(key, None)
                if push_ok:
                    store["swept_shas"][key] = sha
                if unsafe:
                    store["unsafe_flags"][key] = sha
                self._sweep_store_save(store)

    def _sweep_owe_note(self, iid, text):
        """缺陷A: a turn blocked by PushFailed would drop its reply — store it
        for the sweep's deferred delivery (same ledger family as _defer's
        note ids, but reply TEXT lives in the orchestrator-owned store beside
        the ledger; state.py's schema is out of the change scope)."""
        key = str(int(iid))
        with self._sweep_guard:
            store = self._sweep_store_load()
            store["pending_notes"].setdefault(key, []).append(text)
            owed = len(store["pending_notes"][key])
            self._sweep_store_save(store)
        self._journal(f"sweep: issue#{iid} reply owed ({owed} pending)")

    def _sweep_report_probes(self):
        """汇报补发探针（ag-a9af5e）：回合收队于汇报产出前且无人「重发汇报」
        时，session 里后来才产出的三段式汇报永不自动送达。sweep 周期对
        active＋置位＋预算内的 issue 探测补发。凭证模式同 gt-9f24 延迟补推：
        锁内原子消费一次预算，锁外做 git/export/评论墙工作，终局锁内清旗。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            due = []
            for key, entry in ledger["issues"].items():
                if entry["status"] != "active" or not entry.get("report_probe_pending"):
                    continue
                count = int(entry.get("report_probe_count") or 0)
                if count >= MAX_REPORT_PROBES:
                    continue
                entry["report_probe_count"] = count + 1
                due.append((key, count + 1, entry.get("session_id")))
            if due:
                state.save_state(self.state_path, ledger)
        for key, count, session_id in due:
            iid = int(key)
            # 交付面与在飞回合/「重发汇报」同锁互斥（同 _sweep_issue 锁纪律，
            # 非阻塞抢占）：关闭「双发/并发 export」与「陈旧探针误清新回合
            # 刚置位的旗」两道竞态（终闸 B1/B2）
            lock = self._iid_lock(iid)
            if not lock.acquire(blocking=False):
                self._journal(f"probe: issue#{iid} skip(in-flight)")
                # 预算已顶格时顺路终局清旗（终闸 R2-F2）：skip 不走 deliver
                # 的终局面，两次 skip 会留下 pending 卡死＋count 顶格死态
                self._probe_exhausted(iid, count)
                continue
            self._journal(f"probe: issue#{iid} start "
                          f"(budget {count}/{MAX_REPORT_PROBES})")
            try:
                self._sweep_report_probe_deliver(iid, count, session_id)
            except Exception as exc:  # one bad issue must not stop the sweep
                self._journal(f"probe: issue#{iid} failed: {exc!r}")
                # 异常绕过 deliver 的终局面时也执行耗尽清旗（旗不永久卡死）
                self._probe_exhausted(iid, count)
            finally:
                lock.release()

    def _sweep_report_probe_deliver(self, iid, count, session_id):
        """锁外执行面：前置检查（仅 session）→ export → 评论墙去重 → 补发。
        前置不满足/墙读失败＝非真探测：只 journal 并退还预算；未命中/瞬态
        失败预算内不清旗，预算耗尽则锁内清旗；送达或在墙立即锁内清旗。"""
        if not session_id:
            # B7: 前置仅 session——补投不依赖推送/评审环状态（包裹外回合产
            # 报告不再被卡死）；不烧预算语义保持（ag-92d1a0，零成本退还）。
            self._journal(f"probe: issue#{iid} precondition unmet "
                          f"(session={bool(session_id)}) — budget held")
            return self._probe_unburn(iid, count)
        report = runner.export_last_report(session_id, self.repo_path)
        if not report:
            self._journal(f"probe: issue#{iid} no report in session "
                          f"(budget {count}/{MAX_REPORT_PROBES})")
            return self._probe_exhausted(iid, count)
        # 去重判 containment：墙上评论经 build_note_body 带 marker 前后缀，
        # 汇报原文仍内含其中
        try:
            try:
                wall = self.api.list_issue_comments(self.project, iid)
            except api.ApiPaginationError:
                # ag-1b0e6f：>cap 墙爆炸才降级——containment 只看近窗；
                # 回退仍炸（服务端忽略 since）落入通用 budget held 同今日
                wall = self._wall_recent(iid)
        except Exception as exc:
            # 墙读失败＝未送达且未判命中：只 journal 不烧预算，API 恢复后
            # 下轮再探（issue#65 空烧教训）
            self._journal(f"probe: issue#{iid} comment wall read failed: "
                          f"{exc!r} — budget held")
            return self._probe_unburn(iid, count)
        if any(report in (c.get("body") or "") for c in wall):
            return self._probe_clear_flag(iid, "dup-skip")
        # 直连 api.post_note 而非 _post_note（同 _sweep_payoff flush 纪律）：
        # auth 死道时 _post_note 返回 True，探针会把没发出去的汇报当送达清旗
        try:
            self.api.post_note(self.project, iid,
                               self.api.build_note_body(report))
        except api.ApiTransientError as exc:
            self._journal(f"probe: issue#{iid} repost failed transiently "
                          f"(budget {count}/{MAX_REPORT_PROBES}): {exc}")
            return self._probe_exhausted(iid, count)
        except api.ApiAuthError as exc:
            self._journal(f"probe: issue#{iid} comment channel unavailable "
                          f"(budget {count}/{MAX_REPORT_PROBES}): {exc}")
            return self._probe_exhausted(iid, count)
        self._probe_clear_flag(iid, "auto-repost")

    def _probe_exhausted(self, iid, count):
        """预算耗尽仍未送达：锁内清旗（同置位周期不再探）；预算内则保留
        待下轮 sweep 再探。"""
        if count < MAX_REPORT_PROBES:
            return
        self._probe_clear_flag(iid, "probe exhausted")

    def _probe_unburn(self, iid, count):
        """本次消费作废（前置不满足/墙读失败＝非真探测）：锁内退还刚消费
        的预算（CAS 同 _probe_clear_flag），旗保留待下轮 sweep 零成本再探。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None or not entry.get("report_probe_pending"):
                return
            entry["report_probe_count"] = max(0, count - 1)
            state.save_state(self.state_path, ledger)

    def _probe_clear_flag(self, iid, reason):
        """锁内清旗（CAS：claim/blocked/close 已中途接管则不动账、不记因）。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None or not entry.get("report_probe_pending"):
                return
            entry.pop("report_probe_pending", None)
            state.save_state(self.state_path, ledger)
        self._journal(f"probe: issue#{iid} {reason}")

    def _sweep_store_load(self) -> dict:
        """The debt store, or an empty one when missing/corrupt (worst case of
        a lost store: one idempotent re-push, never a wrong push)."""
        try:
            with open(self._sweep_path, encoding="utf-8") as fh:
                raw = json.load(fh)
            notes, shas = raw.get("pending_notes"), raw.get("swept_shas")
            if isinstance(notes, dict) and isinstance(shas, dict):
                flags = raw.get("unsafe_flags")
                return {"pending_notes": {str(k): [str(t) for t in v]
                                          for k, v in notes.items()
                                          if isinstance(v, list)},
                        "swept_shas": {str(k): str(v)
                                       for k, v in shas.items()},
                        "unsafe_flags": {str(k): str(v)
                                         for k, v in flags.items()}
                        if isinstance(flags, dict) else {}}
        except (OSError, ValueError, AttributeError):
            pass
        return {"pending_notes": {}, "swept_shas": {}, "unsafe_flags": {}}

    def _sweep_store_save(self, store: dict) -> None:
        """Atomic tmp+fsync+rename, state.py's write pattern."""
        tmp = self._sweep_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(store, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._sweep_path)

    def _sweep_local_branches(self):
        """[(iid, head sha)] over local refs/heads/issue/*-fix (read-only,
        credential-free). Routed through gitop._run for the test seam; gitop
        itself stays untouched per the task's change scope."""
        proc = gitop._run(["git", "-C", self.repo_path, "for-each-ref",
                           "--format=%(objectname) %(refname)",
                           "refs/heads/issue/"], cwd=self.repo_path)
        if proc.returncode != 0:
            self._journal(f"sweep: branch enumeration failed: "
                          f"{(proc.stderr or proc.stdout).strip()}")
            return []
        out = []
        for line in proc.stdout.splitlines():
            m = re.fullmatch(r"([0-9a-f]{40}) refs/heads/issue/(\d+)-fix",
                             line.strip())
            if m:
                out.append((int(m.group(2)), m.group(1)))
        return out

    def _sweep_commit_count(self, iid) -> int:
        """The int behind has_new_commits_vs_ref: commits on the local fix
        branch beyond the agent-remote baseline (0 on any probe failure)."""
        proc = gitop._run(
            ["git", "-C", self.repo_path, "rev-list", "--count",
             f"{gitop.agent_tracking_ref(self.default_branch)}..{gitop.fix_branch(iid)}"],
            cwd=self.repo_path)
        try:
            return int(proc.stdout.strip()) if proc.returncode == 0 else 0
        except ValueError:
            return 0

    # --------------------------------------------------------------- helpers

    @staticmethod
    def _note_ids(event):
        if not isinstance(event, dict):
            return []
        comment = event.get("comment")
        if not isinstance(comment, dict):
            return []
        note_id = comment.get("id")
        return [int(note_id)] if note_id is not None else []

    @staticmethod
    def _message_and_title(event, iid):
        """Reply context for the runner: issue body for opens, comment body else.

        Single choke point for argv size: the message is byte-truncated to
        MAX_MESSAGE_BYTES and the title to its 40-char cap BEFORE the prompt
        and argv are built, so the runner never sees an E2BIG-sized argument.
        """
        issue = (event.get("issue") or {}) if isinstance(event, dict) else {}
        if not isinstance(event, dict) or not isinstance(event.get("comment"), dict):
            title = issue.get("title") or f"issue#{iid}"
            body = issue.get("body") or ""
            message = f"{title}\n\n{body}".strip()
            out_title = f"issue#{iid}: {title}"[:40]
        else:
            message = event["comment"].get("body") or ""
            out_title = f"issue#{iid}"[:40]
        return _truncate_utf8(message, MAX_MESSAGE_BYTES), out_title

    # ------------------------------------------------------------ self-cancel

    def _self_cancel(self):
        """D6: the main repo is gone (2 consecutive reconciles) — deregister.

        Best-effort webhook removal by matching callback_url, then stop +
        teardown (systemd unit + snapshot removal in daemon wiring). Config
        and the state ledger are deliberately KEPT so a reinstall does not
        replay history. Never raises."""
        self._journal("CRITICAL: 主仓目录连续缺失——自注销（停服+删unit+删webhook+删快照；配置与账本保留）")
        try:
            for hook in self.api.list_hooks(self.project):
                if (hook.get("config") or {}).get("url") == self.callback_url:
                    self.api.delete_hook(self.project, hook["id"])
                    self._journal(f"self-cancel: webhook#{hook['id']} deleted")
        except Exception as exc:
            self._journal(f"self-cancel: webhook deletion failed (continuing): {exc!r}")
        self._stop.set()
        if self._teardown is not None:
            try:
                self._teardown()
            except Exception as exc:
                self._journal(f"self-cancel: teardown failed: {exc!r}")

    # -------------------------------------------------------------- reconcile

    def reconcile(self):
        """Full anti-entropy pass; safe to call concurrently with the worker."""
        if not os.path.isdir(self.repo_path):
            self._repo_misses += 1
            self._journal(f"warning: repo path missing ({self._repo_misses}/2): {self.repo_path}")
            if self._repo_misses >= 2:
                self._self_cancel()
                return
        else:
            self._repo_misses = 0
        self._journal("reconcile: start")
        now = datetime.now(timezone.utc)
        # 1. stale claims -> defer (+defer_count) -> requeue
        with self._ledger_lock:  # 同 startup 孤儿回收：recycle 绕锁＝丢更新旁路
            recycled = state.claim_timeout_recycle(
                self.state_path, now, self.claim_timeout_s)
        for iid in recycled:
            self._journal(f"reconcile: recycled stale claim issue#{iid}, requeued")
            self.queue.put({_REQUEUE: int(iid), "reason": "claim-timeout"})

        # 2. fetch open issues + all their notes
        fetched = self._fetch_open_issues_and_notes()
        if fetched is None:
            # F20: keep the reconcile-interval pacing even on early return,
            # or the worker's ~1s Empty poll turns an API outage into a
            # ~1 Hz reconcile storm.
            self._last_reconcile = time.monotonic()
            return  # API unavailable; next pass retries
        open_issues, open_notes = fetched

        # 3. first-run baseline（协议 v2：无主新 issue 不再合成 opened 事件
        #    ——认领只有扫描循环一个入口，reconcile 纯对账）
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            if ledger.get("baselined") is not True:
                known = set(ledger["issues"])
                state.adopt_existing(ledger, {
                    iid: [n["id"] for n in notes if n.get("id") is not None]
                    for iid, notes in open_notes.items()})
                adopted = sum(1 for iid in open_notes
                              if str(int(iid)) not in known)
                ledger["baselined"] = True
                state.save_state(self.state_path, ledger)
                self._journal(
                    f"reconcile: baseline adopted {adopted} issue(s) (first run)")

        # 3.5 双机认领对账（协议第 3/6/7 条）：认领评论面已在手（open_notes）
        #     ——让位（他人认领评论 id 更小）、candidate 崩溃恢复复算、
        #     他机持有标记；只对账，绝不发认领评论。
        self._reconcile_ownership(open_notes, open_issues)

        # ag-464a1b：issue 提出人面（list_open_issues 投影）——喂给合成
        # 事件的 issue.user，供 fsm 整行命令作者域闸作缺省白名单。
        issue_authors = {
            int(i["number"]): (i.get("user") or {}).get("login") or ""
            for i in open_issues if i.get("number") is not None}

        # 4. feed every note through the SAME fsm + per-note-id path; issues
        #    with a live claim are skipped entirely (their owner will finish)
        #    协议 v2：yielded（他机持有）与 candidate（裁决窗内）不重放——
        #    他机回合与本机候选期都不被打扰
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            claimed = {iid for iid, e in ledger["issues"].items()
                       if e["status"] == "pending"}
            untouchable = {iid for iid, e in ledger["issues"].items()
                           if e.get("claim_state") in ("yielded", "candidate")
                           # 未认领的 adopted 存量不重放：人类新评论将其转入
                           # 认领面（双机不双吃——单机时同样经认领接手）
                           or (e.get("claim_state") == "none"
                               and e["status"] == "adopted")}
            feedable = {}
            for iid, notes in open_notes.items():
                if str(iid) in claimed or str(iid) in untouchable:
                    continue
                fresh = [n for n in notes
                         if n.get("id") is not None
                         and not state.is_note_processed(ledger, iid, n["id"])]
                if fresh:
                    feedable[iid] = fresh
        for iid, notes in feedable.items():
            # ag-464a1b：轮询合成事件注入 issue 提出人（作者域闸的缺省
            # 白名单面）；number 缺席的脏行按未知提出人处理（fail-closed）。
            author = issue_authors.get(int(iid), "")
            for note in notes:
                self._handle_event(self._note_event(iid, note, author))

        # 5. advisory-1 set-difference close: active/paused/defer/pending but
        #    no longer in the open set -> done
        open_keys = {str(iid) for iid in open_notes}
        closed = []
        closed_tids = {}
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            for iid, entry in ledger["issues"].items():
                if entry["status"] in ("active", "paused", "defer", "pending") \
                        and iid not in open_keys:
                    entry["status"] = "done"
                    entry["claimed_at"] = None
                    # close-push owns the branch; drop any pending mark
                    entry.pop("review_push_pending_at", None)
                    # ag-a9af5e: close ownership — drop the probe fields too
                    entry.pop("report_probe_pending", None)
                    entry.pop("report_probe_count", None)
                    closed.append(iid)
                    if entry.get("agora_task_id"):
                        closed_tids[int(iid)] = entry["agora_task_id"]
            if closed:
                state.save_state(self.state_path, ledger)
        for iid in closed:
            self._journal(f"reconcile: issue#{iid} left the open set -> done")
            self._agora_cancel_on_close(int(iid), closed_tids.get(int(iid)))
            self._push_on_close(int(iid))

        # 5.5 gt-9f24 delayed review re-push: one grace-bounded attempt per
        #     abnormally-terminated review phase; active entries only (a
        #     live claim or a closed issue owns the branch otherwise)
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            due = [int(iid) for iid, entry in ledger["issues"].items()
                   if entry["status"] == "active"
                   and self._review_push_due(entry, now)]
        for iid in due:
            self._delayed_review_push(iid)

        # 6. deferred issues retry on the next event or this reconcile
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            deferred = [int(iid) for iid, e in ledger["issues"].items()
                        if e["status"] == "defer"]
        for iid in deferred:
            self._journal(f"reconcile: requeued deferred issue#{iid} for retry")
            self.queue.put({_REQUEUE: iid, "reason": "defer-retry"})

        self._last_reconcile = time.monotonic()
        self._journal("reconcile: done")

    def _reconcile_ownership(self, open_notes, open_issues):
        """双机认领对账（协议第 3/6/7 条；认领评论＝唯一所有权凭据）：

        - owned＋他人认领评论 id 更小 → 让位：取消在飞任务、owner=other
        - candidate → 复算裁决（窗口期崩溃恢复）：赢→owned＋自续开工；
          输→认输记账；评论被删且无人认领 → 回 none
        - none/yielded＋他人认领评论在场 → 标记他机持有（跳过重放/认领）
        """
        if not self.machine_id:
            # 空 machine_id 下「他机」判定恒真（自己的旧认领全成他机），
            # 与扫描门同口径直接跳过（B 册终闸：防误让位误取消）
            return
        takeovers, yields = [], []
        by_iid = {int(i["number"]): i for i in open_issues
                  if i.get("number") is not None}
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            changed = False
            for iid_s, notes in open_notes.items():
                entry = ledger["issues"].get(str(iid_s))
                if not isinstance(entry, dict):
                    continue
                claims = fsm.claim_comments(notes)
                others = [(cid, m) for cid, m in claims
                          if m != self.machine_id]
                mine = [cid for cid, m in claims if m == self.machine_id]
                owner = entry.get("owner") or {}
                cstate = entry.get("claim_state", "none")
                if cstate == "owned" and others \
                        and (owner.get("claim_comment_id") is None
                             or min(others)[0] < owner["claim_comment_id"]):
                    # 让位（第 6 条）：判据＝认领评论 id 比较，非「存在他人认领」
                    entry["claim_state"] = "yielded"
                    entry["owner"] = {"machine": min(others)[1],
                                      "claim_comment_id": min(others)[0]}
                    changed = True
                    yields.append(int(iid_s))
                elif cstate == "candidate":
                    if mine and (not others or min(mine) < min(others)[0]):
                        entry["claim_state"] = "owned"
                        entry["owner"] = {"machine": self.machine_id,
                                          "claim_comment_id": min(mine)}
                        changed = True
                        if int(iid_s) in by_iid:
                            takeovers.append((int(iid_s), by_iid[int(iid_s)]))
                    elif others:
                        entry["claim_state"] = "yielded"
                        entry["owner"] = {"machine": min(others)[1],
                                          "claim_comment_id": min(others)[0]}
                        changed = True
                    elif not mine:
                        entry["claim_state"] = "none"
                        entry["owner"] = {"machine": None,
                                          "claim_comment_id": None}
                        changed = True
                elif cstate in ("none", "yielded") and others \
                        and (entry.get("claim_state") != "yielded"
                             or (entry.get("owner") or {}).get("machine")
                             != min(others)[1]):
                    entry["claim_state"] = "yielded"
                    entry["owner"] = {"machine": min(others)[1],
                                      "claim_comment_id": min(others)[0]}
                    changed = True
            if changed:
                state.save_state(self.state_path, ledger)
        for iid in yields:
            self._journal(f"yield: issue#{iid} 他机认领评论更早——让位"
                          "（停派停推，owner=other）")
            self._yield_cancel(iid)
        for iid, issue in takeovers:
            self._journal(f"claim: issue#{iid} candidate 恢复裁决胜出，自续开工")
            with self._ledger_lock:
                ledger = state.load_state(self.state_path, warn=self._journal)
                entry = ledger["issues"].get(str(iid))
                if entry is None or entry["status"] == "pending":
                    continue  # 已有在飞/已派回合——不重复接管
                self._claim(iid, [], ledger)
            self._dispatch_owned(iid, issue)

    def _yield_cancel(self, iid):
        """让位收尾（协议第 6 条）：取消在飞 agora 任务（board 态检查复用
        关单取消面）；停推送由 yielded 守卫承担（_push_on_close/不派回合）。"""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid))) or {}
            tid = entry.get("agora_task_id")
        if tid:
            self._agora_cancel_on_close(int(iid), tid)

    def _review_push_due(self, entry, now) -> bool:
        """True when the entry's delayed-re-push mark exists and the grace
        period has elapsed (a malformed mark is due once, so it gets cleared
        instead of haunting the ledger forever)."""
        pending_at = entry.get("review_push_pending_at")
        if not pending_at:
            return False
        try:
            age = (now - datetime.fromisoformat(pending_at)).total_seconds()
        except (TypeError, ValueError):
            return True
        return age >= self.review_push_grace_s

    def _delayed_review_push(self, iid):
        """The ONE delayed push attempt owed to an abnormally-terminated
        review phase (gt-9f24): push the late reviewer commits, journal +
        comment. The mark is consumed ATOMICALLY under the ledger lock
        BEFORE any git work — a _claim (or a concurrent reconcile pass)
        that lands first owns the branch instead, and the attempt stays
        exactly-once. A push failure maps to the existing
        PushFailed->blocked semantics and is never retried automatically."""
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None or entry["status"] != "active" \
                    or not entry.get("review_push_pending_at"):
                return
            entry.pop("review_push_pending_at", None)
            if entry.get("claim_state") == "yielded":  # 让位停推送（第 6 条）
                self._journal(f"reconcile: issue#{iid} 让位后丢弃评审补推标记")
                state.save_state(self.state_path, ledger)
                return
            state.save_state(self.state_path, ledger)
        pushed = False
        try:
            with self._branch_lock(iid):  # P2-10 单写者
                gitop.fetch_base(self.repo_path, self.remote_url,
                                 self.default_branch, self.ssl_verify)
                if gitop.has_new_commits_vs_ref(
                        self.repo_path, iid,
                        gitop.agent_tracking_ref(self.default_branch)):
                    gitop.push_fix_branch_resilient(self.repo_path, iid, self.remote_url,
                                                    self.ssl_verify)
                    pushed = True
                else:
                    self._journal(f"reconcile: issue#{iid} delayed re-push found "
                                  "no new commits; mark cleared")
        except gitop.PushFailed as exc:
            self._blocked(iid, None, f"⚠️ issue#{iid}：检查阶段晚到的提交"
                                     f"补推失败（issue/{iid}-fix 没推上去）。"
                                     f"\n卡点：{exc}\n下一步：请人工在后台"
                                     "推送该分支。")
        except gitop.GitopError as exc:
            self._blocked(iid, None, f"⚠️ issue#{iid}：检查阶段晚到提交的"
                                     f"补推收尾失败。\n卡点：{exc}\n下一步："
                                     "请人工处理这个 issue。")
        # outside the gitop-only try (mirrors _run_review_phase): an api
        # failure must never abort the remaining reconcile work
        if pushed:
            self._journal(f"reconcile: issue#{iid} 评审异常后延迟补推 "
                          f"{gitop.fix_branch(iid)}")
            self._post_note(iid, f"🔧 issue#{iid}：检查阶段有晚到的提交，"
                                 f"已补推到 {gitop.fix_branch(iid)}。")

    def _since_iso_load(self):
        """B4: steady-state pull window = stored moment − OVERLAP, ISO8601
        UTC; a missing/corrupt store journals and returns None (full pull)."""
        try:
            with open(self._since_path, encoding="utf-8") as fh:
                stored = datetime.fromisoformat(json.load(fh))
        except (OSError, ValueError, TypeError) as exc:
            self._journal(f"reconcile: since store unusable ({exc!r}) — full pull")
            return None
        return (stored - timedelta(seconds=RECONCILE_SINCE_OVERLAP_S)).isoformat()

    def _since_store_save(self, moment):
        """Atomic tmp+fsync+rename (state.py's pattern); writer-unique tmp
        name — overlapping reconcile passes must not crash/interleave."""
        tmp = f"{self._since_path}.{os.getpid()}.{threading.get_ident()}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(moment.isoformat(), fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._since_path)

    def _wall_recent(self, iid):
        """ag-1b0e6f: degraded >cap-wall pull — last WALL_FALLBACK_SINCE_S
        only, via list_issue_comments' since seam (a server that ignores
        since returns the same explosion; callers keep today's behavior)."""
        since = (datetime.now(timezone.utc)
                 - timedelta(seconds=WALL_FALLBACK_SINCE_S)).isoformat()
        return self.api.list_issue_comments(self.project, int(iid),
                                            since_iso=since)

    def _fetch_open_issues_and_notes(self):
        """(issue records, {iid: [api comment, ...]}) for every open issue,
        or None when the API is unavailable right now."""
        open_notes = {}
        try:
            issues = self.api.list_open_issues(self.project)
        except api.ApiAuthError as exc:
            self._journal(f"CRITICAL: reconcile cannot read the API: {exc}")
            return None
        except api.ApiTransientError as exc:
            self._journal(f"reconcile: aborted, API transient failure: {exc}")
            return None
        with self._ledger_lock:
            baselined = state.load_state(
                self.state_path, warn=self._journal).get("baselined") is True
        # B4: 稳态增量拉取；首跑保持全量（基线快照必须完整）。
        since_iso = self._since_iso_load() if baselined else None
        fetch_ok = True
        for issue in issues:
            iid = issue.get("number")
            if iid is None:
                continue
            try:
                try:
                    open_notes[int(iid)] = self.api.list_issue_comments(
                        self.project, iid, since_iso=since_iso)
                except api.ApiPaginationError:
                    # ag-1b0e6f：>cap 墙爆炸才降级——近窗重拉替代置空
                    # （webhook 盲区收窄）；首跑快照必须全量，re-raise 走
                    # 下面的整体 abort（18b 契约不动）；回退仍炸＝服务端
                    # 忽略 since，落入通用置空分支同今日。
                    if not baselined:
                        raise
                    self._journal(f"reconcile: issue#{iid} wall over "
                                  "pagination cap — retrying with a short "
                                  "since window")
                    open_notes[int(iid)] = self._wall_recent(iid)
            except api.ApiAuthError as exc:
                self._journal(f"CRITICAL: reconcile cannot read the API: {exc}")
                return None
            except api.ApiTransientError as exc:
                # 稳态单 issue 评论墙炸不拖垮整个 reconcile（issue#51：
                # >2500 条评论触发分页超限，495 次 reconcile 全体流产），
                # 置空列表继续，下轮 reconcile 自然重拉。首跑例外：未
                # baselined 时快照必须全量，残缺会毒化基线（旧评论日后
                # 被当新事件重放）——维持整体 abort 不动。
                if not baselined:
                    self._journal(f"reconcile: aborted, API transient failure: {exc}")
                    return None
                self._journal(f"reconcile: issue#{iid} comments unavailable: {exc}")
                open_notes[int(iid)] = []
                fetch_ok = False  # 拉缺则游标不前移，「下轮自然重拉」才成立
        # B4: book the next pull window ONLY when every wall read succeeded
        # (dedup makes the overlap free); early-returns/skips keep the old one.
        if fetch_ok:
            self._since_store_save(datetime.now(timezone.utc))
        return issues, open_notes

    @staticmethod
    def _note_event(iid, comment, issue_author=""):
        """API comment -> the exact Gitea issue_comment shape the fsm expects.

        issue_author（ag-464a1b 作者域闸）：轮询路径合成事件须补 issue
        提出人（webhook 原生载荷自带 issue.user；此处由 list_open_issues
        投影的 user.login 提供）——缺省空串＝提出人未知，闸收窄为
        commanders（fail-closed）。
        """
        user = comment.get("user") or {}
        return {
            "action": "created",
            "issue": {"number": iid, "state": "open",
                      "user": {"login": issue_author}},
            "comment": {
                "id": comment.get("id"),
                "body": comment.get("body") or "",
                "user": {"login": user.get("login")},
            },
        }

    # ---------------------------------------------------------------- requeue

    def _handle_requeue(self, iid):
        """Retry turn for a recycled/deferred issue; skips if the ledger moved on."""
        parked = False
        noop_count = 0
        with self._ledger_lock:
            ledger = state.load_state(self.state_path, warn=self._journal)
            entry = ledger["issues"].get(str(iid))
            if entry is None or entry["status"] != "defer":
                status = entry["status"] if entry else "untracked"
                self._journal(f"requeue: issue#{iid} skipped (status={status})")
                return
            if entry.get("claim_state") == "yielded":
                # 协议 v2 让位停派（B 册终闸）：defer 车道也不得复活他机
                # 持有的 issue（startup 孤儿回收/claim-timeout 同经此门）
                self._journal(f"requeue: issue#{iid} skipped (yielded)")
                return
            # ag-af6e1a fix4：no-op 上限闸——「no-op 申报＋确认取消」收尾的
            # 轮记连续计数，达 2 轮置终态 parked-noop（reopen 人工续办）；
            # 申报按水位裁决，失败轮残留冻结计数（B 册 Medium 判例）。
            verdict, qtime = self._noop_round_verdict(entry)
            if verdict is True:
                noop_count = int(entry.get("noop_cancel_count") or 0) + 1
                entry["noop_cancel_count"] = noop_count
                entry["noop_question_time"] = qtime
                if noop_count >= NOOP_REQUEUE_CAP:
                    entry["status"] = "parked-noop"
                    entry["claimed_at"] = None
                    parked = True
            elif verdict is False:
                entry.pop("noop_cancel_count", None)  # 非连续：计数归零
                entry["noop_question_time"] = qtime
            if not parked:
                entry["status"] = "pending"
                entry["claimed_at"] = _now_iso()
                session_id = entry.get("session_id")
                # agora 重试保持原回合 client_key：note 段取自 claim 已消费的
                # last_note_id（同 note 重放＝同 key，服务端幂等取回原任务）。
                note_id = entry.get("last_note_id")
            state.save_state(self.state_path, ledger)
        if parked:
            self._journal(f"requeue: issue#{iid} parked (parked-noop after "
                          f"{noop_count} consecutive noop rounds)")
            self._post_note(
                iid, f"⏸️ 连续 {noop_count} 轮确认无事可做，暂停自动处理；"
                     "如需继续请补充说明后重开。")
            return
        message = RETRY_MESSAGE
        event = None
        if self.agora_client is not None and note_id is not None:
            # ocr R1 #2：重试转达原评论正文（直通 worker 的留言不得被
            # RETRY_MESSAGE 顶替——「绝不丢评论」）；取不到再降级。
            message = self._note_body(iid, note_id) or RETRY_MESSAGE
        if message is RETRY_MESSAGE and self.agora_client is not None:
            # ag-ee0c29 缺口 3（#334）：占位载荷（无 note 可取——issue 新建
            # 首回合被打断）从 Gitea 拉 issue 标题+正文组装 Router 上下文，
            # 防 Router 缺上下文求澄清停摆；拉不到维持占位重试。只属 agora
            # 车道——legacy 的 message 即继续指令，被正文顶替会丢重试信号。
            issue = self._issue_context(iid)
            if issue is not None:
                event = {"kind": "requeue-retry",
                         "issue": {"title": issue.get("title") or "",
                                   "body": issue.get("body") or ""}}
                message = issue.get("body") or message
        self._run_turn(iid, message=message, title=f"issue#{iid}: retry"[:40],
                       session_id=session_id, action="continue",
                       event=event, note_id=note_id)

    @staticmethod
    def _noop_round_verdict(entry):
        """(verdict, qtime)：True＝no-op 申报（头部窗口标记，容忍漂移）＋
        确认取消（agora_status 头段 cancelled）；False＝本轮非 no-op 信号
        （归零）；None＝申报已在上一闸裁决过（失败轮残留——冻结计数）。"""
        question = entry.get("agora_question")
        if not isinstance(question, dict):
            return False, None
        qtime = question.get("time")
        if not isinstance(qtime, (int, float)) \
                or qtime <= (entry.get("noop_question_time") or 0):
            return None, None
        body = question.get("body")
        noop = isinstance(body, str) \
            and _NOOP_DECLARATION_PREFIX in body.lstrip().lower()[:64]
        cancelled = (entry.get("agora_status") or "").split("/", 1)[0] \
            == "cancelled"
        return (noop and cancelled), qtime

    def _note_body(self, iid, note_id):
        """按 note id 取回评论正文（agora 重试的直通保真）；失败返回
        None 交调用方降级 RETRY_MESSAGE（best-effort，绝不抛）。

        ag-1b0e6f：优先单条端点直取（>2500 条墙零分页请求）；端点
        404/失败回退全量扫描路径（老 Gitea 兼容）。"""
        try:
            return self.api.get_issue_comment(
                self.project, int(note_id)).get("body")
        except Exception as exc:
            self._journal(f"requeue: issue#{iid} single note fetch failed: "
                          f"{exc!r} — falling back to full scan")
        try:
            comments = self.api.list_issue_comments(self.project, int(iid))
        except Exception as exc:
            self._journal(f"requeue: issue#{iid} note fetch failed: {exc!r}")
            return None
        for comment in comments:
            if comment.get("id") == int(note_id):
                return comment.get("body")
        return None

    def _issue_context(self, iid):
        """从 Gitea 拉 issue 标题+正文（requeue 占位载荷补全，ag-ee0c29）；
        best-effort——失败返回 None 维持占位重试，绝不抛。"""
        try:
            return self.api.get_issue(self.project, int(iid))
        except Exception as exc:
            self._journal(f"requeue: issue#{iid} context fetch failed: {exc!r}")
            return None
