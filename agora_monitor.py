"""agora 任务监视器（计划 Task 3 骨架＋Task 4 外部交付回路＋Task 5 终态
汇报/持续评论/重启恢复）——单后台线程轮询本实例登记的活动任务（设计
§9.2/§6.2/§7.4/§9.3-§9.5）。

Task 4：poll 按 board(task) 的 state/delivery 驱动外部交付状态机——done＋
awaiting_external → push_verified_commit 精确推送 → task_deliver；non_ff →
fetch 实际远端 tip，先过变基轮护栏（ag-6da714，legacy 协议 §4 移植）：
旧链零丢失且本地分支即在案 handoff → force-with-lease 重写落地
（align-rewrite，journal 一行），否则携 base 轮转 handoff（同一任务循环，
不做本地 rebase）；blocked/failed → 按实况记 push_failed/blocked
pre-delivery 不自动重派不弹回 worker（ag-8d6a70：未进交付段的 blocked
从未推送，不误报 push_failed(None)）。

Task 5：
- 汇报管线：message_pull（F160 二段⑦；4.0.0＝message.list 键集水位面，
  重启全量重放——监视器以持久 sequence 高水位对重放幂等）整批先原子
  落盘 state_path+".agora-mail.json" 再按 tid 分发处理（服务端「拉取即
  送达无 ack」——读后崩溃重放未处理批次，处理完成才标记）；单飞＋
  节流＋AgoraUnavailable 容忍（见 _drain_mail）；worker note 持久化为
  报告（state_path+".agora-reports.json"）并按频率上限镜像 issue 进度
  评论，delivered/closed 后回评 Gitea（原样保留报告末行「坑位：」行），
  缺报告只发事实型降级评论；worker question 呈面（F160 二段⑦：issue
  评论＋账本 agora_question 字段，不自动作答——人工回评经 relay 直达
  worker）；worker answer 回评 issue 线程。
- board 任务态落账（agora_status 首写方＝本模块；以 board 为准，不以
  worker 自述为准）；cancelled 只报取消事实不归因质量失败，blocked+
  delivery.failed 回评具体 push_failed。
- 心跳：agora 回合心跳显示 board state/delivery.status（legacy 心跳在
  orchestrator runner 面不变）。
- 重启恢复：start() 从账本恢复全部未终态 agora_task_id（幂等 register，
  终态以账本 agora_status 头段为准，未同步按未终态恢复——poll 首轮以
  board 对账收口）。
- 运行时对账补登记（ag-03f9f3，2026-11-20 #294/ag-dfd3e2）：poll 每轮
  从账本重导登记缺失的活动任务——名额释放后经 issue 评论外部重派复活
  的任务此前无再登记通道（登记只有派发回合与启动恢复两个时点），交付
  停摆至人工改 state.json；补登记零网络（不调 board），真相对账交给
  本轮既有 board 周期。

ag-52d0d3（2026-11-23）：verify 机械失败自愈——agorad 判
verify_infra_failed/verify_dead 后任务驻留 done＋kind=result mail 通知
派发方，此前无消费分支（ag-aa8798 rc=137 死锁 13 小时，人工 root
reverify 才解锁）；现消费该类 mail（文案特征锚定 gate.py 下发文案），
board 核对 done 驻留（完成流程不在飞——正源 workflow 运行记录，读不
到退回重验兜底；非 awaiting_external）后登记 ≥5 分钟延迟复查（持久
sidecar），下轮 sweep 复查仍驻留则以 dispatcher 凭据 reverify 重排
——每任务上限 2 次（计数重启不丢），超限走 issue 报警评论。

ag-bc079b（2026-12-02）：注册残留对账清扫——poll 每轮收尾按 board 真态
复核全部在案 tid：已终态（_TERMINAL_STATES）走既有终态收口、已被服务端
清理（board 404；其余 4xx 是鉴权/限流病不得误判，逐事件路径对其只
journal）直接释放，均走
release 槽位回收语义。堵两类虚占：issue 被外部关单绕过 daemon、冻结窗
错过终态事件后残账补登记复活循环（107 实测 4.5 小时不认领，重启才解）。
done 不扫（非 _TERMINAL_STATES：done＋awaiting_external 是交付窗，提前
释放会弃置待推 handoff）——交付窗与 done 驻留仍归逐事件路径与 reverify
自愈（ag-52d0d3）管。

活动名额（max_active，接线 config.max_parallel）为原子 check-and-reserve
（F3）；_run_turn 返回不释放——释放权只在本状态机（终态）与回合失败出口。
agora 任务自身的 origin push 只经 push_verified_commit（精确 SHA、绝不动
默认支）；唯一 force 例外＝变基轮护栏判定零丢失后的 force-with-lease
落地（daemon 侧双条件：本地分支即在案 handoff＋range-diff 零丢失，
worker 永无 force 权）；force 落地被确定性拒绝（受保护分支/pre-receive）
时按轮转预算路由：转 non_ff 轮转（≤3 有界）或 deliver(failed,
force_rejected) 终局，绝不无限重试（ag-cad1d6 High-1）；agora 不推
issue 仓远端——外部交付权威在 issue-agent。
"""

import json
import os
import re
import threading
import time
import uuid
from pathlib import Path

import gitop
import state
from agora_client import AgoraProtocolError, AgoraRejected, AgoraUnavailable

_HEX40_OK = re.compile(r"[0-9a-f]{40}")

# ag-da7410 B 已废（F160 二段⑦，2026-11-23）：question 不再自动作答，
# 答案续作契约行随答复回路一并退役——回答责任在人（issue 回评经 relay
# 直达 worker），见 _surface_worker_question。

# F160 二段⑦：worker note 镜像进度评论的频率上限（秒，复用心跳评论
# 通道）；模块常量调用时读，测试可 monkeypatch。窗内的 note 不镜像
# （报告库照常入库，终态回评不缺）。
_NOTE_MIRROR_MIN_S = 600
# 账本 agora_question 字段的 body 截断上限（与 task_nudge 服务面同档）。
_QUESTION_BODY_MAX_CHARS = 2000


def _comment_safe_body(body):
    """worker 不可信文本进 bot 评论的唯一通道（F160 二段⑦，C 册裁定）：
    换行中性化（" ⏎ " 连接——ag-791c36 R1-F4 同款纪律，防伪造「处置卡/
    已交付/批准」协议行）＋截断到 _QUESTION_BODY_MAX_CHARS（账本与评论
    同档）。报告库仍逐字存档（数据面不消毒）。"""
    return " ⏎ ".join(
        body[:_QUESTION_BODY_MAX_CHARS].splitlines())

# ag-791c36：死等升级缺省阈值——同文 note 连响轮数（连续 ≥N 条逐字
# 相同 worker note 触发处置卡）／awaiting_external 持续秒数；0＝关闸。
# 事故背景（ag-0f7d7f 死等 18h 放大器）：worker 逐字同文 note × Router
# 逐轮 nudge 互为放大器，无人识别死锁，需人裁决事项从未上 issue 面板。
DEFAULT_STUCK_NOTE_ROUNDS = 3
DEFAULT_STUCK_AWAIT_S = 7200

# ag-da7410 C：僵态阶梯缺省阈值（秒，configurable 经 config.
# agora_stall_timeout；0＝关闸）＋第一档 nudge 强指令文案（服务面
# /task_nudge 契约 ≤2000 字符）。
DEFAULT_STALL_TIMEOUT_S = 1800
STALL_NUDGE_TEXT = (
    "任务未终局：继续作业或 post(done/question)；若活已完成，快速核验后"
    "重报 done")
# 阶梯只作用于本 daemon 自建的 external/out_of_band 任务（4.0.0 行里
# deliverable 在 delivery 键下，缺键＝agora 服务面内部合并任务，不归本
# 监视器管）。
_STALL_DELIVERABLES = ("external_branch", "out_of_band")

# ag-da7410 D：重派下行上下文（面板「重试」与 C 档自动重派共用）——
# 账本 delivery_commit 在案＝前手工作已交付，新 worker 快速核验后重报
# done 即可，勿从头重新推导（ag-895c11 旧2 实证：重派 worker 无上下文
# 提示 7 小时考古）。
HANDOFF_CONTEXT_TEMPLATE = (
    "前手 handoff 已在案（{sha}），工作可能已完成：快速核验现状后重报"
    " done 即可，勿从头重新推导")


def _stall_load(state_path) -> dict:
    """阶梯 sidecar 读：{tid: {nudges, redispatched, exhausted, epoch,
    last_seen}}；坏/缺文件＝空表（重启重走未落盘的当档，nudge 幂等）。"""
    try:
        raw = json.loads(
            Path(str(state_path) + ".agora-stalls.json").read_text(
                encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return raw if isinstance(raw, dict) else {}


def _stall_save(state_path, row) -> None:
    state.write_json_atomic(str(state_path) + ".agora-stalls.json", row)


# ag-791c36：死等裁定 store（账本旁，仿 _sweep_path 形态）——
# {"tasks": {tid: 检测行}, "rulings": {rid: 裁定记录（id/任务/动作类型/
# 精确参数/时间）}}；裁定记录随发卡持久化，供后续批准执行任务消费。
def _stuck_store_load(state_path) -> dict:
    try:
        raw = json.loads(
            Path(str(state_path) + ".agora-rulings.json").read_text(
                encoding="utf-8"))
    except (OSError, ValueError):
        return {"tasks": {}, "rulings": {}}
    if not isinstance(raw, dict):
        return {"tasks": {}, "rulings": {}}
    # 容器级矫正（ag-72646a 评审环 B 册）：已存在但非 dict 的段＝坏档，
    # 按空表处理——消费面（ruling_get/mark_consumed）不得让 AttributeError
    # 逃逸（尤其在 root 落账后炸断消费确认闭环）
    if not isinstance(raw.get("tasks"), dict):
        raw["tasks"] = {}
    if not isinstance(raw.get("rulings"), dict):
        raw["rulings"] = {}
    return raw


def _stuck_store_save(state_path, store) -> None:
    state.write_json_atomic(str(state_path) + ".agora-rulings.json", store)


# ag-52d0d3：verify 机械失败自愈登记 store（{tid: {iid, count,
# recheck_at}}；recheck_at 在＝待延迟复查）——计数与登记持久，daemon
# 重启不丢；终态出账（不无界增长）。行级矫正（ag-72646a
# _stuck_store_load 同款纪律）：坏行不抛——非 dict 行丢弃，count 坏值
# 按预算尽口径（下次 mail 走人工报警面），recheck_at 非数值丢弃——
# 消费面不得让 TypeError/ValueError 逃逸（毒行饿死整轮 sweep，或把
# verify 机械失败 mail 当毒消息吞掉）。
def _reverify_load(state_path) -> dict:
    try:
        raw = json.loads(
            Path(str(state_path) + ".agora-reverify.json").read_text(
                encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    store = {}
    for tid, row in raw.items():
        if not isinstance(tid, str) or not isinstance(row, dict):
            continue
        try:
            count = int(row.get("count") or 0)
        except (TypeError, ValueError, OverflowError):
            # 终闸 B 册：json 1e999→float('inf')，int(inf) 抛
            # OverflowError——同属坏档面，按预算尽口径走人工报警面
            count = _MAX_AUTO_REVERIFY
        fresh = {"iid": row.get("iid"), "count": max(count, 0)}
        recheck = row.get("recheck_at")
        # bool 是 int 子类（True→立即到期）：排除；NaN 恒不 due＝无害滞留
        if isinstance(recheck, (int, float)) and not isinstance(recheck, bool):
            fresh["recheck_at"] = recheck
        store[tid] = fresh
    return store


def _reverify_save(state_path, store) -> None:
    state.write_json_atomic(str(state_path) + ".agora-reverify.json", store)


def _is_verify_infra_mail(body) -> bool:
    """verify 机械失败类 result mail 识别（文案特征单源，勿按 rc 猜）。"""
    return any(mark in body for mark in _VERIFY_INFRA_MARKS)

# board 主状态（task 行 state）：这三个对本监视器是终态（名额可释放）
_TERMINAL_STATES = ("merged", "closed", "cancelled")

# ag-bc079b 终闸 B-F1：AgoraRejected 覆盖全部 4xx——只有 404 才是「任务
# 已被服务端清理」的确定性事实（401/403/429＝鉴权/限流病，任务仍在面，
# 释放＝孤儿化活任务、交付丢失）；判别口径同 health_digest._agora_probe
# （message 形状＝"{path} -> HTTP {code}: …"，agora_client._call）。
_NOT_FOUND_RE = re.compile(r"-> HTTP 404(?:\D|$)")

# non_ff 轮转预算（服务端契约 task_deliver）：≤3 次总尝试，第 4 次起
# retry_exhausted 终局拒——attempt 已达 3 再收到确定性 force 拒绝时不再
# 轮转，直接 deliver(failed, force_rejected) 终局（ag-cad1d6 High-1）
_MAX_DELIVERY_ATTEMPTS = 3

# ag-52d0d3：verify 机械失败自愈面。agorad 判 verify_infra_failed
# （signal 类 rc，判例 ag-aa8798 rc=137）/verify_dead（rc 126/127）后任务
# 驻留 done 并以 kind=result mail 通知派发方——此前 monitor 只认终态迁移，
# 无消费分支，死锁至人工 root reverify（13 小时）。文案特征锚定 agorad
# core/gate.py _verify_infra/_verify_dead 下发文案（勿按 rc 猜）。
_VERIFY_INFRA_MARKS = ("verify 机械失败", "verify 命令自身死")
# 延迟复查窗（秒，≥5 分钟）：防与派发方/服务端兜底抢跑；窗内任务被
# 他方重排（in_gate）则复查不动作。模块常量调用时读，测试可拨快。
_REVERIFY_DELAY_S = 300
# 每任务自动重排上限：计数持久 sidecar（daemon 重启不丢）；超限走既有
# 报警面（issue 评论），不再 reverify。
_MAX_AUTO_REVERIFY = 2
_REVERIFY_EXHAUSTED_TEXT = (
    "⚠️ 任务 {tid} 卡住了：任务显示完成，但自动检查一直没成功"
    "（已自动重试 {n} 次）。"
    "\n下一步：需要维护者人工在后台重排或取消这个任务。")

# ag-03f9f3：账本补登记重试节流（秒）。休眠任务（blocked/交付失败释放
# 后无人处置）每轮补登记会制造 register→board→release 逐轮抖动（幻影
# slot-freed＋journal 噪声）；任务书明示补登记节拍「每轮或每 N 轮」由
# 实现择取——取 30min（僵态阶梯窗口量级），复活接管时延上界＝一窗。
_RECONCILE_RETRY_S = 1800


class _MailDeferred(RuntimeError):
    """瞬态投递失败（answer post 瞬断／sidecar 写 OSError）：本轮停止
    批次推进，消息留 pending 下一轮 poll 重放重试——确定性失败才按毒
    消息消费＋journal（终闸 B-2/B-3：瞬态≠毒，不吞 worker 汇报）。"""


class AgoraMonitor:
    """本实例活动 agora 任务的登记簿＋轮询线程＋外部交付状态机。"""

    def __init__(self, *, client, journal=None, max_active=1,
                 stall_timeout=DEFAULT_STALL_TIMEOUT_S,
                 stuck_note_rounds=DEFAULT_STUCK_NOTE_ROUNDS,
                 stuck_await_s=DEFAULT_STUCK_AWAIT_S,
                 mail_pull_min_interval=0):
        self._client = client
        self._journal = journal if journal is not None else (
            lambda message: None)
        self._max_active = max(1, int(max_active))
        # ag-da7410 C：僵态阶梯阈值（秒；0＝关闸）
        self._stall_timeout = max(0, int(stall_timeout))
        # ag-791c36：死等升级阈值（0＝关闸）
        self._stuck_note_rounds = max(0, int(stuck_note_rounds))
        self._stuck_await_s = max(0, int(stuck_await_s))
        # F160 二段⑦：收件拉取节流（秒；0＝每轮 drain 都拉——测试缺省），
        # daemon 生产接线给 30；单飞锁防并发 drain 重入（并发拉取交错处
        # 理会让先完成的高批先落水位、迟到的低批被误跳——单飞保序）
        self._mail_pull_min_s = max(0, int(mail_pull_min_interval))
        self._mail_pull_lock = threading.Lock()
        self._mail_pull_last = 0.0
        self._guard = threading.Lock()
        self._active = {}  # iid(int) -> tid(str|None)：一 issue 一活动任务
        self._stop = threading.Event()
        self._thread = None
        # 外部交付上下文（Task 4）：orchestrator 接线注入——daemon 构造面
        # 不变（T3 wiring 锁定），ledger_lock 与回合侧账本写共用一把。
        self._repo_path = None
        self._remote_url = ""
        self._ssl_verify = True
        self._state_path = None
        self._ledger_lock = None
        # 会话面（Task 5，orchestrator 经 attach_conversation 接线）：
        # post_note=issue 评论通道（终态汇报/worker 进度镜像/心跳共用）；
        # 心跳间隔取自 orchestrator.heartbeat_interval（0＝关）。
        self._post_note = None
        self._hb_interval = 0
        self._hb = {}  # iid -> {"start","last","status"}（_guard 保护）
        # F160 二段⑦：worker note 镜像进度评论的 per-issue 上次时间
        # （monotonic；_guard 保护——与 _hb 同面，重启清零＝首条必镜像）
        self._note_mirror_last = {}
        self._released = 0  # ag-6f53fa：release 归还计数（_guard 保护）
        self._on_release = None
        # ag-03f9f3：补登记重试节流（(iid, tid) -> 上次尝试 monotonic，
        # _guard 保护；重启清零——启动恢复本就全量登记一次）
        self._reconcile_retry = {}
        # 收件序列回归检测（评审环 R1-B1）：本进程成功拉取次数——首轮拉取
        # 含 ≤ 高水位旧行＝正常重启重放；非首轮再出现＝服务端序列空间重建
        self._mail_pull_count = 0
        # ag-1c7315（评审 R1）：处置路径（worker 线程）与轮询（poll 线程）
        # 首次出现跨线程并发面——reports sidecar 写者互斥＋per-issue 对账串行
        self._store_lock = threading.Lock()
        self._reconcile_locks = {}
        # ag-da7410 C：无账本接线（未 attach_delivery）时的阶梯内存态
        self._stall_mem = {}

    # ---- 登记簿 ----

    def attach_delivery(self, *, repo_path, remote_url, ssl_verify=True,
                        state_path, ledger_lock, branch_lock=None):
        """交付上下文接线（orchestrator __init__ 调用）：git 交付原语与
        issue 账本。ledger_lock 与回合侧共用——delivery_commit 落账与
        orchestrator/router 的账本写互斥。branch_lock（P2-10）＝
        orchestrator 的 per-branch 单写者锁工厂——拨正/交付推送等本地
        ref 写与 close-push/sweep 互斥；None＝不加锁（测试/单写者场景）。"""
        self._repo_path = repo_path
        self._remote_url = remote_url
        self._ssl_verify = ssl_verify
        self._state_path = state_path
        self._ledger_lock = ledger_lock
        self._branch_lock = branch_lock

    def attach_conversation(self, *, post_note, heartbeat_interval=0):
        """会话面接线（orchestrator __init__ 调用，daemon 构造面不变）：
        issue 评论通道（终态汇报/worker 进度镜像/worker 提问呈面/心跳
        共用）与心跳间隔。F160 二段⑦起 worker 提问不再自动作答——
        answer_question 回调与 Router 答复回路退役（呈面见
        _surface_worker_question），签名相应收窄。"""
        self._post_note = post_note
        self._hb_interval = max(0, int(heartbeat_interval))

    def attach_slot_callback(self, callback):
        """名额释放接线（ag-6f53fa，orchestrator __init__ 调用）：轮末交归还数。"""
        self._on_release = callback

    def active_task(self, iid):
        """持续对话门控（计划 Task 5，T4-B1 根修）：登记在案且未释放的
        tid。名额释放点＝终态/交付收口，故「在案」即「非终态」（含 done+
        awaiting_external 交付窗口）。"""
        with self._guard:
            return self._active.get(int(iid))

    def report_for(self, iid):
        """该 issue 最新持久化 worker 报告（重发汇报复用：零派工零推送）。"""
        store = self._reports_load()
        keyed = [(r.get("note_id") or 0, r) for r in
                 store.get("reports", {}).values()
                 if r.get("iid") == int(iid) and r.get("note")]
        if not keyed:
            return None
        return max(keyed, key=lambda item: item[0])[1]["note"]

    def reserve(self, iid) -> bool:
        """原子 check-and-reserve（F3）：容量内占位（tid=None 待 register
        转正），满员 False；同 iid 重入＝复用己占名额（中断恢复路径不走
        第二个槽）。修复 has_capacity check-then-act 下 max_parallel≥2
        并发回合双双突破 max_active 的竞态。"""
        with self._guard:
            key = int(iid)
            if key in self._active:
                return True
            if len(self._active) >= self._max_active:
                return False
            self._active[key] = None
            return True

    def register(self, iid, tid) -> None:
        """幂等登记：同 iid 重登记覆盖为最新 tid（回合链推进时旧任务
        已终态让位）；容量检查是派发方 create 前的职责，登记只反映事实。"""
        with self._guard:
            key = int(iid)
            self._active[key] = str(tid)
            now = time.monotonic()
            self._hb[key] = {"start": now, "last": now, "status": ""}

    def _register_if_absent(self, iid, tid) -> bool:
        """compare-and-register（ag-03f9f3 评审环 R1）：iid 已在案（含
        reserve 占位）时不写入。补登记与派发回合 reserve/register 跨线程
        并发——快照后迟到的账本旧 tid 不得覆写在飞新登记或复位心跳基线；
        判定与写入同临界区，无 check-then-act 窗口。"""
        with self._guard:
            key = int(iid)
            if key in self._active:
                return False
            self._active[key] = str(tid)
            now = time.monotonic()
            self._hb[key] = {"start": now, "last": now, "status": ""}
            return True

    def release(self, iid, tid=None) -> None:
        """compare-and-release（评审环 ocr #5）：任务终态或回合失败出口
        归还活动名额（幂等）。tid=None 时只清本 issue 的 reserve 占位
        （回合失败出口专用——登记已转正则不碰）；携 tid 时仅当登记仍属
        该任务才释放（快照轮询网络窗内回合链 register 已让位给更新任务
        时，旧任务的迟到 release 不得逐掉新登记）。"""
        with self._guard:
            key = int(iid)
            if key not in self._active:
                return
            current = self._active[key]
            if tid is None:
                if current is not None:
                    return  # 已转正登记不属占位释放权
            elif current != tid:
                return  # 登记已让位给更新任务
            del self._active[key]
            self._hb.pop(key, None)  # 心跳随名额 lifecycle 收口
            self._released += 1  # ag-6f53fa：轮末触发 slot-freed 补位

    def tasks(self) -> list:
        """[(iid, tid|None)] 快照（升序）；tid=None 是 reserve 占位（回合
        在途）。测试与 Task 5 恢复面共用。"""
        with self._guard:
            return sorted(self._active.items())

    def _iid_reconcile_lock(self, iid):
        """per-issue 处置↔对账串行锁（ag-1c7315 B-F2）：面板「重试」的
        register 与 poll 线程的 board 读→release 互斥——迟到的 blocked
        收口不得删掉重派后的同 tid 新登记（compare-and-release 只挡异
        tid）。可重入（ag-da7410 C）：_stall_ladder 在对账锁内自动重派
        要复用 redispatched() 的收位路径，同线程嵌套获取不得自锁。"""
        with self._guard:
            key = int(iid)
            lock = self._reconcile_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._reconcile_locks[key] = lock
            return lock

    # ---- 轮询与交付状态机 ----

    def poll_once(self):
        """一轮状态 reconciliation：先排干 mailbox（汇报管线），账本对账
        补登记缺失任务（ag-03f9f3，零网络），再逐登记任务对账 board，
        最后心跳。单任务异常只 journal，不拖垮同轮其他任务（线程跨异常
        存活）。"""
        try:
            self._drain_mail()
        except Exception as exc:  # 汇报面异常不阻断交付对账
            self._journal(f"agora-monitor: mail drain failed: {exc!r}")
        try:
            self._reconcile_ledger()  # 补登记先行：本轮 board 轮即接管对账
        except Exception as exc:  # 对账面异常不阻断交付轮
            self._journal(f"agora-monitor: ledger reconcile failed: {exc!r}")
        for iid, tid in self.tasks():
            if tid is None:  # reserve 占位（回合在途，tid 未定）
                continue
            try:
                self._reconcile_task(iid, tid)
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                # agora 不可达/协议错乱：保留现状，下一轮天然重试
                self._journal(f"agora-monitor: issue#{iid} task {tid} agora "
                              f"unreachable, retry next poll: {exc}")
            except gitop.GitopError as exc:
                # git 传输病：保留 awaiting_external 有界重试（poll 轮次
                # 天然退避），不 deliver 不释放
                self._journal(f"agora-monitor: issue#{iid} task {tid} git "
                              f"transport error, retry next poll: {exc}")
            except Exception as exc:  # 防单任务病拖垮整轮
                self._journal(f"agora-monitor: issue#{iid} task {tid} poll "
                              f"failed: {exc!r}")
        try:
            self._reverify_sweep()  # ag-52d0d3：verify 机械失败延迟复查
        except Exception as exc:
            self._journal(f"agora-monitor: reverify sweep failed: {exc!r}")
        try:
            self._reconcile_sweep()  # ag-bc079b：注册残留兜底对账清扫
        except Exception as exc:
            self._journal(f"agora-monitor: reconcile sweep failed: {exc!r}")
        self._heartbeat_tick()
        with self._guard:  # ag-6f53fa：轮末原子读清本轮释放数
            released = self._released
            self._released = 0
        if released and self._on_release is not None:
            try:
                self._on_release(released)
            except Exception as exc:  # 回调病不得拖垮监视线程
                self._journal(f"agora-monitor: on_release failed: {exc!r}")

    def _reconcile_ledger(self):
        """运行时对账补登记（ag-03f9f3，2026-11-20 #294/ag-dfd3e2）：
        poll 每轮从账本重导登记缺失的活动任务。名额释放（blocked/僵态
        收口）后经 issue 评论外部重派复活的任务，除派发回合 register 与
        启动 _recover_from_ledger 外无再登记通道——复活后无人轮询，交付
        停摆至人工干预。口径与 _recover_from_ledger 的终态判定一致
        （agora_status 头段终态即已收口）外加 issue 账本 status=="done"
        排除；零网络（不调 board，真相对账交给本轮既有 poll 周期）。
        两道护栏（评审环 R1）：僵态终档 exhausted 行排除——ladder 对其
        恒 no-op，重登记会把已释放名额永久占位（redispatched/终态清行
        后自动恢复补登记）；(iid, tid) 级重试节流——休眠任务不逐轮抖动
        （复活接管时延上界＝一个节流窗）。"""
        if self._state_path is None or self._ledger_lock is None:
            return
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
        # 每轮一读（ocr R2）：pass 内他线程新写的行只影响本轮登记项，
        # 其后续 _stall_state 读取自会刷新
        stalls = self._stall_row_load()
        now = time.monotonic()
        revived = []
        for key, entry in ledger["issues"].items():
            tid = entry.get("agora_task_id")
            if not tid or entry.get("status") == "done":
                continue
            status = entry.get("agora_status") or ""
            head = status.split("/", 1)[0]
            # /delivered＝交付已确认（含 done/delivered 恢复出口，ocr R2：
            # 头段 done 非终态但交付无待办，重登记只会逐窗抖动）；
            # done/awaiting_external＝事故终态，交付待办、必须可补登记
            if head in _TERMINAL_STATES or status.endswith("/delivered"):
                continue
            iid = int(key)
            with self._guard:
                last = self._reconcile_retry.get((iid, str(tid)))
            if last is not None and now - last < _RECONCILE_RETRY_S:
                continue  # 节流窗内不重试：休眠任务不逐轮抖动
            if stalls.get(tid, {}).get("exhausted"):
                continue  # 僵态终档已释放：重登记将永久占位（见 docstring）
            if not self._register_if_absent(iid, tid):
                continue
            with self._guard:
                self._reconcile_retry[(iid, str(tid))] = now
            revived.append(f"issue#{key}={tid}")
        if revived:
            self._journal("agora-monitor: ledger reconcile re-registered: "
                          + ", ".join(revived))

    def _reconcile_task(self, iid, tid):
        """ag-1c7315：整段对账持 per-issue 串行锁（见 _iid_reconcile_lock）
        ——board 读到 release 原子于处置路径。"""
        with self._iid_reconcile_lock(iid):
            self._reconcile_task_inner(iid, tid)

    def _reconcile_task_inner(self, iid, tid):
        task = self._board_task(tid)
        task_state = task.get("state")
        delivery = task.get("delivery") or {}
        status = self._status_text(task_state, delivery)
        self._sync_agora_status(iid, status)
        with self._guard:  # 心跳显示最新 board 态（Task 5）
            if iid in self._hb:
                self._hb[iid]["status"] = status
        # ag-791c36：awaiting_external 悬置检测（处置卡；裁定落盘先行）
        card = self._stuck_track_await(iid, tid, delivery)
        if card is not None:
            self._comment(iid, card)
        if task_state in _TERMINAL_STATES:
            self._journal(f"agora-monitor: issue#{iid} task {tid} "
                          f"{task_state}; slot released")
            self._finish_terminal(iid, tid, task_state, delivery)
            return
        if task_state == "blocked" or delivery.get("status") == "failed":
            # 交付失败终局（rebase_conflict/push_failed/retry_exhausted…，
            # 设计 §7.4/§8.2）：不自动重派、不弹回 worker，人工跟进（回评
            # 具体错误）。未进交付段就 blocked 的任务从未尝试过推送——按
            # 实况记 blocked pre-delivery，不误报 push_failed(None)（ag-8d6a70：
            # 2026-11-14 #178/#181 vacuous-done 三连拒文案）
            if delivery.get("status") == "failed":
                self._journal(
                    f"agora-monitor: issue#{iid} task {tid} push_failed "
                    f"({delivery.get('error')}); blocked, manual follow-up, "
                    "no auto-redispatch")
            else:
                self._journal(
                    f"agora-monitor: issue#{iid} task {tid} blocked "
                    "pre-delivery (no push attempted); manual follow-up, "
                    "no auto-redispatch")
            self._finish_blocked(iid, tid, delivery)
            return
        if task_state == "done":
            if delivery.get("status") == "awaiting_external":
                handoff = delivery.get("commit")
                if not isinstance(handoff, str) \
                        or not _HEX40_OK.fullmatch(handoff):
                    # 确定性协议违约（服务端 hex40 校验使 deliver 无法
                    # ack）——本地终局释放，不重派、不无限 journal 占名额
                    self._journal(
                        f"agora-monitor: issue#{iid} task {tid} malformed "
                        f"handoff commit {handoff!r}; terminal release")
                    self.release(iid, tid)
                    return
                self._deliver_handoff(iid, tid, handoff, delivery)
            elif delivery.get("status") == "delivered":
                # delivered ack 后收口读竞态/瞬断的恢复面（评审环 ocr #4）：
                # 本次 board 读即确认——补记 delivery_commit、回评汇报并释放
                commit = delivery.get("commit")
                if isinstance(commit, str) and _HEX40_OK.fullmatch(commit):
                    self._record_delivery_commit(iid, commit)
                self._report_comment(iid, tid, commit)
                self._stuck_row_prune(tid)  # R1-F2：成功收口清死等行
                self._reverify_row_prune(tid)  # ag-52d0d3 终闸 B：同款出账
                self.release(iid, tid)
        # 其余（pending/integrating 与未到 done 的运行态）：本轮无动作——
        # running 且零板面活动超阈值时走僵态阶梯（ag-da7410 C）
        if task_state == "running" \
                and (task.get("delivery") or {}).get("deliverable") \
                in _STALL_DELIVERABLES:
            self._stall_ladder(iid, tid, task)

    # ---- 注册残留对账清扫（ag-bc079b）----

    def _reconcile_sweep(self):
        """注册残留兜底对账（非替换逐事件路径）：poll 每轮收尾按 board
        真态复核全部在案 tid——issue 被外部关单绕过 daemon、冻结窗错过
        终态事件、任务已被服务端清理（board 404，逐事件路径对其只
        journal 永不释放；其余 4xx 是鉴权/限流病不得误判）时，_active
        条目无人释放，名额虚占至重启
        （107 实测 4.5 小时不认领）。已终态走既有 _finish_terminal、
        已清理直接释放，均经 release 的槽位回收语义（轮末 slot-freed
        补位照常）。跟随既有 poll 节奏，零新增循环；done 不扫（见模块
        头注释——交付窗协议语义）。"""
        for iid, tid in self.tasks():
            if tid is None:  # reserve 占位（回合在途，tid 未定）
                continue
            try:
                self._reconcile_sweep_task(iid, tid)
            except Exception as exc:  # 单任务病不拖垮整轮清扫
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"reconcile sweep failed: {exc!r}")

    def _reconcile_sweep_task(self, iid, tid):
        """单条目清扫：board 读在锁外（无状态 GET），释放/落账动作段持
        per-issue 对账串行锁并先 compare-at-act 复核登记归属（终闸
        B-F2：快照→动作之间面板「重试」可让位给新 tid——head 写是
        issue 级，release 的 compare 挡不住 head 覆写）。"""
        try:
            task = self._board_task(tid)
        except AgoraRejected as exc:
            if not _NOT_FOUND_RE.search(str(exc)):
                # 401/403/429 等非 404＝鉴权/限流病：任务仍在服务面，
                # 释放＝孤儿化活任务（终闸 B-F1）——留待下轮重试
                raise
            # 404＝任务已被服务端清理：确定性事实，登记释放；账本头段
            # 落 cancelled（最接近的终态语义）断补登记复活循环——服务面
            # 已无此任务，等不来任何状态迁移
            with self._iid_reconcile_lock(iid):
                if self.active_task(iid) != tid:
                    return  # compare-at-act：登记已让位，旧 tid 清扫作废
                self._sync_agora_status(iid, "cancelled")
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"gone from board; sweep release: {exc}")
                self.release(iid, tid)
            return
        except (AgoraUnavailable, AgoraProtocolError):
            return  # 瞬断：主循环已 journal，下一轮天然重试
        task_state = task.get("state")
        delivery = task.get("delivery") or {}
        if task_state in _TERMINAL_STATES:
            with self._iid_reconcile_lock(iid):
                if self.active_task(iid) != tid:
                    return  # compare-at-act：登记已让位，旧 tid 清扫作废
                # 头段终态化先行（同主循环口径）：残账若停在旧运行态，
                # _reconcile_ledger 会以补登记逐窗复活已清扫条目
                self._sync_agora_status(
                    iid, self._status_text(task_state, delivery))
                self._finish_terminal(iid, tid, task_state, delivery)

    # ---- 僵态升级阶梯（ag-da7410 C）----

    def inject_handoff_context(self, iid, tid):
        """ag-da7410 D：重派下行上下文注入（面板「重试」由 orchestrator
        委托、C 档自动重派内置调用）——账本 delivery_commit 在案才注入；
        best-effort：注入失败只 journal，绝不回滚已成功的重派。"""
        if self._ledger_lock is None or self._state_path is None:
            return
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
            commit = (ledger["issues"].get(str(int(iid))) or {}
                      ).get("delivery_commit")
        if not commit:
            return
        try:
            self._client.post(
                tid, "note", HANDOFF_CONTEXT_TEMPLATE.format(sha=commit[:12]))
        except (AgoraUnavailable, AgoraRejected, AgoraProtocolError) as exc:
            self._journal(f"agora-monitor: issue#{iid} task {tid} handoff "
                          f"context inject failed (redispatch stands): {exc}")
        else:
            self._journal(f"agora-monitor: issue#{iid} task {tid} handoff "
                          f"context injected ({commit[:12]}) to new worker")

    def _stall_row_load(self):
        if self._state_path is None:
            return dict(self._stall_mem)
        return _stall_load(self._state_path)

    def _stall_row_save(self, tid, st):
        if self._state_path is None:
            self._stall_mem[tid] = st
            return
        row = _stall_load(self._state_path)
        row[tid] = st
        try:
            _stall_save(self._state_path, row)
        except OSError as exc:
            # 落盘失败不阻断阶梯：内存态照常推进（重启重走当档，nudge 幂等）
            self._journal(f"agora-monitor: stall store write failed: {exc}")

    def _stall_row_prune(self, tid):
        """终态清行（ag-da7410 终闸 R1#2）：行随任务终局出账，sidecar 不
        无界增长；面板重试经 redispatched() 重武装，不依赖残行。"""
        if self._state_path is None:
            self._stall_mem.pop(tid, None)
            return
        row = _stall_load(self._state_path)
        if tid not in row:
            return
        del row[tid]
        try:
            _stall_save(self._state_path, row)
        except OSError as exc:
            self._journal(f"agora-monitor: stall store prune failed: {exc}")

    @staticmethod
    def _stall_fresh(seen):
        return {"nudges": 0, "redispatched": False, "exhausted": False,
                "epoch": 0.0, "last_seen": seen}

    def _stall_state(self, tid, seen):
        st = self._stall_row_load().get(tid)
        fresh = self._stall_fresh(seen)
        if st is None:
            return fresh
        if seen > st.get("last_seen", 0.0):
            # 板面活动前移＝worker 复活：阶梯整体复位（重派预算随新活动
            # 恢复——新活动证明旧循环已翻页）
            return fresh
        merged = dict(fresh)
        merged.update({k: st[k] for k in fresh if k in st})
        return merged

    def _stall_ladder(self, iid, tid, task):
        """running 且零板面活动（board 行 created/last_seen 口径）超阈值：
        第一档 task_nudge 强指令×2（间隔同阈值）→ 自动重派恰一次
        （journal 留痕）→ 重派后仍零活动 → blocked 面板提示＋释放名额。
        档位持久 sidecar：重启不重走已耗档位（重派恰一次跨重启成立）。"""
        if not self._stall_timeout:
            return
        now = time.time()
        seen = task.get("last_seen") or 0.0
        st = self._stall_state(tid, seen)
        idle = now - max(task.get("created") or 0.0, seen, st["epoch"])
        if idle < self._stall_timeout or st["exhausted"]:
            return
        if self._state_path is not None and _stuck_store_load(
                self._state_path)["tasks"].get(tid, {}).get("escalated"):
            # ag-791c36：死等升级在案（处置卡已在 issue 等人工）——停止
            # 对该卡点催办：整梯跳过（nudge/自动重派），人工处置后经面板
            # 「重试」（redispatched）复位死等行重新武装
            return
        if st["nudges"] < 2:
            try:
                result = self._client.task_nudge(tid, STALL_NUDGE_TEXT)
                if isinstance(result, dict) and result.get("nudged") is False:
                    # in-band 软拒（no_worker/注入失败，HTTP 200）：推进到
                    # 重派对 no_worker 恰是正解，但信号不得静默（终闸 B-F2）
                    self._journal(
                        f"agora-monitor: issue#{iid} task {tid} nudge not "
                        f"delivered ({result.get('reason')}); advancing tier")
            except AgoraRejected as exc:
                # 确定性拒绝（no_worker/注入失败）：重试同档无益，按档推进
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"stall nudge rejected, advancing tier: {exc}")
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"stall nudge unreachable, retry next poll: "
                              f"{exc}")
                return  # 瞬态不落档：下一轮重试本档
            st["nudges"] += 1
            st["epoch"] = now  # 档位间隔同阈值：idle 基准随档前移（终闸 R1#1）
            self._stall_row_save(tid, st)
            self._journal(f"agora-monitor: issue#{iid} task {tid} stalled "
                          f"(no board activity {int(idle)}s); stall nudge "
                          f"{st['nudges']}/2")
            return
        if not st["redispatched"]:
            try:
                self._client.dispatch(tid)
            except AgoraRejected as exc:
                # 服务侧不认为 stalled（如 env 仍在写＝worker 实际活着）：
                # 以服务口径为准，阶梯复位并退避一个窗口
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"stall redispatch rejected, ladder reset: "
                              f"{exc}")
                fresh = self._stall_fresh(seen)
                fresh["epoch"] = now
                self._stall_row_save(tid, fresh)
                return
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              f"stall redispatch unreachable, retry next "
                              f"poll: {exc}")
                return
            st["redispatched"] = True
            st["epoch"] = time.time()  # 重派后零活动计时从零起算
            self.redispatched(iid, tid)  # 登记簿/报告库/阶梯行新轮复位（先复位）
            self._stall_row_save(tid, st)  # 后落档：保住「重派恰一次」标记
            self.inject_handoff_context(iid, tid)  # ag-da7410 D
            self._journal(f"agora-monitor: issue#{iid} task {tid} stalled "
                          "through 2 nudges; auto-redispatched once")
            return
        # 重派后仍零活动：终档——面板提示＋释放名额（服务面任务不动）
        st["exhausted"] = True
        self._stall_row_save(tid, st)
        self._comment_once(
            iid, tid,
            f"⏸ 任务 {tid} 长时间没动静（自动催了 2 次、自动重跑 1 次都没"
            f"反应，超过 {self._stall_timeout // 60} 分钟），我先把它停了，"
            "腾出处理名额。"
            "\n下一步：在本 issue 下评论就能联系到执行任务的 AI；或在后台"
            "取消这个任务。",
            mark="blocked")
        self.release(iid, tid)
        self._journal(f"agora-monitor: issue#{iid} task {tid} stalled after "
                      "auto-redispatch; blocked on panel, slot released")

    # ---- 死等升级：处置卡＋裁定 store（ag-791c36）----

    def _stuck_card(self, tid, rid, fact) -> str:
        """处置卡文案（大白话定稿 ag-c683cd）：一句话结论＋卡点＋下一步＋
        折叠技术细节（任务 id＋裁定 id——「批准 <裁定id>」面板指令依赖
        该 id 在评论体中可引用；Router 下轮亦依赖卡体协议字段）。"""
        return (f"⚠️ 任务 {tid} 卡住了，需要你处理。\n"
                f"卡点：{fact}\n"
                "下一步：直接在本 issue 下评论说明情况（会送到执行任务的 "
                "AI），或由维护者在后台取消/介入这个任务。"
                "\n\n<details><summary>展开查看：技术细节（任务id／裁定id）"
                f"</summary>\n任务 {tid}｜裁定id {rid}\n</details>")

    def _stuck_on_note(self, iid, tid, body):
        """同文 note 死等检测：连续逐字相同 worker note 计数，达
        stuck_note_rounds 发处置卡（同卡点仅一张）。调用方持 _store_lock
        （与报告入库同一临界区）；落盘先行——裁定与去重键持久化成功才
        评论（崩溃窗宁可少一条评论也不重复刷屏）。返回卡文本或 None。"""
        if not self._stuck_note_rounds or self._state_path is None:
            return None
        store = _stuck_store_load(self._state_path)
        row = store["tasks"].setdefault(tid, {})
        if row.get("last_body") == body:
            row["rounds"] = int(row.get("rounds", 0)) + 1
        else:
            row["rounds"] = 1
            row["last_body"] = body
            row["escalated"] = False  # 卡点已变：恢复催办、允许新卡
        card = None
        key = "notes:" + body
        if row["rounds"] >= self._stuck_note_rounds \
                and row.get("note_card") != key:
            rid = uuid.uuid4().hex[:8]
            row["escalated"] = True
            row["note_card"] = key
            store["rulings"][rid] = {
                "task": tid, "iid": int(iid),
                "action": "stuck_escalation",
                "params": {"kind": "identical_notes",
                           "rounds": row["rounds"], "body": body},
                "time": time.time()}
            card = self._stuck_card(
                tid, rid,
                f"执行 AI 已连续 {row['rounds']} 轮发送完全相同的内容"
                f"（在等外部处理，自动催办已停止）。原文："
                + " ⏎ ".join(body.splitlines()))  # R1-F4：换行中性化，
            # 防 body 伪造卡内协议行（如假「卡点：」行）；
            # ruling store params.body 仍逐字存档（数据面不消毒）
        try:
            _stuck_store_save(self._state_path, store)
        except OSError as exc:
            # 未持久化不发卡（防重复刷屏）：状态不前移，下一轮重试
            self._journal(f"agora-monitor: stuck store write failed: {exc}")
            return None
        if card is not None:
            self._journal(f"agora-monitor: issue#{iid} task {tid} stuck on "
                          f"{row['rounds']} identical notes; escalation "
                          f"card posted")
        return card

    def _stuck_track_await(self, iid, tid, delivery):
        """awaiting_external 悬置检测：done 后交付窗持续超
        stuck_await_s 发处置卡（同卡点仅一张）；离开 awaiting 清计时
        ＋清卡去重键（状态变＝新卡点，重武装，评审环 R1-F3）。整段持
        _store_lock：裁定 store 全部写者（_stuck_on_note 调用方持锁、
        _stuck_row_prune、本方法）共用一把互斥锁——跨线程丢更新会
        复活 escalated 行或抹去去重键（评审环 R1-F1）；锁序恒
        reconcile→store，无反向路径。"""
        if self._state_path is None:
            return None
        with self._store_lock:
            store = _stuck_store_load(self._state_path)
            row = store["tasks"].setdefault(tid, {})
            if (delivery or {}).get("status") != "awaiting_external":
                if row.pop("await_since", None) is not None:
                    row.pop("await_card", None)  # R1-F3：状态变重武装
                    try:
                        _stuck_store_save(self._state_path, store)
                    except OSError as exc:
                        self._journal(f"agora-monitor: stuck store write "
                                      f"failed: {exc}")
                return None
            if not self._stuck_await_s:
                return None
            now = time.time()
            if not row.get("await_since"):
                row["await_since"] = now
                try:
                    _stuck_store_save(self._state_path, store)
                except OSError as exc:
                    self._journal(f"agora-monitor: stuck store write "
                                  f"failed: {exc}")
                return None
            elapsed = now - row["await_since"]
            if elapsed < self._stuck_await_s or row.get("await_card"):
                return None
            rid = uuid.uuid4().hex[:8]
            row["escalated"] = True
            row["await_card"] = True
            store["rulings"][rid] = {
                "task": tid, "iid": int(iid), "action": "stuck_escalation",
                "params": {"kind": "awaiting_external",
                           "await_s": int(elapsed),
                           "commit": (delivery or {}).get("commit")},
                "time": now}
            card = self._stuck_card(
                tid, rid,
                f"任务显示已完成，但交付确认一直没完成（已等 {int(elapsed)} "
                f"秒，超过 {self._stuck_await_s} 秒阈值），自动催办已停止。")
            try:
                _stuck_store_save(self._state_path, store)
            except OSError as exc:
                self._journal(f"agora-monitor: stuck store write "
                              f"failed: {exc}")
                return None
            self._journal(f"agora-monitor: issue#{iid} task {tid} stuck "
                          f"awaiting_external {int(elapsed)}s; escalation "
                          "card posted")
            return card

    # ---- 裁定 store 消费面（ag-72646a 评论批准执行器）----

    def ruling_get(self, rid):
        """裁定记录只读（copy）；未知/坏形返回 None。持 _store_lock：与
        本类全部 store 写者互斥（R1-F1 同款纪律）。"""
        if self._state_path is None:
            return None
        with self._store_lock:
            record = _stuck_store_load(self._state_path)["rulings"].get(rid)
            return dict(record) if isinstance(record, dict) else None

    def ruling_mark_consumed(self, rid):
        """裁定标记 consumed（落盘，跨重启）。返回 False＝未知 id 或写
        失败（调用方回评如实示警）。持 _store_lock。"""
        if self._state_path is None:
            return False
        with self._store_lock:
            store = _stuck_store_load(self._state_path)
            record = store["rulings"].get(rid)
            if not isinstance(record, dict):
                return False
            record["consumed"] = True
            record["consumed_at"] = time.time()
            try:
                _stuck_store_save(self._state_path, store)
            except OSError as exc:
                self._journal(f"agora-monitor: ruling consume write "
                              f"failed: {exc}")
                return False
            return True

    def _stuck_row_prune(self, tid):
        """终态/重派清死等检测行（裁定记录保留在 rulings——账本旁
        archive 供后续批准执行消费；sidecar tasks 段不随任务数无界
        增长，评审环 R1-F2）。持 _store_lock：与 poll 线程裁定 store
        写者互斥（R1-F1）。malformed-handoff 本地释放与 _ack failed
        出口有意不清行——该形态任务会被 _reconcile_ledger 重新补登记，
        残行去重键防补登记后重复发卡；单任务至多一行，有界。"""
        if self._state_path is None:
            return
        with self._store_lock:
            store = _stuck_store_load(self._state_path)
            if store["tasks"].pop(tid, None) is None:
                return
            try:
                _stuck_store_save(self._state_path, store)
            except OSError as exc:
                self._journal(f"agora-monitor: stuck store prune "
                              f"failed: {exc}")

    # ---- verify 机械失败自愈（ag-52d0d3）----

    def _verify_infra_stuck(self, tid, task) -> bool:
        """board 单任务核对：done 驻留 ∧ 完成流程不在飞 ∧ 非外部交付稳态
        （awaiting_external 驻留是设计内稳态，处置动词是 task_deliver）。
        在飞判定走正源（客户端读完成流程运行，验收门一跑十几分钟——4.0.0
        的行没有驻留键，恒假正源会把几乎每个在门任务误判驻留）；正源读
        不到时退回兜底：视作驻留照常重验，真在门则服务端回 state_conflict
        （AgoraRejected，消费登记——他方已处置口径）。"""
        if task.get("state") != "done":
            return False
        if (task.get("delivery") or {}).get("status") == "awaiting_external":
            return False
        try:
            return not self._client.completion_in_gate(tid)
        except (AgoraUnavailable, AgoraRejected, AgoraProtocolError) as exc:
            self._journal(f"agora-monitor: task {tid} completion workflow "
                          f"read failed, deferring to reverify backstop: "
                          f"{exc}")
            return True

    def _verify_requeue_register(self, iid, tid):
        """verify 机械失败 mail 消费主分支：预算内登记延迟复查（≥5 分钟，
        防与派发方/服务端兜底抢跑），复查交给下轮 sweep（禁内存 sleep）；
        预算尽则报警评论（按 mark 幂等，重放不刷屏）。落盘失败抛
        _MailDeferred 留 pending 重放（瞬态≠毒，自愈登记不丢）。"""
        if self._state_path is None:
            return
        store = _reverify_load(self._state_path)
        row = store.get(tid)
        if not isinstance(row, dict):
            row = {"iid": int(iid), "count": 0}
        if int(row.get("count") or 0) >= _MAX_AUTO_REVERIFY:
            self._journal(
                f"agora-monitor: issue#{iid} task {tid} verify 机械失败"
                f"驻留 done；auto-reverify budget exhausted "
                f"({row.get('count')}/{_MAX_AUTO_REVERIFY}), alarming")
            try:
                self._comment_once(
                    iid, tid,
                    _REVERIFY_EXHAUSTED_TEXT.format(
                        tid=tid, n=_MAX_AUTO_REVERIFY),
                    mark="reverify_exhausted")
            except OSError as exc:
                # 终闸 B 册：报警落盘瞬态≠毒消息（B-3 同款）——预算尽后
                # 无新 mail 重试，mark 写失败必须留 pending 重放防永久丢失
                raise _MailDeferred(
                    f"exhausted-alarm store failed for {tid}: {exc}") from exc
            return
        row["iid"] = int(iid)
        row["recheck_at"] = time.time() + _REVERIFY_DELAY_S
        store[tid] = row
        try:
            _reverify_save(self._state_path, store)
        except OSError as exc:
            raise _MailDeferred(
                f"reverify store write failed for {tid}: {exc}") from exc
        self._journal(
            f"agora-monitor: issue#{iid} task {tid} verify 机械失败驻留 "
            f"done; recheck scheduled in {_REVERIFY_DELAY_S}s "
            f"(count {row['count']}/{_MAX_AUTO_REVERIFY})")

    def _reverify_sweep(self):
        """延迟复查扫（每轮 poll 收尾）：到期登记重读 board，仍驻留则
        以 dispatcher 凭据（同 task_deliver 通道）reverify 重排——每任务
        上限 _MAX_AUTO_REVERIFY 次。任务已被他方处置（非驻留/in_gate）或
        reverify 确定性被拒 → 消费登记；瞬断 → 保留下一轮重试。"""
        if self._state_path is None:
            return
        store = _reverify_load(self._state_path)
        now = time.time()
        due = [(tid, row) for tid, row in store.items()
               if isinstance(row, dict) and row.get("recheck_at")
               and now >= row["recheck_at"]]
        for tid, row in due:
            try:
                task = self._board_task(tid)
            except AgoraRejected as exc:
                # 任务已不在服务面：毒登记，消费掉
                self._journal(f"agora-monitor: recheck for {tid} rejected "
                              f"(deterministic), dropped: {exc}")
                self._reverify_row_consume(store, tid)
                continue
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                self._journal(f"agora-monitor: recheck board read for {tid} "
                              f"transient, retry next sweep: {exc}")
                continue
            if not self._verify_infra_stuck(tid, task):
                # 他方已处置（在门/重排/交付推进）：登记消费，计数保留
                self._journal(f"agora-monitor: issue#{row.get('iid')} task "
                              f"{tid} moved on recheck; registration dropped")
                self._reverify_row_consume(store, tid)
                continue
            if int(row.get("count") or 0) >= _MAX_AUTO_REVERIFY:
                # ocr 复筛：到期行已超预算（坏档 count 映射尽口径／消费写
                # 失败残留 recheck_at）——不再 reverify，消费登记，下次
                # mail 走人工报警面（上限 2 契约不得突破）
                self._journal(f"agora-monitor: recheck for {tid} due but "
                              f"auto-reverify budget exhausted "
                              f"({row.get('count')}/{_MAX_AUTO_REVERIFY}), "
                              "dropped")
                self._reverify_row_consume(store, tid)
                continue
            try:
                self._client.reverify(tid)
            except AgoraRejected as exc:
                # 确定性拒绝（服务端判非 done 驻留等）：以服务口径为准，消费
                self._journal(f"agora-monitor: reverify for {tid} rejected "
                              f"(deterministic), dropped: {exc}")
                self._reverify_row_consume(store, tid)
                continue
            except (AgoraUnavailable, AgoraProtocolError) as exc:
                self._journal(f"agora-monitor: reverify for {tid} transient, "
                              f"retry next sweep: {exc}")
                continue
            row["count"] = int(row.get("count") or 0) + 1
            try:
                # 预算先行固化（评审环 R1#2）：服务端已受理重排，计数增量
                # 独立于消费写落盘——消费写失败不得回退已耗预算（上限可破）
                _reverify_save(self._state_path, store)
            except OSError as exc:
                self._journal(f"agora-monitor: reverify count write "
                              f"failed for {tid}: {exc}")
            self._reverify_row_consume(store, tid)  # 清 recheck_at、计数落盘
            self._journal(
                f"agora-monitor: issue#{row.get('iid')} task {tid} verify "
                f"机械失败驻留复查仍卡；reverify requeued "
                f"({row['count']}/{_MAX_AUTO_REVERIFY})")

    def _reverify_row_consume(self, store, tid):
        """消费一条复查登记（清 recheck_at、保留计数）；落盘失败只
        journal——盘上残登记下一轮 sweep 重读 board 自愈（仍驻留会再
        reverify，服务端幂等口径拒绝重复重排，不放大）。"""
        row = store.get(tid)
        if isinstance(row, dict):
            row.pop("recheck_at", None)
        try:
            _reverify_save(self._state_path, store)
        except OSError as exc:
            self._journal(f"agora-monitor: reverify store write "
                          f"failed: {exc}")

    def _reverify_row_prune(self, tid):
        """终态出账：行随任务终局/收口删除（sidecar 不无界增长）。"""
        if self._state_path is None:
            return
        store = _reverify_load(self._state_path)
        if tid not in store:
            return
        del store[tid]
        try:
            _reverify_save(self._state_path, store)
        except OSError as exc:
            self._journal(f"agora-monitor: reverify store prune "
                          f"failed: {exc}")

    # ---- 终态汇报（Task 5）----

    @staticmethod
    def _status_text(task_state, delivery) -> str:
        """board 行 -> 账本 agora_status：done 带交付态后缀（人在账本能
        区分交付窗口与已交付）；终态不带（cancelled 不混入交付叙事）。"""
        status = task_state if isinstance(task_state, str) else ""
        dstatus = delivery.get("status") if isinstance(delivery, dict) else None
        if dstatus and task_state not in _TERMINAL_STATES:
            status = f"{status}/{dstatus}"
        return status

    def _sync_agora_status(self, iid, status):
        """board 任务态落账（state.agora_status 首写方＝本模块）：以 board
        为准，不以 worker 自述为准；值未变零写。"""
        if self._ledger_lock is None or self._state_path is None \
                or not status:
            return
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None or entry.get("agora_status") == status:
                return
            entry["agora_status"] = status
            state.save_state(self._state_path, ledger)

    def _finish_terminal(self, iid, tid, task_state, delivery):
        """终态收口：merged/closed＝交付成功面（回评 worker 报告；缺报告
        走事实型降级），cancelled＝只报取消事实不归因质量失败（2026-11-13
        关单/取消语义）。终态评论经 finalized 标记只发一次。"""
        if task_state == "cancelled":
            self._comment_once(iid, tid,
                               f"🛑 任务 {tid} 已取消（后台操作，不代表改动"
                               "质量有问题）。这个 issue 接下来需要你自己"
                               "跟进。",
                               mark="cancelled")
        else:
            self._report_comment(iid, tid, delivery.get("commit"))
        self._stall_row_prune(tid)
        self._stuck_row_prune(tid)  # ag-791c36：死等行随终态出账
        self._reverify_row_prune(tid)  # ag-52d0d3：自愈计数随终态出账
        self.release(iid, tid)

    def _finish_blocked(self, iid, tid, delivery):
        """blocked 收口（delivery.failed＝push 类失败回评具体错误）＋处置
        提示行（ag-1c7315：面板上的人知道有「重试／取消任务」这双手）。"""
        if delivery.get("status") == "failed":
            text = (f"⚠️ 任务 {tid} 卡住了：改动推送失败。"
                    f"\n卡点：{delivery.get('error') or 'unknown'}"
                    "\n下一步：评论「重试」让我再试一次；或评论「取消任务」"
                    "结束这个任务。")
        else:
            text = (f"⚠️ 任务 {tid} 停下来了，需要你处理。"
                    "\n下一步：评论「重试」让我重新开始；或评论「取消任务」"
                    "结束这个任务。")
        self._comment_once(iid, tid, text, mark="blocked")
        self._stall_row_prune(tid)
        self._stuck_row_prune(tid)  # ag-791c36：死等行随 blocked 出账
        self._reverify_row_prune(tid)  # ag-52d0d3：自愈计数随 blocked 出账
        self.release(iid, tid)

    def redispatched(self, iid, tid):
        """面板「重试」指令的 monitor 收位（ag-1c7315）：重新登记（relay
        与交付轮询恢复）＋账本头段离开 blocked（关掉一个 poll 窗口内的
        二次「重试」重派竞态），并清该 tid 旧轮的终局评论标记与报告
        （重派是新一轮：再 blocked／终态照常回评，旧轮报告不得冒充新轮
        汇报）；清标与登记同入对账串行锁（评审 R2：迟到的 blocked/终态
        release 不得删掉本登记，等待锁的 poll 对账也不得读到旧轮残留）。
        note_id 保留为跨轮重放水位——旧轮 pending 邮件（mid≤水位）不得
        借重置冒充新轮报告，新轮 note 的 mid 单调更高照常入库。"""
        with self._iid_reconcile_lock(iid):
            self.register(iid, tid)
            self._sync_agora_status(iid, "dispatched")
            # ag-da7410 终闸 R1#2：阶梯行随轮次复位（epoch=now 起新钟）
            # ——面板「重试」拿到的新 worker 若再沉默，阶梯必须重新武装，
            # 否则 exhausted 残行让监控永久 no-op（名额泄漏跨重启）。
            stall = self._stall_fresh(0.0)
            stall["epoch"] = time.time()
            self._stall_row_save(tid, stall)
            self._stuck_row_prune(tid)  # ag-791c36：新一轮重武装死等检测
            if self._state_path is None:
                return
            with self._store_lock:  # B-F1：与 poll 线程报告入库互斥
                store = self._reports_load()
                entry = store.get("reports", {}).get(tid)
                if entry is not None:
                    entry["sent_marks"] = []
                    entry["finalized"] = False
                    entry["note"] = None  # note_id 保留＝跨轮重放水位
                    state.write_json_atomic(self._reports_path(), store)

    def announce_cancelled(self, iid, tid):
        """面板「取消任务」指令的事实回评（ag-1c7315）：mark=cancelled 与
        result-mail 收口回评同 mark 幂等——面板恰好一条取消事实，后到的
        邮件回评零动作；取消 API 已成功＝board 权威，账本同步终态。"""
        self._sync_agora_status(iid, "cancelled")
        self._comment_once(
            iid, tid,
            f"🛑 已按你面板上的「取消任务」操作取消任务 {tid}。这个 issue "
            "接下来需要你自己跟进。",
            mark="cancelled")

    def _report_comment(self, iid, tid, commit):
        """交付成功面回评：报告已先持久化（mail 处理时入库）；原样保留
        报告末行「坑位：」提示（下轮 Router 上下文依赖该行存在于 issue
        线程）。缺报告只发事实型降级评论＋journal warning——不虚构验证
        结论、不阻塞已确认交付（重发汇报可后续补发）。"""
        entry = self._reports_load().get("reports", {}).get(tid) or {}
        report = entry.get("note")
        hint = ""
        if isinstance(commit, str) and commit:
            hint = f"（提交 {commit[:12]}）"
        if report:
            # worker 报告原文逐字保留（含末行「坑位：」行，Router 下轮
            # 依赖）；折叠块只加包裹不改内容
            text = (f"✅ 任务完成，改动已推送{hint}。不用你再操作。"
                    "\n\n<details><summary>展开查看：执行 AI 的完整汇报"
                    f"（技术细节）</summary>\n\n{report}\n\n</details>")
        else:
            self._journal(f"agora-monitor: issue#{iid} task {tid} report "
                          "missing after delivery; posting factual note only")
            text = (f"✅ 任务完成，改动已推送{hint}。完整汇报没生成，"
                    "可回复「重发汇报」让我补一份。")
        self._comment_once(iid, tid, text)

    def _comment_once(self, iid, tid, text, mark="final"):
        """终态评论按 mark 只发一次：final＝交付/终局汇报，blocked＝求助，
        cancelled＝取消事实（ag-8d6a70：blocked 收口后再被 root 取消是
        不同事实，各评一次，单布尔 finalized 会把取消事实吞掉）。finalized
        先落盘再评论（崩溃窗宁可少一条评论也不重复刷屏；报告已持久化可查）。
        评论通道未接线＝零动作。ag-1c7315（B-F1）：store 段持写者互斥锁
        ——处置 worker 线程（announce_cancelled）与本 poll 线程路径并发。"""
        if self._state_path is None:
            return
        with self._store_lock:
            store = self._reports_load()
            entry = store.setdefault("reports", {}).setdefault(
                tid, {"iid": int(iid), "note": None, "note_id": -1,
                      "finalized": False, "sent_marks": []})
            sent = list(entry.get("sent_marks") or [])
            # 旧档案（布尔 finalized）迁移：True＝final 评论已发，其余 mark 照常
            if entry.get("finalized") and "final" not in sent:
                sent.append("final")
            if mark in sent:
                return
            entry["iid"] = int(iid)
            sent.append(mark)
            entry["sent_marks"] = sent
            entry["finalized"] = mark == "final" or bool(entry.get("finalized"))
            state.write_json_atomic(self._reports_path(), store)
        self._comment(iid, text)

    def _comment(self, iid, text):
        """best-effort issue 评论：瞬断/异常只 journal（交付事实不因评论
        通道病被阻塞；报告已持久化、可重发）。"""
        if self._post_note is None:
            return
        try:
            if not self._post_note(iid, text):
                self._journal(f"agora-monitor: issue#{iid} comment failed "
                              "transiently")
        except Exception as exc:
            self._journal(f"agora-monitor: issue#{iid} comment failed: "
                          f"{exc!r}")

    def _deliver_handoff(self, iid, tid, handoff, delivery):
        """*delivery*＝board 在案交付快照（force 拒绝时的轮转预算
        attempt 判定材料，ag-cad1d6）。"""
        if self._repo_path is None:
            self._journal("agora-monitor: delivery context not attached; "
                          "cannot push")
            return
        # 旧 commit 防线（评审环 ocr #3 裁定）：board handoff 是权威，推送
        # 只认它；账本 delivery_commit 跨回合不清理，若在此比对跳过会把
        # 回合2 起永久卡死（max_active=1 全监视器停摆）。落账侧防线＝
        # 写前 board 核对＋服务端 stale 403＋monitor 单线程串行落账。
        result = gitop.push_verified_commit(
            self._repo_path, iid, handoff, self._remote_url, self._ssl_verify)
        if result == "ok":
            self._ack(iid, tid, "delivered", handoff)
        elif result == "non_ff":
            # 远端已前进：取实际远端 tip，先过变基轮护栏（ag-6da714，
            # legacy 协议 §4 移植）——安全则 force-with-lease 重写落地；
            # 不安全/漂移才携 base 轮转 handoff（同一任务循环，等门体
            # 换基重验出新 handoff 再推，不做本地 rebase）
            base = gitop.fetch_fix_branch_tip(
                self._repo_path, iid, self._remote_url, self._ssl_verify)
            # 护栏前提拨正（ag-f63b80/ag-6d7ab4 判例）：本地 issue/<iid>-fix
            # 停在 handoff 的旧祖先位（外部 force-update 搁浅形态）时先
            # FF 上去——否则 _land_align_rewrite 首闸（local==handoff）
            # 在 external_branch 流程结构性不可达，护栏永远空转。只在此
            # （non_ff 路径）拨正：happy path 交付必须保持零裸 git 操作
            # （tests/test_orch.py 零接触锚例）；拨正失败只 journal 不
            # 阻断——护栏首闸不过自然落回轮转现状链。置于逃生门之前：
            # 搁浅形态下 FF 先把 handoff 保留在本地支上，逃生门 ack 的
            # delivery sha 恒可解析（ocr 轮2 #1，绝不落 gc-eligible 位）。
            try:
                branch = gitop.fix_branch(iid)
                # P2-10：本地 ref 写与 close-push/sweep 互斥（单写者锁）
                lock = self._branch_lock(iid) if self._branch_lock else None
                if lock:
                    lock.acquire()
                try:
                    local_tip = gitop.local_branch_tip(self._repo_path, branch)
                    if local_tip and local_tip != handoff and gitop.is_ancestor(
                            self._repo_path, local_tip, handoff):
                        gitop.point_branch(self._repo_path, branch, handoff)
                        self._journal(
                            f"agora-monitor: issue#{iid} fast-forwarded "
                            f"{branch} {local_tip[:12]}→{handoff[:12]} "
                            "(align-rewrite guard precondition)")
                finally:
                    if lock:
                        lock.release()
            except gitop.GitopError as exc:
                self._journal(
                    f"agora-monitor: issue#{iid} guard precondition "
                    f"fast-forward failed ({exc}); continuing anyway")
            # 内容等价逃生门（ag-f63b80/ag-6d7ab4 判例）：远端 tip 与
            # handoff 树逐字节一致（记账失败搁浅、门体重放出同内容异
            # 哈希）→ 交付事实成立，免重写/免轮转直接收口
            if gitop.trees_identical(self._repo_path, handoff, base):
                self._journal(
                    f"agora-monitor: issue#{iid} remote tip {base[:12]} "
                    f"tree identical to handoff {handoff[:12]}——"
                    "树等价免重写/免轮转，交付事实成立")
                self._ack(iid, tid, "delivered", handoff,
                          reason=f"remote tree identical to handoff "
                                 f"(base {base})")
                return
            try:
                landed = self._land_align_rewrite(iid, handoff, base)
            except gitop.ForcePushRejected as exc:
                # ag-cad1d6 High-1：确定性 force 拒绝（受保护分支禁
                # force/pre-receive/服务器拒绝改写）——重试同一改写永不
                # 可能成功，绝不按传输病无限重试占名额。内容未落地（被
                # 拒＝ref 未动）且护栏双条件已过（走到 force 的前提）→
                # 有轮转预算：转 non_ff（既有 ≤3 有界，轮转出的新
                # handoff 以 fast-forward 落地，无需 force）；预算尽：
                # deliver(failed, force_rejected) 终局。
                if (delivery or {}).get("attempt", 0) >= _MAX_DELIVERY_ATTEMPTS:
                    self._journal(
                        f"agora-monitor: issue#{iid} force landing rejected "
                        f"as deterministic ({exc}); rotation budget "
                        f"exhausted (attempt="
                        f"{(delivery or {}).get('attempt')}), reporting "
                        "failed(force_rejected)")
                    self._ack(iid, tid, "failed", handoff,
                              reason="force_rejected")
                else:
                    self._journal(
                        f"agora-monitor: issue#{iid} force landing rejected "
                        f"as deterministic ({exc}); rotating handoff "
                        "(bounded, next handoff lands as fast-forward)")
                    self._ack(iid, tid, "non_ff", handoff, base=base)
                return
            if landed:
                self._ack(iid, tid, "delivered", handoff)
            else:
                self._ack(iid, tid, "non_ff", handoff, base=base)
        else:  # failed：确定性失败，重试同 commit 永不可能成功——终局上报
            self._journal(f"agora-monitor: issue#{iid} deterministic push "
                          f"failure for {handoff[:12]}; reporting failed")
            self._ack(iid, tid, "failed", handoff, reason="push_failed")

    def _land_align_rewrite(self, iid, handoff, base):
        """变基轮护栏（ag-6da714，legacy 协议 §4 移植）：判定把远端旧链
        （base）重写到 handoff 是否零丢失——本地 issue/<iid>-fix 必须就是
        在案 handoff（force 只推已验证的精确 commit，不带分支漂移后的
        内容出门），且 rebase_safe_to_force 证明旧链提交在新链全有
        range-diff 对应。双条件全过 → 精确 sha refspec（handoff 本身，
        ag-852c8f：推送的即验证过的内容，探测→push 窗口对协议外写手
        免疫）＋force-with-lease 锚定 base 落地并记 align-rewrite 一行；
        任一不过 → False（维持 non_ff 轮转现状链，绝不 force）。落地走
        push_force_classified（ag-cad1d6）：确定性 force 拒绝抛
        ForcePushRejected 由调用方分类路由（轮转/终局），传输病/未命中
        形态向上抛——poll 层按传输病有界重试。"""
        branch = gitop.fix_branch(iid)
        if gitop.local_branch_tip(self._repo_path, branch) != handoff:
            self._journal(f"agora-monitor: issue#{iid} local {branch} "
                          "drifted off handoff; rotating, no force")
            return False
        ok, reason = gitop.rebase_safe_to_force(
            self._repo_path, branch, base, handoff)
        if not ok:
            self._journal(f"agora-monitor: issue#{iid} rewrite unsafe "
                          f"({reason}); rotating handoff, no force")
            return False
        # ag-852c8f（High-2）：精确 sha refspec——推 handoff 本身而非分支
        # 当前位置，探测→push 窗口内协议外写手移动共享分支无法改变出门
        # 内容（推送的即验证过的）；写手动远端则 lease（期望值＝探测时
        # 远端 tip base）失配，push 失败进分类路径，绝不产假 ack 成功
        gitop.push_force_classified(
            self._repo_path, self._remote_url,
            f"{handoff}:refs/heads/{branch}",
            self._ssl_verify, force_with_lease=f"{branch}:{base}")
        self._journal(f"agora-monitor: issue#{iid} align-rewrite landed "
                      f"via force-with-lease ({handoff[:12]} over "
                      f"{base[:12]})")
        return True

    def _ack(self, iid, tid, outcome, commit, base=None, reason=""):
        """task_deliver 三态确认；ack 被拒/超时先重读 board 对账（可能已
        收口或已换 handoff），不盲目重复交付。"""
        attempted = commit if outcome == "delivered" else None
        try:
            self._client.deliver(tid, outcome, commit, base=base,
                                 reason=reason)
        except AgoraRejected as exc:
            # 服务端 403 契约：stale/late 确认（在案 handoff 已换）或状态
            # 已不可确认——零状态改写，按最新 board 事实处置
            self._journal(f"agora-monitor: issue#{iid} deliver rejected "
                          f"({exc}); reconciling with board")
            self._reconcile_after_ack(iid, tid, attempted)
            return
        except (AgoraUnavailable, AgoraProtocolError) as exc:
            self._journal(f"agora-monitor: issue#{iid} deliver ack failed "
                          f"({exc}); reconciling with board")
            self._reconcile_after_ack(iid, tid, attempted)
            return
        if outcome == "delivered":
            self._confirm_delivered(iid, tid, commit)
        elif outcome == "failed":
            self.release(iid, tid)
        # non_ff：等门体重排重验出新 handoff（同一任务循环），名额保持占用

    def _confirm_delivered(self, iid, tid, commit):
        """delivered ack 成功后的收口核对：写账本前重读 board（旧 commit
        永不覆盖新交付），一致或已收口才落 delivery_commit、回评汇报并
        释放名额。"""
        task = self._board_task(tid)
        delivery = task.get("delivery") or {}
        if task.get("state") in _TERMINAL_STATES \
                or delivery.get("status") == "delivered":
            if delivery.get("commit") in (None, commit):
                self._record_delivery_commit(iid, commit)
            # ack 成功即服务端收口事实（board 权威，此处免再读一轮）；
            # board 快照若已给出终态则照抄（ocr R1 #4：merged 不得记成
            # closed），报告 commit 提示以 board 在案为准。
            board_state = task.get("state")
            status = f"{board_state}/delivered" \
                if board_state in _TERMINAL_STATES else "closed/delivered"
            self._sync_agora_status(iid, status)
            self._report_comment(iid, tid, delivery.get("commit") or commit)
            self._stuck_row_prune(tid)  # R1-F2：成功收口清死等行
            self._reverify_row_prune(tid)  # ag-52d0d3 终闸 B：同款出账
            self.release(iid, tid)
            return
        self._journal(f"agora-monitor: issue#{iid} board moved after "
                      f"delivered ack ({task.get('state')}/"
                      f"{delivery.get('status')}); delivery_commit not "
                      "recorded")

    def _reconcile_after_ack(self, iid, tid, attempted=None):
        """ack 被拒/超时后的对账：以重读的 board 为准处置，本轮绝不重复
        交付（未收口的 awaiting_external 留给下一轮 poll 天然重试）。"""
        task = self._board_task(tid)
        task_state = task.get("state")
        delivery = task.get("delivery") or {}
        self._sync_agora_status(iid, self._status_text(task_state, delivery))
        if task_state in _TERMINAL_STATES:
            if attempted and delivery.get("commit") in (None, attempted):
                self._record_delivery_commit(iid, attempted)
            self._finish_terminal(iid, tid, task_state, delivery)
            return
        if task_state == "blocked" or delivery.get("status") == "failed":
            # 同 _reconcile_task 的 blocked 分支口径：未进交付段按实况记
            # blocked pre-delivery，只有 delivery.failed 才是 push_failed
            if delivery.get("status") == "failed":
                self._journal(f"agora-monitor: issue#{iid} push_failed "
                              f"({delivery.get('error')}); blocked, manual "
                              "follow-up, no auto-redispatch")
            else:
                self._journal(f"agora-monitor: issue#{iid} task {tid} "
                              "blocked pre-delivery (no push attempted); "
                              "manual follow-up, no auto-redispatch")
            self._finish_blocked(iid, tid, delivery)
            return
        if delivery.get("status") == "delivered" and attempted \
                and delivery.get("commit") == attempted:
            self._record_delivery_commit(iid, attempted)
            # ocr R1 #3：board 确认交付必须回评报告——release 后无人再
            # 轮询，静默释放会让汇报丢到重启。
            self._report_comment(iid, tid, attempted)
            self._stuck_row_prune(tid)  # R1-F2：成功收口清死等行
            self.release(iid, tid)
            return
        # 仍 awaiting_external（同 commit＝未处理，异 commit＝已轮转）或
        # pending/integrating：下一轮 poll 重试
        self._journal(f"agora-monitor: issue#{iid} board shows "
                      f"{task_state}/{delivery.get('status')} after ack "
                      "failure; retry next poll")

    # ---- board / 账本 ----

    def _board_task(self, tid) -> dict:
        board = self._client.board(tid)
        task = board.get("task") if isinstance(board, dict) else None
        if not isinstance(task, dict):
            raise AgoraProtocolError(
                f"/board -> task row missing for {tid}")
        return task

    def _record_delivery_commit(self, iid, commit):
        """delivery_commit 落账（首个写方＝本模块；agora_status 归 Task 5）。
        调用方保证已按 board 核对过本次 commit。"""
        if self._ledger_lock is None or self._state_path is None:
            return
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
            entry = ledger["issues"].get(str(int(iid)))
            if entry is None:
                self._journal(f"agora-monitor: issue#{iid} missing from "
                              "ledger; delivery_commit not recorded")
                return
            if entry.get("delivery_commit") == commit:
                return
            entry["delivery_commit"] = commit
            state.save_state(self._state_path, ledger)

    # ---- mailbox 汇报管线（Task 5）----

    def _mail_path(self):
        return os.fspath(self._state_path) + ".agora-mail.json"

    def _reports_path(self):
        return os.fspath(self._state_path) + ".agora-reports.json"

    def _reports_load(self) -> dict:
        try:
            return json.loads(
                Path(self._reports_path()).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"reports": {}}

    def _drain_mail(self):
        """message_pull 汇报管线（F160 二段⑦：单飞＋节流，AgoraUnavailable
        容忍）：服务端「拉取即送达（无 ack）」——整批先原子落盘再按 tid
        分发处理；pending 逐条推进（处理完成才标记）；重启先重放未处理
        批次（读后崩溃不丢消息、不吞其他任务消息）。

        单飞：整段（重放＋拉取＋处理）持非阻塞锁，并发 drain 不合流
        直接跳过本轮——并发拉取两批交错处理时，先完成的高批先落水位，
        迟到的低批会被高水位误跳（丢消息），单飞保序。节流：距上次成
        功拉取不足 mail_pull_min_interval 秒时只重放本地 pending、不发
        网络请求（板面对账照常按 poll 轮跑，收件拉取独立降频）。拉取
        失败（不可达/被拒/协议错）journal 后下一轮天然重试，不推进节
        流钟。"""
        if self._state_path is None:
            return
        if not self._mail_pull_lock.acquire(blocking=False):
            self._journal("agora-monitor: mail drain skipped "
                          "(another drain in flight)")
            return
        try:
            replay = self._mail_pending()
            if replay:
                self._journal(f"agora-monitor: replaying {len(replay)} "
                              "unprocessed mail message(s)")
                self._process_batch(replay)
                if self._mail_pending():
                    # A 册 F2：重放有 deferred 残留——本轮不拉新批，防
                    # 新批落盘覆盖 deferred 尾巴丢消息（下轮重放先行，
                    # 排干后恢复拉取；节流钟不动）
                    return
            now = time.monotonic()
            if now - self._mail_pull_last < self._mail_pull_min_s:
                return  # 节流窗内：只重放本地，不拉新批
            try:
                batch = self._client.message_pull()
            except (AgoraUnavailable, AgoraRejected, AgoraProtocolError) \
                    as exc:
                self._journal(f"agora-monitor: message_pull failed, retry "
                              f"next poll: {exc}")
                return
            self._mail_pull_last = now
            self._mail_pull_count += 1
            if batch:
                high = self._mail_seq_load()
                if self._mail_pull_count > 1:
                    # 评审环 R1-B1 序列回归护栏：同进程客户端水位 ≥ 高水位，
                    # 非首轮拉取本不该再见到旧行——出现即服务端序列空间重建
                    # （plaza 重建/回滚）：旧空间行不会被新服务重投，水位归
                    # 零整批按新序列重处理，丢消息面收敛为可诊断。首轮拉取
                    # 含旧行＝正常重启重放，照常按高水位跳过。
                    seqs = [s for m in batch
                            if isinstance(m, dict)
                            and (s := self._mail_seq(m)) is not None]
                    if seqs and min(seqs) <= high:
                        self._journal(
                            f"agora-monitor: mail sequence regression (min "
                            f"{min(seqs)} <= watermark {high})——agora 存储"
                            "重建？水位归零，整批按新序列重处理")
                        high = 0
                try:
                    self._mail_store_write(batch, high)
                except OSError as exc:
                    # B 册裁定：拉取即送达无 ack——预落盘失败也不得整批
                    # 丢弃；就地处理，渐进推进面各自落盘能保多少保多少
                    # （消息面幂等门：note_id 新鲜度/sent_marks/mark 去重）。
                    self._journal(f"agora-monitor: mail batch persist "
                                  f"failed, processing in memory: {exc}")
                self._process_batch(batch)
        finally:
            self._mail_pull_lock.release()

    def _mail_pending(self) -> list:
        try:
            raw = json.loads(
                Path(self._mail_path()).read_text(encoding="utf-8"))
        except OSError:
            return []
        except ValueError:
            self._journal("agora-monitor: mail store unreadable; "
                          "replay batch dropped")
            return []
        pending = raw.get("pending") if isinstance(raw, dict) else None
        if not isinstance(pending, list):
            return []
        return [m for m in pending if isinstance(m, dict)]

    def _mail_seq_load(self) -> int:
        """已处理消息的 sequence 高水位（sidecar 持久，跨重启）。4.0.0 收
        件是 message.list 键集水位面——客户端水位进程内、重启归零全量重
        放；监视器以本高水位对重放幂等（已处理行直接跳过，worker 的提
        问/回答不重复发评论）。缺键/坏值＝0（旧档兼容）。"""
        try:
            raw = json.loads(
                Path(self._mail_path()).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return 0
        upto = raw.get("processed_upto") if isinstance(raw, dict) else None
        return upto if isinstance(upto, int) and not isinstance(upto, bool) \
            else 0

    def _mail_store_write(self, pending, processed_upto) -> None:
        state.write_json_atomic(self._mail_path(),
                                {"pending": list(pending),
                                 "processed_upto": int(processed_upto)})

    @staticmethod
    def _mail_seq(message):
        """行序：int sequence；数字串容忍（旧 sidecar 档案）；其余
        （None/非数字串）＝毒形行（丢弃口径：消费不重放，见
        _process_batch）。bool 是 int 子类，排除。"""
        seq = message.get("id")
        if isinstance(seq, bool):
            return None
        if isinstance(seq, int):
            return seq
        try:
            return int(str(seq))
        except (TypeError, ValueError):
            return None

    def _process_batch(self, messages):
        """逐条处理并逐条推进 pending 标记：瞬态失败（_MailDeferred）停
        止推进留待重放；确定性异常只 journal 不吞批次（毒消息不得无限
        重放，也不得拖垮同批其他任务的消息）。重启重放幂等（4.0.0 全量
        重放面）：sequence ≤ 持久高水位的已处理行直接跳过（worker 提问/
        回答不重复发评论）；无整数 sequence 的毒形行按丢弃口径消费
        （journal 一行，不重放——note 有 note_id 新鲜度、result 有看板
        权威，唯独裸行会在每轮重放里反复炸）。F160 二段⑦起 question
        呈面零 LLM 成本，无每轮答复预算（旧 B-4 上限随答复回路退役）。"""
        remaining = list(messages)
        high = self._mail_seq_load()
        for message in messages:
            if not isinstance(message, dict):
                # ocr R1 #5：非对象毒元素在此丢弃——except 处理器自身的
                # message.get 再抛会中断整批一轮
                self._journal(f"agora-monitor: non-object mail message "
                              f"dropped: {message!r}")
            else:
                seq = self._mail_seq(message)
                if seq is not None and seq <= high:
                    remaining = remaining[1:]
                    self._mail_store_write(remaining, high)
                    self._journal(f"agora-monitor: mail seq {seq} <= watermark "
                                  f"{high}; processed replay skipped")
                    continue  # 重启重放的已处理行：高水位幂等跳过并出 pending
                try:
                    self._process_message(message)
                except _MailDeferred as exc:
                    self._journal(f"agora-monitor: mail deferred, batch "
                                  f"replays next poll: {exc}")
                    return  # 不推进 remaining：本条＋后续都留 pending
                except Exception as exc:
                    self._journal(f"agora-monitor: mail message "
                                  f"{message.get('id')!r} processing failed: "
                                  f"{exc!r}")
                if seq is None:
                    # 毒形行丢弃口径：消费不重放（本条已出口，高水位不动）
                    self._journal(f"agora-monitor: mail message without "
                                  f"integer sequence dropped (poison): "
                                  f"{message.get('id')!r}")
                else:
                    high = seq  # 本条已收口（含确定性失败消费），水位前移
            remaining = remaining[1:]
            self._mail_store_write(remaining, high)

    def _process_message(self, message):
        tid = message.get("task")
        kind = message.get("kind")
        body = message.get("body")
        if not isinstance(tid, str) or not isinstance(kind, str) \
                or not isinstance(body, str):
            self._journal(f"agora-monitor: malformed mail message "
                          f"{message.get('id')!r} dropped")
            return
        iid = self._iid_for_task(tid)
        if iid is None:
            # ag-ee0c29 缺口 2（#182）：账本无属主（tid 已被新单覆盖的孤儿
            # 窗口）不得无声 dropped——warning 含 tid/kind，并按报告库历史
            # tid 给归属提示，供人工追认。
            self._journal(f"agora-monitor: warning: mail for unknown task "
                          f"{tid} (kind={kind}) dropped; "
                          f"{self._mail_owner_hint(tid)}")
            return
        if kind == "note":
            self._store_report_note(iid, tid, message.get("id"), body)
        elif kind == "question":
            self._surface_worker_question(iid, tid, body)
        elif kind == "answer":
            self._comment(iid, f"💬 执行 AI 的回复（任务 {tid}）：\n"
                                f"{_comment_safe_body(body)}\n"
                                "下一步：直接在本 issue 回评即可继续对话"
                                "（评论会送到执行 AI）。")
        elif kind == "result":
            self._handle_result_mail(iid, tid, body)
        else:
            # done/verify 等状态类消息：board 是唯一权威（不以
            # worker 自述为准），只留痕
            self._journal(f"agora-monitor: mail kind={kind} for {tid} "
                          "noted (board is authoritative)")

    def _iid_for_task(self, tid):
        """tid -> iid：先查登记簿（活动任务），再按账本登记过的
        agora_task_id 反查（名额已释放的终态收口窗口）。"""
        with self._guard:
            for iid, active in self._active.items():
                if active == tid:
                    return iid
        if self._ledger_lock is None or self._state_path is None:
            return None
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
            for key, entry in ledger["issues"].items():
                if entry.get("agora_task_id") == tid:
                    return int(key)
        return None

    def _mail_owner_hint(self, tid) -> str:
        """unknown-task 邮件归属提示（ag-ee0c29）：按报告库历史 tid 反查
        可能属主 iid——账本只留在录 tid，被新单覆盖后唯一线索是历史报告。"""
        record = self._reports_load().get("reports", {}).get(str(tid)) or {}
        iid = record.get("iid")
        if iid is not None:
            return f"possibly issue#{iid} (historical task); manual follow-up"
        return "no historical attribution; manual follow-up"

    def _store_report_note(self, iid, tid, mid, body):
        """worker note 持久化为报告候选（最新 note_id 胜；重放旧批次不
        回退）。终态回评与重发汇报共用此库。ag-1c7315（B-F1）：写段持
        写者互斥锁——与处置侧 redispatched 清标互斥。ag-791c36：入库后
        同临界区跑同文 note 死等检测（裁定落盘先行，评论出锁后发）。
        F160 二段⑦：新鲜 note 另镜像一条 issue 进度评论（复用 _comment
        通道，per-issue 频率上限 _NOTE_MIRROR_MIN_S——窗内不重复刷屏，
        报告库照常全文入库，终态回评不缺）。"""
        card = None
        mirror = None
        with self._store_lock:
            store = self._reports_load()
            reports = store.setdefault("reports", {})
            current = reports.get(tid) or {}
            current_id = current.get("note_id")
            if current_id is not None and mid is not None \
                    and int(mid) <= int(current_id):
                return  # 已有更新的报告（或同条重放）——镜像同免
            reports[tid] = {"iid": int(iid), "note": body,
                            "note_id": int(mid) if mid is not None else -1,
                            "finalized": bool(current.get("finalized")),
                            "sent_marks": list(current.get("sent_marks") or [])}
            try:
                state.write_json_atomic(self._reports_path(), store)
            except OSError as exc:
                # 终闸 B-3：落盘瞬态失败≠毒消息——留 pending 下一轮重放，
                # 不让报告永久丢失成降级评论
                raise _MailDeferred(f"reports store write failed: {exc}") from exc
            card = self._stuck_on_note(iid, tid, body)
            mirror = self._note_mirror_due(iid, tid, body)
        if card is not None:
            self._comment(iid, card)
        if mirror is not None:
            self._comment(iid, mirror)

    def _note_mirror_due(self, iid, tid, body):
        """worker note 进度评论镜像的频率门（F160 二段⑦）：per-issue 距
        上次镜像不足 _NOTE_MIRROR_MIN_S 秒返回 None（本条不镜像）；
        到期返回评论文本并前移计时（_guard 保护——与 _hb 同面；重启
        清零＝重启后首条必镜像）。body 换行中性化（ag-791c36 R1-F4 同款
        纪律）：worker 不可信文本不得在 bot 评论里伪造「处置卡/已交付」
        等协议行；超长按呈面同档截断。"""
        now = time.monotonic()
        with self._guard:
            last = self._note_mirror_last.get(int(iid), 0.0)
            if now - last < _NOTE_MIRROR_MIN_S:
                return None
            self._note_mirror_last[int(iid)] = now
        return (f"🔧 执行 AI 汇报进度（任务 {tid}，无需你操作）：\n"
                + _comment_safe_body(body))

    def _surface_worker_question(self, iid, tid, body):
        """F160 二段⑦：worker question 呈面——issue 评论＋账本记字段，
        不自动作答。回答责任在人：本 issue 回评经 relay 直达 worker
        （post(kind=question) 唤醒通道）；verify 改登记走派发面
        post(kind=verify) 提案——自动作答（Router 答复回路）与自动采纳
        （ag-fb9e5a verify 执行回路）一并退役：LLM 答复质量不可控，且
        plaza 面已有派发方登记通道。

        落账先行：账本写失败（OSError）抛 _MailDeferred 留 pending 重放
        （防评论重复刷屏）；评论 best-effort（_comment 病只 journal）。"""
        if self._ledger_lock is not None and self._state_path is not None:
            with self._ledger_lock:
                ledger = state.load_state(self._state_path, warn=self._journal)
                entry = ledger["issues"].get(str(int(iid)))
                if entry is not None:
                    entry["agora_question"] = {
                        "tid": tid,
                        "body": body[:_QUESTION_BODY_MAX_CHARS],
                        "time": time.time(),
                    }
                    try:
                        state.save_state(self._state_path, ledger)
                    except OSError as exc:
                        raise _MailDeferred(
                            f"question ledger write failed: {exc}") from exc
        self._comment(
            iid,
            f"❓ 执行 AI 有问题要问你（任务 {tid}）：\n\n"
            f"{_comment_safe_body(body)}\n\n"
            "下一步：在本 issue 回评即可答复（评论会送到执行 AI）。")

    def _handle_result_mail(self, iid, tid, body):
        """生命周期迁移回传（agorad notify_transition：终态与 blocked 实时
        kind=result 直投 dispatcher）。blocked/failed 释放名额后的迁移
        （如 root 取消 blocked 任务）轮询面已不可见——本邮件是唯一信号
        （ag-8d6a70：2026-11-14 三单取消后面板停在求助/失败旧评论）。board
        为权威：重读 board 确认终态才回评终局文案（不以邮件正文自述为准；
        _comment_once 按 mark 幂等，轮询路径已回评过则零动作）。ag-1c7315
        （评审 R2）：board 读→release 整段持 per-issue 对账串行锁——迟到的
        终态收口不得删掉「重试」刚重登记的同 tid 名额（B-F2 邮件面）。"""
        self._journal(f"agora-monitor: result mail for {tid}: {body}")
        with self._iid_reconcile_lock(iid):
            self._handle_result_mail_inner(iid, tid, body)

    def _handle_result_mail_inner(self, iid, tid, body):
        try:
            task = self._board_task(tid)
        except AgoraRejected as exc:
            # 确定性 4xx（任务已不在服务面）：毒邮件口径，消费不重放
            self._journal(f"agora-monitor: result mail reconcile rejected "
                          f"for {tid}, dropped (deterministic): {exc}")
            return
        except (AgoraUnavailable, AgoraProtocolError) as exc:
            # 瞬断≠毒：留 pending 下一轮重放（取消事实不因一次网络病丢失）
            raise _MailDeferred(f"result mail board reconcile transient "
                                f"for {tid}: {exc}") from exc
        task_state = task.get("state")
        delivery = task.get("delivery") or {}
        if task_state not in _TERMINAL_STATES:
            # ag-52d0d3：verify 机械失败类驻留 done——轮询面对该形态无
            # 消费分支（ag-aa8798 死锁判例），唯一自愈入口在此
            if _is_verify_infra_mail(body) \
                    and self._verify_infra_stuck(tid, task):
                self._verify_requeue_register(iid, tid)
            return  # 非 terminal（如 blocked 迁移本身）：轮询面已覆盖
        try:
            self._sync_agora_status(iid, self._status_text(task_state,
                                                           delivery))
            self._finish_terminal(iid, tid, task_state, delivery)
        except OSError as exc:
            # 终闸 B-3 同口径：落盘瞬态≠毒消息——留 pending 重放（按 mark
            # 幂等，重投不刷屏），取消事实不因一次磁盘病丢失
            raise _MailDeferred(f"result mail finalize store failed for "
                                f"{tid}: {exc}") from exc

    # ---- 心跳（Task 5：agora 回合报 board 态；legacy 心跳不变）----

    def _heartbeat_tick(self, now=None):
        """每个 poll 轮次收尾扫一次：间隔已到的活动任务发一条心跳评论
        （显示 board state/delivery.status）。零注册零网络。"""
        if not self._hb_interval or self._post_note is None:
            return
        now = time.monotonic() if now is None else now
        with self._guard:
            due = []
            for iid, hb in self._hb.items():
                if not hb["status"] or now - hb["last"] < self._hb_interval:
                    continue
                hb["last"] = now
                minutes = int((now - hb["start"]) // 60)
                due.append((iid, f"仍在进行：已运行 {minutes} 分钟，"
                                 f"agora 任务 {self._active.get(iid)} "
                                 f"状态 {hb['status']}"))
        for iid, text in due:
            self._comment(iid, text)

    # ---- 线程生命周期 ----

    def start(self) -> None:
        if self._thread is not None:
            return
        self._recover_from_ledger()
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._loop, name="issue-agent-agora-monitor", daemon=True)
        self._thread.start()

    def _recover_from_ledger(self):
        """daemon 启动恢复（计划 Task 5）：从账本恢复全部未终态
        agora_task_id（幂等 register，重复 register 覆盖无害）。终态判定
        以账本 agora_status 头段为准；从未同步过的按未终态恢复（安全
        方向——poll 首轮以 board 对账收口多余登记）。恢复本身零网络。"""
        if self._state_path is None or self._ledger_lock is None:
            return
        with self._ledger_lock:
            ledger = state.load_state(self._state_path, warn=self._journal)
        recovered = []
        for key, entry in ledger["issues"].items():
            tid = entry.get("agora_task_id")
            if not tid:
                continue
            head = (entry.get("agora_status") or "").split("/", 1)[0]
            if head in _TERMINAL_STATES:
                continue
            self.register(key, tid)
            recovered.append(f"issue#{key}={tid}")
        if recovered:
            self._journal("agora-monitor: recovered from ledger: "
                          + ", ".join(recovered))

    def stop(self) -> None:
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=5)

    def _loop(self):
        """按客户端轮询间隔空转 poll_once；线程永不死（异常只 journal）。"""
        while not self._stop.wait(self._client.poll_interval()):
            try:
                self.poll_once()
            except Exception as exc:  # 监视线程必须跨异常存活
                self._journal(f"agora-monitor: poll failed: {exc!r}")
