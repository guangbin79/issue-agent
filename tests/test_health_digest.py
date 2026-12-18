# ruff: noqa: E402 -- imports are ordered around the stdlib-http preload shim below
"""health_digest.py tests: fake instances under tmp roots, injected seams.

Seams (per 任务页 ag-723860 contract): service-state probe, journal reader,
agora probe — tests never touch real systemctl/journalctl/agorad. The
default agora probe (4.0.0 移植第二单) rides AgoraClient end to end — the
credential chain itself is covered by tests/test_agora_client.py, so here
the client class is faked to pin the probe's row mapping: doctor liveness,
board row projection, not_found → missing, failures → ok:False.

Run: python3 -m pytest tests/test_health_digest.py -q
"""

import io
import json
import os
import sys

# Same stdlib-http preload shim as tests/test_agora_client.py: the sibling
# http.py shadows the stdlib ``http`` package whenever this repo is first on
# sys.path. Preload the real stdlib http with the shadowing entries
# temporarily removed.
_SHADOW_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_poisoned = sys.modules.get("http")
if _poisoned is not None and os.path.abspath(
        getattr(_poisoned, "__file__", "")) == os.path.join(_SHADOW_DIR, "http.py"):
    del sys.modules["http"]  # someone already imported the sibling as 'http'
_saved = [p for p in sys.path if os.path.abspath(p or os.curdir) == _SHADOW_DIR]
for _p in _saved:
    sys.path.remove(_p)
import http.server  # noqa: F401 -- preload stdlib http; used indirectly
for _p in _saved:
    sys.path.insert(0, _p)

import subprocess

import health_digest

ROOT_TOKEN = "root-token-secret-1"


# --- fixtures -----------------------------------------------------------------

def make_instance(root, name, mode="legacy", agora_home="", issues=None):
    """Write ~/.config/<name>/config.json (+ optional state ledger) under root.

    issues 值为 (status, agora_task_id) 或 (status, agora_task_id,
    delivery_commit)——第三元素在案即「修复已就绪等 PR 合并」信号。
    """
    cfg_dir = root / ".config" / name
    cfg_dir.mkdir(parents=True)
    (cfg_dir / "config.json").write_text(json.dumps(
        {"execution_mode": mode, "agora_home": agora_home}), encoding="utf-8")
    if issues is not None:
        state_dir = root / ".local" / "state" / name
        state_dir.mkdir(parents=True)
        entries = {}
        for iid, spec in issues.items():
            st, tid, *rest = spec
            entry = {"status": st, "agora_task_id": tid}
            if rest and rest[0]:
                entry["delivery_commit"] = rest[0]
            entries[iid] = entry
        (state_dir / "state.json").write_text(
            json.dumps({"issues": entries}), encoding="utf-8")


def action_list(text):
    """行动清单节（标签行区）：「行动清单:」起到首个空行（含计数尾行）。"""
    return text.split("行动清单:", 1)[1].strip().split("\n\n", 1)[0]


def run_digest(root, repos=(), **kw):
    out = io.StringIO()
    rc = health_digest.run(out=out, config_root=root / ".config",
                           state_root=root / ".local" / "state", repos=repos, **kw)
    return rc, out.getvalue()


def ok_probe(tasks):
    return lambda home, svc, tids: {"ok": True, "tasks": tasks}


def dead_probe(home, svc, tids):
    return {"ok": False, "error": "service discovery failed: OSError"}


# --- 全绿路径 ------------------------------------------------------------------

def test_all_green_legacy_rc0(tmp_path):
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("active", None), "8": ("done", None)})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "ok: nothing to report")
    assert rc == 0
    assert text.splitlines()[0] == "结论：无需处理"   # 邮件首行＝执行摘要
    assert "全部正常" in text
    assert "demo-issue-agent" in text
    assert "legacy 模式" in text


def test_all_green_agora_mode_rc0(tmp_path):
    now = 1_000_000.0
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"7": ("active", "ag-1"), "8": ("done", "ag-2")})
    tasks = {
        "ag-1": {"state": "done", "created": now - 7200,
                 "awaiting_external": True, "title": "t7", "error": ""},
        "ag-2": {"state": "merged", "created": now - 9999,
                 "awaiting_external": False, "title": "t8", "error": ""},
    }
    rc, text = run_digest(tmp_path, now=now, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=ok_probe(tasks))
    assert rc == 0
    assert text.splitlines()[0] == "结论：无需处理"
    assert "agora 模式" in text
    assert "在飞任务 1" in text          # done 待并＝非终态；merged 不计
    assert "2.0 小时" in text            # 最老 awaiting_external 年龄
    assert "全部正常" in text


def test_agora_probe_maps_client_rows_missing_and_failure(monkeypatch):
    """B4（4.0.0 移植第二单）：health_digest 用假客户端对账——probe 经
    AgoraClient（doctor 活性探针＋board 行投影），行按探测形状映射；
    not_found 映射 missing 行；行缺失/不可达归 ok:False 不逃异常；
    service_name/home/timeout 原样传给客户端（身份按服务名派生）。"""
    import agora_client

    made = []

    class FakeClient:
        def __init__(self, service_name, home, timeout_s=10):
            self.args = (service_name, home, timeout_s)
            made.append(self)

        def doctor(self):
            return {"health": "ok"}

        def board(self, tid):
            if tid == "ag-404":
                raise agora_client.AgoraRejected(
                    "/api/v4/task/get -> HTTP 404: not_found: no such task",
                    code="not_found")
            if tid == "ag-bad":
                return {"task": None}  # 协议外行
            return {"task": {"state": "blocked", "created": 123.5,
                             "title": "t1",
                             "delivery": {"status": "failed",
                                          "error": "push_failed"}}}

    monkeypatch.setattr(agora_client, "AgoraClient", FakeClient)
    result = health_digest._agora_probe("/ah", "demo-issue-agent",
                                        ["ag-1", "ag-404"], timeout_s=3.0)
    assert result["ok"] is True
    assert made[0].args == ("demo-issue-agent", "/ah", 3.0)
    assert result["tasks"]["ag-1"] == {
        "state": "blocked", "created": 123.5, "title": "t1",
        "error": "push_failed", "awaiting_external": False}
    assert result["tasks"]["ag-404"]["state"] == "missing"

    class DownClient(FakeClient):
        def doctor(self):
            raise agora_client.AgoraUnavailable("unreachable (fake)")

    monkeypatch.setattr(agora_client, "AgoraClient", DownClient)
    down = health_digest._agora_probe("/ah", "svc", [])
    assert down["ok"] is False
    assert "AgoraUnavailable" in down["error"]

    monkeypatch.setattr(agora_client, "AgoraClient", FakeClient)
    bad = health_digest._agora_probe("/ah", "svc", ["ag-bad"])
    assert bad["ok"] is False
    assert "AgoraProtocolError" in bad["error"]


def test_clarify_aging_listed_as_know(tmp_path):
    """P2-12：goal-gate 待澄清超 2 天进「知悉即可」清单（不抬 rc）；
    未超龄不列。"""
    from datetime import datetime, timezone
    now = 1_000_000.0
    old_iso = datetime.fromtimestamp(now - 3 * 86400,
                                     tz=timezone.utc).isoformat()
    fresh_iso = datetime.fromtimestamp(now - 3600,
                                       tz=timezone.utc).isoformat()
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"7": ("active", "ag-1"), "8": ("active", "ag-2")})
    state_file = tmp_path / ".local/state/demo-issue-agent/state.json"
    ledger = json.loads(state_file.read_text(encoding="utf-8"))
    ledger["issues"]["7"]["clarify_pending_at"] = old_iso
    ledger["issues"]["8"]["clarify_pending_at"] = fresh_iso
    state_file.write_text(json.dumps(ledger), encoding="utf-8")
    rc, text = run_digest(tmp_path, now=now,
                          service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=ok_probe({}))
    assert rc == 0  # 知悉级不抬退出码
    assert "待澄清超龄 issue #7" in text
    assert "3.0 天" in text
    assert "待澄清超龄 issue #8" not in text  # 未超龄不列


# --- 行动分级（ag-0f95bb：三类标签＋执行摘要） ----------------------------------

def test_service_dead_first_line_names_first_need(tmp_path):
    """真故障：首行结论点名需要处理数与首项，标签行附具体建议动作。"""
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "failed",
                          journal_reader=lambda svc: "")
    assert rc == 1
    assert text.splitlines()[0] == ("结论：1 项需要处理"
                                    "（首项：demo-issue-agent: 服务状态 failed）")
    assert "【需要处理】demo-issue-agent: 服务状态 failed" in text
    assert "restart" in text                          # 附建议动作
    assert "共需要处理 1、知悉 0、无需 0" in text      # 计数尾行
    assert "服务状态 failed" in text


def test_ledger_blocked_without_delivery_commit_needs_action(tmp_path):
    """blocked 无交付在案＝需人工处置的真故障：rc=1，issue 号点名。"""
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("blocked", None), "9": ("blocked", None),
                          "8": ("active", None)})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "")
    assert rc == 1
    action = action_list(text)
    assert "【需要处理】" in action
    assert "无交付在案" in action
    assert "#7" in action and "#9" in action          # issue 号清单
    assert "blocked 2" in text                        # 详情区原始计数仍在


def test_ledger_blocked_with_delivery_commit_acknowledge_only(tmp_path):
    """待人工合并＝正常业务态：blocked＋delivery_commit 在案→知悉即可、
    不计 rc（有意变更 ag-0f95bb：等人工合并不是故障，原语义 rc=1）。"""
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("blocked", None, "a" * 40),
                          "9": ("blocked", None, "b" * 40)})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "")
    assert rc == 0
    assert text.splitlines()[0] == "结论：无需处理"
    action = action_list(text)
    assert "【知悉即可】" in action
    assert "修复已就绪等 PR" in action                 # 一句话含义
    assert "#7" in action and "#9" in action          # issue 号清单
    assert "共需要处理 0、知悉 1、无需 0" in text


def test_journal_echo_is_no_action_rc0(tmp_path):
    """历史余音：journal 关键词计数而账本/agora 面无现行问题→无需处理，
    说明自愈时点（有意变更 ag-0f95bb：原语义关键词直接 rc=1）。"""
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("active", None)})
    journal = ("CRITICAL: boom\nnormal line\n"
               "Traceback (most recent call last):\n"
               "issue 7 blocked\nstill blocked\n"
               "agora_monitor: mail for unknown task ag-9 dropped\n")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: journal)
    assert rc == 0
    assert text.splitlines()[0] == "结论：无需处理"
    action = action_list(text)
    assert "【无需处理】" in action
    assert "历史余音" in action
    assert "明晨" in action                            # 自愈时点
    assert "CRITICAL 1" in text and "dropped 1" in text  # 详情区原始计数
    assert "全部正常" not in text                      # 有清单项但零需要处理


def test_journal_echo_corroborates_current_problem_rc1(tmp_path):
    """账本/agora 面有现行问题时，journal 异常判「需要处理」（同源）。"""
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("blocked", None)})     # 无交付在案＝现行问题
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "issue 7 blocked\n")
    assert rc == 1
    action = action_list(text)
    assert action.count("【需要处理】") == 2            # blocked 本身＋journal 同源
    assert "【无需处理】" not in action
    assert "同源" in action


def test_weird_ledger_key_does_not_abort_instance(tmp_path):
    """账本键为数字异形（isdigit 真而 int() 抛 ValueError）不得中断该实例
    后续检查——agora 探测与分级照常（终闸 B 册 finding 修复锚）。"""
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"²": ("blocked", None)})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=ok_probe({}))
    assert rc == 1
    assert "巡检异常" not in text
    assert "#²" in text                        # 异形键照样点名
    assert "agora: 可达" in text               # 后续检查未被跳过


def test_mixed_grades_summary_counts(tmp_path):
    """混合场景：三类并存，结论行计数正确、只把需要处理计入 rc。"""
    make_instance(tmp_path, "alpha-issue-agent",
                  issues={"7": ("blocked", None),            # 无 dc→需要处理
                          "9": ("blocked", None, "c" * 40)})  # 有 dc→知悉
    make_instance(tmp_path, "beta-issue-agent",
                  issues={"5": ("active", None)})
    rc, text = run_digest(
        tmp_path,
        service_state=lambda svc: "failed" if svc.startswith("alpha") else "active",
        journal_reader=lambda svc: "issue 7 blocked\n" if svc.startswith("alpha") else "")
    assert rc == 1
    # 需要＝服务 failed＋blocked 无 dc＋journal 同源＝3；知悉＝待合并 1；无需 0
    assert text.splitlines()[0] == ("结论：3 项需要处理"
                                    "（首项：alpha-issue-agent: 服务状态 failed）")
    assert "共需要处理 3、知悉 1、无需 0" in text
    action = action_list(text)
    assert "beta-issue-agent" not in action           # 正常实例不进行动清单
    assert "beta-issue-agent" in text                 # 详情节照常输出


def test_pending_only_is_not_a_problem(tmp_path):
    """pending＝claim 后在办占位，巡检只计数不计问题（问题面只认 blocked）。"""
    make_instance(tmp_path, "demo-issue-agent",
                  issues={"7": ("pending", None)})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "")
    assert rc == 0
    assert "pending 1" in text
    assert "全部正常" in text


def test_agora_blocked_bucketed_and_named(tmp_path):
    """在飞分桶（健康/排队/卡死）＋blocked 逐单点名（tid/标题/error/年龄）。
    4.0.0 移植：行查询面＝账本 tid 对账（v4 行无 client_key，无前缀过滤）。"""
    now = 1_000_000.0
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"7": ("active", "ag-1"), "8": ("active", "ag-2"),
                          "9": ("active", "ag-3")})
    tasks = {
        "ag-1": {"client_key": "demo-issue-agent:issue-7:note-1",
                 "state": "running", "created": now - 3600,
                 "awaiting_external": False, "title": "健康活任务",
                 "error": ""},
        "ag-2": {"client_key": "demo-issue-agent:issue-8:note-1",
                 "state": "done", "created": now - 7200,
                 "awaiting_external": True, "title": "待并任务",
                 "error": ""},
        "ag-3": {"client_key": "demo-issue-agent:issue-9:note-1",
                 "state": "blocked", "created": now - 10800,
                 "awaiting_external": False,
                 "title": "卡死任务标题" + "长" * 30,
                 "error": "delivery failed: non_ff"},
    }
    rc, text = run_digest(tmp_path, now=now, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=ok_probe(tasks))
    assert rc == 1
    assert "在飞任务 3" in text
    assert "健康 1" in text and "排队 1" in text and "卡死 1" in text
    assert "ag-3" in text                       # tid 点名
    assert "卡死任务标题" in text                # 标题点名
    assert "长" * 15 not in text                # 标题截断（≤20 字符）
    assert "non_ff" in text                     # delivery.error 点名
    assert "3.0 小时" in text                   # 年龄
    action = action_list(text)
    assert "【需要处理】" in action and "ag-3" in action and "non_ff" in action


def test_agora_unreachable_need_with_service_json_hint(tmp_path):
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"7": ("active", "ag-1")})
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=dead_probe)
    assert rc == 1
    action = action_list(text)
    assert "【需要处理】demo-issue-agent: agora 不可达" in action
    assert "/ah/.agora/service.json" in action   # 建议动作落到具体排查点


def test_agora_missing_task_live_dangling_need_terminal_silent(tmp_path):
    """plaza 查无（404→missing）：非终态在办回合计「悬空」问题；账本终态
    条目的悬空引用＝历史余音，只计数不进行动清单。"""
    now = 1_000_000.0
    make_instance(tmp_path, "demo-issue-agent", mode="agora", agora_home="/ah",
                  issues={"7": ("active", "ag-1"), "8": ("done", "ag-2"),
                          "9": ("blocked", "ag-3", "dc9")})
    tasks = {
        "ag-1": {"client_key": "", "state": "missing", "created": 0.0,
                 "awaiting_external": False, "title": "", "error": ""},
        "ag-2": {"client_key": "", "state": "missing", "created": 0.0,
                 "awaiting_external": False, "title": "", "error": ""},
        "ag-3": {"client_key": "", "state": "missing", "created": 0.0,
                 "awaiting_external": False, "title": "", "error": ""},
    }
    rc, text = run_digest(tmp_path, now=now, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", agora_probe=ok_probe(tasks))
    assert rc == 1                        # 唯一 need＝在办悬空；#9 blocked dc＝知悉
    assert "在飞任务 0" in text           # 悬空不入在飞分桶
    assert "悬空 3" in text and "非终态 1" in text
    action = action_list(text)
    assert "在 plaza 查无" in action
    assert "ag-2" not in action and "ag-3" not in action   # 终态悬空不点名


def test_systemd_calls_inject_user_bus_env(monkeypatch):
    """cron 面无 XDG_RUNTIME_DIR：systemctl 调用注入 /run/user/<uid>；
    真会话值不被覆写。"""
    seen = []

    class _Proc:
        returncode = 0
        stdout = "active\n"

    def fake_run(cmd, **kwargs):
        seen.append(kwargs.get("env"))
        return _Proc()

    monkeypatch.setattr(health_digest.subprocess, "run", fake_run)
    assert health_digest._systemd_state("demo") == "active"
    health_digest._systemd_restart("demo")
    injected = f"/run/user/{os.getuid()}"
    assert seen[0].get("XDG_RUNTIME_DIR") == injected
    assert seen[1].get("XDG_RUNTIME_DIR") == injected
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/custom")
    seen.clear()
    health_digest._systemd_state("demo")
    assert seen[0]["XDG_RUNTIME_DIR"] == "/custom"


# --- 汇总与鲁棒性 ---------------------------------------------------------------

def test_multi_instance_partial_failure_keeps_other_sections(tmp_path):
    make_instance(tmp_path, "bad-issue-agent")
    make_instance(tmp_path, "good-issue-agent")
    rc, text = run_digest(
        tmp_path, service_state=lambda svc: "inactive" if svc.startswith("bad") else "active",
        journal_reader=lambda svc: "")
    assert rc == 1
    assert "bad-issue-agent" in text and "good-issue-agent" in text
    # 只有失败实例进行动清单；正常实例的详情节照常输出
    action = action_list(text)
    assert "bad-issue-agent" in action
    assert "good-issue-agent" not in action


def test_no_instances_rc1(tmp_path):
    (tmp_path / ".config").mkdir()
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "")
    assert rc == 1
    assert "未发现" in text
    assert text.splitlines()[0].startswith("结论：1 项需要处理")


def test_config_unreadable_is_problem(tmp_path):
    """glob 命中却读不出的 config＝真实问题，不得静默降级 legacy。"""
    cfg_dir = tmp_path / ".config" / "demo-issue-agent"
    cfg_dir.mkdir(parents=True)
    (cfg_dir / "config.json").write_text("{ not json", encoding="utf-8")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "")
    assert rc == 1
    assert "config.json 不可读" in text
    assert "服务状态: active" in text      # 其余检查照常执行


# --- 本地消费仓滞后 -------------------------------------------------------------

def _git(*args, cwd=None):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com",
                    *args], cwd=cwd, check=True, capture_output=True, text=True)


def make_git_pair(tmp):
    """bare origin＋已推 main 的 seed 工作仓；返回 (origin, seed)。"""
    origin = tmp / "origin.git"
    _git("init", "--bare", "-b", "main", str(origin))
    seed = tmp / "seed"
    _git("clone", str(origin), str(seed))
    _git("checkout", "-B", "main", cwd=seed)
    (seed / "f.txt").write_text("1\n", encoding="utf-8")
    _git("add", "f.txt", cwd=seed)
    _git("commit", "-m", "c1", cwd=seed)
    _git("push", "-q", "origin", "main", cwd=seed)
    return origin, seed


def clone_consumer(tmp, name="consumer"):
    clone = tmp / name
    _git("clone", str(tmp / "origin.git"), str(clone))
    return clone


def test_local_consumer_repo_list_pinned():
    """固定清单常量＝部署事实（一处加仓）；路径 ~ 展开由实现负责。"""
    assert health_digest._LOCAL_CONSUMER_REPOS == (
        "~/.dotfiles",
        "~/issue-agent",
    )


def test_repo_behind_is_problem(tmp_path):
    origin, seed = make_git_pair(tmp_path)
    clone = clone_consumer(tmp_path)
    (seed / "f.txt").write_text("2\n", encoding="utf-8")
    _git("commit", "-am", "c2", cwd=seed)
    _git("push", "-q", "origin", "main", cwd=seed)
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", repos=(str(clone),))
    assert rc == 1
    assert "本地落后 1 提交" in text
    action = action_list(text)
    assert str(clone) in action                   # 仓路径点名
    assert "【需要处理】" in action and "pull" in action  # 附同步建议


def test_repo_sync_is_green(tmp_path):
    make_git_pair(tmp_path)
    clone = clone_consumer(tmp_path)
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", repos=(str(clone),))
    assert rc == 0
    assert "同步" in text
    assert "全部正常" in text


def test_repo_dirty_noted_not_problem(tmp_path):
    make_git_pair(tmp_path)
    clone = clone_consumer(tmp_path)
    (clone / "f.txt").write_text("dirty\n", encoding="utf-8")
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", repos=(str(clone),))
    assert rc == 0
    assert "dirty" in text
    assert "全部正常" in text


def test_repo_fetch_failure_is_problem_and_not_fatal(tmp_path):
    """fetch 失败计问题，但不中断其余仓的检查。"""
    make_git_pair(tmp_path)
    bad = clone_consumer(tmp_path, "bad")
    _git("remote", "set-url", "origin", str(tmp_path / "gone"), cwd=bad)
    good = clone_consumer(tmp_path, "good")
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "",
                          repos=(str(bad), str(good)))
    assert rc == 1
    assert "fetch 失败（fatal" in text        # 带 stderr 原因，可直接定位
    assert "同步" in text                      # 其余仓照常出结论


def test_repo_weird_filename_does_not_crash(tmp_path):
    """quotepath=false＋非 UTF-8 文件名：decode 容错，不得整份巡检崩溃。"""
    make_git_pair(tmp_path)
    clone = clone_consumer(tmp_path)
    _git("config", "core.quotepath", "false", cwd=clone)
    (clone / os.fsdecode(b"bad\xe9.txt")).write_text("x", encoding="utf-8")
    make_instance(tmp_path, "demo-issue-agent")
    rc, text = run_digest(tmp_path, service_state=lambda svc: "active",
                          journal_reader=lambda svc: "", repos=(str(clone),))
    assert rc == 0
    assert "同步" in text


def test_default_probe_discovery_failure_no_leak(tmp_path):
    result = health_digest._agora_probe(str(tmp_path / "nowhere"),
                                        "demo-issue-agent", [])
    assert result["ok"] is False
    assert ROOT_TOKEN not in result["error"]
