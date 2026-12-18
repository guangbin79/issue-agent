# ruff: noqa: E402 -- imports are ordered around the stdlib-http preload shim below
"""真实 agora e2e（4.0.0 栈）：起**真实 agorad v4 临时实例**测 issue-agent 全链。

夹具（agents-agora tests/v4 同款装配）：独立临时 home＋端口 0 的真实
V4Stack（ProductionCompletionHost＋真 Gitx＋StubOpencode 顶替 worker 的
opencode 服务）经 make_server_v4 监听；home 显式传给 V4Stack 与
AgoraClient（测试进程不设 AGORA_HOME、不依赖指针文件，夹具里显式拨掉
继承值保证零生产接触）；临时 bare git 远端＋项目克隆（真 git）＋fake
Gitea API（tests/test_api.py 模式）。被测方是 issue-agent——
orchestrator/agora_client/agora_monitor/state/fsm/gitop 全真码；worker 侧
用 agents-agora 的 stub oc 与真完成流程驱动（task.start→env 内真提交→
留言→task.complete→门→awaiting_external），Router LLM 决策由
tests/test_router.py 证明，此处以脚本化 Router 代役。

场景：
  1. 新 issue→Router→agora worker done→verify 过门→awaiting_external→
     issue-agent 精确推送→task.deliver(delivered)→closed→Gitea 回评
     （坑位行原样保留）；默认分支 SHA 全程不动；worker 零 push（远端引用
     快照）、零嵌套 worktree。
  1b. out_of_band 只读轮＝零提交断言验收＋豁免旗（建单形状断言）。
  2. non_ff 真分叉（F110）：远端前推→issue-agent 携 base 确认→agora 祖先
     预判直接 diverged/blocked（不进门队列）→面板求助人工。
  3. daemon 重启恢复：awaiting_external 中重启不重复建单，恢复轮询完成交付。
  4. create 后崩溃（dispatch 前中断）：client_key 幂等取回原任务，恢复后
     走完全链。

零外网：origin/agorad/Gitea 全 127.0.0.1 或本地路径；不触任何生产实例。

Run: python3 -m pytest tests/test_agora_e2e.py -q
"""

import os
import sys

# stdlib-http preload shim（T1 遗留纪律，同 tests/test_api.py）：PKG_DIR 的
# http.py 会遮蔽 stdlib http 包，先在遮蔽路径移除态下预载真 http，再恢复。
_SHADOW_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_poisoned = sys.modules.get("http")
if _poisoned is not None and os.path.abspath(
        getattr(_poisoned, "__file__", "")) == os.path.join(_SHADOW_DIR, "http.py"):
    del sys.modules["http"]
_saved = [p for p in sys.path if os.path.abspath(p or os.curdir) == _SHADOW_DIR]
for _p in _saved:
    sys.path.remove(_p)
import http.client  # noqa: F401 -- preload stdlib http (urllib depends on it)
import http.server  # noqa: F401
import urllib.error  # noqa: F401
import urllib.request  # noqa: F401
for _p in _saved:
    sys.path.insert(0, _p)

import importlib.util
import json
import subprocess
import threading
import time
from pathlib import Path

import pytest

import orchestrator
import state
from agora_client import AgoraClient, AgoraUnavailable
from agora_monitor import AgoraMonitor
from api import GitLabClient
from router import RouterDecision

PKG_DIR = Path(__file__).resolve().parent.parent
# agorad v4 源检出候选（agents-agora 4.0.0：compose_v4/serverv4 装配面）。
# 以 e2e 实际依赖的符号探测——检出在但代际不符（无 compose_v4）＝同缺席
# 处理，import 失败降级 skip 并写明原因（goal：仅找不到检出才允许跳过）。
_AGORAD_CANDIDATES = (Path("/home/guangbin/agents-agora"),
                      Path("/home/guangbin/opencode-agora"))
AGORAD_SRC = None
for _candidate in _AGORAD_CANDIDATES:
    if not _candidate.is_dir():
        continue
    sys.path.insert(0, str(_candidate))
    try:
        from agorad.compose_v4 import V4Stack  # noqa: E402 -- 探测＝兼容判据
        from agorad.serverv4 import make_server_v4  # noqa: E402
        from agorad.access.credential_files_v4 import (  # noqa: E402
            write_root_descriptor)
        AGORAD_SRC = _candidate
        break
    except ImportError:
        sys.path.remove(str(_candidate))
if AGORAD_SRC is None:
    pytest.skip("agents-agora checkout with agorad.compose_v4 not available "
                f"in {list(map(str, _AGORAD_CANDIDATES))} (real-instance e2e)",
                allow_module_level=True)

from agorad.access import worker_home  # noqa: E402
from agorad.access.completion_host import (  # noqa: E402
    AmbientNotifier, ProductionCompletionHost)
from agorad.access.effect_runner import recorded_env  # noqa: E402
from agorad.access.gitx import Gitx  # noqa: E402
from agorad.access.oc import Oc  # noqa: E402
from agorad.gateverify import DiskArtifactSink  # noqa: E402
from agorad.main import instance_identity  # noqa: E402

# agorad 包（真实服务实例源码）；stub_opencode 以文件路径直载——pytest 把本
# 仓 tests/ 也注册为包名 tests，同名包注入会撞车。
_spec = importlib.util.spec_from_file_location(
    "agora_e2e_stub_opencode", AGORAD_SRC / "tests" / "stub_opencode.py")
_stub_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_stub_mod)
StubOpencode = _stub_mod.StubOpencode

SERVICE = "issue-agent-e2e"
PROJECT = "acme/widget"
DEFAULT_BRANCH = "main"
# worker 模型须过 agorad 的 providerID/modelID 校验；StubOpencode 的 /agent
# 面恰好登记了它。
WORKER_MODEL = "zai-coding-plan/glm-5.3"
ROUTER_GOAL = ("修复 issue#7 的构建失败：补齐缺失测试并让门禁全绿。\n"
               "沉淀：涉及知识/经验时按仓内 docs/agents 契约归档。\n"
               "最终报告末行附「坑位：」提示（无则省略整行）。\n"
               "Issue: #7")


def wait_until(condition, timeout=90.0, interval=0.05, what=""):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = condition()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待超时（{timeout}s）：{what or condition}")


def git(args, cwd, check=True):
    proc = subprocess.run(["git", *args], cwd=str(cwd), capture_output=True,
                          text=True, encoding="utf-8", errors="replace")
    if check and proc.returncode != 0:
        raise AssertionError(f"git {args}: {proc.stderr.strip()}")
    return proc


def branch_sha(repo, branch):
    return git(["rev-parse", f"refs/heads/{branch}"], repo).stdout.strip()


def remote_refs(url, cwd):
    out = git(["ls-remote", str(url)], cwd).stdout
    return {line.split()[1]: line.split()[0]
            for line in out.splitlines() if line}


def v4_call(port, resource, action, params, token=None, session=None,
            operation_id=None):
    """v4 信封原始调用（e2e 的 root/worker 侧直驱面）。"""
    body = {"request_id": "rq-e2e-" + str(len(params)), "params": params}
    if operation_id:
        body["operation_id"] = operation_id
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if session:
        headers["X-Agora-Session-Id"] = session
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v4/{resource}/{action}",
        data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            env = json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        env = json.loads(exc.read() or b"{}")
        raise AssertionError(f"{resource}.{action} -> {exc.code}: {env}")
    assert env.get("ok") is True, f"{resource}.{action} 失败: {env}"
    return env["result"]


class FakeGitea:
    """本地 scripted Gitea（test_api.py 模式）：内存 issues/comments＋请求
    记录；真 GitLabClient 走真 urllib 往返。只实现 daemon 面用到的端点。"""

    def __init__(self):
        self.issues = {}      # iid -> {"title","body","state"}
        self.comments = {}    # iid -> [{"id","body","user"}]
        self.posts = []       # (iid, body) —— POST /comments 记录面
        self._next_comment_id = 1000
        self.httpd = None

    def start(self):
        gitea = self

        def iid(path):
            # 守卫解析：非整数的杂散路径（如 /issues/comments/{id}）按
            # 404 处置，不炸 handler 线程
            try:
                return int(path.rstrip("/").split("/")[-2])
            except (IndexError, ValueError):
                return None

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _json(self, code, payload):
                body = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _body(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                return json.loads(raw) if raw.strip() else {}

            def do_GET(self):
                path = self.path.split("?")[0]
                num = iid(path)
                if path == f"/api/v1/repos/{PROJECT}/issues":
                    self._json(200, [
                        {"number": iid, "title": rec["title"],
                         "body": rec["body"], "state": rec["state"]}
                        for iid, rec in sorted(gitea.issues.items())
                        if rec["state"] == "open"])
                elif num is not None and path == (
                        f"/api/v1/repos/{PROJECT}/issues/{num}/comments"):
                    self._json(200, gitea.comments.get(num, []))
                elif num is not None and path == (
                        f"/api/v1/repos/{PROJECT}/issues/{num}"):
                    rec = gitea.issues.get(num)
                    self._json(200, rec or {"state": "open"})
                else:
                    self._json(404, {"message": "not found"})

            def do_POST(self):
                path = self.path.split("?")[0]
                num = iid(path)
                if num is not None and path == (
                        f"/api/v1/repos/{PROJECT}/issues/{num}/comments"):
                    gitea._next_comment_id += 1
                    note = {"id": gitea._next_comment_id,
                            "body": self._body().get("body", ""),
                            "user": {"login": "issue-agent-e2e"}}
                    gitea.comments.setdefault(num, []).append(note)
                    gitea.posts.append((num, note["body"]))
                    self._json(201, note)
                else:
                    self._json(404, {"message": "not found"})

            def do_PATCH(self):
                path = self.path.split("?")[0]
                num = iid(path)
                if num is not None and path == (
                        f"/api/v1/repos/{PROJECT}/issues/{num}"):
                    rec = gitea.issues.setdefault(
                        num, {"title": "", "body": "", "state": "open"})
                    rec.update(self._body())
                    self._json(200, rec)
                else:
                    self._json(404, {"message": "not found"})

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.httpd.serve_forever,
                         kwargs={"poll_interval": 0.05}, daemon=True).start()
        return self.httpd.server_address[1]

    def stop(self):
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.httpd = None


class ScriptedRouter:
    """SemanticRouter 替身：恒返回同一 dispatch 决策。decision 可注入
    （out_of_band 只读轮场景），缺省＝代码修复类。"""

    def __init__(self, decision=None):
        self.calls = 0
        self._decision = decision

    def decide(self, *, iid, event, issue_context, available_models):
        self.calls += 1
        if self._decision is not None:
            return self._decision
        return RouterDecision(
            action="dispatch", title="e2e scripted",
            goal=ROUTER_GOAL.replace("issue#7", f"issue#{iid}"),
            model=WORKER_MODEL, reason="e2e scripted", raw={})

    def answer(self, *, iid, task, question):
        return "e2e 答复（scripted）"


class FakeListener:
    """queue-only listener：事件直接入队（webhook HMAC 层归 test_listener）。"""

    def __init__(self):
        import queue
        self.queue = queue.Queue()

    def start(self):
        return 4242

    def stop(self):
        return None


class AgoradInstance:
    """真实 agorad 4.0.0 服务实例（agents-agora tests/v4 装配同款）：
    V4Stack（真 Gitx＋ProductionCompletionHost＋StubOpencode）经
    make_server_v4 监听；root.json/write_root_descriptor＋service.json
    （make_server_v4 落盘恰七键）＝AgoraClient 服务发现工件。"""

    def __init__(self, home):
        self.home = Path(home)
        self.home.mkdir(parents=True, exist_ok=True)
        self.stub = StubOpencode()
        self.stub_port = self.stub.start()
        try:
            self.gitx = Gitx(instance_id=instance_identity(self.home))
            sink = DiskArtifactSink(
                str(self.home / "state" / "gate-artifacts"), keep=50)
            host = ProductionCompletionHost(
                self.gitx, sink, AmbientNotifier(), verify_timeout=120)
            # 健康上游供 models（4.0.0 移植第二单起：空名单＝上游未就绪，
            # orchestrator 保留待派发不派工——e2e 模拟就绪面，名单含
            # worker/router 模型）
            self.stack = V4Stack(str(self.home), host=host,
                                 oc=Oc(self.stub.base_url, None),
                                 gitx=self.gitx,
                                 status_provider=lambda: {
                                     "models": [WORKER_MODEL]})
            # 组合根迟绑（生产 main 同款）：gate UoW join 要求同一 GitStore
            # 实例；sessions/gate_resources 同批回填
            host.store = self.stack.store
            host.sessions = self.stack.sessions
            host.gate_resources = self.stack.gate_resources
            root_view = self.stack.start()
            write_root_descriptor(str(self.home), root_view)
            self.httpd = make_server_v4(self.stack.http_app, 0)
            threading.Thread(target=self.httpd.serve_forever,
                             kwargs={"poll_interval": 0.02}, daemon=True
                             ).start()
            self.port = self.httpd.server_address[1]
            desc = json.loads(
                (self.home / ".agora" / "root.json").read_text("utf-8"))
            self.root_token = (self.home / desc["token_file"]).read_text(
                "utf-8").strip()
            service = json.loads(
                (self.home / ".agora" / "service.json").read_text("utf-8"))
            assert service["backend"] == "v4" and service["port"] == self.port
        except Exception:
            self.stub.stop()
            raise

    def call(self, resource, action, params, token=None, session=None,
             operation_id=None):
        return v4_call(self.port, resource, action, params,
                       token or self.root_token, session, operation_id)

    def row(self, tid):
        return self.call("task", "get", {"task_id": tid})

    def wait_row(self, tid, predicate, what="", timeout=90):
        return wait_until(lambda: predicate(self.row(tid)) or None,
                          timeout=timeout, what=f"{tid} {what}")

    def worker_credential(self, tid):
        """worker 牌＋会话 id（bind 后落盘的 bootstrap 面）。"""
        base = self.home / "bootstrap" / f"pr-worker-{tid}"
        matches = sorted(base.glob("*/s*/credential.token"))
        assert matches, f"worker credential not staged for {tid}: {base}"
        token_path = matches[-1]
        sid = token_path.parts[-3]
        return token_path.read_text("utf-8").strip(), sid

    def env_dir(self, tid):
        """env 权威读面（F410 recorded_env：succeeded dispatch 记录）。"""
        env, _base, err = recorded_env(self.stack.store, tid)
        assert err is None, f"recorded_env({tid}): {err}"
        return Path(env)

    def task_count(self):
        return len(self.stack.store.tasks_v4_all())

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.stack.store.close()
        self.stub.stop()


class E2EEnv:
    """一个场景的全套夹具：bare origin＋项目克隆＋真实 agorad v4＋fake Gitea。"""

    def __init__(self, root: Path):
        self.root = root
        # 回合等待预算给足（T5 坑位 ⑤ 满载抖动教训：建单链含真实 git env
        # 创建＋HTTP 往返，机器满载时 30s 偶发不够）
        self.turn_wait_s = 60
        (root / "layout").mkdir(parents=True, exist_ok=True)
        # bare origin＋种子基线（main）
        self.origin = root / "layout" / "origin.git"
        self.origin.mkdir()
        git(["init", "--bare", "-b", DEFAULT_BRANCH], self.origin)
        seed = root / "layout" / "seed"
        seed.mkdir()
        git(["init", "-b", DEFAULT_BRANCH], seed)
        git(["config", "user.email", "e2e@t"], seed)
        git(["config", "user.name", "e2e"], seed)
        (seed / "base.txt").write_text("base\n", encoding="utf-8")
        git(["add", "-A"], seed)
        git(["commit", "-m", "base"], seed)
        git(["push", str(self.origin), "main:refs/heads/main"], seed)
        self.base_sha = branch_sha(seed, DEFAULT_BRANCH)
        # 项目克隆＝issue-agent 的 repo_path（agora env 以其 worktree 形态挂靠）
        self.repo = root / "layout" / "project"
        git(["clone", str(self.origin), "project"], root / "layout")
        git(["config", "user.email", "e2e@t"], self.repo)
        git(["config", "user.name", "e2e"], self.repo)
        # 真实 agorad v4 实例＋fake Gitea
        self.agorad = AgoradInstance(root / "agora-home")
        self.gitea = FakeGitea()
        self.gitea_port = self.gitea.start()
        self.journal = []
        self.state_path = root / "state.json"
        self.router = ScriptedRouter()
        self.orch = None
        self.worker_env_worktrees = {}  # tid -> env 存活期 worktree 注册快照

    # ---- issue-agent 侧 --------------------------------------------------

    def build_orchestrator(self):
        client = AgoraClient(service_name=SERVICE, home=str(self.agorad.home),
                             poll_interval=1, timeout_s=30)
        monitor = AgoraMonitor(client=client, journal=self.journal.append,
                               max_active=2)
        note_marker = f"<!-- {SERVICE} -->"
        api_client = GitLabClient(
            f"http://127.0.0.1:{self.gitea_port}", "e2e-pat",
            ssl_verify=False, note_marker=note_marker)
        return orchestrator.Orchestrator(
            project=PROJECT, api=api_client, journal=self.journal.append,
            listener=FakeListener(), state_path=self.state_path,
            repo_path=str(self.repo), remote_url=str(self.origin),
            protocol_path=str(PKG_DIR / "PROTOCOL.template.md"),
            ssl_verify=True, default_branch=DEFAULT_BRANCH,
            service_name=SERVICE,
            # base-red 探针：验收命令须在任务 base 上红。空转的 "true" 在
            # base 也绿 → done 被 gate 硬拒重开；test -f fix.txt 夹具 base
            # 只播种 base.txt、worker 提交 fix.txt——base 红、worker head
            # 绿，判别力成立。
            verify_command="test -f fix.txt",
            reconcile_interval=99999,
            agora_client=client, router=self.router, agora_monitor=monitor,
            ledger_lock=threading.RLock())

    def start_orchestrator(self):
        assert self.orch is None
        self.orch = self.build_orchestrator()
        self.orch.start()
        return self.orch

    def stop_orchestrator(self):
        if self.orch is not None:
            self.orch.stop()
            self.orch = None

    def open_issue(self, iid, title="构建失败", body="main 上跑不过测试"):
        event = {"action": "opened",
                 "issue": {"number": iid, "title": title, "body": body,
                           "state": "open"},
                 "repository": {"full_name": PROJECT},
                 "sender": {"login": "someone"}}
        self.gitea.issues[iid] = {"title": title, "body": body, "state": "open"}
        self.orch.listener.queue.put(event)

    def entry(self, iid):
        return state.load_state(self.state_path)["issues"].get(
            str(int(iid)), {})

    def turn_done(self, iid):
        entry = self.entry(iid)
        return entry.get("status") == "active" \
            and entry.get("claimed_at") is None

    # ---- worker 侧（真完成流程驱动：task.start→提交→留言→complete）---------

    def worker_complete(self, tid, files, msg, report):
        """真实 worker 流程：worker 牌 task.start→env 内真提交→note 留结构
        化报告→task.complete（{kind: commit, sha}）→门（verify_env）→
        done＋awaiting_external。返回 (handoff sha, env_dir)。"""
        token, sid = self.agorad.worker_credential(tid)
        env_dir = self.agorad.env_dir(tid)
        git(["config", "user.email", "worker@e2e"], env_dir)
        git(["config", "user.name", "worker"], env_dir)
        row = v4_call(self.agorad.port, "task", "get", {"task_id": tid},
                      token, sid)
        v4_call(self.agorad.port, "task", "start",
                {"task_id": tid, "expected_version": row["version"]},
                token, sid, operation_id=f"e2e-start-{tid}")
        for name, content in files.items():
            path = env_dir / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        git(["add", "-A"], env_dir)
        git(["commit", "-m", msg], env_dir)
        sha = git(["rev-parse", "HEAD"], env_dir).stdout.strip()
        # worker 零嵌套 worktree 的证据面：env 在交付收口后即被服务回收，
        # 快照须在存活期采集。
        porcelain = git(["worktree", "list", "--porcelain"], env_dir).stdout
        self.worker_env_worktrees[tid] = [
            line.split(" ", 1)[1] for line in porcelain.splitlines()
            if line.startswith("worktree ")]
        v4_call(self.agorad.port, "message", "create",
                {"channel": "task", "kind": "note", "body": report,
                 "task_id": tid},
                token, sid, operation_id=f"e2e-note-{tid}")
        row = v4_call(self.agorad.port, "task", "get", {"task_id": tid},
                      token, sid)
        v4_call(self.agorad.port, "task", "complete",
                {"task_id": tid, "expected_version": row["version"],
                 "result": {"kind": "commit", "sha": sha}},
                token, sid, operation_id=f"e2e-complete-{tid}")
        return sha, env_dir

    def stop(self):
        self.stop_orchestrator()
        self.agorad.stop()
        self.gitea.stop()


@pytest.fixture()
def env(tmp_path, monkeypatch):
    # 零生产接触：夹具内拨掉继承的 AGORA_HOME（栈与客户端全显式 home）
    monkeypatch.delenv("AGORA_HOME", raising=False)
    e = E2EEnv(tmp_path)
    try:
        yield e
    finally:
        e.stop()


WORKER_REPORT = ("根因：base.txt 缺少边界用例。\n"
                 "改动：tests/test_sample.py 新增 3 例。\n"
                 "验证：python3 -m pytest tests/ -q 全绿。\n"
                 "坑位：tests/fake_data.py 是生成器替身，勿手改")


# --- 场景 1：新 issue → 交付 → 回评 全链 ---------------------------------------


def test_full_chain_delivers_and_comments(env):
    before_refs = remote_refs(env.origin, env.repo)  # 仅 refs/heads/main
    env.start_orchestrator()
    env.open_issue(7)
    wait_until(lambda: env.turn_done(7), what="agora 回合建单派发收尾",
               timeout=env.turn_wait_s)
    assert any("已接手 issue#7" in body for _, body in env.gitea.posts), \
        "接手评论必须落到 Gitea"
    assert env.agorad.task_count() == 1
    tid = env.entry(7)["agora_task_id"]
    row = env.agorad.row(tid)
    assert "Issue: #7" in row["goal"], "goal 契约保留 Issue trailer"
    assert "沉淀" in row["goal"], "goal 契约保留知识/经验沉淀要求"
    assert row["delivery"]["target_branch"] == "issue/7-fix", \
        "target_branch 落 delivery（4.0.0 形）"
    assert row["delivery"]["deliverable"] == "external_branch"
    assert row["verify"]["cmd"].endswith("test -f fix.txt"), \
        "实例验收命令落地（base 守卫前缀可有）"

    handoff, env_dir = env.worker_complete(
        tid, {"fix.txt": "fix\n", "tests/test_sample.py": "def test_ok():\n"},
        "fix issue#7", WORKER_REPORT)
    env.agorad.wait_row(
        tid, lambda r: r["state"] == "done"
        and r["delivery"]["status"] == "awaiting_external",
        what="done+awaiting_external（verify 过门）")

    wait_until(lambda: env.entry(7).get("delivery_commit") == handoff,
               what="monitor 精确推送＋delivered 收口＋报告回评")
    row = env.agorad.row(tid)
    assert row["state"] == "closed"
    assert row["delivery"]["status"] == "delivered"
    # 默认分支 SHA 全程不动；远端引用只新增 issue/7-fix==handoff
    assert branch_sha(env.origin, DEFAULT_BRANCH) == env.base_sha
    assert remote_refs(env.origin, env.repo) == {
        **before_refs, f"refs/heads/issue/7-fix": handoff}
    # worker 零 push：env 不推远端（上面引用快照已证）；零嵌套 worktree
    # （快照采集于 env 存活期——收口后服务回收 env 属正常语义）
    assert env.worker_env_worktrees[tid] == [str(env.repo), str(env_dir)], \
        f"worker 不得建嵌套 worktree：{env.worker_env_worktrees[tid]}"
    # Gitea 回评：报告原样上墙，坑位行逐字保留（回评在 delivery_commit
    # 落账之后异步发生——等待而非即时断言）
    wait_until(lambda: any(WORKER_REPORT in body
                           for _, body in env.gitea.posts),
               what="最终报告回评 Gitea")
    report_notes = [body for _, body in env.gitea.posts
                    if "根因" in body and WORKER_REPORT in body]
    assert report_notes, f"最终报告必须回评 Gitea：{env.gitea.posts}"
    assert "坑位：tests/fake_data.py 是生成器替身，勿手改" in report_notes[-1]
    assert env.entry(7)["agora_status"] == "closed/delivered"


# --- 场景 1b：out_of_band 只读轮＝零提交断言验收＋豁免旗 ----------------------


def test_out_of_band_round_verifies_zero_commits_with_exempt_flag(env):
    """只读轮（deliverable_hint=out_of_band）验收＝零提交断言（起点 tip
    锚），实例门不再跑；建单请求带豁免旗（base 探针跳过——断言在 base 恒
    绿无判别力）。"""
    env.router = ScriptedRouter(decision=RouterDecision(
        action="dispatch", title="e2e readonly",
        goal="只读验证类：进仓勘察下结论，零提交，结论经汇报回填。\n"
             "Issue: #9",
        model=WORKER_MODEL, deliverable_hint="out_of_band",
        reason="e2e scripted", raw={}))
    env.start_orchestrator()
    env.open_issue(9)
    wait_until(lambda: env.turn_done(9), what="out_of_band 回合建单收尾",
               timeout=env.turn_wait_s)
    tid = env.entry(9)["agora_task_id"]
    row = env.agorad.row(tid)
    assert row["delivery"]["deliverable"] == "out_of_band"
    assert row["verify"]["cmd"] == (
        f'test "$(git rev-list --count {env.base_sha}..HEAD)" -eq 0'), \
        "只读轮验收＝零提交断言（起点 tip 锚）"
    assert "fix.txt" not in row["verify"]["cmd"], "实例门不再跑"
    assert row["verify"]["verify_base_exempt"] is True, "建单请求携带豁免旗"


# --- 场景 2：non_ff 真分叉 → diverged 终局 ---------------------------------------


def test_non_ff_diverged_terminal_blocks_for_human(env):
    """F110：外部真分叉（远端 tip 与 handoff 互为兄弟提交）时，issue-agent
    携 base 确认 → agora 祖先预判终局（blocked＋delivery failed，不进门
    队列）；issue-agent 释放名额并回评面板求助，远端分支保持外部 tip 不被
    改写。

    已知缺口（agents-agora 上游缺陷候选，本单不改上游仓）：deliver 的
    ancestry 判定在 store 写事务内直调 gitx.is_ancestor，Popen 被 UoW
    守卫拒（UnitOfWorkViolation）→ 三分支落「外呼 port 宽拒」的
    external_base，diverged 标签在 4.0.0 生产接线不可达（agents-agora
    自测用 FakeAncestry 探不到）。调用方契约不受影响：两类标签都是
    blocked/failed/人工跟进。"""
    env.start_orchestrator()
    env.open_issue(7)
    wait_until(lambda: env.turn_done(7), what="建单派发", timeout=env.turn_wait_s)
    tid = env.entry(7)["agora_task_id"]

    # 远端前推（确定性：在首个 handoff 产生前就把 issue/7-fix 推到 origin，
    # monitor 首推必 non_ff）：ext 克隆从 main 建 issue/7-fix＋一笔外部提交。
    ext = env.root / "layout" / "ext"
    git(["clone", str(env.origin), "ext"], env.root / "layout")
    git(["config", "user.email", "ext@e2e"], ext)
    git(["config", "user.name", "ext"], ext)
    git(["checkout", "-b", "issue/7-fix"], ext)
    (ext / "external.txt").write_text("external advance\n", encoding="utf-8")
    git(["add", "-A"], ext)
    git(["commit", "-m", "external advance"], ext)
    external_base = git(["rev-parse", "HEAD"], ext).stdout.strip()
    git(["push", "origin", "issue/7-fix"], ext)

    handoff, _ = env.worker_complete(tid, {"fix.txt": "fix\n"},
                                     "fix issue#7", WORKER_REPORT)
    env.agorad.wait_row(
        tid, lambda r: r["state"] == "done"
        and r["delivery"]["status"] == "awaiting_external",
        what="首个 handoff")
    # monitor：首推 non_ff → 护栏不过（外部提交无 range-diff 对应）→
    # task_deliver(non_ff, base=外部 tip) → agora 祖先预判终局（不进门
    # 队列、不重排）。error 标签见本测试 docstring 的上游缺陷说明。
    env.agorad.wait_row(
        tid, lambda r: r["state"] == "blocked"
        and r["delivery"]["status"] == "failed",
        what="F110 祖先预判终局")
    row = env.agorad.row(tid)
    d = row["delivery"]
    assert d["error"] in ("diverged", "external_base"), \
        f"F110 终局错误面：{d}"
    assert d["commit"] == handoff, f"handoff commit 留投影：{d}"
    assert env.entry(7).get("delivery_commit") is None, "未交付不落账"
    assert remote_refs(env.origin, env.repo)[
        f"refs/heads/issue/7-fix"] == external_base, \
        "远端保持外部 tip——diverged 绝不改写"
    wait_until(
        lambda: any("卡住了" in body and tid in body
                    for _, body in env.gitea.posts),
        what="blocked 面板求助（含处置指引）", timeout=env.turn_wait_s)


# --- 场景 3：daemon 重启恢复（awaiting_external 中重启）--------------------------


def test_restart_recovers_awaiting_external_without_duplicate(env):
    env.start_orchestrator()
    env.open_issue(7)
    wait_until(lambda: env.turn_done(7), what="建单派发", timeout=env.turn_wait_s)
    tid = env.entry(7)["agora_task_id"]
    handoff, _ = env.worker_complete(tid, {"fix.txt": "fix\n"},
                                     "fix issue#7", WORKER_REPORT)
    env.agorad.wait_row(
        tid, lambda r: r["state"] == "done"
        and r["delivery"]["status"] == "awaiting_external",
        what="重启前 awaiting_external")

    env.stop_orchestrator()  # daemon 重启：monitor 线程/注册表全部清零
    env.start_orchestrator()
    assert env.agorad.task_count() == 1, "重启恢复不得重复建单"
    assert env.entry(7)["agora_task_id"] == tid

    wait_until(lambda: env.entry(7).get("delivery_commit") == handoff,
               what="恢复后 monitor 完成交付")
    assert env.agorad.task_count() == 1, "全程恰一个任务"
    assert env.agorad.row(tid)["state"] == "closed"
    assert branch_sha(env.origin, DEFAULT_BRANCH) == env.base_sha
    assert remote_refs(env.origin, env.repo)[
        f"refs/heads/issue/7-fix"] == handoff
    wait_until(lambda: any("根因" in body for _, body in env.gitea.posts),
               what="恢复交付后报告回评")  # 回评在落账后异步发生


# --- 场景 4：create 后崩溃（client_key 幂等取回）--------------------------------


def test_crash_after_create_recovers_same_task(env):
    env.start_orchestrator()
    # 脚本化故障窗：create 已达服务端、dispatch 未达（崩溃模拟）。
    client = env.orch.agora_client
    real_dispatch = client.dispatch
    crashed = threading.Event()

    def crashing_dispatch(tid):
        crashed.set()
        raise AgoraUnavailable("dispatch crashed (scripted fault)")
    client.dispatch = crashing_dispatch

    env.open_issue(7)
    wait_until(lambda: env.entry(7).get("agora_task_id")
               and env.entry(7)["agora_pending"] is True,
               what="create 落账、dispatch 中断、保留待派发", timeout=env.turn_wait_s)
    assert env.agorad.task_count() == 1
    tid = env.entry(7)["agora_task_id"]
    assert env.agorad.row(tid)["state"] == "todo", "dispatch 未达"

    # 恢复（生产面＝claim-timeout 回收→requeue；此处直驱同一路径）
    client.dispatch = real_dispatch
    ledger = state.load_state(env.state_path)
    ledger["issues"]["7"]["status"] = "defer"
    state.save_state(env.state_path, ledger)
    env.orch._handle_requeue(7)  # noqa: SLF001——直驱恢复通道（同 test_orch）
    wait_until(lambda: env.turn_done(7), what="幂等取回原任务并派发")

    assert env.agorad.task_count() == 1, "client_key 幂等取回，绝不建新任务"
    assert env.entry(7)["agora_task_id"] == tid
    assert env.entry(7)["agora_pending"] is False
    assert env.agorad.row(tid)["state"] != "todo", "原任务已被派发"

    handoff, _ = env.worker_complete(tid, {"fix.txt": "fix\n"},
                                     "fix issue#7", WORKER_REPORT)
    wait_until(lambda: env.entry(7).get("delivery_commit") == handoff,
               what="恢复后的原任务走完全链交付")
    assert env.agorad.task_count() == 1
    assert remote_refs(env.origin, env.repo)[
        f"refs/heads/issue/7-fix"] == handoff
    assert branch_sha(env.origin, DEFAULT_BRANCH) == env.base_sha
