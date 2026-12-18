# ruff: noqa: E402 -- imports are ordered around the stdlib-http preload shim below
"""agora_client.py tests against a real local HTTP server (API v4 shape).

Mirrors tests/test_api.py's recording fake: a ThreadingHTTPServer bound to
127.0.0.1 on an ephemeral port records every request (method/path/
Authorization/X-Agora-Session-Id/body) and serves scripted JSON in the
4.0.0 envelope ({ok, result} / {ok:false, error}); the agora home is a tmp
dir holding the v4 discovery artifacts (.agora/service.json exactly 7 keys
with backend=="v4", .agora/root.json exactly 5 keys whose token_file points
at the root token file). The fake signs dispatcher credentials the way the
real stack does: credential.issue writes bootstrap/<pid>/<sid>/ token +
pointer files under the client's home and returns the view.
Real urllib round-trips run end to end — zero production-agora contact.

Security anchors pinned here: the root token appears ONLY on the identity
calls (credential.issue / session.get / session.bind), the dispatcher
credential is issued exactly once per client instance, and no exception
text ever carries a token value (a hostile server echoing the received
token back in its error text included).

Run: python3 -m pytest tests/test_agora_client.py -q
"""

import os
import sys

# Same stdlib-http preload shim as tests/test_api.py: the sibling http.py
# shadows the stdlib ``http`` package whenever this repo is first on
# sys.path, which breaks urllib.request (it imports http.client). Preload
# the real stdlib http with the shadowing entries temporarily removed.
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

import contextlib
import json
import socket
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from agora_client import (AgoraClient, AgoraProtocolError, AgoraRejected,
                          AgoraUnavailable, parse_root_token)

ROOT_TOKEN = "root-token-secret-1"
DISPATCHER_TOKEN = "dispatcher-token-secret-2"
SESSION_ID = "svc-demo"


def v4_error(status, code, message, details=None):
    return status, {"ok": False,
                    "error": {"code": code, "message": message,
                              "details": details or {}},
                    "meta": {"request_id": "rq-fake"}}


class FakeAgoraV4:
    """4.0.0 形状的假 agora：请求记录＋脚本化路由＋真实 bootstrap 文件落盘。

    签发走真形：credential.issue 在客户端 home 下写 bootstrap/<pid>/<sid>/
    s<digest>/{credential.token,credential.json} 并返回视图（视图零牌）；
    create 按 operation_id 幂等（同键重放返同任务 id）；各变更面检查
    「先 task.get 取版本」由测试在请求序列上断言。"""

    def __init__(self, home, dispatcher_token=DISPATCHER_TOKEN):
        self.home = Path(home)
        self.requests = []      # {path, token, session, json}
        self.routes = {}        # path -> callable(record) -> (status, payload)
        self.dispatcher_token = dispatcher_token
        self._issued = 0
        self._views = {}        # operation_id -> view（重放同视图）
        self._tasks = {}        # operation_id -> tid（create 幂等）
        self._bindings = {}     # principal_id -> binding row（bind 后才有）
        self._create_sigs = {}  # operation_id -> create params 指纹（同键异载荷判）
        self._create_ops = {}   # tid -> operation_id（create_operation_id 投影）
        self._mail = []         # 收件行（to_principal_id 过滤＋sequence 键集）
        self._tasks["__seed__"] = "ag-000000000001"  # 预置在案任务（变更面用）
        self._n = 0

    def handle(self, record):
        self.requests.append(record)
        route = self.routes.get(record["path"])
        if route is not None:
            return route(record)
        handler = getattr(self, "_h" + record["path"].replace("/", "_"),
                          None)
        if handler is not None:
            return handler(record)
        return v4_error(404, "not_found", "no such route")

    # ---- identity plane（生产同款文件落盘）----

    def _h_api_v4_credential_issue(self, rec):
        op = rec["json"].get("operation_id")
        if op in self._views:
            return 200, {"ok": True, "result": self._views[op],
                         "meta": {"request_id": "rq-f", "replayed": True}}
        self._issued += 1
        pid = f"pr-dispatcher-{self._issued:016x}"
        sid = rec["json"]["params"]["session_id"]
        digest = f"{self._issued:016x}"
        dir_rel = f"bootstrap/{pid}/{sid}/s{digest}"
        token_file = f"{dir_rel}/credential.token"
        pointer_file = f"{dir_rel}/credential.json"
        d = self.home / dir_rel
        d.mkdir(parents=True, exist_ok=True)
        (d / "credential.token").write_text(self.dispatcher_token, "utf-8")
        (d / "credential.json").write_text(json.dumps(
            {"version": 1, "principal_id": pid, "session_id": sid,
             "token_file": token_file, "expires_at_ms": 0}), "utf-8")
        view = {"principal_id": pid, "session_id": sid, "role": "dispatcher",
                "version": 1, "created_at_ms": 1, "pointer_file": pointer_file,
                "token_file": token_file}
        self._views[op] = view
        self._last_pid = pid
        if not self._mail:  # 预置一条在案收件（首次签发时落，重放不重复）
            self._mail.append({"id": "msg-9", "sequence": 1, "channel": "task",
                               "task_id": "ag-000000000001", "kind": "note",
                               "body": "hi", "to_principal_id": pid})
        return 200, {"ok": True, "result": view,
                     "meta": {"request_id": "rq-f", "replayed": False}}

    def _h_api_v4_session_get(self, rec):
        pid = rec["json"]["params"]["principal_id"]
        binding = self._bindings.get(pid)
        if binding is None:
            return v4_error(404, "not_found", f"binding 不存在: {pid}")
        return 200, {"ok": True, "result": dict(binding),
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_session_bind(self, rec):
        p = rec["json"]["params"]
        self._bindings[p["principal_id"]] = {
            "principal_id": p["principal_id"], "session_id": p["session_id"],
            "version": 1, "active": True}
        return 200, {"ok": True,
                     "result": {"principal_id": p["principal_id"],
                                "session_id": p["session_id"],
                                "version": 1, "active": True,
                                "pointer_consumed": True},
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_system_status(self, rec):
        return 200, {"ok": True,
                     "result": {"models": {"value": ["prov/m"],
                                           "source": "provider",
                                           "restart_required": False},
                                "home": "/fake"},
                     "meta": {"request_id": "rq-f"}}

    # ---- task plane ----

    def _task_row(self, tid, state="todo", **extra):
        row = {"id": tid, "version": 3, "state": state, "title": "t",
               "goal": "g", "owner_principal_id": "pr-d", "after": [],
               "delivery": {"deliverable": "external_branch"},
               "verify": {"cmd": "true"},
               "created_at_ms": 1_700_000_000_000,
               "updated_at_ms": 1_700_000_005_000}
        row.update(extra)
        return row

    def _h_api_v4_task_create(self, rec):
        op = rec["json"].get("operation_id")
        params = rec["json"]["params"]
        sig = json.dumps(params, sort_keys=True, ensure_ascii=False)
        prior = self._create_sigs.get(op)
        if prior is not None and prior != sig:
            # v4 严格同键同载荷（调用方恢复轮 title 漂移即触发）
            return v4_error(409, "idempotency_conflict",
                            "同 operation_id 载荷不同（幂等判据：canonical "
                            "payload 含 expected_version）")
        if op in self._tasks and prior == sig:
            tid = self._tasks[op]
            return 200, {"ok": True, "result": self._detail_row(tid),
                         "meta": {"request_id": "rq-f", "replayed": True}}
        self._n += 1
        tid = f"ag-{self._n:012x}"
        self._tasks[op] = tid
        self._create_sigs[op] = sig
        self._create_ops[tid] = op
        return 200, {"ok": True, "result": self._detail_row(tid),
                     "meta": {"request_id": "rq-f", "replayed": False}}

    def _detail_row(self, tid):
        """detail 视图＝全字段投影（create_operation_id 在列——客户端
        按键取回的检索面）。"""
        return self._task_row(tid, create_operation_id=self._create_ops.get(tid))

    def _h_api_v4_task_list(self, rec):
        params = rec["json"]["params"]
        if params.get("view") == "board":
            return 200, {"ok": True,
                         "result": {"items": [self._task_row("ag-1")],
                                    "next_page_token": None,
                                    "summary": {"buckets": {}, "counts": {}}},
                         "meta": {"request_id": "rq-f"}}
        items = [self._detail_row(tid) for tid in self._tasks.values()]
        limit = params.get("limit") or 20
        token = params.get("page_token")
        start = int(token) if token else 0
        page = items[start:start + limit]
        next_token = str(start + limit) if len(items) > start + limit else None
        return 200, {"ok": True, "result": {"items": page,
                                            "next_page_token": next_token},
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_get(self, rec):
        tid = rec["json"]["params"]["task_id"]
        for t in self._tasks.values():
            if t == tid:
                return 200, {"ok": True, "result": self._task_row(tid),
                             "meta": {"request_id": "rq-f"}}
        return v4_error(404, "not_found", f"task 不存在: {tid}")

    def _h_api_v4_task_dispatch(self, rec):
        return 200, {"ok": True,
                     "result": {"task": self._task_row(
                         rec["json"]["params"]["task_id"], "dispatched"),
                         "run": {"id": "run-1", "state": "succeeded"}},
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_update(self, rec):
        return 200, {"ok": True,
                     "result": self._task_row(
                         rec["json"]["params"]["task_id"]),
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_cancel(self, rec):
        if rec["json"]["params"].get("force") is not True:
            return v4_error(409, "state_conflict",
                            "worker 忙，拒绝取消（可 force）",
                            details={"reason": "worker_busy"})
        return 200, {"ok": True,
                     "result": self._task_row(
                         rec["json"]["params"]["task_id"], "cancelled"),
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_deliver(self, rec):
        return 200, {"ok": True,
                     "result": self._task_row(
                         rec["json"]["params"]["task_id"]),
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_reverify(self, rec):
        return 200, {"ok": True,
                     "result": {"task": self._task_row(
                         rec["json"]["params"]["task_id"], "done"),
                         "run": {"id": "run-2", "state": "succeeded"},
                         "outcome": "requeued"},
                     "meta": {"request_id": "rq-f"}}

    def _h_api_v4_task_nudge(self, rec):
        return 200, {"ok": True, "result": {"nudged": True},
                     "meta": {"request_id": "rq-f"}}

    # ---- message plane ----

    def _h_api_v4_message_create(self, rec):
        return 200, {"ok": True, "result": {"id": "msg-1"}, "meta":
                     {"request_id": "rq-f"}}

    def _h_api_v4_message_list(self, rec):
        params = rec["json"]["params"]
        rows = sorted(
            (m for m in self._mail
             if params.get("to_principal_id") in (None, m.get("to_principal_id"))
             and m["sequence"] > (params.get("page_token") or 0)),
            key=lambda m: m["sequence"])
        limit = params.get("limit") or 20
        page = rows[:limit]
        return 200, {"ok": True,
                     "result": {"items": page,
                                "next_page_token":
                                    page[-1]["sequence"]
                                    if len(rows) > limit else None},
                     "meta": {"request_id": "rq-f"}}

    # ---- wiki plane ----

    def _h_api_v4_wiki_get(self, rec):
        path = rec["json"]["params"]["path"]
        if "existing" in path:
            return 200, {"ok": True,
                         "result": {"path": path, "version": 4,
                                    "content": "old"},
                         "meta": {"request_id": "rq-f"}}
        return v4_error(404, "not_found", f"wiki page 不存在: {path}")

    def _h_api_v4_wiki_write(self, rec):
        return 200, {"ok": True, "result": {"path": rec["json"]["params"]
                                            ["path"], "version": 5},
                     "meta": {"request_id": "rq-f"}}


class _RecordingHandler(BaseHTTPRequestHandler):
    """Record every incoming request, then dispatch to the fake service."""

    def _handle(self):
        parsed = urllib.parse.urlparse(self.path)
        length = int(self.headers.get("Content-Length") or 0)
        raw_body = self.rfile.read(length) if length else b""
        record = {
            "path": parsed.path,
            "token": (self.headers.get("Authorization") or "").removeprefix(
                "Bearer "),
            "session": self.headers.get("X-Agora-Session-Id"),
            "json": json.loads(raw_body) if raw_body else None,
        }
        status, payload = self.server.fake.handle(record)
        body = payload if isinstance(payload, bytes) else \
            json.dumps(payload).encode("utf-8")
        self.send_response(status)
        if body:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    do_POST = _handle

    def log_message(self, *args):  # keep pytest output pristine
        pass


@contextlib.contextmanager
def fake_agora(fake):
    """Start the fake agora service on 127.0.0.1:<ephemeral>; yield server."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _RecordingHandler)
    server.fake = fake
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def v4_home(tmp_path, port, root_token=ROOT_TOKEN, service=None,
            root_descriptor=None):
    """v4 发现工件落盘：service.json 恰七键＋root.json 恰五键＋牌文件。"""
    home = tmp_path / "plaza"
    agora = home / ".agora"
    agora.mkdir(parents=True, exist_ok=True)
    if service is None:
        service = {"backend": "v4", "api_version": 4,
                   "url": f"http://127.0.0.1:{port}", "port": port,
                   "pid": os.getpid(), "version": "4.0.0",
                   "started_at_ms": 1}
    (agora / "service.json").write_text(json.dumps(service), "utf-8")
    token_rel = "bootstrap/root/credential.token"
    if root_descriptor is None:
        root_descriptor = {"version": 1, "principal_id": "pr-root-bootstrap",
                           "session_id": None, "role": "root",
                           "token_file": token_rel}
    (agora / "root.json").write_text(json.dumps(root_descriptor), "utf-8")
    token_path = home / token_rel
    token_path.parent.mkdir(parents=True, exist_ok=True)
    token_path.write_text(root_token + "\n", "utf-8")
    return str(home)


def make_client(home, poll_interval=15, timeout_s=10):
    return AgoraClient(service_name="demo", home=home,
                       poll_interval=poll_interval, timeout_s=timeout_s)


def task_payload():
    return dict(goal="修 bug", project_dir="/repo", target_branch="issue/7-fix",
                verify_cmd="python3 -m pytest tests/ -q", model="zai/glm",
                title="修 #7", client_key="issue-agent:issue-7:note-9")


def with_server(routes, tmp_path, **home_kw):
    """Combined context: fake service + home dir + client (test-local sugar).
    routes: extra path overrides merged over the default v4 fake."""
    class _Combo:
        def __enter__(self):
            self._fake = FakeAgoraV4(tmp_path / "plaza")
            self._fake.routes.update(routes or {})
            self._ctx = fake_agora(self._fake)
            self.server = self._ctx.__enter__()
            home = v4_home(tmp_path, self.server.server_address[1], **home_kw)
            self.client = make_client(home)
            return self

        def __exit__(self, *exc):
            return self._ctx.__exit__(*exc)
    return _Combo()


# --- credential plane ------------------------------------------------------


def test_client_uses_service_dispatcher_not_root_for_tasks(tmp_path):
    """计划锚例：root 牌只在身份面三动作出现；任务面全部携 dispatcher 牌
    ＋X-Agora-Session-Id。"""
    with with_server(None, tmp_path) as combo:
        tid = combo.client.create_task(**task_payload())
    assert tid == "ag-000000000001"
    requests = combo.server.fake.requests
    identity = [r for r in requests if r["path"].startswith(
        ("/api/v4/credential/", "/api/v4/session/"))]
    assert [r["path"] for r in identity] == [
        "/api/v4/credential/issue", "/api/v4/session/get",
        "/api/v4/session/bind"]
    assert all(r["token"] == ROOT_TOKEN for r in identity), \
        "签牌链全程只携 root 牌"
    task_reqs = [r for r in requests if r["path"].startswith("/api/v4/task/")]
    assert task_reqs, "the task call itself must have happened"
    assert all(r["token"] == DISPATCHER_TOKEN for r in task_reqs)
    assert all(r["token"] != ROOT_TOKEN for r in task_reqs)
    assert all(r["session"] == SESSION_ID for r in task_reqs), \
        "dispatcher 面必须携会话头"
    issue = identity[0]
    assert issue["json"]["params"] == {"role": "dispatcher",
                                       "session_id": SESSION_ID}
    # session.get 先于 session.bind（先取 binding 版本）
    assert identity.index(
        next(r for r in identity if r["path"] == "/api/v4/session/get"))
    bind = identity[2]
    assert bind["json"]["params"]["expected_binding_version"] == 0, \
        "首次绑定前无 binding 记录——CAS 基准版本 0"
    assert bind["json"]["params"]["pointer_file"].startswith("bootstrap/")
    # 任务面首个请求是 create（签发链已完成）
    assert task_reqs[0]["path"] == "/api/v4/task/create"


def test_dispatcher_token_signed_exactly_once_across_calls(tmp_path):
    with with_server(None, tmp_path) as combo:
        client = combo.client
        client.create_task(**task_payload())
        client.dispatch("ag-000000000001")
        client.board("ag-000000000001")
        client.board()
        client.post("ag-000000000001", "note", "hi")
        client.message_pull()
        client.doctor()
        client.deliver("ag-000000000001", "delivered", "a" * 40)
    fake = combo.server.fake
    requests = fake.requests
    issued = [r for r in requests if r["path"] == "/api/v4/credential/issue"]
    assert len(issued) == 1, "一个客户端实例恰签发一次"
    task_reqs = [r for r in requests if r["path"].startswith("/api/v4/task/")]
    assert all(r["token"] == DISPATCHER_TOKEN for r in task_reqs)


def test_issue_replay_same_operation_id_same_principal(tmp_path):
    """重试/重启重放：同确定性 operation_id 重签返同一 principal 视图。"""
    with with_server(None, tmp_path) as combo:
        combo.client.message_pull()
        client2 = make_client(combo.client.home)
        client2.message_pull()
    issues = [r for r in combo.server.fake.requests
              if r["path"] == "/api/v4/credential/issue"]
    assert len(issues) == 2, "第二个客户端实例（同服务名）重放同键"
    assert issues[0]["json"]["operation_id"] \
        == issues[1]["json"]["operation_id"]
    assert issues[1]["json"]["params"] == issues[0]["json"]["params"], \
        "同键同载荷（重放判据）"


# --- body shapes ------------------------------------------------------------


def test_create_task_body_shape_and_after_omitted_when_none(tmp_path):
    with with_server(None, tmp_path) as combo:
        combo.client.create_task(**task_payload())
        combo.client.create_task(**task_payload(), after="ag-001",
                                 verify_base_exempt=True, review_cmd="true")
    creates = [r["json"] for r in combo.server.fake.requests
               if r["path"] == "/api/v4/task/create"]
    assert creates[0]["params"] == {
        "goal": "修 bug",
        "execution": {"model": "zai/glm", "project_dir": "/repo"},
        "verify": {"cmd": "python3 -m pytest tests/ -q"},
        "delivery": {"deliverable": "external_branch",
                     "target_branch": "issue/7-fix"},
        "title": "修 #7"}
    assert "after" not in creates[0]["params"]["execution"], "after=None 不含键"
    assert creates[1]["params"]["execution"]["after"] == ["ag-001"]
    assert creates[1]["params"]["verify"]["verify_base_exempt"] is True
    assert creates[1]["params"]["verify"]["review_cmd"] == "true"


def test_client_key_becomes_colon_free_operation_id(tmp_path):
    """client_key 原语义保持：同一 client_key 重试取回同一任务；键值含
    ':' 时确定性映射进服务端白字符集（store canonical 路径段）。"""
    key = "issue-agent:issue-7:note-9"
    with with_server(None, tmp_path) as combo:
        tid1 = combo.client.create_task(**task_payload())
        tid2 = combo.client.create_task(**task_payload())
    assert tid1 == tid2, "同键重试取回同一个任务"
    ops = [r["json"]["operation_id"] for r in combo.server.fake.requests
           if r["path"] == "/api/v4/task/create"]
    expected = "k-" + __import__("hashlib").sha256(
        key.encode("utf-8")).hexdigest()[:32]
    assert ops[0] == ops[1] == expected
    assert ops[0].startswith("k-") and set(ops[0]) <= set(
        "k-0123456789abcdef"), "映射结果在白字符集内"
    # 白字符集内的键原样不变（恒等映射）
    plain = {k: v for k, v in task_payload().items() if k != "client_key"}
    with with_server(None, tmp_path) as combo:
        combo.client.create_task(**plain, client_key="plain-key-9")
    op = [r["json"]["operation_id"] for r in combo.server.fake.requests
          if r["path"] == "/api/v4/task/create"][-1]
    assert op == "plain-key-9"


def test_create_key_payload_drift_recovers_existing_task(tmp_path):
    """同键异载荷（调用方恢复轮 title 漂移形态）：v4 严格 409——客户端按
    create_operation_id 取回既有任务，v3「同键取回」语义保持。"""
    with with_server(None, tmp_path) as combo:
        tid1 = combo.client.create_task(**task_payload())
        drifted = dict(task_payload(), title="issue#7: recovered")
        tid2 = combo.client.create_task(**drifted)
    assert tid1 == tid2, "同键取回既有任务，绝不建新单"
    creates = [r for r in combo.server.fake.requests
               if r["path"] == "/api/v4/task/create"]
    lists = [r for r in combo.server.fake.requests
             if r["path"] == "/api/v4/task/list"]
    assert len(creates) == 2, "第二次 create 实发（服务端 409）"
    assert any(l["json"]["params"].get("view") == "detail"
               for l in lists), "取回走 detail 视图检索"


def test_mutations_read_task_get_first(tmp_path):
    """每次变更前先 task.get 取版本（乐观锁读）。"""
    with with_server(None, tmp_path) as combo:
        client = combo.client
        client.dispatch("ag-000000000001")
        client.task_update("ag-000000000001", verify_cmd="true")
        client.task_cancel("ag-000000000001", force=True)
        client.deliver("ag-000000000001", "delivered", "b" * 40)
        client.reverify("ag-000000000001")
        client.task_nudge("ag-000000000001", "催一下")
    paths = [r["path"] for r in combo.server.fake.requests
             if r["path"].startswith("/api/v4/task/")]
    for mutation in ("/api/v4/task/dispatch", "/api/v4/task/update",
                     "/api/v4/task/cancel", "/api/v4/task/deliver",
                     "/api/v4/task/reverify", "/api/v4/task/nudge"):
        get_index = paths.index("/api/v4/task/get",
                                paths.index(mutation) - 1)
        assert get_index < paths.index(mutation), f"{mutation} 前须 task.get"


def test_board_bodies_with_and_without_task(tmp_path):
    with with_server(None, tmp_path) as combo:
        single = combo.client.board("ag-000000000001")
        glob = combo.client.board()
    assert single["task"]["state"] == "todo"
    # 秒制换算补键：created/last_seen 由毫秒换算（调用方原读法）
    assert single["task"]["created"] == 1_700_000_000.0
    assert single["task"]["last_seen"] == 1_700_000_005.0
    assert "in_gate" not in single["task"], "4.0.0 无对应字段，不伪造"
    assert glob["items"], "board() 走 task.list(view=board) 原样返回"
    lists = [r["json"] for r in combo.server.fake.requests
             if r["path"] == "/api/v4/task/list"]
    assert lists == [{"params": {"view": "board"},
                      "request_id": lists[0]["request_id"]}]


def test_deliver_omits_base_key_when_none(tmp_path):
    with with_server(None, tmp_path) as combo:
        combo.client.deliver("ag-000000000001", "non_ff", "b" * 40,
                             base="c" * 40, reason="tip moved")
        combo.client.deliver("ag-000000000001", "delivered", "b" * 40)
    bodies = [r["json"]["params"] for r in combo.server.fake.requests
              if r["path"] == "/api/v4/task/deliver"]
    assert bodies[0]["base"] == "c" * 40
    assert bodies[0]["reason"] == "tip moved"
    assert "base" not in bodies[1], "base=None 时 params 不含 base 键"
    assert "reason" not in bodies[1], "空 reason 不上送"


def test_message_pull_renames_keys_and_unwraps_items(tmp_path):
    """check_mail 语义保持：items 解包＋task_id 改名 task＋id 换 int
    sequence（调用方按 int 比较），原串 id 留 message_id；post/dispatch
    恒返 None。"""
    with with_server(None, tmp_path) as combo:
        mail = combo.client.message_pull()
        assert combo.client.post("ag-000000000001", "note", "hi") is None
        assert combo.client.dispatch("ag-000000000001") is None
    assert mail == [{"id": 1, "sequence": 1, "message_id": "msg-9",
                     "channel": "task", "task": "ag-000000000001",
                     "kind": "note", "body": "hi",
                     "to_principal_id": mail[0]["to_principal_id"]}]
    lists = [r for r in combo.server.fake.requests
             if r["path"] == "/api/v4/message/list"]
    assert len(lists) == 1
    assert lists[0]["token"] == DISPATCHER_TOKEN
    params = lists[0]["json"]["params"]
    assert params["limit"] == 50
    assert params["to_principal_id"].startswith("pr-dispatcher-")


def test_message_pull_watermark_advances_no_replay(tmp_path):
    """水位语义（A1 修复锚）：首拉收齐在案消息，再拉零重放；新消息落库后
    下拉可达（50 窗口饥饿不存在）。"""
    with with_server(None, tmp_path) as combo:
        client = combo.client
        assert len(client.message_pull()) == 1
        assert client.message_pull() == [], "游标水位推进：不重放已投递"
        pid = client._principal_id
        fake = combo.server.fake
        fake._mail.append({"id": "msg-10", "sequence": 2, "channel": "task",
                           "task_id": "ag-000000000001", "kind": "result",
                           "body": "new", "to_principal_id": pid})
        mail = client.message_pull()
        assert [m["id"] for m in mail] == [2], "新消息（sequence 2）可达"


def test_message_pull_missing_items_is_protocol_error(tmp_path):
    routes = {"/api/v4/message/list": lambda rec: (
        200, {"ok": True, "result": {"unexpected": True},
              "meta": {"request_id": "rq"}})}
    with pytest.raises(AgoraProtocolError):
        with with_server(routes, tmp_path) as combo:
            combo.client.message_pull()


def test_task_nudge_posts_note_then_nudge(tmp_path):
    """nudge(body)＝message.create（task 通道）＋task.nudge（无文字参数）。"""
    with with_server(None, tmp_path) as combo:
        result = combo.client.task_nudge("ag-000000000001", "stalled 催办")
    assert result == {"nudged": True}
    seq = [r["path"] for r in combo.server.fake.requests
           if r["path"].startswith(("/api/v4/message/", "/api/v4/task/"))]
    assert seq == ["/api/v4/message/create", "/api/v4/task/get",
                   "/api/v4/task/nudge"]
    create = next(r for r in combo.server.fake.requests
                  if r["path"] == "/api/v4/message/create")
    assert create["json"]["params"] == {"channel": "task", "kind": "note",
                                        "body": "stalled 催办",
                                        "task_id": "ag-000000000001"}
    nudge = next(r for r in combo.server.fake.requests
                 if r["path"] == "/api/v4/task/nudge")
    assert "body" not in nudge["json"]["params"], "4.0.0 nudge 无文字参数"


def test_task_cancel_busy_projection_and_force_wire(tmp_path):
    """F28 忙碌闸：409 state_conflict＋worker_busy 投影成 cancelled=0 应答；
    force 仅 True 时上送。"""
    with with_server(None, tmp_path) as combo:
        busy = combo.client.task_cancel("ag-000000000001")
        assert busy == {"cancelled": 0, "reason": "worker_busy",
                        "hint": "force:true"}
        forced = combo.client.task_cancel("ag-000000000001", force=True)
        assert forced["cancelled"] == 1
    cancels = [r["json"]["params"] for r in combo.server.fake.requests
               if r["path"] == "/api/v4/task/cancel"]
    assert "force" not in cancels[0]
    assert cancels[1]["force"] is True


def test_task_update_wire_shape(tmp_path):
    """verify 登记改写：dispatcher 牌＋patch 键 verify.cmd（4.0.0 运行面
    字段名）。"""
    with with_server(None, tmp_path) as combo:
        combo.client.task_update("ag-000000000001",
                                 verify_cmd="HX_TIDY_BASE=0f7b145e "
                                            "./container/build.sh check")
    reqs = [r for r in combo.server.fake.requests
            if r["path"] == "/api/v4/task/update"]
    assert len(reqs) == 1
    assert reqs[0]["token"] == DISPATCHER_TOKEN
    assert reqs[0]["json"]["params"] == {
        "task_id": "ag-000000000001", "expected_version": 3,
        "patch": {"verify.cmd": "HX_TIDY_BASE=0f7b145e "
                                "./container/build.sh check"}}


def test_root_task_update_uses_root_channel(tmp_path):
    """root 通道 verify 改写：root 牌 task.get＋task.update、零会话头。"""
    with with_server(None, tmp_path) as combo:
        combo.client.root_task_update("ag-000000000001", verify_cmd="true")
    reqs = [r for r in combo.server.fake.requests
            if r["path"] in ("/api/v4/task/get", "/api/v4/task/update")]
    assert [r["path"] for r in reqs] == ["/api/v4/task/get",
                                         "/api/v4/task/update"]
    assert all(r["token"] == ROOT_TOKEN for r in reqs)
    assert all(r["session"] is None for r in reqs), "root 无会话头"
    assert reqs[1]["json"]["params"]["patch"] == {"verify.cmd": "true"}


def test_reverify_wire_shape(tmp_path):
    with with_server(None, tmp_path) as combo:
        result = combo.client.reverify("ag-000000000001")
    assert result["outcome"] == "requeued"
    reqs = [r for r in combo.server.fake.requests
            if r["path"] == "/api/v4/task/reverify"]
    assert len(reqs) == 1
    assert reqs[0]["token"] == DISPATCHER_TOKEN
    assert reqs[0]["json"]["params"] == {"task_id": "ag-000000000001",
                                         "expected_version": 3}


def test_wiki_write_create_and_replace_versions(tmp_path):
    """wiki_write：缺席页 create（expected_version=0），在案页 replace
    （expected_version=页版本）。"""
    with with_server(None, tmp_path) as combo:
        combo.client.wiki_write("issue-specs/demo-repo-7.md", "# 规格\n正文")
        combo.client.wiki_write("issue-specs/existing.md", "覆盖")
    writes = [r["json"]["params"] for r in combo.server.fake.requests
              if r["path"] == "/api/v4/wiki/write"]
    assert writes[0] == {"path": "issue-specs/demo-repo-7.md",
                         "mode": "create", "content": "# 规格\n正文",
                         "expected_version": 0}
    assert writes[1] == {"path": "issue-specs/existing.md",
                         "mode": "replace", "content": "覆盖",
                         "expected_version": 4}


def test_wiki_write_rejection_surfaces_as_agora_rejected(tmp_path):
    """服务端 4xx（如 tasks/ 保护段拒写）映射 AgoraRejected——调用方按回
    退处置。"""
    routes = {"/api/v4/wiki/get": lambda rec: v4_error(
        403, "unauthorized", "保护段 tasks/ 仅 write_service_owned 可写")}
    with pytest.raises(AgoraRejected) as excinfo:
        with with_server(routes, tmp_path) as combo:
            combo.client.wiki_write("tasks/ag-1.md", "x")
    assert "保护段" in str(excinfo.value)


def test_doctor_passes_models_through(tmp_path):
    with with_server(None, tmp_path) as combo:
        payload = combo.client.doctor()
    assert payload["models"] == ["prov/m"]
    routes = {"/api/v4/system/status": lambda rec: (
        200, {"ok": True, "result": {"home": "/fake", "models": None},
              "meta": {"request_id": "rq"}})}
    with with_server(routes, tmp_path) as combo:
        payload = combo.client.doctor()
    assert "models" not in payload, "缺 models 不编造（缺席键）"


def test_poll_interval_returns_configured_float():
    client = AgoraClient(service_name="demo", home="/nonexistent",
                         poll_interval=30)
    assert client.poll_interval() == 30.0
    assert isinstance(client.poll_interval(), float)


def test_constructor_is_lazy(tmp_path):
    """构造不触网不读盘：home 不存在也能构造，首个调用才失败。"""
    client = make_client(str(tmp_path / "no-such-home"))
    assert client.poll_interval() == 15.0


# --- error mapping -----------------------------------------------------------


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409])
def test_4xx_is_rejected_with_server_error_text(tmp_path, status):
    def deny(rec):
        return v4_error(status, "denied", f"denied-{status}")
    routes = {"/api/v4/task/create": deny}
    with with_server(routes, tmp_path) as combo:
        with pytest.raises(AgoraRejected) as excinfo:
            combo.client.create_task(**task_payload())
    assert f"denied-{status}" in str(excinfo.value)
    assert str(status) in str(excinfo.value)
    assert excinfo.value.code == "denied"


@pytest.mark.parametrize("status", [500, 502, 503])
def test_5xx_is_unavailable(tmp_path, status):
    def boom(rec):
        return v4_error(status, "internal", "boom")
    routes = {"/api/v4/task/create": boom}
    with with_server(routes, tmp_path) as combo:
        with pytest.raises(AgoraUnavailable):
            combo.client.create_task(**task_payload())


def test_connection_refused_is_unavailable(tmp_path):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    dead_port = sock.getsockname()[1]
    sock.close()
    client = make_client(v4_home(tmp_path, dead_port))
    with pytest.raises(AgoraUnavailable):
        client.create_task(**task_payload())


def test_read_timeout_is_unavailable(tmp_path):
    def slow(rec):
        time.sleep(1.0)
        return 200, {"ok": True, "result": {}, "meta": {"request_id": "rq"}}
    routes = {"/api/v4/task/create": slow}
    with with_server(routes, tmp_path) as combo:
        combo.client.timeout_s = 0.3
        with pytest.raises(AgoraUnavailable):
            combo.client.create_task(**task_payload())


@pytest.mark.parametrize("payload", [
    b"<html>some other app</html>",  # non-JSON body
    b"[1, 2]",                       # JSON, not an object
    b'"text"',                       # JSON, not an object
    b"null",                         # JSON, not an object
    b'{"ok": false, "error": {"code": "x"}}',  # 200 失败信封＝协议错乱
], ids=["html", "array", "string", "null", "false-envelope"])
def test_200_non_success_is_protocol_error(tmp_path, payload):
    routes = {"/api/v4/task/create": lambda rec: (200, payload)}
    with with_server(routes, tmp_path) as combo:
        with pytest.raises(AgoraProtocolError):
            combo.client.create_task(**task_payload())


def test_exception_texts_never_leak_tokens(tmp_path):
    """服务端 error 文本回显收到的牌值时，异常消息也必须零牌泄漏。"""
    routes = {
        "/api/v4/task/create": lambda rec: v4_error(
            400, "bad_token", f"bad token {rec['token']}"),
        "/api/v4/system/status": lambda rec: v4_error(
            502, "gateway", f"gateway saw {rec['token']}"),
    }
    with with_server(routes, tmp_path) as combo:
        with pytest.raises(AgoraRejected) as rejected:
            combo.client.create_task(**task_payload())
        with pytest.raises(AgoraUnavailable) as unavailable:
            combo.client.doctor()
    assert ROOT_TOKEN not in str(rejected.value)
    assert DISPATCHER_TOKEN not in str(rejected.value)
    assert DISPATCHER_TOKEN not in str(unavailable.value)


def test_service_discovery_failures_are_unavailable(tmp_path):
    """service.json/root.json 缺失、坏形、v3 形状、backend 非 v4、
    token_file 越界——一律 AgoraUnavailable。"""
    with pytest.raises(AgoraUnavailable):
        make_client(str(tmp_path / "nowhere")).doctor()

    def write_home(service, root_descriptor, token=ROOT_TOKEN):
        return v4_home(tmp_path, 1, root_token=token, service=service,
                       root_descriptor=root_descriptor)

    bad_homes = [
        write_home({"port": 1}, None),                       # v3 两键形状
        write_home(None, {"version": 1, "principal_id": "p",
                          "session_id": None, "role": "root"}),  # 四键 root.json
        write_home(None, {"version": 1, "principal_id": "p",
                          "session_id": None, "role": "root",
                          "token_file": "../etc/passwd"}),   # 越界 token_file
        write_home(None, {"version": 1, "principal_id": "p",
                          "session_id": None, "role": "root",
                          "token_file": "bootstrap/x.token"}),
    ]
    for home in bad_homes[:2]:
        with pytest.raises(AgoraUnavailable):
            make_client(home).doctor()
    # v3 backend 旗（service.json 七键但 backend 标 v3）
    v3flagged = v4_home(tmp_path, 1, service={
        "backend": "v3", "api_version": 3, "url": "http://127.0.0.1:1",
        "port": 1, "pid": 1, "version": "3", "started_at_ms": 1})
    with pytest.raises(AgoraUnavailable):
        make_client(v3flagged).doctor()
    with pytest.raises(AgoraUnavailable):
        make_client(bad_homes[2]).doctor()
    # token_file 指向不存在的文件
    with pytest.raises(AgoraUnavailable):
        make_client(bad_homes[3]).doctor()


def test_illegal_token_characters_rejected_before_header(tmp_path):
    """牌值含 header 非法字符（内嵌换行）在客户端入口即拒：putheader 的
    ValueError repr 含牌值，穿透 _scrub 泄牌（终闸 C 册 finding）。"""
    def leaky_issue(rec):
        # 签发视图合法，但写盘的 dispatcher 牌带换行——客户端入口须拒
        view = combo.server.fake._h_api_v4_credential_issue(rec)[1]["result"]
        token_path = Path(combo.client.home) / view["token_file"]
        token_path.write_text("dispatcher-tok\nEvil: x", "utf-8")
        return 200, {"ok": True, "result": view,
                     "meta": {"request_id": "rq"}}

    routes = {"/api/v4/credential/issue": leaky_issue}
    with with_server(routes, tmp_path) as combo:
        with pytest.raises(AgoraUnavailable) as excinfo:
            combo.client.create_task(**task_payload())
    assert "Evil" not in str(excinfo.value), "牌值非法字符不得入异常文本"

    # root 牌文件内嵌换行：发现层即 AgoraUnavailable
    home = tmp_path / "plaza2"
    agora = home / ".agora"
    agora.mkdir(parents=True)
    (agora / "service.json").write_text(json.dumps(
        {"backend": "v4", "api_version": 4, "url": "http://127.0.0.1:1",
         "port": 1, "pid": 1, "version": "4.0.0", "started_at_ms": 1}),
        "utf-8")
    (agora / "root.json").write_text(json.dumps(
        {"version": 1, "principal_id": "pr-root-bootstrap", "session_id": None,
         "role": "root", "token_file": "bootstrap/root/credential.token"}),
        "utf-8")
    token_path = home / "bootstrap" / "root" / "credential.token"
    token_path.parent.mkdir(parents=True)
    token_path.write_text("root-tok\nEvil: y", "utf-8")
    with pytest.raises(AgoraUnavailable):
        make_client(str(home)).doctor()


# --- parse_root_token (v3 两形兼容工具面；v4 迁移后无生产调用方，
# health_digest 已改走 AgoraClient 签牌链——保留作旧部署工件兼容与测试锚) ---


def test_parse_root_token_two_forms():
    assert parse_root_token("plain\n") == "plain"
    assert parse_root_token('{"token": "tok"}') == "tok"
    assert parse_root_token("123456") == "123456"  # 纯数字明文
    for bad in ['{"token": 5}', '{"token": null}', "{}", '{"other": "x"}']:
        with pytest.raises(ValueError):
            parse_root_token(bad)


# --- port/base discovery cache invalidation (ag-ac5771 缺陷2) -----------------


def test_client_follows_service_json_port_change_after_refused(tmp_path):
    """ag-ac5771 缺陷2：agorad 重启换端口（service.json 变更）后，长跑
    daemon 客户端持旧端口缓存曾经终身制。拒连必须失效端口/base 发现缓存
    并重发现一次：下次调用自动跟随新端口成功；dispatcher 牌缓存不动
    （凭据绑定 home 账本，零重签）。"""
    fake = FakeAgoraV4(tmp_path / "plaza")
    with fake_agora(fake) as old_server:
        home = v4_home(tmp_path, old_server.server_address[1])
        client = make_client(home)
        assert len(client.message_pull()) == 1  # 首连成功（发现+签发）
    old_port = old_server.server_address[1]
    # 占死旧端口：新 server 必拿不同端口（确定性）。SO_REUSEADDR——旧
    # server 已关连接的服务端 socket 残留 TIME_WAIT 时不致 EADDRINUSE。
    blocker = socket.socket()
    blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    blocker.bind(("127.0.0.1", old_port))
    try:
        with fake_agora(fake) as new_server:
            assert new_server.server_address[1] != old_port
            service = json.loads(
                (Path(home) / ".agora" / "service.json").read_text())
            service["port"] = new_server.server_address[1]
            service["url"] = f"http://127.0.0.1:{service['port']}"
            (Path(home) / ".agora" / "service.json").write_text(
                json.dumps(service), "utf-8")
            assert client.message_pull() == [], \
                "拒连后自动失效端口缓存、跟随 service.json 新端口（水位内无新消息＝空表）"
        issues = [r for r in fake.requests
                  if r["path"] == "/api/v4/credential/issue"]
        assert len(issues) == 1, \
            "dispatcher 牌缓存不动：拒连只失效端口/base 发现缓存"
    finally:
        blocker.close()


def test_vanished_service_json_on_reconnect_is_unavailable(tmp_path):
    """ag-ac5771 缺陷2测试锚：拒连触发重发现时 service.json 已消失——仍按
    AgoraUnavailable（发现失败口径不变）。"""
    fake = FakeAgoraV4(tmp_path / "plaza")
    with fake_agora(fake) as server:
        home = v4_home(tmp_path, server.server_address[1])
        client = make_client(home)
        client.message_pull()
    os.unlink(os.path.join(home, ".agora", "service.json"))
    with pytest.raises(AgoraUnavailable):
        client.message_pull()
