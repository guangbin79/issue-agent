"""agora HTTP 服务客户端——agents-agora 4.0.0（API v4）。

已移植到 4.0.0：发现、签牌、信封与十三个动作全部说 v4；调用方
（orchestrator/monitor/router/approval）接口零改动，v4 与调用方期望的
差异由本客户端在内部吸收（调用方迁移属下一单）。

服务发现（显式 home，绝不读 AGORA_HOME）：<home>/.agora/service.json
恰七键且 backend=="v4"（v3 形状＝发现失败）；<home>/.agora/root.json
恰五键 descriptor（{version, principal_id, session_id, role,
token_file}），root 牌＝token_file 指向的文件（home 相对路径）。构造
惰性：不触网、不读盘，首个 API 调用才做发现。

凭据两段：root 牌仅用于签发/绑定 dispatcher 身份（credential.issue →
session.get 取 binding 版本（无绑定即 0）→ session.bind 代绑 → 从
issue 视图的 token_file 读牌；一个客户端实例恰签发一次，进程内缓存）；
此后任务面（create/dispatch/board/post/message_pull/doctor/deliver/
wiki_write/reverify）全部携 dispatcher 牌＋X-Agora-Session-Id，root 牌
不再出现。

身份稳定映射（跨重启不变）：session_id＝"svc-"+服务名 slug；principal
经确定性 operation_id（"issue-dispatcher-"+slug）由服务幂等生成。4.0.0
的委派签发要求 principal 先存在——显式给「服务名派生的 pid」在全新
home 必 409 state_conflict（principal 不存在，不可委派），故以服务名
派生的幂等键替代派生 pid：同键重放恒返首个 principal（operation 账本
跨重启重放，F324 契约），稳定性等价。

信封：POST /api/v4/<resource>/<action>，体 {request_id, operation_id,
params}，头 Authorization: Bearer <牌>（dispatcher 另携
X-Agora-Session-Id）。幂等按 (principal, action, operation_id)＋同载荷；
同键异载荷＝idempotency_conflict。client_key 作 create 的幂等键：
task 面的 operation_id 落 store canonical 路径段，白字符集
[0-9A-Za-z][0-9A-Za-z._@+-]*（':' 为保留分隔符、'%' 等编码字符同样
非法）——已在白字符集内的键原样用作 operation_id；含冒号等字符的键
确定性映射 "k-<sha256[:32]>"：同键重试取回同一个任务的语义保持。

错误三分类（调用方按类处置；消息形状保留 "{path} -> HTTP {code}: …"，
monitor 的 404 判别正则依赖它）：
  - AgoraUnavailable：拒连/超时/5xx/服务发现失败
  - AgoraRejected：HTTP 4xx（消息含服务端 code/message；.code/.details
    附带原始错误码与明细）
  - AgoraProtocolError：200 但响应非 JSON 对象/非标准信封
任何异常文本不得含 root/dispatcher 牌值（服务端回显也照样抹掉）。

已知吸收点（与调用方原读法一一对应）：
  - board(tid)＝task.get＋补 created/last_seen（秒，由毫秒换算）；
    board()＝task.list(view=board)。in_gate 在 4.0.0 无对应字段，不伪造。
  - cancel：4.0.0 以 409 state_conflict＋details.reason=worker_busy 表达
    「对方正忙」——投影回调用方认得的 {cancelled: 0, reason, hint}。
  - check_mail：不走 message.pull（服务端游标制，不 ack 会饿死 50 条后
    的最新消息）——message.list（to=self＋sequence 键集水位）无损投影，
    重启水位归零全量重放＝at-least-once；行内 task_id 改名 task，id 换
    int sequence（调用方按 int 比较去重），原串留 message_id 键。
  - nudge(body)：message.create（task 通道）＋task.nudge（4.0.0 的
    task.nudge 无文字参数）。
  - doctor：system.status；models 为三键折叠形——解包取 value 成字符串
    列表，缺供就不带该键，不编造。
  - root 通道的 verify 改写保留：root 牌 task.get 取 version →
    task.update（patch 键 verify.cmd）。
  - wiki_write：先 wiki.get 取 expected_version，再 create/replace。
"""

import hashlib
import http.client
import json
import re
import secrets
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


class AgoraUnavailable(RuntimeError):
    """agora 服务不可达或不可用（拒连/超时/5xx/服务发现失败）。"""

    def __init__(self, message, code=None, details=None):
        super().__init__(message)
        self.code = code
        self.details = details


class AgoraRejected(RuntimeError):
    """agora 拒绝请求（HTTP 4xx），消息含服务端 error 文本。"""

    def __init__(self, message, code=None, details=None):
        super().__init__(message)
        self.code = code
        self.details = details


class AgoraProtocolError(RuntimeError):
    """agora 返回 200 但响应不是 JSON 对象/标准信封。"""


def parse_root_token(raw):
    """root 牌文件原文 → 牌值。两形兼容：JSON 对象 {"token": ...}（旧
    authsvc 形）按键取；其余（含 JSON 解析失败）按明文 strip（v4 部署
    的 token_file 内容即明文）。
    shortcut: v4 迁移后无生产调用方（health_digest 已改走签牌链，4.0.0
    的发现面不再产 root.token 明文文件）——保留作 v3 工件兼容工具面与
    既有测试锚，外部工具读旧部署时仍可用；上游弃 v3 工件后可删。"""
    text = raw.strip()
    try:
        cred = json.loads(text)
    except ValueError:
        cred = None
    except RecursionError as exc:  # 深嵌套坏形不是 ValueError 子类——就地归入 fail-closed 通道
        raise ValueError("root token JSON too deeply nested") from exc
    if isinstance(cred, dict):
        if not isinstance(cred.get("token"), str):
            raise ValueError("root token JSON lacks string token")
        return cred["token"]
    return text


def _checked_token(token, error_cls, where):
    """牌值入客户端前的信任边界校验：可打印 ASCII 且无空白。

    非法 header 值会让 http.client 在 putheader 抛 ValueError（消息含牌值
    repr）且不在 _call 捕获面——在入口拒绝，牌值永远到不了 header。"""
    if not token or not all(0x21 <= ord(c) <= 0x7E for c in token):
        raise error_cls(f"{where}: token is missing or has illegal characters")
    return token


# 4.0.0 工件形状闸（serverv4 单源）：service.json 恰七键、root.json 恰五键
_SERVICE_KEYS = {"backend", "api_version", "url", "port", "pid", "version",
                 "started_at_ms"}
_ROOT_KEYS = {"version", "principal_id", "session_id", "role", "token_file"}


# principal/session 段与 operation_id 的白字符集（服务端 store canonical
# 路径段同款；task 面 operation_id 另禁 ':'——store ident 保留分隔符）
_OP_ID_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._@+-]*\Z")


def _operation_id(client_key):
    """client_key → create 幂等键：白字符集内的键原样（跨重启确定）；含
    冒号等字符的键映射 "k-<sha256[:32]>"（同键同映射，语义保持）。"""
    key = str(client_key)
    if _OP_ID_RE.match(key):
        return key
    return "k-" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]


def _slug(name):
    """服务名 → 合法 id 段（白字符集外字符折叠为 _；非法首字符剥除）。"""
    s = re.sub(r"[^0-9A-Za-z._@+-]", "_", str(name))
    s = re.sub(r"^[^0-9A-Za-z]+", "", s)
    return s or "svc"


class _Unset:
    """session_id 显式 None（root 牌无会话）与「缺省＝dispatcher 会话」
    的区分哨兵。"""


_UNSET = _Unset()


class AgoraClient:
    """绑定一个 service 身份的 agora 任务面客户端（构造惰性）。"""

    def __init__(self, service_name, home, poll_interval=15, timeout_s=10):
        self.service_name = service_name
        self.home = home
        self._poll_s = max(1, int(poll_interval))
        self.timeout_s = timeout_s
        self._discovery = None  # (base_url, root_token)——元组单写（B1：双属
        #        # 性赋值有撕读窗，None 根牌会反入 _cred_lock 自死锁）
        self._dispatcher_token = None
        self._session_id = None
        self._principal_id = None
        self._mail_watermark = 0  # message_pull 的进程内键集水位（重启归零重放）
        self._cred_lock = threading.Lock()  # monitor/turn 并发：恰签发一次
        # ag-ac5771 R1 #2：_base/_root_token 成对写锁（勿用 _cred_lock——
        # _ensure_dispatcher_token 持锁调 _discover 再取本锁会自锁）
        self._discover_lock = threading.Lock()

    def poll_interval(self) -> float:
        """monitor 轮询间隔（秒）。"""
        return float(self._poll_s)

    # ---- 服务发现与凭据 ----

    def _read_service(self):
        """读 service.json + root.json（不落缓存）。失败一律
        AgoraUnavailable（v3 形状工件同样在此 fail-closed）。"""
        agora_dir = Path(self.home) / ".agora"
        try:
            service = json.loads(
                (agora_dir / "service.json").read_text(encoding="utf-8"))
            if not isinstance(service, dict) or set(service) != _SERVICE_KEYS:
                raise ValueError(
                    "service.json shape is not v4 (expected exactly "
                    f"{sorted(_SERVICE_KEYS)})")
            if service["backend"] != "v4":
                raise ValueError('service.json backend is not "v4"')
            url = service["url"]
            parts = urllib.parse.urlsplit(url) if isinstance(url, str) else None
            # 回环围栏（C1）：牌值只发往本机——v3 由 127.0.0.1 字面量结构性
            # 保证，v4 的 url 是发现面工件，闸在同一点位重建
            if (parts is None or parts.scheme != "http"
                    or parts.hostname not in ("127.0.0.1", "localhost", "::1")):
                raise ValueError(
                    f"service.json url is not a loopback http URL: {url!r}")
            root_token = self._read_root_token(agora_dir)
        except (OSError, ValueError, KeyError, TypeError,
                RecursionError) as exc:  # C4：深嵌套坏 JSON 与 v3 同归发现失败
            raise AgoraUnavailable(
                f"agora service discovery failed under {self.home}: "
                f"{type(exc).__name__}") from exc
        return url.rstrip("/"), root_token

    def _read_root_token(self, agora_dir):
        """root.json descriptor → root 牌（token_file home 相对）。"""
        descriptor = json.loads(
            (agora_dir / "root.json").read_text(encoding="utf-8"))
        if not isinstance(descriptor, dict) or set(descriptor) != _ROOT_KEYS:
            raise ValueError(
                "root.json shape is not v4 (expected exactly "
                f"{sorted(_ROOT_KEYS)})")
        token_file = descriptor["token_file"]
        if (not isinstance(token_file, str) or not token_file
                or token_file.startswith("/") or "\\" in token_file
                or any(p in ("", ".", "..") for p in token_file.split("/"))):
            raise ValueError(f"root.json token_file is invalid: {token_file!r}")
        token = (Path(self.home) / token_file).read_text(encoding="utf-8")
        return _checked_token(token.strip(), AgoraUnavailable,
                              f"agora root token under {self.home}")

    def _discover(self):
        """读 service.json + root.json（首次一次，进程内缓存；元组单写）。"""
        pair = self._discovery
        if pair is None:
            with self._discover_lock:
                pair = self._discovery
                if pair is None:  # 双检：并发首发现只落一次
                    pair = self._read_service()
                    self._discovery = pair  # 单属性成对写（无撕读窗）
        return pair[1]

    def _issue_dispatcher(self):
        """签发链（credential.issue → session.get → session.bind → 读牌），
        网络面在 _cred_lock 外执行——并发双发由服务端幂等键兜底（同 op
        重放同视图、bind 同键同载荷重放），恰一枚牌生效由锁内单写保证。"""
        root_token = self._discover()
        slug = _slug(self.service_name)
        session_id = "svc-" + slug
        # 委派签发要求 principal 先存在（全新 home 必拒），身份稳定性由
        # 服务名派生的确定性幂等键保证（见模块 docstring）
        view = self._action(
            "credential", "issue",
            {"role": "dispatcher", "session_id": session_id},
            mutation=True,
            operation_id="issue-dispatcher-" + slug,
            token=root_token, session_id=None)
        principal_id = view.get("principal_id")
        token_file = view.get("token_file")
        pointer_file = view.get("pointer_file")
        for name, value in (("principal_id", principal_id),
                            ("token_file", token_file),
                            ("pointer_file", pointer_file)):
            if not isinstance(value, str) or not value:
                raise AgoraProtocolError(
                    f"credential issue -> response missing {name}")
        token = self._read_token_file(token_file, "dispatcher credential")
        binding = self._read_binding(root_token, principal_id)
        version = 0
        bound = False
        if binding is not None:
            version = binding.get("version")
            if not isinstance(version, int) or isinstance(version, bool):
                raise AgoraProtocolError(
                    "session get -> response missing binding version")
            bound = (binding.get("active") is True
                     and binding.get("session_id") == session_id)
        if not bound:
            self._action(
                "session", "bind",
                {"principal_id": principal_id,
                 "session_id": session_id,
                 "expected_binding_version": version,
                 "pointer_file": pointer_file},
                mutation=True, operation_id="bind-dispatcher-" + slug,
                token=root_token, session_id=None)
        return token, session_id, principal_id

    def _ensure_dispatcher_token(self):
        """签发/取回 dispatcher 牌（恰一次生效；网络 IO 在锁外，B3）。"""
        with self._cred_lock:
            if self._dispatcher_token is not None:
                return self._dispatcher_token
        token, session_id, principal_id = self._issue_dispatcher()
        with self._cred_lock:
            if self._dispatcher_token is None:
                self._session_id = session_id
                self._principal_id = principal_id
                self._dispatcher_token = token
            return self._dispatcher_token

    def _read_token_file(self, rel, what):
        """home 相对 token_file 读取：穿越闸（C2，与 root.json 侧同闸）＋
        OSError 归 AgoraUnavailable（B2，不逃逸三分类）＋牌值入口校验。"""
        if (not isinstance(rel, str) or not rel or rel.startswith("/")
                or "\\" in rel
                or any(p in ("", ".", "..") for p in rel.split("/"))):
            raise AgoraUnavailable(f"{what} token_file is invalid: {rel!r}")
        try:
            token = (Path(self.home) / rel).read_text(
                encoding="utf-8").strip()
        except (OSError, ValueError) as exc:
            # ValueError：NUL 字节路径/非 UTF-8 文件（UnicodeDecodeError
            # 子类）——服务端坏数据同归不可用（第 2 轮 F-1）
            raise AgoraUnavailable(
                f"{what} token file unreadable: {type(exc).__name__}") from exc
        return _checked_token(token, AgoraUnavailable, f"{what} token")

    def _read_binding(self, root_token, principal_id):
        """session.get：binding 缺席（not_found）映射 None＝版本 0 面。"""
        try:
            return self._action("session", "get",
                                {"principal_id": principal_id},
                                token=root_token, session_id=None)
        except AgoraRejected as exc:
            if exc.code == "not_found":
                return None
            raise

    # ---- 传输 ----

    def _scrub(self, text):
        """抹掉已知牌值：异常文本零牌泄漏（含服务端回显场景）。"""
        root_token = self._discovery[1] if self._discovery else None
        for token in (root_token, self._dispatcher_token):
            if token:
                text = text.replace(token, "***")
        return text

    def _scrub_value(self, value):
        """递归抹牌（C3：err details/code 挂异常属性前同过 _scrub 词表）。"""
        if isinstance(value, str):
            return self._scrub(value)
        if isinstance(value, dict):
            return {k: self._scrub_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self._scrub_value(v) for v in value]
        return value

    def _call(self, path, body, token, session_id, _rediscover=True):
        """单发 HTTP：信封已由 _action 组好；错误三分类投影。"""
        discovery = self._discovery
        base_used = discovery[0] if discovery else None  # 终闸B S1：重发判定基准＝本次实发 base
        headers = {"Content-Type": "application/json",
                   "Authorization": "Bearer " + token}
        if session_id is not None:
            headers["X-Agora-Session-Id"] = session_id
        request = urllib.request.Request(
            base_used + path, data=json.dumps(body).encode("utf-8"),
            headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request,
                                        timeout=self.timeout_s) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:  # 先于 OSError（其子类）
            err_code, err_message, err_details = self._error_body(exc)
            message = self._scrub(
                f"{path} -> HTTP {exc.code}: {err_code}: {err_message}")
            err_code = self._scrub(err_code)
            err_details = self._scrub_value(err_details)
            if 400 <= exc.code < 500:
                raise AgoraRejected(message, code=err_code,
                                    details=err_details) from exc
            raise AgoraUnavailable(message, code=err_code,
                                   details=err_details) from exc
        except (OSError, http.client.HTTPException) as exc:
            # URLError/拒连/读超时/截断（IncompleteRead 非 OSError 子类，并入
            # 同分类）。ag-ac5771 缺陷2：拒连可能是 agorad 重启换端口
            # （service.json 变更）而 base 发现缓存终身制——重读
            # service.json，对本次实发 base 确变才失效缓存重发一次
            # （R1 #1：同址瞬断/读超时已可能送达服务端，重发＝双发非幂等
            # POST；5xx 同理不在此支）。dispatcher 牌缓存不动（凭据绑定
            # home 账本，不随端口失效）。
            # shortcut: 读超时等已送达形态与端口变更共窗时仍重发一次（双发面
            # 有界：dispatch 被服务端拒、post 重复留言）；要更强保证需按异常
            # 形态区分预发/后发失败，urllib 异常形状跨版本不稳定故不做。
            if _rediscover and base_used is not None:
                try:
                    pair = self._read_service()
                except AgoraUnavailable as disc_exc:
                    # R1 #4：保留原连接语境（journal 只打 str(exc)）
                    raise AgoraUnavailable(self._scrub(
                        f"{path} unreachable: {exc}; "
                        f"rediscovery failed: {disc_exc}")) from exc
                with self._discover_lock:  # 成对写（R1 #2）：与 _discover 同锁
                    url_changed = pair[0] != base_used
                    if url_changed:
                        self._discovery = pair  # 元组单写
                if url_changed:
                    if token != self._dispatcher_token:
                        # root 牌调用改携新牌重发（终闸 C：旧 root 牌已随
                        # 换牌出 _scrub 词表，服务端回显即泄漏）
                        token = self._discovery[1]
                    return self._call(path, body, token, session_id,
                                      _rediscover=False)
            raise AgoraUnavailable(self._scrub(
                f"{path} unreachable: {exc}")) from exc
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise AgoraProtocolError(self._scrub(
                f"{path} -> 200 response is not JSON: "
                f"{raw[:120].decode('utf-8', 'replace')!r}")) from exc
        if not isinstance(payload, dict):
            raise AgoraProtocolError(
                f"{path} -> 200 response is not a JSON object: "
                f"{type(payload).__name__}")
        return payload

    def _error_body(self, exc):
        """4xx/5xx 错误体投影：(code, message, details)；读断降级占位。"""
        try:
            raw = json.loads(exc.read().decode("utf-8", "replace"))
            error = raw.get("error") if isinstance(raw, dict) else None
            if isinstance(error, dict):
                return (error.get("code") or f"http-{exc.code}",
                        error.get("message") or str(exc.reason),
                        error.get("details"))
        except (ValueError, AttributeError, OSError,
                http.client.HTTPException, RecursionError):
            # RecursionError：深嵌套错误体（RuntimeError 族，非 ValueError
            # 子类）——降级占位不裸逃三分类（第 2 轮 F-2）
            pass  # 取错体失败不遮蔽原状态码
        return f"http-{exc.code}", str(exc.reason), None

    def _action(self, resource, action, params, mutation=False,
                operation_id=None, token=None, session_id=_UNSET):
        """信封组装＋发信＋解包：返回 result；读操作免 operation_id；
        变更缺省落随机 operation_id（无幂等意图的变动面）。token 缺省
        ＝dispatcher 牌（惰性签发）。"""
        body = {"request_id": "rq-" + secrets.token_hex(8),
                "params": {} if params is None else params}
        if mutation:
            body["operation_id"] = operation_id or ("op-" + secrets.token_hex(8))
        elif operation_id is not None:
            body["operation_id"] = operation_id
        # token 先于 session 解析：首个任务面的签发链会同时落 session_id
        if token is None:
            token = self._ensure_dispatcher_token()
        if session_id is _UNSET:
            session_id = self._session_id
        path = f"/api/v4/{resource}/{action}"
        payload = self._call(path, body, token, session_id)
        if payload.get("ok") is not True or "result" not in payload:
            raise AgoraProtocolError(
                self._scrub(f"{path} -> 200 response is not a success "
                            f"envelope: {json.dumps(payload)[:120]}"))
        return payload["result"]

    def _task_row(self, tid, token=None, session_id=_UNSET):
        """task.get → 全行＋版本（每个变更前的乐观锁读）。"""
        row = self._action("task", "get", {"task_id": tid}, token=token,
                           session_id=session_id)
        version = row.get("version") if isinstance(row, dict) else None
        if not isinstance(version, int) or isinstance(version, bool):
            raise AgoraProtocolError(
                f"/api/v4/task/get -> response missing version for {tid}")
        return row, version

    # ---- 任务面（全部携 dispatcher 牌）----

    def create_task(self, *, goal, project_dir, target_branch, verify_cmd,
                    model, title, client_key, deliverable="external_branch",
                    after=None, verify_base_exempt=None,
                    review_cmd=None) -> str:
        execution = {}
        if model is not None:
            execution["model"] = model
        if project_dir is not None:
            execution["project_dir"] = project_dir
        if after is not None:  # 4.0.0 after 是前驱序列（至多 1），None 不含键
            execution["after"] = [after]
        verify = {"cmd": verify_cmd}
        if review_cmd:  # F114 门审：非空才上送（None/空＝协议锚路径）
            verify["review_cmd"] = review_cmd
        if verify_base_exempt is not None:  # F107：仅显式设置才上送
            verify["verify_base_exempt"] = verify_base_exempt
        delivery = {"deliverable": deliverable}
        if target_branch is not None:
            delivery["target_branch"] = target_branch
        params = {"goal": goal, "execution": execution, "verify": verify,
                  "delivery": delivery}
        if title:
            params["title"] = title
        # 幂等键＝client_key 的确定性映射（服务端 operation_id 白字符集
        # 有限制，见模块 docstring 与 _operation_id）
        operation_id = _operation_id(client_key)
        try:
            row = self._action("task", "create", params, mutation=True,
                               operation_id=operation_id)
        except AgoraRejected as exc:
            if exc.code != "idempotency_conflict":
                raise
            # 同键载荷漂移（调用方恢复轮重算的 title 等漂移——v4 严格
            # 同键同载荷）：按 create_operation_id 取回既有任务，v3 的
            # 「同键取回」语义保持；取不回才如实拒绝
            tid = self._find_task_by_create_key(operation_id)
            if tid is not None:
                return tid
            raise
        tid = row.get("id") if isinstance(row, dict) else None
        if not isinstance(tid, str) or not tid:
            raise AgoraProtocolError(
                "/api/v4/task/create -> 200 response missing task id")
        return tid

    def _find_task_by_create_key(self, operation_id):
        """按 create_operation_id 检索既有任务（detail 视图全字段投影）。
        分页收齐；找不到返回 None（键确属新单时不会走到这里）。"""
        page_token = None
        for _page in range(100):  # 页数帽（B4）：服务端分页环病时按协议错收口
            params = {"view": "detail", "limit": 50}
            if page_token is not None:
                params["page_token"] = page_token
            page = self._action("task", "list", params)
            items = page.get("items") if isinstance(page, dict) else None
            if not isinstance(items, list):
                raise AgoraProtocolError(
                    "/api/v4/task/list -> 200 response missing items list")
            for row in items:
                if isinstance(row, dict) \
                        and row.get("create_operation_id") == operation_id \
                        and isinstance(row.get("id"), str):
                    return row["id"]
            page_token = page.get("next_page_token")
            if not page_token:
                return None
        raise AgoraProtocolError(
            "/api/v4/task/list -> pagination did not terminate")

    def dispatch(self, tid) -> None:
        _, version = self._task_row(tid)
        self._action("task", "dispatch",
                     {"task_id": tid, "expected_version": version},
                     mutation=True)

    def task_update(self, tid, verify_cmd) -> None:
        """verify 命令登记/改写（dispatcher 牌＝建单身份；服务端语义：
        登记即锁定；worker 角色全局永拒）。"""
        _, version = self._task_row(tid)
        self._action("task", "update",
                     {"task_id": tid, "patch": {"verify.cmd": verify_cmd},
                      "expected_version": version},
                     mutation=True)

    def root_task_update(self, tid, verify_cmd) -> None:
        """root 牌 verify 改写——评论批准执行器的唯一执行面（root 牌直接
        来自服务发现，不经签牌链；root 无 session，不携会话头）。"""
        root_token = self._discover()
        _, version = self._task_row(tid, token=root_token, session_id=None)
        self._action("task", "update",
                     {"task_id": tid, "patch": {"verify.cmd": verify_cmd},
                      "expected_version": version},
                     mutation=True, token=root_token, session_id=None)

    def task_nudge(self, tid, body) -> dict:
        """催办＝留言（task 通道 note，携带提示文本）＋ task.nudge（4.0.0
        无文字参数；返回 {"nudged": bool, "reason": ...}）。"""
        self._action("message", "create",
                     {"channel": "task", "kind": "note", "body": body,
                      "task_id": tid},
                     mutation=True)
        _, version = self._task_row(tid)
        return self._action("task", "nudge",
                            {"task_id": tid, "expected_version": version},
                            mutation=True)

    def task_cancel(self, tid, force=False) -> dict:
        """task_cancel（dispatcher 身份可取消自己名下任务）。F28 忙碌闸：
        4.0.0 以 409 state_conflict＋details.reason=worker_busy 表达对方
        正忙——投影回调用方认得的应答（cancelled=0＋reason，由调用方决
        定是否携 force 重试）；force 仅 True 时上送。"""
        _, version = self._task_row(tid)
        params = {"task_id": tid, "expected_version": version}
        if force:
            params["force"] = True
        try:
            row = self._action("task", "cancel", params, mutation=True)
        except AgoraRejected as exc:
            details = exc.details if isinstance(exc.details, dict) else {}
            if exc.code == "state_conflict" \
                    and details.get("reason") == "worker_busy":
                return {"cancelled": 0, "reason": "worker_busy",
                        "hint": "force:true"}
            raise
        return {"cancelled": 1, "task": row}

    def board(self, tid=None) -> dict:
        if tid is None:
            return self._action("task", "list", {"view": "board"})
        row, _ = self._task_row(tid)
        # 调用方读秒制 created/last_seen（v4 只给毫秒）——换算补键；
        # in_gate 在 4.0.0 无对应字段，不伪造
        created = row.get("created_at_ms")
        updated = row.get("updated_at_ms")
        row = dict(row)
        row["created"] = (created / 1000.0) if isinstance(created, int) else 0.0
        row["last_seen"] = (updated / 1000.0) if isinstance(updated, int) \
            else 0.0
        return {"task": row}

    def deliver(self, tid, outcome, commit, base=None, reason="") -> dict:
        _, version = self._task_row(tid)
        params = {"task_id": tid, "expected_version": version,
                  "outcome": outcome, "commit": commit}
        if base is not None:  # None 不含键（non_ff 必携 40 位 base）
            params["base"] = base
        if reason:
            params["reason"] = reason
        return self._action("task", "deliver", params, mutation=True)

    def reverify(self, tid) -> dict:
        """done 驻留任务重排回验证门（dispatcher 牌＝deliver 同通道；
        服务端仅 done 非 in_gate 驻留可重排，worker 角色全局永拒）。"""
        _, version = self._task_row(tid)
        return self._action("task", "reverify",
                            {"task_id": tid, "expected_version": version},
                            mutation=True)

    def completion_in_gate(self, tid) -> bool:
        """完成流程是否在飞（in_gate 正源，agorad completion_gate.in_gate
        同口径：done 前提由调用方核对，这里只判运行记录）——workflow.list
        按 name=completion＋在飞 state 逐态翻页（服务端 list 无 task_id
        过滤，行 task_id 客户端过滤）。任一在飞 run 属本任务＝True。
        读失败原样上抛三分类（调用方定夺兜底，不吞）。"""
        for state in ("pending", "running", "waiting"):
            page_token = None
            for _page in range(100):  # 页数帽：分页环病按协议错收口
                params = {"name": "completion", "state": state, "limit": 50}
                if page_token is not None:
                    params["page_token"] = page_token
                page = self._action("workflow", "list", params)
                items = page.get("items") if isinstance(page, dict) else None
                if not isinstance(items, list):
                    raise AgoraProtocolError(
                        "/api/v4/workflow/list -> 200 response missing "
                        "items list")
                for row in items:
                    if isinstance(row, dict) and row.get("task_id") == tid:
                        return True
                page_token = page.get("next_page_token")
                if not page_token:
                    break
            else:
                raise AgoraProtocolError(
                    "/api/v4/workflow/list -> pagination did not terminate")
        return False

    def post(self, tid, kind, body) -> None:
        self._action("message", "create",
                     {"channel": "task", "kind": kind, "body": body,
                      "task_id": tid},
                     mutation=True)

    def message_pull(self) -> list:
        """收件箱拉取（v4 inbox 的无损投影，A1）。

        4.0.0 的 message.pull 是服务端游标制（sequence>last_ack，单页上限
        50），确认游标只经 message.ack 推进——客户端不 ack（v3 语义：消息
        不丢，重复由调用方幂等消化），游标冻结会把 50 条之后的最新消息
        永久饿死，故走 message.list（to=self＋sequence 键集水位）翻页收齐
        新消息；水位是进程内的，重启归零全量重放＝at-least-once，与 v3
        check_mail 语义一致。行投影：task_id 改名 task；id 换 int sequence
        （调用方按 int 比较做「最新报告胜出」），原串留 message_id。"""
        token = self._ensure_dispatcher_token()
        messages = []
        page_token = self._mail_watermark
        while True:
            params = {"to_principal_id": self._principal_id, "limit": 50}
            if page_token:
                params["page_token"] = page_token
            result = self._action("message", "list", params, token=token)
            items = result.get("items") if isinstance(result, dict) else None
            if not isinstance(items, list):
                raise AgoraProtocolError(
                    "/api/v4/message/list -> 200 response missing items list")
            for item in items:
                mapped = self._map_mail_item(item)
                if mapped is not None:
                    messages.append(mapped)
            next_token = result.get("next_page_token") \
                if isinstance(result, dict) else None
            if next_token is None:
                break
            if not isinstance(next_token, int) or isinstance(next_token, bool):
                raise AgoraProtocolError(
                    "/api/v4/message/list -> non-int page token")
            page_token = next_token
        if messages:
            sequences = [m["sequence"] for m in messages
                         if isinstance(m, dict)
                         and isinstance(m.get("sequence"), int)
                         and not isinstance(m["sequence"], bool)]
            if sequences:
                self._mail_watermark = max(sequences)
        return messages

    @staticmethod
    def _map_mail_item(item):
        """收件行投影：task_id→task、id→int sequence（原串留 message_id）；
        毒形行原样直通（B5：monitor 对非 dict 丢弃、int(mid) ValueError
        入毒消息路径——客户端不重复设闸）。"""
        if isinstance(item, dict):
            item = dict(item)
            if "task_id" in item:
                item["task"] = item.pop("task_id")
            if "message_id" not in item:
                item["message_id"] = item.get("id")
            sequence = item.get("sequence")
            if isinstance(sequence, int) and not isinstance(sequence, bool):
                item["id"] = sequence
        return item

    def wiki_write(self, path, text) -> None:
        """wiki 页写入。先 wiki.get 取 expected_version：缺席页 create
        （expected_version=0），在案页 replace（expected_version=页版本）。
        保护段/越权 4xx 同样 AgoraRejected，由调用方决定回退。"""
        try:
            page = self._action("wiki", "get", {"path": path})
            expected = page.get("version") if isinstance(page, dict) else None
            if not isinstance(expected, int) or isinstance(expected, bool):
                raise AgoraProtocolError(
                    "/api/v4/wiki/get -> response missing page version")
            mode = "replace"
        except AgoraRejected as exc:
            if exc.code != "not_found":
                raise
            expected, mode = 0, "create"
        self._action("wiki", "write",
                     {"path": path, "mode": mode, "content": text,
                      "expected_version": expected},
                     mutation=True)

    def doctor(self) -> dict:
        """system.status 投影：models 为 4.0.0 的三键折叠形
        {value, source, restart_required}——客户端解包取 value 成字符串
        列表（router 读 payload["models"] 的原口径）；缺供/空值不带该键，
        不编造（router 按缺席降级空表——安全方向）。"""
        result = self._action("system", "status", {})
        if isinstance(result, dict) and "models" in result:
            models = result["models"]
            unwrapped = models.get("value") if isinstance(models, dict) \
                else models
            if not unwrapped:
                result = {k: v for k, v in result.items()
                          if k != "models"}  # 缺供不带键
            else:
                result = dict(result)
                result["models"] = unwrapped
        return result
