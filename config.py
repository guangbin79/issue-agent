"""Issue-agent configuration: JSON file pointed at by ISSUE_AGENT_CONFIG.

Default location: ~/.config/<snapshot-dir-name>/config.json (0600, written
by install.sh — never committed to the repo). The default DERIVES from the
directory this module is deployed into (dirname(__file__)): install.sh
deploys ~/.local/lib/<service>/ and writes ~/.config/<service>/config.json,
so a daemon started from any snapshot finds its per-instance config with no
env pointer (R3-F1).

Identity (canonical_path, service_name, identity, out_of_scope,
verify_command) is per-instance data — there are NO project constants here;
install.sh copies them from <project>/.issue-agent.json into config.json.
"""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_CONFIG_PATH = (Path.home() / ".config"
                       / Path(__file__).resolve().parent.name / "config.json")
# callback_url 已退役（协议 v2 纯轮询去 webhook）：老 config 的
# port/callback_url/secret_token 字段保留忽略——缺省可载入。
_REQUIRED_FIELDS = ("api_base", "pat", "repo_path", "canonical_path")
_TRUTHY = ("1", "true", "yes", "on")


class ConfigError(RuntimeError):
    """Raised when the config file is missing, unreadable, or incomplete."""


@dataclass(frozen=True)
class Config:
    api_base: str
    pat: str = field(repr=False)  # secret: keep out of logs/repr
    repo_path: str
    callback_url: str
    canonical_path: str = ""  # pinned checkout this instance is bound to
    secret_token: str = field(default="", repr=False)  # webhook token (install.sh writes it)
    port: int = 8644
    ssl_verify: bool = False
    reconcile_interval: int = 600
    opencode_timeout: int = 1800
    project: str = ""  # "owner/repo" override (empty = derive from origin)
    gitea_user: str = ""  # bot account login on the Gitea server
    service_name: str = "issue-agent"  # instance identity (paths, markers)
    identity: str = ""  # one-line project description (PROTOCOL render)
    out_of_scope: tuple = ()  # things the agent must route elsewhere
    verify_command: str = ""  # project gate command (empty = generic wording)
    default_branch: str = "master"  # pinned baseline; install.sh writes it
    worktree_path: str = ""  # DEPRECATED, unused: the agent manages its own
    # worktrees (kept so old config files keep loading)
    review_enabled: bool = True   # task 8: post-push /review-loop for bot fix commits
    review_timeout: int = 3600    # seconds, one review session (TitanNavi gate exceeded 30min twice in one day, journal-verified)
    review_push_grace_s: int = 1800  # gt-9f24: delay before reconcile re-pushes an abnormal-review's late commits
    heartbeat_interval: int = 600   # long-turn liveness note cadence; 0 = off
    sweep_interval: int = 1800      # 欠账巡检 (debt sweep) cadence; 0 = off
    max_parallel: int = 1         # bounded concurrent turns (1 = historical serial)
    # --- agora execution mode (plan Task 1); legacy 对以下四字段全容忍 ---
    execution_mode: str = "legacy"  # "legacy" | "agora"; 显式启用，禁自动切换
    router_model: str = ""  # agora 模式必填：持久 Router 的模型
    agora_home: str = ""     # 缺省回落 $AGORA_HOME 再 ""
    agora_poll_interval: int = 15  # agora monitor 轮询秒数，≥1
    # ag-da7410 C：僵态升级阶梯阈值（秒）——running 任务板面零活动超此值
    # 触发 nudge×2→自动重派一次→blocked；0＝关闸
    agora_stall_timeout: int = 1800
    # ag-791c36：死等升级——同文 note 连响轮数（连续 ≥N 条逐字相同
    # worker note → issue 处置卡＋停 nudge）；0＝关闸
    stuck_note_rounds: int = 3
    # ag-791c36：死等升级——done 后 delivery awaiting_external 持续秒数
    # 阈值（超时 → issue 处置卡）；0＝关闸
    stuck_await_s: int = 7200
    # F114 门审命令：非空则每个 agora 任务携 review_cmd 派发——门在 verify
    # 绿后亲自执行（AGORA_REVIEW_BASE 注入任务起点）；空＝协议锚路径
    review_cmd: str = ""
    # 双机认领协议 v2：本机唯一身份（install.sh 生成一次 8 位 hex 持久化，
    # 重装幂等复用；禁 hostname——会漂移）
    machine_id: str = ""
    # ag-fb9e5a 缺陷2：基线领先防护模板——非空且建单基线（target_branch
    # tip）领先/分叉于 origin/master 时，{BASE} 展开为基线 commit 后作
    # verify_cmd 前缀（如 "HX_TIDY_BASE={BASE}"），把 check 型门的改动域
    # 基点钉在基线上，免被基线存量提交污染；空＝不动
    verify_base_prefix: str = ""
    # ag-72646a：评论批准白名单（「批准 <裁定id>」面板指令的作者面）；
    # 缺省回落 [gitea_user]（bot 账号即默认批准人）
    approvers: tuple = ()
    # ag-464a1b：整行命令作者域闸白名单（暂停/恢复/重发汇报/重试/解决
    # 冲突/重派/取消任务）——issue 提出人之外的追加授权面；缺省空表
    # （bot 自身 gitea_user 由 fsm 闸一律拒绝，不入缺省）
    commanders: tuple = ()
    # ag-f5cf97：LLM 通道粘性轮换——providerID 列表（gpt-load 四通道），
    # dispatch 决策按 iid % len 粘性换通道；空表＝特性关。增删通道＝
    # opencode.json 注册 + 本列表加/删一项 + restart，零代码改动。
    worker_providers: tuple = ()
    # ag-f5cf97：评审会话档位模型（providerID/modelID）——轮换只换
    # provider，modelID 取此值 "/" 后段；空＝评审会话 argv 保持历史。
    review_model: str = ""

    @property
    def note_marker(self) -> str:
        """Self-identification marker appended to every bot note.

        Derived from service_name so an instance and its fsm filter stay in
        lockstep with zero configuration: same service name -> same marker
        -> old bot comments keep being recognized across restarts.
        """
        return f"<!-- {self.service_name} -->"

def _env_ssl_verify():
    """ISSUE_AGENT_SSL_VERIFY opt-in/out override; None when unset (F13).

    The shipped default stays ssl_verify=false (self-signed LAN GitLab, a
    user-approved design); the env var is the chain-wide verification
    opt-out for deployments with a real CA.
    """
    raw = os.environ.get("ISSUE_AGENT_SSL_VERIFY", "").strip().lower()
    if not raw:
        return None
    return raw in _TRUTHY


def _bounded_int(raw, field, default, minimum, maximum=None):
    """int(raw) within [minimum, maximum]; ConfigError (not bare ValueError)
    on garbage, so load_config keeps its error contract (F23)."""
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise ConfigError(
            f"config field {field} must be an integer, got {raw!r}") from exc
    if value < minimum or (maximum is not None and value > maximum):
        top = maximum if maximum is not None else "unbounded"
        raise ConfigError(
            f"config field {field} out of range [{minimum}, {top}]: {value}")
    return value


def _execution_mode(raw):
    """execution_mode 只认 legacy/agora；坏值 ConfigError 点名字段。"""
    mode = str(raw.get("execution_mode", "legacy") or "legacy")
    if mode not in ("legacy", "agora"):
        raise ConfigError(
            f"config field execution_mode must be legacy or agora, got {mode!r}")
    return mode


def load_config(path: "str | Path | None" = None) -> Config:
    """Load Config from *path*, else $ISSUE_AGENT_CONFIG, else the default path.

    Raises ConfigError with a human-readable message on any failure.
    """
    resolved = Path(path or os.environ.get("ISSUE_AGENT_CONFIG") or DEFAULT_CONFIG_PATH)
    if not resolved.is_file():
        raise ConfigError(
            f"config file not found: {resolved} "
            f"(set ISSUE_AGENT_CONFIG or create {DEFAULT_CONFIG_PATH})"
        )
    try:
        raw = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"config file unreadable: {resolved}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError(f"config root must be a JSON object: {resolved}")
    missing = [key for key in _REQUIRED_FIELDS if not raw.get(key)]
    if missing:
        raise ConfigError(f"config missing required fields: {', '.join(missing)}")
    ssl_env = _env_ssl_verify()
    if raw.get("approvers") is not None \
            and not isinstance(raw["approvers"], (list, tuple)):
        # approvers 须为登录名列表：裸字符串会按字符拆成单字符白名单
        # （评审环 C 册：单字符账号即可越权批准），bool/标量迭代即
        # TypeError——入口拒绝，点名字段（同 execution_mode 纪律）
        raise ConfigError(
            "config field approvers must be a list of login names, "
            f"got {type(raw['approvers']).__name__}")
    if raw.get("commanders") is not None \
            and not isinstance(raw["commanders"], (list, tuple)):
        # 同 approvers 纪律（ag-464a1b）：裸字符串拆字符即越权命令面
        raise ConfigError(
            "config field commanders must be a list of login names, "
            f"got {type(raw['commanders']).__name__}")
    if raw.get("worker_providers") is not None \
            and not isinstance(raw["worker_providers"], (list, tuple)):
        # 同 approvers 纪律（ag-f5cf97）：裸字符串按字符拆成单字符通道
        # （单字符 provider 即误派工）——入口拒绝，点名字段
        raise ConfigError(
            "config field worker_providers must be a list of provider IDs, "
            f"got {type(raw['worker_providers']).__name__}")
    cfg = Config(
        api_base=str(raw["api_base"]).rstrip("/"),
        pat=str(raw["pat"]),
        repo_path=str(raw["repo_path"]),
        callback_url=str(raw.get("callback_url", "") or ""),
        canonical_path=str(raw["canonical_path"]),
        secret_token=str(raw.get("secret_token", "")),
        port=_bounded_int(raw.get("port", 8644), "port", 8644, 1, 65535),
        ssl_verify=(ssl_env if ssl_env is not None
                    else bool(raw.get("ssl_verify", False))),
        reconcile_interval=_bounded_int(
            raw.get("reconcile_interval", 600), "reconcile_interval", 600, 1),
        opencode_timeout=_bounded_int(
            raw.get("opencode_timeout", 1800), "opencode_timeout", 1800, 1),
        max_parallel=_bounded_int(
            raw.get("max_parallel", 1), "max_parallel", 1, 1, 16),
        project=str(raw.get("project", "")),
        gitea_user=str(raw.get("gitea_user", "")),
        service_name=str(raw.get("service_name", "") or "issue-agent"),
        identity=str(raw.get("identity", "")),
        out_of_scope=tuple(str(item) for item in raw.get("out_of_scope", ()) or ()),
        verify_command=str(raw.get("verify_command", "") or ""),
        default_branch=str(raw.get("default_branch", "master") or "master"),
        worktree_path=str(raw.get("worktree_path", "") or ""),
        review_enabled=bool(raw.get("review_enabled", True)),
        review_timeout=_bounded_int(
            raw.get("review_timeout", 3600), "review_timeout", 3600, 1),
        review_push_grace_s=_bounded_int(
            raw.get("review_push_grace_s", 1800), "review_push_grace_s", 1800, 1),
        heartbeat_interval=_bounded_int(
            raw.get("heartbeat_interval", 600), "heartbeat_interval", 600, 0),
        sweep_interval=_bounded_int(
            raw.get("sweep_interval", 1800), "sweep_interval", 1800, 0),
        execution_mode=_execution_mode(raw),
        router_model=str(raw.get("router_model", "") or ""),
        agora_home=(str(raw.get("agora_home", "") or "")
                    or os.environ.get("AGORA_HOME", "")),
        agora_poll_interval=_bounded_int(
            raw.get("agora_poll_interval", 15), "agora_poll_interval", 15, 1),
        agora_stall_timeout=_bounded_int(
            raw.get("agora_stall_timeout", 1800), "agora_stall_timeout",
            1800, 0),
        stuck_note_rounds=_bounded_int(
            raw.get("stuck_note_rounds", 3), "stuck_note_rounds", 3, 0),
        stuck_await_s=_bounded_int(
            raw.get("stuck_await_s", 7200), "stuck_await_s", 7200, 0),
        review_cmd=str(raw.get("review_cmd", "") or ""),
        machine_id=str(raw.get("machine_id", "") or ""),
        verify_base_prefix=str(raw.get("verify_base_prefix", "") or ""),
        approvers=(tuple(str(a) for a in raw["approvers"] if str(a))
                   if "approvers" in raw  # 显式 []＝空表 fail-closed（关闭批准）
                   else ((str(raw["gitea_user"]),)  # 缺省回落 [gitea_user]
                         if raw.get("gitea_user") else ())),
        # ag-464a1b：缺省空表（不回落 gitea_user——bot 自身由闸一律拒绝）
        commanders=tuple(str(c) for c in raw.get("commanders", ()) or ()
                         if str(c)),
        worker_providers=tuple(str(p) for p in
                               raw.get("worker_providers", ()) or () if str(p)),
        review_model=str(raw.get("review_model", "") or ""),
    )
    # Canonical-path pin: after all parsing so every pre-existing error
    # contract (missing fields, bad numerics) fires unchanged. Both sides
    # resolve through symlinks so a canonical path reached via a link still
    # pins the real checkout (B6). The expectation comes from the instance's
    # OWN config (install.sh copies it from <project>/.issue-agent.json).
    real_repo = os.path.realpath(cfg.repo_path)
    canonical = os.path.realpath(cfg.canonical_path)
    if real_repo != canonical:
        raise ConfigError(
            f"config repo_path is not the pinned canonical repository: "
            f"expected {cfg.canonical_path}, got {cfg.repo_path} "
            f"(realpath {real_repo})")
    # agora 模式强校验（计划 Task 1）：verify_command 只能来自实例可信配置，
    # router_model/agora_home 必须显式；legacy 对四字段全容忍——现有部署零
    # agora 依赖（缺键/空值照常加载）。
    if cfg.execution_mode == "agora":
        missing_agora = [
            name for name, value in (("verify_command", cfg.verify_command),
                                     ("router_model", cfg.router_model),
                                     ("agora_home", cfg.agora_home))
            if not value]
        if missing_agora:
            raise ConfigError(
                "execution_mode=agora requires non-empty "
                + ", ".join(missing_agora))
    return cfg
