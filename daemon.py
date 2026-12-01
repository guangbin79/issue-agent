"""GitLab-issue-driven opencode agent daemon — the wiring entrypoint.

config -> GitLabClient + Orchestrator (scan loop + worker + reconcile timer;
协议 v2 纯轮询——webhook listener 已退役，事件面由扫描循环驱动). Runs
until SIGTERM/KeyboardInterrupt, then shuts the orchestrator down. stdout is
the journal under systemd (Restart=on-failure).
"""

import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

from api import GitLabClient
from agora_client import AgoraClient
from agora_monitor import AgoraMonitor
from config import ConfigError, load_config
from router import SemanticRouter
import gitop
import orchestrator

_PKG_DIR = Path(__file__).resolve().parent
# Instance identity: the systemd unit passes these (install.sh writes them);
# defaults keep a generic single-install behavior (per-instance identity
# lives in config.json — service_name/identity/out_of_scope fields).
_SERVICE_NAME = os.environ.get("ISSUE_AGENT_SERVICE_NAME", "issue-agent")
_STATE_DIR = Path.home() / ".local" / "state" / _SERVICE_NAME
_SNAPSHOT_DIR = Path.home() / ".local" / "lib" / _SERVICE_NAME
# 协议 v2：listener/port 退役（ISSUE_AGENT_PORT/unit 面保留但 daemon 忽略）
_SWEEP_IDLE_AFTER = timedelta(hours=24)


def _teardown_self_cancel():
    """D6 self-cancel cleanup: stop the service, drop the user unit, reload
    systemd, and remove the snapshot ONLY when the daemon actually runs from
    it (a dev checkout must survive). Config and the state ledger stay."""
    subprocess.run(["systemctl", "--user", "disable", "--now",
                    _SERVICE_NAME], check=False)
    unit = Path("~/.config/systemd/user").expanduser() / f"{_SERVICE_NAME}.service"
    unit.unlink(missing_ok=True)
    subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
    snap = Path(__file__).resolve().parent
    if snap == _SNAPSHOT_DIR:
        shutil.rmtree(snap, ignore_errors=True)


def _load_http_module():
    """协议 v2 退役面：daemon 不再构造 WebhookListener。保留加载器仅供
    手工诊断（http.py 仍随快照部署，tests/test_listener.py 直测）。"""
    spec = importlib.util.spec_from_file_location("issue_agent_http", _PKG_DIR / "http.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _git_default_branch(repo_path: str, fallback: str) -> str:
    """origin/HEAD of *repo_path* ("origin/<branch>" -> "<branch>"), else
    *fallback* (the configured baseline keeps the protocol coherent when
    origin/HEAD is unset)."""
    proc = subprocess.run(
        ["git", "-C", repo_path, "symbolic-ref", "--short",
         "refs/remotes/origin/HEAD"],
        capture_output=True, text=True)
    ref = proc.stdout.strip() if proc.returncode == 0 else ""
    if ref.startswith("origin/"):
        return ref[len("origin/"):]
    return fallback


def _render_protocol(pkg_dir: Path, config) -> Path:
    """Render PROTOCOL.template.md with the instance's config fields into
    PROTOCOL.rendered.md inside the snapshot dir, and return its path.

    The orchestrator/runner keep receiving a plain protocol_path (zero
    interface change); the rendered file is redeployed with every install
    (install.sh copies the template into the snapshot) and removed with
    the snapshot at uninstall. Loading point is deliberately HERE, not in
    orchestrator/runner (R2-F2).
    """
    template = (pkg_dir / "PROTOCOL.template.md").read_text(encoding="utf-8")
    rendered = (template
                .replace("{{IDENTITY}}",
                         config.identity or "本仓库")
                .replace("{{OUT_OF_SCOPE}}",
                         "、".join(config.out_of_scope) or "其它产品线/兄弟仓的问题")
                .replace("{{BASELINE_BRANCH}}", config.default_branch)
                .replace("{{GIT_DEFAULT_BRANCH}}",
                         _git_default_branch(config.repo_path,
                                             config.default_branch)))
    dest = pkg_dir / "PROTOCOL.rendered.md"
    dest.write_text(rendered, encoding="utf-8")
    return dest


def _project_from_origin(repo_path: str) -> str:
    """GitLab project path (group/repo) from the repo's origin remote."""
    proc = subprocess.run(
        ["git", "-C", repo_path, "remote", "get-url", "origin"],
        capture_output=True, text=True)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise ConfigError(f"cannot read origin remote of {repo_path}: "
                          f"{(proc.stderr or '').strip()}")
    url = proc.stdout.strip()
    tail = url.split("://", 1)[-1]
    path = tail.split(":", 1)[-1] if "://" not in url else urlparse(url).path
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    if not path:
        raise ConfigError(f"cannot derive a project path from origin url: {url}")
    return path


def _remote_url(api_base: str, pat: str, project: str,
               gitea_user: str = "") -> str:
    """Gitea basic-auth https URL for fetch/push:
    https://{gitea_user| x-access-token}:{PAT}@host/{owner}/{repo}.git —
    the username is NEVER the bare PAT (a passwordless credential URL
    would ride the git argv; gitop refuses that form); gitop scrubs it
    from errors."""
    parsed = urlparse(api_base)
    base_path = parsed.path.rstrip("/")
    user = f"{gitea_user or 'x-access-token'}:{pat}"
    return f"{parsed.scheme}://{user}@{parsed.netloc}{base_path}/{project}.git"


def main(argv=None) -> int:
    try:
        config = load_config(
            os.environ.get("ISSUE_AGENT_CONFIG")
            or Path.home() / ".config" / _SERVICE_NAME / "config.json")
        # 协议 v2 纯轮询：webhook listener 退役——secret_token/port/
        # callback_url 字段保留忽略（幂等兼容），不再校验。
        # config.project ("owner/repo") wins when set; empty = derive from origin
        project = config.project or _project_from_origin(config.repo_path)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 1

    journal = lambda message: print(message, flush=True)  # noqa: E731 (systemd steers stdout)
    _STATE_DIR.mkdir(parents=True, exist_ok=True)
    protocol_path = _render_protocol(_PKG_DIR, config)

    # startup hygiene (Task 6 legacy isolation, 设计 §11.5): legacy keeps
    # the historical prune+sweep behavior byte-for-byte; in agora mode the
    # worktrees under that repo include agora envs (service-owned) and other
    # instances, so a global prune would break "one instance cleans only its
    # own environment" — instead agora runs a GATED sweep (below) whose two
    # gates keep service-owned envs out of reach.
    if config.execution_mode == "agora":
        # Gated sweep instead of a blanket skip: a worktree is only swept
        # when its issue is terminal in OUR ledger (ownership gate — live
        # and unknown issues, whatever the directory is named, are never
        # swept, so agora envs for in-flight tasks are out of reach) and
        # it has been quiet for the idle window (recency gate). Prune
        # stays skipped: worktree registrations may be service-owned.
        from state import load_state
        try:
            ledger = load_state(_STATE_DIR / "state.json", warn=journal)
            terminal = {
                str(iid) for iid, entry in ledger.get("issues", {}).items()
                if isinstance(entry, dict)
                and entry.get("status") == "done"
                and not entry.get("review_push_pending_at")
                and not entry.get("report_probe_pending")
                and not entry.get("agora_pending")
            }
        except Exception as exc:  # ledger unusable → sweep nothing (fail-safe)
            terminal = set()
            journal(f"warning: gated sweep ledger unreadable, "
                    f"sweeping nothing: {exc}")
        try:
            report = gitop.sweep_idle_review_worktrees(
                config.repo_path, terminal_iids=terminal,
                idle_after=datetime.now() - _SWEEP_IDLE_AFTER)
            journal("startup: agora mode gated sweep (terminal-issue + "
                    "idle gates; prune skipped — registrations are "
                    "service-owned)")
            journal(f"startup: swept {len(report.removed)} idle review worktree(s), kept {len(report.kept) + len(report.refused)} (dirty/busy)")
            for path in report.kept + report.refused:
                journal(f"startup: worktree kept (dirty/busy): {path}")
        except gitop.GitopError as exc:
            journal(f"warning: worktree sweep failed (continuing): {exc}")
    else:
        # startup hygiene: the agent removes its own worktrees, but a dir deleted
        # out-of-band leaves a stale registration — prune cheaply, best-effort
        # (the daemon itself creates no worktree)
        try:
            gitop.prune_worktrees(config.repo_path)
            journal("startup: stale worktree registrations pruned")
        except gitop.GitopError as exc:
            journal(f"warning: worktree prune failed (continuing): {exc}")

        # same best-effort hygiene as prune: sweep leftover review worktrees
        # BEFORE the listener opens (no turn can start mid-sweep); dirs git kept
        # (dirty/busy) are journaled for manual follow-up
        try:
            report = gitop.sweep_idle_review_worktrees(config.repo_path)
            journal(f"startup: swept {len(report.removed)} idle review worktree(s), kept {len(report.kept) + len(report.refused)} (dirty/busy)")
            for path in report.kept + report.refused:
                journal(f"startup: worktree kept (dirty/busy): {path}")
        except gitop.GitopError as exc:
            journal(f"warning: worktree sweep failed (continuing): {exc}")

    client = GitLabClient(config.api_base, config.pat, config.ssl_verify,
                           warn=journal, note_marker=config.note_marker)
    # agora 模式才构造服务客户端（构造惰性：不触网不读盘）；legacy 传 None
    # 且不读 agora home——现有部署零 agora 依赖（计划 Task 1）。
    agora_client = (AgoraClient(service_name=config.service_name,
                                home=config.agora_home,
                                poll_interval=config.agora_poll_interval)
                    if config.execution_mode == "agora" else None)
    # 语义 Router（P1-5：每次新会话）：agora 模式才构造（构造只读模板，
    # 零网络零会话——会话随每次 decide/answer 现场建立）；orchestrator
    # 消费归 Task 3，此处仅惰性接线。legacy 恒 None、不读模板。shared
    # ledger_lock 仍与 orchestrator/monitor 共用（Router 不再写账本）。
    shared_ledger_lock = threading.RLock()
    semantic_router = (SemanticRouter(
        template_path=_PKG_DIR / "ROUTER.template.md",
        cwd=config.repo_path,
        router_model=config.router_model,
        timeout_s=config.opencode_timeout,
        warn=journal)
        if config.execution_mode == "agora" else None)
    # agora 任务监视器（计划 Task 3）：登记派发后的活动任务并轮询，活动
    # 名额与 config.max_parallel 双重限制口径；start/stop 随 orchestrator
    # 生命周期。legacy 恒 None。
    agora_monitor = (AgoraMonitor(client=agora_client, journal=journal,
                                  max_active=config.max_parallel,
                                  stall_timeout=config.agora_stall_timeout,
                                  stuck_note_rounds=config.stuck_note_rounds,
                                  stuck_await_s=config.stuck_await_s,
                                  # F160 二段⑦：收件拉取节流（秒）——板面
                                  # 对账照常按 poll 轮跑，收件拉取独立降频
                                  mail_pull_min_interval=30)
                     if config.execution_mode == "agora" else None)
    orch = orchestrator.Orchestrator(
        project=project,
        api=client,
        journal=journal,
        state_path=_STATE_DIR / "state.json",
        repo_path=config.repo_path,
        remote_url=_remote_url(config.api_base, config.pat, project, config.gitea_user),
        protocol_path=protocol_path,
        ssl_verify=config.ssl_verify,
        default_branch=config.default_branch,
        note_marker=config.note_marker,
        service_name=config.service_name,
        verify_command=config.verify_command,
        reconcile_interval=config.reconcile_interval,
        opencode_timeout=config.opencode_timeout,
        review_enabled=config.review_enabled,
        review_timeout=config.review_timeout,
        review_push_grace_s=config.review_push_grace_s,
        heartbeat_interval=config.heartbeat_interval,
        sweep_interval=config.sweep_interval,
        max_parallel=config.max_parallel,
        review_cmd=config.review_cmd,  # F114 门审全量接线
        verify_base_prefix=config.verify_base_prefix,  # ag-fb9e5a 基线领先防护
        machine_id=config.machine_id,  # 协议 v2 双机认领身份
        approvers=config.approvers,  # ag-72646a 评论批准白名单
        commanders=config.commanders,  # ag-464a1b 整行命令作者域闸白名单
        worker_providers=config.worker_providers,  # ag-f5cf97 通道粘性轮换
        review_model=config.review_model,  # ag-f5cf97 评审档位模型
        gitea_user=config.gitea_user,  # ag-464a1b bot 自身（作者域闸一律拒绝）
        callback_url=config.callback_url,
        worktree_path=config.worktree_path,
        agora_client=agora_client,
        router=semantic_router,
        agora_monitor=agora_monitor,
        ledger_lock=shared_ledger_lock,
        teardown=_teardown_self_cancel,
    )
    orch.start()
    journal(f"daemon: ready (project={project}, machine={config.machine_id or 'N/A'})")
    # F16: systemd stop sends SIGTERM; route it to the same shutdown path
    # as KeyboardInterrupt so listener + worker unwind gracefully.
    stop_event = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    try:
        stop_event.wait()  # serve until SIGTERM/KeyboardInterrupt
    except KeyboardInterrupt:
        pass
    finally:
        orch.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
