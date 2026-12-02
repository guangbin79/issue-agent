"""gitop tests: baseline fetch (agent-remote ref), main-copy cleanliness
probe, worktree pruning, fix-branch-only push whitelist, PAT scrubbing, and
push-from-main-repo while the fix branch sits checked out in a foreign
worktree (the delegated-worktree architecture).

The daemon is a thin guarantee layer: fetch/detect/push are its ONLY turn
git operations — no checkout, no branch creation, no worktree management
(the opencode agent does all of that in its own worktree).

All fixtures are REAL temporary git repositories (a bare "Gitea" remote at
tmp_path/remote.git driven over file:// URLs); the only monkeypatched piece
is gitop._run in the http.sslVerify argv-construction tests.

Run: python3 -m pytest tests/test_gitop.py -q   (from scripts/issue-agent/)
"""

import itertools
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

import pytest

import gitop
from gitop import (
    ForcePushRejected,
    GitopError,
    PushFailed,
    RefspecViolation,
    agent_tracking_ref,
    ensure_fix_branch,
    fetch_base,
    fetch_fix_branch_tip,
    fix_branch,
    fix_branch_pushed,
    has_new_commits_vs_ref,
    is_ancestor,
    local_branch_tip,
    knowledge_changes_present,
    prune_worktrees,
    push_verified_commit,
    sweep_idle_review_worktrees,
    push,
    push_force_classified,
    push_fix_branch,
    rebase_safe_to_force,
    push_fix_branch_resilient,
    tracked_dirty,
    trees_identical,
)

_advance_counter = itertools.count()


def git(*args, cwd):
    return subprocess.run(
        ["git", *args], cwd=str(cwd), capture_output=True, text=True, check=True
    ).stdout.strip()


def config_user(repo):
    git("config", "user.email", "tester@example.com", cwd=repo)
    git("config", "user.name", "tester", cwd=repo)


def commit_file(repo, name, content, msg):
    (repo / name).write_text(content)
    git("add", "-A", cwd=repo)
    git("commit", "-m", msg, cwd=repo)
    return git("rev-parse", "HEAD", cwd=repo)


def advance_remote(tmp_path, remote_url, content, branch="master"):
    """Push one extra commit to the bare remote's branch; return its sha."""
    adv = tmp_path / f"adv{next(_advance_counter)}"
    git("clone", remote_url, str(adv), cwd=tmp_path)
    config_user(adv)
    return_sha = commit_file(adv, "remote.txt", content, f"remote: {content}")
    git("push", "origin", f"HEAD:{branch}", cwd=adv)
    return return_sha


def current_branch(repo):
    return git("rev-parse", "--abbrev-ref", "HEAD", cwd=repo)


@pytest.fixture()
def bare_remote(tmp_path):
    seed = tmp_path / "seed"
    seed.mkdir()
    git("init", "-b", "master", cwd=seed)
    config_user(seed)
    (seed / "README.md").write_text("base\n")
    git("add", "-A", cwd=seed)
    git("commit", "-m", "base", cwd=seed)
    remote = tmp_path / "remote.git"
    git("clone", "--bare", str(seed), str(remote), cwd=tmp_path)
    return remote


@pytest.fixture()
def remote_url(bare_remote):
    return f"file://{bare_remote}"


@pytest.fixture()
def repo(tmp_path, bare_remote):
    work = tmp_path / "work"
    git("clone", str(bare_remote), str(work), cwd=tmp_path)
    config_user(work)
    return work


class FakeRun:
    """Stand-in for gitop._run that records argv (and credential env)
    and fakes clean output."""

    def __init__(self):
        self.calls = []
        self.envs = []

    def __call__(self, cmd, cwd, env=None):
        self.calls.append(cmd)
        self.envs.append(env or {})
        args = cmd[3:]  # after ["git", "-C", repo]
        if "status" in args:
            out = ""
        elif "abbrev-ref" in args:
            out = "master\n"
        else:
            out = ""
        return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")


# --- fetch_base ---------------------------------------------------------------


def test_fetch_base_writes_agent_remote_ref_only(repo, remote_url, tmp_path):
    """The baseline fetch must ONLY move the agent-remote tracking ref:
    local master, HEAD, branch, and the working copy stay exactly as-is."""
    old_tip = git("rev-parse", "HEAD", cwd=repo)
    tip = advance_remote(tmp_path, remote_url, "r1", branch="master")

    fetch_base(repo, remote_url)

    assert git("rev-parse", agent_tracking_ref("master"), cwd=repo) == tip
    assert git("rev-parse", "master", cwd=repo) == old_tip, "local master untouched"
    assert current_branch(repo) == "master"
    assert git("rev-parse", "HEAD", cwd=repo) == old_tip
    assert not (repo / "remote.txt").exists(), "working copy untouched"


def test_fetch_base_has_new_commits_vs_ref_sees_branch_commits(
        repo, remote_url, tmp_path):
    base = agent_tracking_ref("master")
    old_tip = git("rev-parse", "HEAD", cwd=repo)
    advance_remote(tmp_path, remote_url, "r0", branch="master")
    fetch_base(repo, remote_url)
    assert has_new_commits_vs_ref(repo, 7, base) is False, "no branch yet"

    git("branch", fix_branch(7), base, cwd=repo)
    assert has_new_commits_vs_ref(repo, 7, base) is False, "fresh branch"
    # the agent commits on the branch from ITS worktree; the main repo
    # never checks anything out
    agent_wt = tmp_path / "agent_wt"
    git("worktree", "add", str(agent_wt), fix_branch(7), cwd=repo)
    config_user(agent_wt)
    commit_file(agent_wt, "fix.py", "fix\n", "fix")
    git("worktree", "remove", str(agent_wt), cwd=repo)
    assert has_new_commits_vs_ref(repo, 7, base) is True
    assert git("rev-parse", "HEAD", cwd=repo) == old_tip, (
        "the main repo HEAD never moves")

def test_fetch_base_default_branch_main(tmp_path):
    seed = tmp_path / "seed-main"
    seed.mkdir()
    git("init", "-b", "main", cwd=seed)
    config_user(seed)
    (seed / "README.md").write_text("base\n")
    git("add", "-A", cwd=seed)
    git("commit", "-m", "base", cwd=seed)
    remote = tmp_path / "remote-main.git"
    git("clone", "--bare", str(seed), str(remote), cwd=tmp_path)
    work = tmp_path / "work-main"
    git("clone", str(remote), str(work), cwd=tmp_path)
    config_user(work)

    fetch_base(work, f"file://{remote}", default_branch="main")
    assert git("rev-parse", agent_tracking_ref("main"), cwd=work) == git(
        "rev-parse", "HEAD", cwd=work)


def test_fetch_base_argv_and_pat_env(repo, monkeypatch):
    """F14 parity for the baseline fetch: credential-free URL on the argv,
    PAT riding in the env (GIT_ASKPASS); ssl flag only for http(s)."""
    fake = FakeRun()
    monkeypatch.setattr("gitop._run", fake)
    https_url = "https://oauth2:SECRETPAT@gitlab.example.com/group/repo.git"
    fetch_base(repo, https_url, "master", ssl_verify=False)
    fetch_calls = [c for c in fake.calls if "fetch" in c]
    assert fetch_calls == [
        ["git", "-C", str(repo), "-c", "http.sslVerify=false", "fetch",
         "https://gitlab.example.com/group/repo.git",
         "+refs/heads/master:refs/remotes/agent-remote/master"]
    ]
    assert all("SECRETPAT" not in arg for c in fake.calls for arg in c)
    fetch_env = fake.envs[fake.calls.index(fetch_calls[0])]
    assert fetch_env.get("UIA_GIT_PAT") == "SECRETPAT"
    assert fetch_env.get("GIT_ASKPASS"), "askpass helper wired"

    fake.calls.clear()
    fake.envs.clear()
    fetch_base(repo, "file:///tmp/remote.git", "master")
    assert all("http.sslVerify" not in c for c in fake.calls)
    assert all("GIT_ASKPASS" not in e for e in fake.envs), (
        "file URLs carry no credentials, no askpass needed")


def test_fetch_base_failure_scrubs_pat(repo, monkeypatch):
    def failing_run(cmd, cwd, env=None):
        return subprocess.CompletedProcess(
            cmd, 128, stdout="",
            stderr="fatal: unable to access "
                  "'https://oauth2:SECRETPAT123@127.0.0.1:1/gitlab/repo.git/'",
        )

    monkeypatch.setattr("gitop._run", failing_run)
    url = "https://oauth2:SECRETPAT123@127.0.0.1:1/gitlab/repo.git"
    with pytest.raises(GitopError) as excinfo:
        fetch_base(repo, url, "master", ssl_verify=False)
    assert "SECRETPAT123" not in str(excinfo.value)
    assert "***" in str(excinfo.value)


# --- knowledge_changes_present ------------------------------------------------


def test_knowledge_changes_present_branch_side_only(
        repo, remote_url, tmp_path):
    """ocr#1/F1: only branch-side knowledge changes count. A base-side
    ingest (another issue's knowledge merged while this branch was out)
    must not light the probe up — the two-dot diff wrongly counted it.
    """
    base = agent_tracking_ref("master")
    fetch_base(repo, remote_url)  # pin the baseline
    branch = fix_branch(9)

    git("branch", branch, base, cwd=repo)
    agent_wt = tmp_path / "agent_wt"
    git("worktree", "add", str(agent_wt), branch, cwd=repo)
    config_user(agent_wt)
    (agent_wt / "docs" / "agents" / "knowledge").mkdir(parents=True)
    commit_file(agent_wt, "docs/agents/knowledge/k1.md", "k1\n",
                "knowledge: k1")
    git("worktree", "remove", str(agent_wt), cwd=repo)
    assert knowledge_changes_present(repo, 9, base) is True

    # next turn: the previous branch is history; a fresh branch restarts
    # at the still-pinned baseline with a code fix only (no knowledge)
    pinned = git("rev-parse", base, cwd=repo)
    git("branch", "-D", branch, cwd=repo)
    git("branch", branch, pinned, cwd=repo)
    agent_wt2 = tmp_path / "agent_wt2"
    git("worktree", "add", str(agent_wt2), branch, cwd=repo)
    config_user(agent_wt2)
    commit_file(agent_wt2, "fix.py", "fix\n", "fix")
    git("worktree", "remove", str(agent_wt2), cwd=repo)

    # another issue's knowledge ingest lands on master; baseline advances
    adv = tmp_path / "adv_k2"
    git("clone", remote_url, str(adv), cwd=tmp_path)
    config_user(adv)
    (adv / "docs" / "agents" / "knowledge").mkdir(parents=True)
    commit_file(adv, "docs/agents/knowledge/k2.md", "k2\n",
                "knowledge: k2")
    git("push", "origin", "HEAD:master", cwd=adv)
    fetch_base(repo, remote_url)

    assert knowledge_changes_present(repo, 9, base) is False, (
        "base-side-only knowledge change must not count")


# --- tracked_dirty ------------------------------------------------------------


def test_tracked_dirty_counts_only_tracked_changes(repo):
    assert tracked_dirty(repo) is False
    (repo / "docs_new").mkdir()
    (repo / "docs_new" / "x.md").write_text("untracked\n")
    assert tracked_dirty(repo) is False, "untracked files never count"
    (repo / "README.md").write_text("user is editing\n")
    assert tracked_dirty(repo) is True


# --- prune_worktrees ----------------------------------------------------------


def test_prune_worktrees_clears_stale_registration(repo, tmp_path):
    stale = tmp_path / "stale_wt"
    git("worktree", "add", "--detach", str(stale), "HEAD", cwd=repo)
    shutil.rmtree(stale)  # deleted without unregistering
    assert "stale_wt" in git("worktree", "list", "--porcelain", cwd=repo)

    prune_worktrees(repo)
    assert "stale_wt" not in git("worktree", "list", "--porcelain", cwd=repo)


def test_prune_worktrees_non_repo_raises(tmp_path):
    notrepo = tmp_path / "not_a_repo"
    notrepo.mkdir()
    with pytest.raises(GitopError):
        prune_worktrees(notrepo)


# --- sweep_idle_review_worktrees ----------------------------------------------


def add_review_worktree(repo, tmp_path, name, branch):
    wt = tmp_path / name
    git("worktree", "add", str(wt), "-b", branch, cwd=repo)
    return wt


def names(entries):
    return sorted(Path(p).name for p in entries)


def test_sweep_removes_idle_review_worktree(repo, tmp_path):
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-x", fix_branch(9))

    report = sweep_idle_review_worktrees(repo)

    assert names(report.removed) == ["work__wt-review-x"]
    assert report.kept == [] and report.refused == []
    assert not wt.exists(), "worktree directory gone"
    porcelain = git("worktree", "list", "--porcelain", cwd=repo)
    assert porcelain.count("worktree ") == 1, "registration gone, main only"


def test_sweep_keeps_dirty_review_worktree(repo, tmp_path):
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-y", fix_branch(9))
    (wt / "untracked.txt").write_text("dirty\n")

    report = sweep_idle_review_worktrees(repo)

    assert names(report.kept) == ["work__wt-review-y"], "git refused the dirty one"
    assert report.removed == [] and report.refused == []
    assert wt.exists(), "dirty worktree left in place"


def test_sweep_skips_worktree_on_non_fix_branch(repo, tmp_path):
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-z", "experiment")

    report = sweep_idle_review_worktrees(repo)

    assert report.removed == [] and report.kept == [] and report.refused == []
    assert wt.exists()
    assert "work__wt-review-z" in git("worktree", "list", "--porcelain", cwd=repo)


def test_sweep_skips_decoy_naming(repo, tmp_path):
    decoy = add_review_worktree(repo, tmp_path, "dotfiles__wt-x", fix_branch(9))

    report = sweep_idle_review_worktrees(repo)

    assert report.removed == [] and report.kept == [] and report.refused == []
    assert decoy.exists()
    assert "dotfiles__wt-x" in git("worktree", "list", "--porcelain", cwd=repo)


def test_sweep_refuses_occupied_worktree(repo, tmp_path):
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-o", fix_branch(9))

    def occupied_probe(path):
        return Path(path) == wt

    report = sweep_idle_review_worktrees(repo, cwd_probe=occupied_probe)

    assert names(report.refused) == ["work__wt-review-o"]
    assert report.removed == [] and report.kept == []
    assert wt.exists(), "occupied worktree never touched"


def test_sweep_main_repo_never_candidate(repo, tmp_path):
    add_review_worktree(repo, tmp_path, "work__wt-review-m", fix_branch(9))

    report = sweep_idle_review_worktrees(repo)

    all_reported = report.removed + report.kept + report.refused
    assert Path(repo) not in [Path(p) for p in all_reported]
    assert names(report.removed) == ["work__wt-review-m"], "only the real candidate"


def test_sweep_skips_worktree_outside_parent(repo, tmp_path):
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    wt = elsewhere / "work__wt-review-far"
    git("worktree", "add", str(wt), "-b", fix_branch(9), cwd=repo)

    report = sweep_idle_review_worktrees(repo)

    assert report.removed == [] and report.kept == [] and report.refused == []
    assert wt.exists()


def test_sweep_terminal_gate_keeps_nonterminal_issue(repo, tmp_path):
    """terminal_iids 闸：非终态 issue 的 worktree 永不删（所有权信号，
    不依赖目录命名——agora env／在飞任务的活环境由此保护）。"""
    done_wt = add_review_worktree(repo, tmp_path, "work__wt-review-done", fix_branch(11))
    live_wt = add_review_worktree(repo, tmp_path, "work__wt-review-live", fix_branch(12))

    report = sweep_idle_review_worktrees(repo, terminal_iids={"11"})

    assert names(report.removed) == ["work__wt-review-done"]
    assert names(report.kept) == ["work__wt-review-live"], "non-terminal issue never swept"
    assert live_wt.exists()


def test_sweep_terminal_gate_keeps_unknown_iid(repo, tmp_path):
    """terminal_iids 闸开时，未入册的 iid 按非终态处理（保守不删）。"""
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-unknown", fix_branch(33))

    report = sweep_idle_review_worktrees(repo, terminal_iids=set())

    assert report.removed == []
    assert names(report.kept) == ["work__wt-review-unknown"]


def test_sweep_idle_gate_keeps_recently_touched(repo, tmp_path):
    """idle_after 闸：有 mtime 晚于 cutoff 的文件＝近期在用，保留。"""
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-fresh", fix_branch(21))

    cutoff = datetime.now() - timedelta(hours=1)
    report = sweep_idle_review_worktrees(repo, terminal_iids={"21"}, idle_after=cutoff)

    assert report.removed == []
    assert names(report.kept) == ["work__wt-review-fresh"]


def test_sweep_idle_gate_removes_when_nothing_recent(repo, tmp_path):
    """idle_after 闸：无任何 mtime 晚于 cutoff＝静默可删（future cutoff
    无人能晚于，确定性构造静默态）。"""
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-quiet", fix_branch(22))

    cutoff = datetime.now() + timedelta(hours=1)
    report = sweep_idle_review_worktrees(repo, terminal_iids={"22"}, idle_after=cutoff)

    assert names(report.removed) == ["work__wt-review-quiet"]
    assert report.kept == []


def test_sweep_idle_gate_survives_stale_registration(repo, tmp_path):
    """idle_after 闸遇到 stale 登记（目录已删、git 登记仍在）不崩：
    root lstat 视为静默，交 git worktree remove 兜底（失败落 kept）。"""
    wt = add_review_worktree(repo, tmp_path, "work__wt-review-gone", fix_branch(23))
    shutil.rmtree(wt)  # deleted without unregistering

    report = sweep_idle_review_worktrees(
        repo, terminal_iids={"23"}, idle_after=datetime.now() + timedelta(hours=1))

    assert names(report.removed) == ["work__wt-review-gone"]
    assert report.kept == []


def test_sweep_skips_detached_head_worktree(repo, tmp_path):
    wt = tmp_path / "work__wt-review-d"
    git("worktree", "add", "--detach", str(wt), "HEAD", cwd=repo)

    report = sweep_idle_review_worktrees(repo)

    assert report.removed == [] and report.kept == [] and report.refused == []
    assert wt.exists()


def test_sweep_enumeration_failure_raises(tmp_path):
    notrepo = tmp_path / "not_a_repo"
    notrepo.mkdir()
    with pytest.raises(GitopError):
        sweep_idle_review_worktrees(notrepo)


def test_default_cwd_probe_boundary(tmp_path):
    from gitop import _cwd_occupied
    holder = tmp_path / "probe-holder"
    (holder / "sub").mkdir(parents=True)
    proc = subprocess.Popen(
        ["python3", "-c", "import time; time.sleep(30)"], cwd=str(holder / "sub"))
    try:
        assert _cwd_occupied(holder) is True, "cwd in subdir counts as inside"
        assert _cwd_occupied(tmp_path / "unrelated") is False
    finally:
        proc.kill()
        proc.wait()


# --- push: whitelist + PAT scrubbing ------------------------------------------


def test_push_rejects_non_whitelisted_refspec(repo, remote_url):
    for bad in ("master:master", "issue/7-fix:master", "issue/7-fix:issue/8-fix"):
        with pytest.raises(RefspecViolation):
            push(repo, remote_url, bad)


def test_push_failure_scrubs_pat(repo, monkeypatch):
    git("branch", fix_branch(7), cwd=repo)
    for var in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY"):
        monkeypatch.delenv(var, raising=False)
    url = "https://oauth2:SECRETPAT123@127.0.0.1:1/gitlab/repo.git"
    with pytest.raises(PushFailed) as excinfo:
        push_fix_branch(repo, 7, url, ssl_verify=False)
    assert "SECRETPAT123" not in str(excinfo.value)


def test_push_scrubs_pat_from_git_stderr(repo, monkeypatch):
    """Deterministic scrub check: git stderr echoes the credentialed URL."""
    url = "https://oauth2:SECRETPAT123@127.0.0.1:1/gitlab/repo.git"

    def failing_run(cmd, cwd, env=None):
        return subprocess.CompletedProcess(
            cmd, 128, stdout="",
            stderr="fatal: unable to access "
                  "'https://oauth2:SECRETPAT123@127.0.0.1:1/gitlab/repo.git/'",
        )

    monkeypatch.setattr("gitop._run", failing_run)
    with pytest.raises(PushFailed) as excinfo:
        push_fix_branch(repo, 7, url, ssl_verify=False)
    assert "SECRETPAT123" not in str(excinfo.value)
    assert "***" in str(excinfo.value)


def test_push_fix_branch_argv_whitelist_and_ssl_flag(repo, monkeypatch):
    fake = FakeRun()
    monkeypatch.setattr("gitop._run", fake)
    url = "https://oauth2:SECRETPAT@host/repo.git"
    push_fix_branch(repo, 7, url, ssl_verify=False)
    assert fake.calls == [
        ["git", "-C", str(repo), "-c", "http.sslVerify=false", "push",
         "https://host/repo.git", "issue/7-fix:issue/7-fix"]
    ]
    # F14: credential-free URL on argv; PAT in the env only
    assert "SECRETPAT" not in " ".join(fake.calls[0])
    assert fake.envs[0].get("UIA_GIT_PAT") == "SECRETPAT"
    assert fake.envs[0].get("GIT_ASKPASS")


def test_push_works_while_branch_checked_out_in_foreign_worktree(
        repo, remote_url, bare_remote, tmp_path):
    """The daemon pushes FROM the main repo while the agent's worktree still
    has issue/<iid>-fix checked out — refs are global, the push must work."""
    agent_wt = tmp_path / "agent_wt"
    git("worktree", "add", str(agent_wt), "-b", fix_branch(7), cwd=repo)
    config_user(agent_wt)
    commit_file(agent_wt, "fix.py", "fix\n", "fix")

    push_fix_branch(repo, 7, remote_url)  # from the MAIN repo

    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == \
        git("rev-parse", fix_branch(7), cwd=repo)
    assert git("branch", "--show-current", cwd=agent_wt) == fix_branch(7), (
        "the foreign worktree keeps its checkout; only the remote moved")


def test_net_env_rejects_username_without_password():
    """A2/ocr#2: a token-as-username URL (username, no password) must raise
    instead of sailing onto the git argv — and the message must not echo
    the credential-bearing URL."""
    from gitop import _net_env
    with pytest.raises(GitopError) as excinfo:
        _net_env("https://SECRETPAT@gitlab.example.com/group/repo.git")
    assert "SECRETPAT" not in str(excinfo.value)
    assert "username" in str(excinfo.value)


# --- push_fix_branch_resilient: rebase blind spot (issue#38) ------------------


def _reject_first_push_run(real_run, branch):
    """Intercept ONLY the first git push argv and fail it with the server's
    non-FF rejection (file:// bare remotes lack receive.denyNonFastForwards,
    so the real daemon failure mode must be simulated); everything else —
    including the lease retry push — runs for real."""
    import gitop
    state = {"n": 0}

    def run(argv, **kw):
        if "push" in argv:
            state["n"] += 1
            if state["n"] == 1:
                return subprocess.CompletedProcess(
                    argv, 1, "",
                    "! [rejected] {b} -> {b} (non-fast-forward)\nhint: Updates "
                    "were rejected because a pushed branch tip is behind its "
                    "remote".format(b=branch))
        return real_run(argv, **kw)
    return run


def test_resilient_push_plain_path(repo, remote_url, bare_remote):
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")

    assert push_fix_branch_resilient(repo, 7, remote_url) == "pushed"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == \
        git("rev-parse", fix_branch(7), cwd=repo)


def test_resilient_push_force_after_rebase(repo, remote_url, bare_remote,
                                           monkeypatch):
    """The pushed chain is base+fix; local then rebases the SAME patch onto
    the same base (new sha, identical patch — the merge-time-rebase flow).
    Plain push is rejected non-FF; the lease retry must land the rewritten
    tip because the range-diff orphan check finds no lost commit."""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    old = git("rev-parse", fix_branch(7), cwd=bare_remote)

    git("reset", "--hard", "HEAD~1", cwd=repo)
    rewritten = commit_file(repo, "fix.py", "fix\n", "fix (rebased)")
    assert rewritten != old

    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    assert push_fix_branch_resilient(repo, 7, remote_url) == "force-pushed"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == \
        rewritten


def test_resilient_push_refuses_unsafe_rewrite(repo, remote_url, bare_remote,
                                               monkeypatch):
    """A rewrite that DROPS the pushed patch (a different file changed
    instead) must be refused: the range-diff orphan check fails, the
    PushFailed carries the reason, and the remote stays untouched."""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    old = git("rev-parse", fix_branch(7), cwd=bare_remote)

    git("reset", "--hard", "HEAD~1", cwd=repo)
    commit_file(repo, "other.py", "other\n", "other")

    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    with pytest.raises(PushFailed) as excinfo:
        push_fix_branch_resilient(repo, 7, remote_url)
    assert "rewrite unsafe" in str(excinfo.value)
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == old


def test_resilient_unsafe_rewrite_failure_is_permanent(repo, remote_url,
                                                       bare_remote,
                                                       monkeypatch):
    """issue#264: the rewrite-unsafe refusal is deterministic — same chain,
    same verdict — so it must classify as PermanentPushFailed (still a
    PushFailed), letting the sweep escalate once per tip instead of
    spinning every round."""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)

    git("reset", "--hard", "HEAD~1", cwd=repo)
    commit_file(repo, "other.py", "other\n", "other")

    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    with pytest.raises(gitop.PermanentPushFailed) as excinfo:
        push_fix_branch_resilient(repo, 7, remote_url)
    assert isinstance(excinfo.value, PushFailed)
    assert "rewrite unsafe" in str(excinfo.value)


def test_resilient_push_local_strictly_behind_self_heals(repo, remote_url,
                                                         bare_remote,
                                                         monkeypatch):
    """issue#393 sweep 假债形态：本地 issue/N-fix 严格落后远端（外部交付
    已推、本地 ref 从未对账）——本地 tip 是远端 tip 的祖先，远端已含本地
    全部提交，非重写风险。落后推送被 non-FF 拒后不得升级
    PermanentPushFailed（假「变基丢失远端已推提交」求助），应 FF 本地到
    远端 tip 自愈（零独有提交，无损）并返回 behind-remote，远端零接触。"""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    delivered = commit_file(repo, "more.py", "more\n", "delivered")
    push_fix_branch(repo, 7, remote_url)          # 远端＝交付 tip
    git("reset", "--hard", "HEAD~1", cwd=repo)    # 本地拨回旧位＝严格落后
    git("checkout", "--detach", cwd=repo)  # 主仓形态：ref 未被本仓 checkout
    # （不 detach 则 branch -f 拒绝拨当前分支，测不到自愈路径本身）

    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    assert push_fix_branch_resilient(repo, 7, remote_url) == "behind-remote"
    assert git("rev-parse", fix_branch(7), cwd=repo) == delivered, \
        "本地应自愈 FF 到远端 tip"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) \
        == delivered, "远端零接触"


def test_resilient_push_local_behind_heal_failure_not_swallowed(
        repo, remote_url, bare_remote, monkeypatch):
    """issue#393 自愈的非确定性失败（如 branch -f 撞 ref 锁）不得静默吞
    ——同 ensure_fix_branch 契约只降级 worktree 持有的确定性拒绝，其他
    环境病上抛交调用方重试；静默吞＝假「已自愈」journal＋防抖掩埋（B 册
    终闸 F1）。"""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    delivered = commit_file(repo, "more.py", "more\n", "delivered")
    push_fix_branch(repo, 7, remote_url)
    git("reset", "--hard", "HEAD~1", cwd=repo)
    git("checkout", "--detach", cwd=repo)

    def locked_branch(repo_, branch_, to_sha):
        raise gitop.GitopError(
            "git branch -f failed: fatal: cannot lock ref "
            "'refs/heads/issue/7-fix': Unable to create "
            "'.git/refs/heads/issue/7-fix.lock': File exists")

    monkeypatch.setattr(gitop, "point_branch", locked_branch)
    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    with pytest.raises(gitop.GitopError) as excinfo:
        push_fix_branch_resilient(repo, 7, remote_url)
    assert "lock" in str(excinfo.value), "上抛的是真实环境病而非静默吞"
    assert git("rev-parse", fix_branch(7), cwd=repo) != delivered, \
        "自愈未发生，本地保持旧位"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) \
        == delivered, "远端零接触"


def test_push_force_with_lease_argv_shape_and_sha_gate(repo, monkeypatch):
    fake = FakeRun()
    monkeypatch.setattr("gitop._run", fake)
    url = "https://oauth2:SECRETPAT@host/repo.git"
    tip = "a" * 40
    push(repo, url, "issue/7-fix:issue/7-fix", ssl_verify=False,
         force_with_lease=f"issue/7-fix:{tip}")
    assert fake.calls[0][-3] == f"--force-with-lease=issue/7-fix:{tip}"
    assert "SECRETPAT" not in " ".join(fake.calls[0])
    with pytest.raises(RefspecViolation):
        push(repo, url, "issue/7-fix:issue/7-fix", ssl_verify=False,
             force_with_lease="issue/7-fix:not-a-sha")


# --- push_force_classified: force 落地失败分类（ag-cad1d6 High-1） ---------------


def _canned_run(blob):
    """_run 替身：固定 stderr/returncode=1（git push 失败面）。"""
    def run(argv, cwd, env=None):
        return subprocess.CompletedProcess(argv, 1, stdout="", stderr=blob)
    return run


def test_push_force_classified_marks_deterministic_rejections(
        repo, monkeypatch):
    """词表命中态：受保护分支禁 force／pre-receive 拒绝／服务器配置性
    拒绝改写（denyNonFastForwards）都是确定性拒绝——抛 ForcePushRejected
    （仍属 PushFailed），调用方轮转或终局，绝不按传输病无限重试。"""
    lease = f"issue/7-fix:{'a' * 40}"
    for blob in (
        "remote: error: GH006: Protected branch update failed for "
        "refs/heads/issue/7-fix\n ! [remote rejected] issue/7-fix -> "
        "issue/7-fix (pre-receive hook declined)",
        "remote: error: Cannot force-push to this protected branch",
        "remote: error: denying non-fast-forward refs/heads/issue/7-fix "
        "(you should pull first)",
    ):
        monkeypatch.setattr(gitop, "_run", _canned_run(blob))
        with pytest.raises(ForcePushRejected):
            push_force_classified(repo, "file:///tmp/r.git",
                                  "issue/7-fix:issue/7-fix",
                                  force_with_lease=lease)


def test_push_force_classified_transport_and_unknown_stay_transient(
        repo, monkeypatch):
    """词表未命中两态：传输病与未知远端拒绝维持 PushFailed 单态上抛
    （poll 层有界重试面）——分类只对词表命中的确定性形态生效，miss 即
    保守重试，不误终局。"""
    lease = f"issue/7-fix:{'a' * 40}"
    for blob in ("fatal: unable to access 'https://x/y.git': "
                 "Could not resolve host: x",
                 "! [remote rejected] issue/7-fix -> issue/7-fix "
                 "(no such user)"):
        monkeypatch.setattr(gitop, "_run", _canned_run(blob))
        with pytest.raises(PushFailed) as excinfo:
            push_force_classified(repo, "file:///tmp/r.git",
                                  "issue/7-fix:issue/7-fix",
                                  force_with_lease=lease)
        assert not isinstance(excinfo.value, ForcePushRejected)


def test_push_force_classified_pins_english_locale_and_lease_argv(
        repo, monkeypatch):
    """分类词表吃 stderr 小写子串（_TRANSPORT_MARKERS 同款纪律）：必须
    钉 LC_ALL=C，本地化 git 译文才不会 miss；lease argv 形态与 push()
    一致。"""
    fake = FakeRun()
    monkeypatch.setattr(gitop, "_run", fake)
    tip = "a" * 40
    push_force_classified(repo, "https://oauth2:SECRETPAT@host/repo.git",
                          "issue/7-fix:issue/7-fix", ssl_verify=False,
                          force_with_lease=f"issue/7-fix:{tip}")
    assert fake.envs[0].get("LC_ALL") == "C"
    assert fake.calls[0][-3] == f"--force-with-lease=issue/7-fix:{tip}"
    assert "SECRETPAT" not in " ".join(fake.calls[0])


def test_push_force_classified_real_protected_remote_rejects(
        repo, remote_url, bare_remote):
    """真实锚：bare 远端 receive.denyNonFastForwards=true（file:// 上真实
    生效，输出「denying non-fast-forward」）拒 force 改写 →
    ForcePushRejected，远端 ref 不动。"""
    git("config", "receive.denyNonFastForwards", "true", cwd=bare_remote)
    git("checkout", "-B", fix_branch(7), cwd=repo)
    first = commit_file(repo, "one.txt", "1\n", "one")
    git("push", remote_url, f"{fix_branch(7)}:{fix_branch(7)}", cwd=repo)
    git("reset", "--hard", "HEAD~1", cwd=repo)
    commit_file(repo, "two.txt", "2\n", "two (rewritten)")
    with pytest.raises(ForcePushRejected):
        push_force_classified(repo, remote_url,
                              f"{fix_branch(7)}:{fix_branch(7)}",
                              force_with_lease=f"{fix_branch(7)}:{first}")
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}",
               cwd=bare_remote) == first, "被拒后远端不动"


# --- 精确 sha refspec：根除假 ack（ag-852c8f High-2） ----------------------------


def test_push_sha_refspec_form_passes_whitelist(repo, monkeypatch):
    """白名单第二形态（仅此形态，最小开口）：<40-hex>:refs/heads/issue/
    <iid>-fix 直接出门到 argv；全零 OID（push refspec 语义＝删远端分支）、
    短 sha、钉错目标 ref 一律 RefspecViolation——git 字节未执行前拒。"""
    fake = FakeRun()
    monkeypatch.setattr("gitop._run", fake)
    url = "https://oauth2:SECRETPAT@host/repo.git"
    tip = "a" * 40
    lease = f"issue/7-fix:{'b' * 40}"
    push(repo, url, f"{tip}:refs/heads/issue/7-fix", ssl_verify=False,
         force_with_lease=lease)
    assert fake.calls[0][-2] == "https://host/repo.git", "PAT 不上 argv"
    assert fake.calls[0][-1] == f"{tip}:refs/heads/issue/7-fix"
    assert fake.calls[0][-3] == f"--force-with-lease={lease}"
    for bad in (
            f"{'0' * 40}:refs/heads/issue/7-fix",   # 删分支语义
            "deadbeef:refs/heads/issue/7-fix",      # 非 40-hex
            f"{tip}:refs/heads/master",             # 目标非 fix 分支
            f"{tip}:issue/7-fix",                   # 目标缺 refs/heads/ 前缀
    ):
        with pytest.raises(RefspecViolation):
            push(repo, url, bad, ssl_verify=False)


def test_sha_refspec_push_lands_verified_sha_not_moved_branch(
        repo, remote_url, bare_remote):
    """窗口模拟·本地侧（High-2 机制复现的反面）：探测（tip==handoff）后
    本地分支被协议外写手移动——sha refspec 推的仍是探测时验证的 commit，
    远端落地即验证内容，delivered ack 诚实。branch:branch 旧形态在此
    场景会把 rogue tip 带出门（假 ack）。"""
    branch = fix_branch(7)
    git("checkout", "-B", branch, cwd=repo)
    base = commit_file(repo, "base.txt", "base\n", "base")
    git("push", remote_url, f"{branch}:{branch}", cwd=repo)
    handoff = commit_file(repo, "fix.txt", "fix\n", "fix")  # 探测时 tip
    commit_file(repo, "rogue.txt", "rogue\n", "rogue")      # 窗口内写手移动分支

    push_force_classified(repo, remote_url, f"{handoff}:refs/heads/{branch}",
                          force_with_lease=f"{branch}:{base}")

    assert git("rev-parse", f"refs/heads/{branch}", cwd=bare_remote) == \
        handoff, "落地的是验证过的 sha，不是分支当前位置"


def test_sha_refspec_lease_mismatch_after_remote_moves_fails_no_fake_ack(
        repo, remote_url, bare_remote):
    """窗口模拟·远端侧：探测→push 之间远端 ref 被协议外写手移动——
    lease 期望值（探测时远端 tip）失配 → push 失败上抛，远端保持移动后
    内容：写手只能把落地打成失败（重探重试），绝无「落地未验证内容而
    ack 报 handoff」的假 ack 成功。"""
    branch = fix_branch(7)
    git("checkout", "-B", branch, cwd=repo)
    probed = commit_file(repo, "probed.txt", "p\n", "probed tip")  # 探测时远端 tip
    git("push", remote_url, f"{branch}:{branch}", cwd=repo)
    moved = commit_file(repo, "moved.txt", "m\n", "external writer moved remote")
    git("push", remote_url, f"{branch}:{branch}", cwd=repo)
    handoff = commit_file(repo, "fix.txt", "f\n", "verified rewrite")

    with pytest.raises(PushFailed) as excinfo:
        push_force_classified(repo, remote_url,
                              f"{handoff}:refs/heads/{branch}",
                              force_with_lease=f"{branch}:{probed}")
    assert not isinstance(excinfo.value, ForcePushRejected), \
        "stale info 未命中词表：保守面＝可重试 PushFailed"
    assert git("rev-parse", f"refs/heads/{branch}", cwd=bare_remote) == \
        moved, "失配拒绝后远端不动（保持移动后内容）"


def test_resilient_force_lands_probed_tip_not_moved_branch(
        repo, remote_url, bare_remote, monkeypatch):
    """legacy 同形窗口对齐（ag-852c8f 交付物 3）：rescue 的 rev-parse 探测
    （local_tip）与 push 之间本地分支被移动——落地必须是探测时过
    range-diff 验证的 local_tip，不是分支当前位置。"""
    import gitop
    branch = fix_branch(7)
    git("checkout", "-B", branch, cwd=repo)
    base = commit_file(repo, "base.txt", "base\n", "base")
    git("push", remote_url, f"{branch}:{branch}", cwd=repo)
    old = commit_file(repo, "old.txt", "old\n", "old chain")
    git("push", remote_url, f"{branch}:{branch}", cwd=repo)
    git("reset", "--hard", base, cwd=repo)
    commit_file(repo, "newbase.txt", "nb\n", "new base")
    git("cherry-pick", old, cwd=repo)
    verified = git("rev-parse", "HEAD", cwd=repo)  # 探测将读到的 local_tip

    real_tip = gitop.remote_branch_tip

    def moving_tip(*args, **kwargs):
        tip = real_tip(*args, **kwargs)
        # 探测（rev-parse local_tip）与 push 之间的协议外写手
        git("commit", "--allow-empty", "-m", "rogue external writer",
            cwd=repo)
        return tip
    monkeypatch.setattr(gitop, "remote_branch_tip", moving_tip)

    assert push_fix_branch_resilient(repo, 7, remote_url) == "force-pushed"
    assert git("rev-parse", f"refs/heads/{branch}", cwd=bare_remote) == \
        verified, "rescue 落地探测验证的 tip，不携带 rogue 移动"


def test_rebase_safe_to_force_remote_ancestor_is_safe(repo, remote_url,
                                                      bare_remote):
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    local_tip = git("rev-parse", fix_branch(7), cwd=repo)
    commit_file(repo, "more.py", "more\n", "more")  # 本地领先远端
    ok, reason = rebase_safe_to_force(
        repo, fix_branch(7), local_tip, git("rev-parse", fix_branch(7), cwd=repo))
    assert ok and "ancestor" in reason


def test_resilient_push_local_behind_degrades_when_branch_held(
        repo, remote_url, bare_remote, monkeypatch):
    """契约演化：issue#38 B-F1——远端被别处推进（严格领先本地）时 rescue
    不得空 range 崩溃（曾以「本地落后」raise 作护栏）→ issue#393——本地
    严格落后＝远端已含本地全部提交，非重写风险，重分类 behind-remote 免
    债免假求助（2026-11-27 TitanNavi 假求助事故实证）。本测试 setup 的
    repo 自身 checkout 持有 issue/7-fix＝worktree-held 形态：自愈降级不
    FF、分支保持旧位，与 test_resilient_push_local_strictly_behind_
    self_heals（ref 未被持有→自愈 FF 到远端 tip）分别锁降级/自愈两形态。"""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)
    old = git("rev-parse", fix_branch(7), cwd=bare_remote)

    clone2 = bare_remote.parent / "remote.git2"
    git("clone", remote_url, str(clone2), cwd=bare_remote.parent)
    config_user(clone2)
    git("checkout", fix_branch(7), cwd=clone2)
    commit_file(clone2, "extra.txt", "extra\n", "extra (elsewhere)")
    git("push", "origin", fix_branch(7), cwd=clone2)
    git("fetch", "origin", fix_branch(7), cwd=repo)  # 主仓获知远端推进
    new_remote = git("rev-parse", fix_branch(7), cwd=bare_remote)
    assert new_remote != old
    local_before = git("rev-parse", fix_branch(7), cwd=repo)

    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    assert push_fix_branch_resilient(repo, 7, remote_url) == "behind-remote"
    assert git("rev-parse", fix_branch(7), cwd=repo) == local_before, \
        "分支被本仓 checkout 持有：自愈降级不 FF，保持旧位"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == \
        new_remote, "远端零接触"


def test_resilient_push_subject_quoting_no_false_refusal(repo, remote_url,
                                                         bare_remote,
                                                         monkeypatch):
    """保留对（patch-id 相同）的主题里恰好引用了 range-diff 输出文本时，
    行首锚定正则不得误判为孤儿行（B-F3 假阳性面）。"""
    import gitop
    git("checkout", "-B", fix_branch(7), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 7, remote_url)

    git("reset", "--hard", "HEAD~1", cwd=repo)
    quoted = commit_file(repo, "fix.py", "fix\n",
                         "fix — 9: 497fc9b < -: -------- (quoted)")
    monkeypatch.setattr("gitop._run",
                        _reject_first_push_run(gitop._run, fix_branch(7)))
    assert push_fix_branch_resilient(repo, 7, remote_url) == "force-pushed"
    assert git("rev-parse", f"refs/heads/{fix_branch(7)}", cwd=bare_remote) == \
        quoted


# --- fix_branch_pushed -------------------------------------------------------


def test_fix_branch_pushed_true_when_tips_equal(repo, remote_url):
    git("checkout", "-B", fix_branch(9), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    push_fix_branch(repo, 9, remote_url)
    assert fix_branch_pushed(repo, 9, remote_url) is True


def test_fix_branch_pushed_false_when_remote_branch_missing(repo, remote_url):
    """远端分支缺失（空 tip）＝从未推送，是普通 False 而非错误。"""
    git("checkout", "-B", fix_branch(9), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    assert fix_branch_pushed(repo, 9, remote_url) is False


def test_fix_branch_pushed_ls_remote_error_propagates(repo, remote_url,
                                                      monkeypatch):
    """ls-remote（网络/认证）失败按既有语义抛 GitopError——查询失败
    绝不能被误读成「未推送」。"""
    import gitop
    git("checkout", "-B", fix_branch(9), cwd=repo)
    commit_file(repo, "fix.py", "fix\n", "fix")
    real_run = gitop._run

    def broken_ls_run(cmd, cwd, env=None):
        if "ls-remote" in cmd:
            return subprocess.CompletedProcess(cmd, 128, stdout="",
                                               stderr="connection refused")
        return real_run(cmd, cwd, env=env)

    monkeypatch.setattr("gitop._run", broken_ls_run)
    with pytest.raises(GitopError):
        fix_branch_pushed(repo, 9, remote_url)


# --- ensure_fix_branch (plan Task 3: 开发分支准备) ---------------------------


def _assert_main_checkout_untouched(repo):
    """ensure_fix_branch 绝不切主检出：分支不变、无新 worktree 注册。"""
    assert current_branch(repo) == "master"
    worktrees = git("worktree", "list", cwd=repo).splitlines()
    assert len(worktrees) == 1


def test_ensure_fix_branch_creates_from_agent_remote_default_when_remote_absent(
        repo, remote_url):
    """新 issue：远端无开发支 → 从最新 agent-remote/<default> 创建本地分支，
    返回其 tip。"""
    fetch_base(repo, remote_url, "master")
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    baseline = git("rev-parse", agent_tracking_ref("master"), cwd=repo)
    assert tip == baseline
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == baseline
    _assert_main_checkout_untouched(repo)


def test_ensure_fix_branch_uses_remote_position_when_local_absent(
        repo, remote_url, tmp_path):
    """远端开发支已存在 → fetch 其有效位置进 agent-remote 命名空间，本地
    分支从该位置创建。"""
    remote_tip = advance_remote(tmp_path, remote_url, "fix1",
                                branch="issue/7-fix")
    fetch_base(repo, remote_url, "master")
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == remote_tip
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == remote_tip
    assert git("rev-parse", "refs/remotes/agent-remote/issue/7-fix",
               cwd=repo) == remote_tip
    _assert_main_checkout_untouched(repo)


def test_ensure_fix_branch_fastforwards_local_behind_remote(
        repo, remote_url, tmp_path):
    """本地支落后远端（零独有提交）→ FF 到远端有效位（ag-f63b80/
    ag-6d7ab4 判例：建单基线对账，Router 上下文不再拿旧位）。原契约
    「已有本地支 NEVER reset」故收窄为「可证无损才对账」——搁浅形态
    （远端被外部 force-update 到领先位）下按旧位建单会重放已交付内容；
    真分叉保护由 test_ensure_fix_branch_keeps_genuinely_diverged_local
    锁定，主检出仍绝不动。"""
    fetch_base(repo, remote_url, "master")
    baseline = git("rev-parse", agent_tracking_ref("master"), cwd=repo)
    git("branch", fix_branch(7), baseline, cwd=repo)
    remote_tip = advance_remote(tmp_path, remote_url, "fix2",
                                branch="issue/7-fix")
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == remote_tip, "落后即 FF 到远端"
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == remote_tip
    assert git("rev-parse", "refs/remotes/agent-remote/issue/7-fix",
               cwd=repo) == remote_tip, "远端有效位置仍须 fetch 进 tracking ref"
    _assert_main_checkout_untouched(repo)


def test_ensure_fix_branch_degrades_when_branch_held_by_worktree(
        repo, remote_url, tmp_path):
    """分支被 agent worktree 持有 checkout 时 git branch -f 拒绝——
    对账降级回旧契约（不动本地支、不抛）：对账例行触发于 happy 交付后
    （本地留回合基线、远端进到 delivered handoff），抛错会让 orchestrator
    以「baseline fetch failed」无限 defer 整回合（评审环 ocr #1，
    ag-a5472a）。"""
    fetch_base(repo, remote_url, "master")
    advance_remote(tmp_path, remote_url, "fix1", branch="issue/7-fix")
    first = ensure_fix_branch(repo, 7, "master", remote_url)
    agent_env = tmp_path / "agent-env"
    git("worktree", "add", str(agent_env), fix_branch(7), cwd=repo)
    adv = tmp_path / "adv-top"
    git("clone", "-b", "issue/7-fix", remote_url, str(adv), cwd=tmp_path)
    config_user(adv)
    commit_file(adv, "remote2.txt", "fix3\n", "remote: fix3")
    git("push", "origin", "HEAD:issue/7-fix", cwd=adv)
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == first, "worktree 持有分支时对账降级：本地支不动、不抛"
    assert current_branch(repo) == "master"


def test_ensure_fix_branch_keeps_local_leading_net_zero_tree(
        repo, remote_url, tmp_path):
    """本地严格领先且端点树恰与远端相同（fix+revert 净值零树）→ 旧契约
    保护面：不动本地支——端点树相等≠逐提交无损（中间提交历史会被
    reset 销毁），树等价 reset 只许用于真分叉的外部同树重写形态
    （B 册终闸 warning，ag-a5472a）。"""
    fetch_base(repo, remote_url, "master")
    advance_remote(tmp_path, remote_url, "fix1", branch="issue/7-fix")
    ensure_fix_branch(repo, 7, "master", remote_url)
    git("checkout", fix_branch(7), cwd=repo)
    commit_file(repo, "probe.txt", "x\n", "add probe")
    (repo / "probe.txt").unlink()
    git("add", "-A", cwd=repo)
    git("commit", "-m", "revert probe", cwd=repo)
    leading = git("rev-parse", "HEAD", cwd=repo)
    git("checkout", "master", cwd=repo)
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == leading, "本地严格领先（净值零树）不得被 reset"
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == leading


def test_ensure_fix_branch_propagates_unexpected_reconcile_failure(
        repo, remote_url, tmp_path, monkeypatch):
    """对账降级只认 worktree 持有的确定性拒绝；其他环境病上抛
    （orchestrator defer 面可见可诊断），绝不静默吞（ocr 轮2 #2，
    ag-a5472a）。"""
    fetch_base(repo, remote_url, "master")
    advance_remote(tmp_path, remote_url, "fix1", branch="issue/7-fix")
    ensure_fix_branch(repo, 7, "master", remote_url)
    _rewrite_remote_tip(tmp_path, remote_url, "rewritten: fix1")  # 树等价对账路径

    def boom(repo, branch, to_sha):
        raise GitopError("git branch -f failed: fatal: some environment broke")

    monkeypatch.setattr(gitop, "point_branch", boom)
    with pytest.raises(GitopError):
        ensure_fix_branch(repo, 7, "master", remote_url)


def _rewrite_remote_tip(tmp_path, remote_url, msg, extra_change=None,
                        branch="issue/7-fix"):
    """改写远端开发支 tip（仿 advance_remote）：缺省同树 amend（树不变、
    哈希变——外部同树重写/搁浅形态）；extra_change=(文件名, 内容) 时
    amend 并改树。force push 归位，返回新 tip sha。"""
    adv = tmp_path / f"adv{next(_advance_counter)}"
    git("clone", "-b", branch, remote_url, str(adv), cwd=tmp_path)
    config_user(adv)
    if extra_change is not None:
        name, content = extra_change
        (adv / name).write_text(content)
        git("add", "-A", cwd=adv)
    git("commit", "--amend", "-m", msg, cwd=adv)
    git("push", "-f", "origin", f"HEAD:{branch}", cwd=adv)
    return git("rev-parse", "HEAD", cwd=adv)


def test_ensure_fix_branch_resets_tree_equal_divergence(
        repo, remote_url, tmp_path):
    """外部同树重写（搁浅形态，ag-f63b80 判例）：远端 tip 被同树 amend
    改写（树逐字节一致、仅哈希不同）→ 二次 ensure 把本地支 reset 到新
    tip——建单基线不再拿旧位。"""
    fetch_base(repo, remote_url, "master")
    advance_remote(tmp_path, remote_url, "fix1", branch="issue/7-fix")
    first = ensure_fix_branch(repo, 7, "master", remote_url)
    rewritten = _rewrite_remote_tip(tmp_path, remote_url, "rewritten: fix1")
    assert rewritten != first, "同树 amend 必须产出新哈希"
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == rewritten, "树等价分叉 reset 到远端新位"
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == rewritten
    _assert_main_checkout_untouched(repo)


def test_ensure_fix_branch_keeps_genuinely_diverged_local(
        repo, remote_url, tmp_path):
    """真分叉（树不同，本地可能合法领先）保护面保留：本地支不动，远端
    有效位置只进 tracking ref——交交付面 range-diff 护栏裁决，绝不盲 reset。"""
    fetch_base(repo, remote_url, "master")
    advance_remote(tmp_path, remote_url, "fix1", branch="issue/7-fix")
    ensure_fix_branch(repo, 7, "master", remote_url)
    local_new = _commit_on_fix_branch(repo, "local.txt", "local\n",
                                      "local work")
    rewritten = _rewrite_remote_tip(
        tmp_path, remote_url, "rewritten: fix1",
        extra_change=("remote.txt", "fix1-rewritten\n"))
    tip = ensure_fix_branch(repo, 7, "master", remote_url)
    assert tip == local_new, "真分叉不动本地支"
    assert git("rev-parse", "refs/heads/issue/7-fix", cwd=repo) == local_new
    assert git("rev-parse", "refs/remotes/agent-remote/issue/7-fix",
               cwd=repo) == rewritten, "tracking ref 已更新到远端有效位"
    _assert_main_checkout_untouched(repo)


def test_trees_identical_same_tree_true_different_tree_false(
        repo, remote_url):
    """纯函数面：trees_identical 同树异哈希（commit-tree 重挂同树）真、
    不同树假——裸 returncode 判定，非零即 False 不抛。"""
    tip = git("rev-parse", "HEAD", cwd=repo)
    same_tree = git("commit-tree", f"{tip}^{{tree}}", "-m", "same tree",
                    cwd=repo)
    diverged_tree = commit_file(repo, "other.txt", "other\n", "other tree")
    assert trees_identical(repo, tip, same_tree) is True
    assert trees_identical(repo, tip, diverged_tree) is False


def test_is_ancestor_directionality(repo, remote_url):
    """纯函数面：is_ancestor 祖先方向性——正向真、反向假（裸
    returncode，非零即 False 不抛）。"""
    tip = git("rev-parse", "HEAD", cwd=repo)
    descendant = commit_file(repo, "descendant.txt", "d\n", "descendant")
    assert is_ancestor(repo, tip, descendant) is True
    assert is_ancestor(repo, descendant, tip) is False


def test_merge_base_identity_and_ancestor(repo, remote_url):
    """ag-fb9e5a 基线领先判别原语：merge_base 公共祖先——相等提交返回
    自身（不领先），祖先对的公共祖先＝祖先位（领先/分叉时 != 基线）。"""
    tip = git("rev-parse", "HEAD", cwd=repo)
    assert gitop.merge_base(repo, tip, tip) == tip
    descendant = commit_file(repo, "mb-descendant.txt", "d\n", "descendant")
    assert gitop.merge_base(repo, descendant, tip) == tip
    assert gitop.merge_base(repo, descendant, tip) != descendant


# --- agora external delivery: push_verified_commit / fetch_fix_branch_tip ----


def _commit_on_fix_branch(repo, name, content, msg, iid=7):
    branch = fix_branch(iid)
    exists = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet",
         f"refs/heads/{branch}"], capture_output=True)
    if exists.returncode != 0:
        git("branch", branch, cwd=repo)
    git("checkout", branch, cwd=repo)
    sha = commit_file(repo, name, content, msg)
    git("checkout", "master", cwd=repo)
    return sha


def test_push_verified_commit_exact_refspec_never_force(
        repo, remote_url, bare_remote, monkeypatch):
    """计划 Task 4：非 force 的 <sha>:refs/heads/issue/<iid>-fix 精确推送——
    argv 恒此形态（无 --force、无任何其他 ref），默认分支 SHA 不动。"""
    delivery = _commit_on_fix_branch(repo, "fix.txt", "fix\n", "fix work")
    master_before = git("rev-parse", "refs/heads/master", cwd=bare_remote)
    argv = []
    real = gitop._run

    def spying_run(cmd, cwd, env=None):
        argv.append(cmd)
        return real(cmd, cwd, env=env)

    monkeypatch.setattr(gitop, "_run", spying_run)
    assert push_verified_commit(repo, 7, delivery, remote_url) == "ok"
    assert argv == [["git", "-C", str(repo), "push", remote_url,
                     f"{delivery}:refs/heads/issue/7-fix"]]
    assert git("rev-parse", "refs/heads/issue/7-fix",
               cwd=bare_remote) == delivery
    assert git("rev-parse", "refs/heads/master", cwd=bare_remote) \
        == master_before, "默认分支 SHA 不动"


def test_push_verified_commit_https_ssl_flag_and_credential_env(
        repo, monkeypatch):
    fake = FakeRun()
    monkeypatch.setattr(gitop, "_run", fake)
    url = "https://oauth2:SECRETPAT@host/repo.git"
    assert push_verified_commit(repo, 7, "a" * 40, url, ssl_verify=False) == "ok"
    assert fake.calls == [
        ["git", "-C", str(repo), "-c", "http.sslVerify=false", "push",
         "https://host/repo.git", f"{'a' * 40}:refs/heads/issue/7-fix"]]
    # F14 同口径：argv 只见无凭据 URL，PAT 只走 env
    assert "SECRETPAT" not in " ".join(fake.calls[0])
    assert fake.envs[0].get("UIA_GIT_PAT") == "SECRETPAT"
    assert fake.envs[0].get("GIT_ASKPASS")


def test_push_verified_commit_requires_full_hex_sha(repo, remote_url):
    for bad in ("", "abc123", "a" * 39, "a" * 41, "Z" * 40, 12345):
        with pytest.raises(RefspecViolation):
            push_verified_commit(repo, 7, bad, remote_url)


def test_push_verified_commit_non_ff_when_remote_moved(
        repo, remote_url, tmp_path):
    """远端 issue/<iid>-fix 已前进：精确推送返回 non_ff，远端位置不动。"""
    base = _commit_on_fix_branch(repo, "base.txt", "base\n", "base")
    assert push_verified_commit(repo, 7, base, remote_url) == "ok"
    adv = tmp_path / "adv-fix"
    git("clone", remote_url, str(adv), cwd=tmp_path)
    git("checkout", fix_branch(7), cwd=adv)  # 从远端有效位置出发
    config_user(adv)
    remote_tip = commit_file(adv, "remote.txt", "moved\n", "remote advance")
    git("push", "origin", f"HEAD:{fix_branch(7)}", cwd=adv)
    local = _commit_on_fix_branch(repo, "local.txt", "local\n", "local work")
    assert push_verified_commit(repo, 7, local, remote_url) == "non_ff"
    assert git("ls-remote", remote_url, f"refs/heads/{fix_branch(7)}",
               cwd=repo).split()[0] == remote_tip, "non_ff 后远端不动（绝不 force）"


def test_push_verified_commit_deterministic_rejection_returns_failed(
        repo, remote_url):
    """确定性失败（本地不存在该对象——重试同 commit 永不可能成功）返回
    failed，不抛异常（monitor 按 task_deliver(failed) 终局分流）。"""
    assert push_verified_commit(repo, 7, "e" * 40, remote_url) == "failed"


def test_push_verified_commit_transport_failure_raises_scrubbed(
        repo, monkeypatch):
    """传输病（拒连）抛 PushFailed（网络类，monitor 保留 awaiting_external
    按轮询节奏重试），异常文本零 PAT 泄漏。"""
    for var in ("http_proxy", "https_proxy", "all_proxy",
                "HTTP_PROXY", "HTTPS_PROXY"):
        monkeypatch.delenv(var, raising=False)
    sha = _commit_on_fix_branch(repo, "t.txt", "t\n", "t")
    url = "https://oauth2:SECRETPAT123@127.0.0.1:1/gitea/repo.git"
    with pytest.raises(PushFailed) as excinfo:
        push_verified_commit(repo, 7, sha, url, ssl_verify=False)
    assert "SECRETPAT123" not in str(excinfo.value)


def test_fetch_fix_branch_tip_reads_remote_into_agent_remote_namespace(
        repo, remote_url):
    """显式 URL fetch issue/<iid>-fix 到 agent-remote 命名空间并返回 tip：
    不改默认支、不碰主检出；本地无该分支也能取（tip 完全来自远端）。"""
    tip = _commit_on_fix_branch(repo, "fix.txt", "fix\n", "fix work")
    git("push", remote_url,
        f"refs/heads/{fix_branch(7)}:refs/heads/{fix_branch(7)}", cwd=repo)
    git("branch", "-D", fix_branch(7), cwd=repo)
    assert fetch_fix_branch_tip(repo, 7, remote_url) == tip
    assert git("rev-parse", f"refs/remotes/agent-remote/{fix_branch(7)}",
               cwd=repo) == tip
    assert current_branch(repo) == "master", "主检出不动"
    probe = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet",
         "refs/remotes/agent-remote/master"],
        capture_output=True)
    assert probe.returncode != 0, "默认支跟踪 ref 不得被创建"


def test_local_branch_tip_reads_tip_and_reports_absent(repo):
    """ag-6da714 变基轮护栏材料：本地分支 tip 只读探测——在则返回
    40-hex、不在则空串；绝不创建分支（force 只许落在在案 handoff 上）。"""
    assert local_branch_tip(repo, fix_branch(7)) == ""
    sha = _commit_on_fix_branch(repo, "fix.txt", "fix\n", "fix work")
    assert local_branch_tip(repo, fix_branch(7)) == sha
    assert local_branch_tip(repo, "issue/999-fix") == ""


def test_push_verified_commit_pins_english_locale(repo, monkeypatch):
    """评审环 ocr #1：三态分类靠 stderr 子串——必须钉 LC_ALL=C，本地化
    git 环境下 non_ff/transport 标记才不 miss（miss 会把 non_ff 误判
    failed 直接终局化）。"""
    fake = FakeRun()
    monkeypatch.setattr(gitop, "_run", fake)
    push_verified_commit(repo, 7, "a" * 40, "file:///tmp/x.git")
    assert fake.envs[0].get("LC_ALL") == "C"


def test_push_verified_commit_transient_rpc_failures_raise(repo, monkeypatch):
    """评审环 ocr #2：瞬态传输族（RPC failed/远端挂断/意外断连）必须抛
    PushFailed（poll 轮次重试面），不得误判确定性 failed 终局。"""
    for marker in (
            "error: RPC failed; HTTP 502 Bad Gateway",
            "fatal: the remote end hung up unexpectedly",
            "fetch-pack: unexpected disconnect while reading sideband packet"):
        def failing_run(cmd, cwd, env=None, _marker=marker):
            return subprocess.CompletedProcess(cmd, 128, stdout="",
                                               stderr=_marker)

        monkeypatch.setattr(gitop, "_run", failing_run)
        with pytest.raises(PushFailed):
            push_verified_commit(repo, 7, "a" * 40, "file:///tmp/r.git")


def test_push_verified_commit_rejects_null_oid(repo, remote_url):
    """终闸 B2：全零 OID 在 git push refspec 语义里是「删远端分支」且
    子进程返回 0——必须当确定性违约在边界拒绝（board 是半可信输入）。"""
    with pytest.raises(RefspecViolation):
        push_verified_commit(repo, 7, "0" * 40, remote_url)


def test_push_verified_commit_narrows_connection_transport_matches(
        repo, monkeypatch):
    """终闸 B3：裸词 connection 不作传输标记——远端 hook 回显该词的
    确定性拒绝不得误判瞬态（无限重试占名额）；SSH 拒连/超时仍属传输。"""
    def canned(marker):
        def run(cmd, cwd, env=None):
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=marker)
        return run

    hook_echo = ("remote: closing connection pool\n"
                 "! [remote rejected] issue/7-fix (pre-receive hook declined)")
    monkeypatch.setattr(gitop, "_run", canned(hook_echo))
    assert push_verified_commit(repo, 7, "a" * 40,
                                "file:///tmp/r.git") == "failed"
    for ssh in ("ssh: connect to host g.invalid port 22: Connection refused",
                "ssh: connect to host g.invalid port 22: "
                "Connection timed out"):
        monkeypatch.setattr(gitop, "_run", canned(ssh))
        with pytest.raises(PushFailed):
            push_verified_commit(repo, 7, "a" * 40, "ssh://g.invalid/r.git")


# --- ag-af6e1a fix1: git 网络子进程 BatchMode/ConnectTimeout 注入 -----------

def test_git_batchmode_env_injected_for_ssh_network_ops(monkeypatch):
    """_run 单咽喉注入 GIT_SSH_COMMAND（BatchMode/ConnectTimeout=10）。"""
    captured = {}

    def fake_run(cmd, cwd, capture_output, text, env):
        captured["cwd"] = cwd
        captured["env"] = env
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(gitop.subprocess, "run", fake_run)
    monkeypatch.delenv("GIT_SSH_COMMAND", raising=False)
    gitop._run(["git", "ls-remote", "https://x.invalid/r.git"], cwd="/tmp")
    ssh = captured["env"]["GIT_SSH_COMMAND"]
    assert "-o BatchMode=yes" in ssh, "口令提示禁用：永不交互挂起"
    assert "-o ConnectTimeout=10" in ssh, "链路握手上限 10s"
    assert captured["env"]["GIT_TERMINAL_PROMPT"] == "0"
    assert captured["cwd"] == "/tmp"


def test_git_batchmode_user_explicit_ssh_command_not_overridden(monkeypatch):
    """用户显式设置的 GIT_SSH_COMMAND 不被覆盖（os.environ 合并语义）。"""
    captured = {}

    def fake_run(cmd, cwd, capture_output, text, env):
        captured["env"] = env
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(gitop.subprocess, "run", fake_run)
    monkeypatch.setenv("GIT_SSH_COMMAND", "ssh -i /my/key -o ConnectTimeout=3")
    gitop._run(["git", "fetch", "x"], cwd="/tmp")
    assert captured["env"]["GIT_SSH_COMMAND"] == \
        "ssh -i /my/key -o ConnectTimeout=3"
