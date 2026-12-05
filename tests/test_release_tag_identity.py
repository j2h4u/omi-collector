"""Exercise release selection against a real local Git remote."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

_HELPER = Path(__file__).resolve().parents[1] / "scripts/dev-deploy-release.sh"


def _git(repo: Path, *args: str, env: dict[str, str]) -> str:
    result = subprocess.run(("git", "-C", str(repo), *args), env=env, check=True, capture_output=True, text=True)
    return result.stdout.strip()


@pytest.fixture
def release_repo(tmp_path: Path) -> tuple[Path, Path, dict[str, str]]:
    env = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}
    remote = tmp_path / "origin.git"
    repo = tmp_path / "checkout"
    subprocess.run(("git", "init", "--bare", str(remote)), env=env, check=True, capture_output=True)
    subprocess.run(("git", "init", "-b", "main", str(repo)), env=env, check=True, capture_output=True)
    _git(repo, "config", "user.name", "Release Test", env=env)
    _git(repo, "config", "user.email", "test@example.invalid", env=env)
    _git(repo, "remote", "add", "origin", str(remote), env=env)
    scripts = repo / "scripts"
    scripts.mkdir()
    shutil.copy2(_HELPER, scripts / _HELPER.name)
    deployer = scripts / "deploy-systemd-service.sh"
    deployer.write_text(
        '#!/usr/bin/env bash\ngit -C "$(dirname "$0")" rev-parse HEAD > "$RELEASE_TEST_RECEIPT"\n',
        encoding="utf-8",
    )
    deployer.chmod(0o755)
    _git(repo, "add", "scripts", env=env)
    _git(repo, "commit", "-m", "candidate", env=env)
    _git(repo, "push", "origin", "main", env=env)
    env["RELEASE_TEST_RECEIPT"] = str(tmp_path / "receipt")
    env["TMPDIR"] = str(tmp_path)
    return repo, remote, env


def _run(repo: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        (str(repo / "scripts/dev-deploy-release.sh"), "v1.2.3"),
        cwd=repo,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )


@pytest.mark.parametrize("annotated", [False, True])
def test_origin_tag_deploys_immutable_commit(
    release_repo: tuple[Path, Path, dict[str, str]],
    annotated: bool,
) -> None:
    repo, _, env = release_repo
    commit = _git(repo, "rev-parse", "HEAD", env=env)
    args = ("-a", "v1.2.3", "-m", "release") if annotated else ("v1.2.3",)
    _git(repo, "tag", *args, env=env)
    _git(repo, "push", "origin", "refs/tags/v1.2.3", env=env)
    result = _run(repo, env)
    assert result.returncode == 0, result.stderr
    assert Path(env["RELEASE_TEST_RECEIPT"]).read_text(encoding="utf-8").strip() == commit


def test_local_only_tag_is_refused(release_repo: tuple[Path, Path, dict[str, str]]) -> None:
    repo, _, env = release_repo
    _git(repo, "tag", "v1.2.3", env=env)
    result = _run(repo, env)
    assert result.returncode != 0
    assert not Path(env["RELEASE_TEST_RECEIPT"]).exists()


def test_distinct_annotated_tags_on_same_commit_are_refused(
    release_repo: tuple[Path, Path, dict[str, str]],
) -> None:
    repo, _, env = release_repo
    _git(repo, "tag", "-a", "v1.2.3", "-m", "remote", env=env)
    _git(repo, "push", "origin", "refs/tags/v1.2.3", env=env)
    _git(repo, "tag", "-f", "-a", "v1.2.3", "-m", "different", env=env)
    result = _run(repo, env)
    assert result.returncode != 0
    assert "conflicts with origin" in result.stderr
    assert not Path(env["RELEASE_TEST_RECEIPT"]).exists()


def test_local_tag_on_different_commit_is_refused(release_repo: tuple[Path, Path, dict[str, str]]) -> None:
    repo, _, env = release_repo
    _git(repo, "tag", "v1.2.3", env=env)
    _git(repo, "push", "origin", "refs/tags/v1.2.3", env=env)
    _git(repo, "commit", "--allow-empty", "-m", "different", env=env)
    _git(repo, "tag", "-f", "v1.2.3", env=env)
    result = _run(repo, env)
    assert result.returncode != 0
    assert "conflicts with origin" in result.stderr
    assert not Path(env["RELEASE_TEST_RECEIPT"]).exists()


def test_origin_tag_outside_main_is_refused(release_repo: tuple[Path, Path, dict[str, str]]) -> None:
    repo, _, env = release_repo
    _git(repo, "commit", "--allow-empty", "-m", "unreleased", env=env)
    _git(repo, "tag", "v1.2.3", env=env)
    _git(repo, "push", "origin", "refs/tags/v1.2.3", env=env)
    result = _run(repo, env)
    assert result.returncode != 0
    assert "not reachable" in result.stderr
    assert not Path(env["RELEASE_TEST_RECEIPT"]).exists()


@pytest.mark.parametrize("race", ["remote", "local"])
def test_tag_changes_cannot_change_selected_commit(
    release_repo: tuple[Path, Path, dict[str, str]],
    tmp_path: Path,
    race: str,
) -> None:
    repo, remote, env = release_repo
    selected = _git(repo, "rev-parse", "HEAD", env=env)
    _git(repo, "tag", "v1.2.3", env=env)
    _git(repo, "commit", "--allow-empty", "-m", "newer", env=env)
    newer = _git(repo, "rev-parse", "HEAD", env=env)
    _git(repo, "push", "origin", "main", "refs/tags/v1.2.3", env=env)
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    wrapper = fake_bin / "git"
    real_git = shutil.which("git")
    assert real_git is not None
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        'if [[ "$RELEASE_TEST_RACE" == remote && "${3:-}" == fetch && "${6:-}" == refs/tags/v1.2.3 ]]; then\n'
        '  "$RELEASE_TEST_GIT" --git-dir "$RELEASE_TEST_REMOTE" update-ref refs/tags/v1.2.3 "$RELEASE_TEST_NEWER" || exit 1\n'
        "fi\n"
        'if [[ "$RELEASE_TEST_RACE" == local && "${3:-}" == worktree && "${4:-}" == add ]]; then\n'
        '  "$RELEASE_TEST_GIT" -C "$2" update-ref refs/tags/v1.2.3 "$RELEASE_TEST_NEWER" || exit 1\n'
        "fi\n"
        'exec "$RELEASE_TEST_GIT" "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    env.update(
        {
            "PATH": f"{fake_bin}:{env['PATH']}",
            "RELEASE_TEST_GIT": real_git,
            "RELEASE_TEST_REMOTE": str(remote),
            "RELEASE_TEST_NEWER": newer,
            "RELEASE_TEST_RACE": race,
        }
    )
    result = _run(repo, env)
    receipt = Path(env["RELEASE_TEST_RECEIPT"])
    if race == "remote":
        assert result.returncode != 0
        assert "changed during fetch" in result.stderr
        assert not receipt.exists()
    else:
        assert result.returncode == 0, result.stderr
        assert receipt.read_text(encoding="utf-8").strip() == selected


@pytest.mark.parametrize(
    ("merged", "head", "base", "merge_sha", "success"),
    [
        (True, "expected", "main", "merge", True),
        (False, "expected", "main", "", False),
        (True, "changed", "main", "merge", False),
        (True, "expected", "other", "merge", False),
        (True, "expected", "main", "", False),
    ],
)
def test_release_merge_confirmation(merged: bool, head: str, base: str, merge_sha: str, success: bool) -> None:
    confirmation = (
        (Path(__file__).resolve().parents[1] / ".github/workflows/release.yml")
        .read_text()
        .split('          merged_pr="$(gh api', 1)[1]
        .split("          main_sha=", 1)[0]
    )
    response = json.dumps(
        {"merged": merged, "head": {"sha": head}, "base": {"ref": base}, "merge_commit_sha": merge_sha}
    )
    script = "set -euo pipefail\nREPOSITORY=repo pr_number=1 head_sha=expected\ngh() { printf '%s' \"$1\"; }\n"
    script += 'merged_pr="$(gh ' + repr(response) + ')"\n' + confirmation.split("\n", 1)[1]
    result = subprocess.run(["bash", "-c", script], check=False, capture_output=True, text=True)
    assert (result.returncode == 0) is success


@pytest.mark.parametrize(
    "mismatch", ["none", "actor", "repository", "head", "base", "number", "event", "repo_id", "no_pr"]
)
def test_native_release_run_association(mismatch: str) -> None:
    workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/release.yml").read_text()
    expression = workflow.split("[.workflow_runs[] | select(", 1)[1].split('\' <<< "${runs}")', 1)[0]
    expression = "[.workflow_runs[] | select(" + expression
    run = {
        "id": 17,
        "event": "workflow_dispatch" if mismatch == "event" else "pull_request",
        "actor": {"login": "other" if mismatch == "actor" else "github-actions[bot]"},
        "head_repository": {"full_name": "other/repo" if mismatch == "repository" else "owner/repo"},
        "head_branch": "release",
        "head_sha": "other" if mismatch == "head" else "head",
        "pull_requests": []
        if mismatch == "no_pr"
        else [
            {
                "number": 8 if mismatch == "number" else 7,
                "head": {"sha": "head", "repo": {"id": 2 if mismatch == "repo_id" else 1}},
                "base": {"sha": "other" if mismatch == "base" else "base", "repo": {"id": 1}},
            }
        ],
    }
    result = subprocess.run(
        [
            "jq",
            "-r",
            "--arg",
            "repo",
            "owner/repo",
            "--arg",
            "head",
            "head",
            "--arg",
            "base",
            "base",
            "--arg",
            "branch",
            "release",
            "--argjson",
            "number",
            "7",
            "--argjson",
            "repo_id",
            "1",
            expression,
        ],
        input=json.dumps({"workflow_runs": [run]}),
        text=True,
        capture_output=True,
        check=True,
    )
    assert result.stdout.strip() == ("17" if mismatch == "none" else "")
