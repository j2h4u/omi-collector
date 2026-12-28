import json
import os
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest


@pytest.fixture
def fake_docker(tmp_path: Path) -> tuple[Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "docker.jsonl"
    docker = bin_dir / "docker"
    docker.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys, time\n"
        f"with open({str(log)!r}, 'a', encoding='utf-8') as stream:\n"
        "    stream.write(json.dumps(sys.argv[1:] + ['IMAGE=' + os.environ.get('OMI_COLLECTOR_IMAGE', '')]) + '\\n')\n"
        "args = sys.argv[1:]\n"
        "command = next((item for item in ('build', 'up', 'exec', 'down', 'rm') if item in args), '')\n"
        "if command == 'build' and '--check' in args:\n"
        "    command = 'check'\n"
        "if command == 'exec' and os.environ.get('FAKE_DOCKER_EXEC_DELAY'):\n"
        "    time.sleep(float(os.environ['FAKE_DOCKER_EXEC_DELAY']))\n"
        "if args[:2] == ['image', 'ls']:\n"
        "    print('fake-image-id')\n"
        "elif args[0] == 'inspect':\n"
        "    print(os.environ.get('FAKE_DOCKER_INSPECT_STATE', 'true healthy'))\n"
        "elif args[0] == 'compose' and 'ps' in args:\n"
        "    print('fake-container-id')\n"
        "elif command == 'exec':\n"
        "    print('ok')\n"
        "raise SystemExit(int(os.environ.get(f'FAKE_DOCKER_{command.upper()}_STATUS', '0')))\n",
        encoding="utf-8",
    )
    docker.chmod(0o755)
    return bin_dir, log


def _environment(bin_dir: Path, **values: str) -> dict[str, str]:
    return {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", **values}


def _calls(log: Path) -> list[list[str]]:
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]


def _run_smoke(bin_dir: Path, **values: str) -> subprocess.CompletedProcess[str]:
    process = subprocess.Popen(
        ["just", "gate-runtime-smoke"],
        env=_environment(bin_dir, **values),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = process.communicate(timeout=15)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        stdout, stderr = process.communicate()
        raise
    return subprocess.CompletedProcess(process.args, process.returncode, stdout, stderr)


def test_runtime_smoke_cleans_up_after_success(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker

    result = _run_smoke(bin_dir)

    assert result.returncode == 0
    calls = _calls(log)
    image_builds = [call for call in calls if call[0] == "build" and "-t" in call]
    no_build_ups = [call for call in calls if "up" in call and "--no-build" in call]
    assert len(image_builds) == 1
    assert len(no_build_ups) == 1
    image = image_builds[0][image_builds[0].index("-t") + 1]
    assert image.startswith("omi-collector:omi-collector-qa-")
    assert f"IMAGE={image}" in no_build_ups[0]
    assert any(call[:3] == ["image", "rm", image] for call in calls)
    assert not any("omi-collector:local" in call for call in calls)
    assert (
        calls.index(image_builds[0])
        < calls.index(no_build_ups[0])
        < next(index for index, call in enumerate(calls) if "down" in call)
    )
    assert any("down" in call for call in calls)
    inspect_calls = [call for call in calls if call[0] == "inspect"]
    assert len(inspect_calls) == 1
    assert ".State.Running" in " ".join(inspect_calls[0])
    assert ".State.Health.Status" in " ".join(inspect_calls[0])


def test_runtime_smoke_uses_distinct_images(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker
    assert _run_smoke(bin_dir).returncode == 0
    assert _run_smoke(bin_dir).returncode == 0
    builds = [call for call in _calls(log) if call[0] == "build" and "-t" in call]
    assert len(builds) == 2
    assert builds[0][builds[0].index("-t") + 1] != builds[1][builds[1].index("-t") + 1]


def test_runtime_smoke_cleans_up_after_build_failure(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker
    result = _run_smoke(bin_dir, FAKE_DOCKER_BUILD_STATUS="23")
    assert result.returncode == 23
    assert any("down" in call for call in _calls(log))
    assert any(call[:2] == ["image", "rm"] for call in _calls(log))


def test_runtime_smoke_reports_image_cleanup_failure(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker
    result = _run_smoke(bin_dir, FAKE_DOCKER_RM_STATUS="19")
    assert result.returncode != 0
    assert "Failed to clean up Docker image" in result.stderr
    assert any(call[:2] == ["image", "rm"] for call in _calls(log))


def test_runtime_smoke_handles_term_during_override_creation(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker
    mktemp = bin_dir / "mktemp"
    override = log.parent / "override.yml"
    path = shlex.quote(str(override))
    mktemp.write_text(f'#!/bin/sh\ntouch {path}\nprintf "%s\\n" {path}\nkill -TERM "$PPID"\n', encoding="utf-8")
    mktemp.chmod(0o755)

    result = _run_smoke(bin_dir)

    assert result.returncode == 143
    assert not override.exists()
    assert not any(call[0] == "build" and "-t" in call for call in _calls(log))


@pytest.mark.parametrize(("up_status", "expected_status"), [("0", 1), ("23", 23)])
def test_runtime_smoke_reports_override_cleanup_failure(
    fake_docker: tuple[Path, Path], up_status: str, expected_status: int
) -> None:
    bin_dir, _ = fake_docker
    rm = bin_dir / "rm"
    rm.write_text('#!/bin/sh\n/bin/rm "$@"\nexit 19\n', encoding="utf-8")
    rm.chmod(0o755)

    result = _run_smoke(bin_dir, FAKE_DOCKER_UP_STATUS=up_status)

    assert result.returncode == expected_status
    assert "Failed to clean up Compose override" in result.stderr


def test_runtime_smoke_rejects_healthy_but_stopped_container(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker

    result = _run_smoke(bin_dir, FAKE_DOCKER_INSPECT_STATE="false healthy")

    assert result.returncode != 0
    assert "not running and healthy: false healthy" in result.stderr
    assert any("down" in call for call in _calls(log))


def test_runtime_smoke_reports_cleanup_failure_after_success(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker

    result = _run_smoke(bin_dir, FAKE_DOCKER_DOWN_STATUS="19")

    assert result.returncode != 0
    assert "Failed to clean up Docker project omi-collector-qa-" in result.stderr
    assert any("down" in call for call in _calls(log))


def test_runtime_smoke_preserves_start_failure_when_cleanup_fails(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker

    result = _run_smoke(bin_dir, FAKE_DOCKER_UP_STATUS="23", FAKE_DOCKER_DOWN_STATUS="19")

    assert result.returncode == 23
    assert "Failed to clean up Docker project omi-collector-qa-" in result.stderr
    assert any("down" in call for call in _calls(log))


def test_runtime_smoke_cleans_up_after_term(fake_docker: tuple[Path, Path]) -> None:
    bin_dir, log = fake_docker
    shell_pid = log.parent / "recipe-shell.pid"
    bash_env = log.parent / "bash-env"
    bash_env.write_text('printf \'%s\\n\' "$$" > "$RECIPE_PID_FILE"\n', encoding="utf-8")
    process = subprocess.Popen(
        ["just", "gate-runtime-smoke"],
        env=_environment(
            bin_dir,
            BASH_ENV=str(bash_env),
            FAKE_DOCKER_EXEC_DELAY="2",
            RECIPE_PID_FILE=str(shell_pid),
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not any("exec" in call for call in _calls(log)):
            time.sleep(0.01)
        assert any("exec" in call for call in _calls(log))
        os.kill(int(shell_pid.read_text(encoding="utf-8")), signal.SIGTERM)
        _, stderr = process.communicate(timeout=10)
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate(timeout=5)

    assert process.returncode != 0
    assert "down" in " ".join(" ".join(call) for call in _calls(log))
    assert "Failed to clean up" not in stderr
