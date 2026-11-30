import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).with_name('fixtures')
HELPER = Path(__file__).with_name('manager_helper.py')
PAYLOAD = (b'plain-download-payload-' * 4096) + b'END'


def _run_helper(mode, workdir, *extra, timeout=15):
    return subprocess.run(
        [sys.executable, str(HELPER), mode, str(workdir), *map(str, extra)],
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def _sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_pid_gone(pid, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.05)
    return not _pid_alive(pid)


def test_failed_patch_exits_without_damaging_files_and_retry_succeeds(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()
    original_hash = _sha256(FIXTURES / 'other.bin')

    started = time.monotonic()
    failed = _run_helper('patch-failure', workdir)
    elapsed = time.monotonic() - started

    assert failed.returncode == 1, failed.stderr
    assert elapsed < 5, f'failed patch took {elapsed:.1f}s'
    assert _sha256(workdir / 'other.bin') == original_hash
    assert not (workdir / 'patched.out').exists()
    assert (workdir / '.gogdl-resume').read_text() == 'dummyhash::already-done.bin\n'
    assert failed.stderr.count('Task writer failed') >= 1

    retried = _run_helper('patch-success', workdir)

    assert retried.returncode == 0, retried.stderr
    assert (workdir / 'patched.out').read_bytes() == (
        FIXTURES / 'target.bin'
    ).read_bytes()
    assert not (workdir / '.gogdl-resume').exists()


def test_completed_file_is_resumed_after_later_failure(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()

    failed = _run_helper('patch-ab-failure', workdir)

    assert failed.returncode == 1, failed.stderr
    assert (workdir / 'a.out').read_bytes() == (FIXTURES / 'target.bin').read_bytes()
    assert not (workdir / 'b.out').exists()
    assert (workdir / '.gogdl-resume').read_text() == 'ahash::a.out\n'

    a_before = ((workdir / 'a.out').stat().st_mtime_ns, _sha256(workdir / 'a.out'))
    retried = _run_helper('patch-ab-retry', workdir)

    assert retried.returncode == 0, retried.stderr
    assert ((workdir / 'a.out').stat().st_mtime_ns, _sha256(workdir / 'a.out')) == a_before
    assert (workdir / 'b.out').read_bytes() == (FIXTURES / 'target.bin').read_bytes()
    assert not (workdir / '.gogdl-resume').exists()


@pytest.mark.skipif(os.name != 'posix', reason='SIGTERM needs POSIX')
def test_sigterm_cancel_is_prompt_and_leaves_no_children(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()
    pid_file = tmp_path / 'pids.json'
    started = time.monotonic()
    process = subprocess.Popen(
        [sys.executable, str(HELPER), 'sigterm', str(workdir), str(pid_file)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while not pid_file.exists() and time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.05)
        assert pid_file.exists(), 'writer/download workers did not start'

        resume = workdir / '.gogdl-resume'
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if resume.exists() and 'ahash::a.out' in resume.read_text():
                break
            if process.poll() is not None:
                break
            time.sleep(0.02)
        assert resume.exists() and 'ahash::a.out' in resume.read_text()

        # Fire around one second after start, like the original report.
        remaining = 1.0 - (time.monotonic() - started)
        if remaining > 0:
            time.sleep(remaining)

        signalled_at = time.monotonic()
        os.kill(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            pytest.fail('cancel did not finish within 3s')
        elapsed = time.monotonic() - signalled_at
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()

    pids = json.loads(pid_file.read_text())
    for pid in [pids['writer'], *pids['downloads']]:
        assert _wait_pid_gone(pid, 2), f'worker {pid} survived the cancel'

    assert process.returncode != 0
    assert elapsed < 3, f'cancel took {elapsed:.1f}s'
    assert (workdir / 'a.out').read_bytes() == (FIXTURES / 'target.bin').read_bytes()
    assert (workdir / '.gogdl-resume').read_text().splitlines() == ['ahash::a.out']


@pytest.mark.skipif(os.name != 'posix', reason='SIGKILL needs POSIX')
@pytest.mark.parametrize('_repeat', range(3))
def test_dead_writer_ends_run_with_exit_1(tmp_path, _repeat):
    workdir = tmp_path / 'game'
    workdir.mkdir()
    pid_file = tmp_path / 'writer.pid'
    process = subprocess.Popen(
        [sys.executable, str(HELPER), 'dead-writer', str(workdir), str(pid_file)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 10
        while not pid_file.exists() and time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.05)
        assert pid_file.exists(), 'writer process did not start'

        os.kill(int(pid_file.read_text()), signal.SIGKILL)
        killed_at = time.monotonic()
        try:
            returncode = process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pytest.fail('run did not notice the dead writer within 10s')
        elapsed = time.monotonic() - killed_at
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()

    assert returncode == 1
    assert elapsed < 10, f'dead writer detection took {elapsed:.1f}s'


def test_successful_patch_is_byte_identical(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()

    result = _run_helper('patch-success', workdir)

    assert result.returncode == 0, result.stderr
    assert (workdir / 'patched.out').read_bytes() == (
        FIXTURES / 'target.bin'
    ).read_bytes()
    assert not (workdir / '.gogdl-resume').exists()


def test_plain_download_is_byte_identical(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()

    result = _run_helper('download', workdir)

    assert result.returncode == 0, result.stderr
    assert (workdir / 'downloaded.bin').read_bytes() == PAYLOAD
    assert not (workdir / '.gogdl-resume').exists()
