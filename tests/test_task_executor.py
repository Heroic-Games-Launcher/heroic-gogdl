import hashlib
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


@pytest.mark.skipif(os.name != 'posix', reason='SIGKILL needs POSIX')
def test_dead_writer_ends_run_with_exit_1(tmp_path):
    workdir = tmp_path / 'game'
    workdir.mkdir()
    pid_file = tmp_path / 'writer.pid'
    process = subprocess.Popen(
        [sys.executable, str(HELPER), 'dead-writer', str(workdir), str(pid_file)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 5
        while not pid_file.exists() and time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.05)
        assert pid_file.exists(), 'writer process did not start'

        os.kill(int(pid_file.read_text()), signal.SIGKILL)
        killed_at = time.monotonic()
        try:
            returncode = process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pytest.fail('run did not notice the dead writer within 5s')
        elapsed = time.monotonic() - killed_at
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()

    assert returncode == 1
    assert elapsed < 5, f'dead writer detection took {elapsed:.1f}s'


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
