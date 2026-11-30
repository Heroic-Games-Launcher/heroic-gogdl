"""Subprocess scenarios used by test_task_executor.py.

Each scenario builds a real ExecutingManager with a synthetic diff, so the
tests exercise the actual worker/manager multiprocessing path without needing
the GOG API.
"""

from __future__ import annotations

import hashlib
import json
import logging
import shutil
import sys
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from gogdl.dl.managers.task_executor import ExecutingManager
from gogdl.dl.objects import generic, v1
from gogdl.dl.objects.generic import TaskFlag

FIXTURES = Path(__file__).with_name('fixtures')
PAYLOAD = (b'plain-download-payload-' * 4096) + b'END'


class RangeHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        data = PAYLOAD
        start, end = 0, len(data) - 1
        range_header = self.headers.get('Range')
        if range_header and range_header.startswith('bytes='):
            first, _, last = range_header[len('bytes='):].partition('-')
            start = int(first)
            if last:
                end = int(last)
        chunk = data[start:end + 1]
        self.send_response(206 if range_header else 200)
        self.send_header('Content-Length', str(len(chunk)))
        self.send_header('Content-Range', f'bytes {start}-{end}/{len(data)}')
        self.end_headers()
        self.wfile.write(chunk)

    def log_message(self, *args):
        pass


def _prepare_workdir(workdir: Path) -> None:
    workdir.mkdir(parents=True, exist_ok=True)
    for name in ('source.bin', 'other.bin', 'delta.bin'):
        shutil.copy(FIXTURES / name, workdir / name)


def _base_diff(**overrides):
    values = {
        'deleted': [],
        'removed_redist': [],
        'new': [],
        'changed': [],
        'redist': [],
        'links': [],
    }
    values.update(overrides)
    return types.SimpleNamespace(**values)


def _manager(workdir: Path, diff, secure_links=None):
    manager = ExecutingManager(
        api_handler=None,
        allowed_threads=1,
        path=str(workdir),
        support=str(workdir / 'support'),
        diff=diff,
        secure_links=secure_links or {},
    )
    assert manager.setup()
    manager.hash_map['patched.out'] = 'dummyhash'
    return manager


def _add_patch_tasks(
    manager: ExecutingManager,
    source: str,
    target: str = 'patched.out',
    checksum: str = 'dummyhash',
) -> None:
    manager.hash_map[target] = checksum
    manager.tasks.append(
        generic.FileTask(
            f'{target}.tmp',
            flags=TaskFlag.PATCH,
            old_file=source,
            patch_file='delta.bin',
        )
    )
    manager.tasks.append(
        generic.FileTask(
            target,
            flags=TaskFlag.RENAME_FILE | TaskFlag.DELETE_FILE,
            old_file=f'{target}.tmp',
        )
    )
    manager.items_to_complete = len(manager.tasks)


def _run(manager: ExecutingManager) -> None:
    try:
        manager.run()
    except SystemExit as e:
        sys.exit(e.code if isinstance(e.code, int) else 1)
    sys.exit(0)


def patch_failure(workdir: Path) -> None:
    _prepare_workdir(workdir)
    manager = _manager(workdir, _base_diff())
    with open(manager.resume_file, 'w') as f:
        f.write('dummyhash::already-done.bin\n')
    _add_patch_tasks(manager, 'other.bin')
    _run(manager)


def patch_success(workdir: Path) -> None:
    _prepare_workdir(workdir)
    manager = _manager(workdir, _base_diff())
    _add_patch_tasks(manager, 'source.bin')
    _run(manager)


def patch_ab_failure(workdir: Path) -> None:
    _prepare_workdir(workdir)
    manager = _manager(workdir, _base_diff())
    _add_patch_tasks(manager, 'source.bin', 'a.out', 'ahash')
    _add_patch_tasks(manager, 'other.bin', 'b.out', 'bhash')
    _run(manager)


def patch_ab_retry(workdir: Path) -> None:
    _prepare_workdir(workdir)
    target_size = len((FIXTURES / 'target.bin').read_bytes())
    completed_a = v1.File(
        {
            'offset': 0,
            'hash': 'ahash',
            'url': '',
            'path': 'a.out',
            'size': target_size,
        },
        'test',
    )
    manager = _manager(workdir, _base_diff(new=[completed_a]))
    assert not manager.tasks, 'completed A should be skipped through the resume file'
    manager.hash_map['b.out'] = 'bhash'
    _add_patch_tasks(manager, 'source.bin', 'b.out', 'bhash')
    _run(manager)


def sigterm(workdir: Path, pid_file: Path) -> None:
    _prepare_workdir(workdir)
    manager = _manager(workdir, _base_diff())
    _add_patch_tasks(manager, 'source.bin', 'a.out', 'ahash')
    # Keep the run alive after A finishes so the SIGTERM path is exercised.
    manager.items_to_complete = len(manager.tasks) + 1

    def report_pids() -> None:
        deadline = time.time() + 10
        while time.time() < deadline:
            writer = manager.writer_worker
            downloads = manager.download_workers
            if (
                writer is not None
                and writer.pid
                and downloads
                and all(worker.pid for worker in downloads)
            ):
                pid_file.write_text(
                    json.dumps(
                        {
                            'writer': writer.pid,
                            'downloads': [worker.pid for worker in downloads],
                        }
                    )
                )
                return
            time.sleep(0.02)

    threading.Thread(target=report_pids, daemon=True).start()
    _run(manager)


def download(workdir: Path) -> None:
    workdir.mkdir(parents=True, exist_ok=True)
    server = ThreadingHTTPServer(('127.0.0.1', 0), RangeHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f'http://127.0.0.1:{server.server_port}/main.bin'
    source = v1.File(
        {
            'offset': 0,
            'hash': hashlib.md5(PAYLOAD).hexdigest(),
            'url': url,
            'path': 'downloaded.bin',
            'size': len(PAYLOAD),
        },
        'test',
    )
    manager = _manager(workdir, _base_diff(new=[source]), {'test': url})
    manager.items_to_complete = len(manager.tasks)
    _run(manager)


def dead_writer(workdir: Path, pid_file: Path) -> None:
    workdir.mkdir(parents=True, exist_ok=True)
    manager = _manager(workdir, _base_diff())
    # Keep the run waiting for a result that never arrives.
    manager.items_to_complete = 1

    def report_writer_pid() -> None:
        deadline = time.time() + 10
        while time.time() < deadline:
            writer = manager.writer_worker
            if writer is not None and writer.pid:
                pid_file.write_text(str(writer.pid))
                return
            time.sleep(0.02)

    threading.Thread(target=report_writer_pid, daemon=True).start()
    _run(manager)


def main() -> None:
    logging.basicConfig(level=logging.ERROR, format='%(levelname)s %(name)s %(message)s')
    mode = sys.argv[1]
    workdir = Path(sys.argv[2])
    if mode == 'patch-failure':
        patch_failure(workdir)
    elif mode == 'patch-success':
        patch_success(workdir)
    elif mode == 'patch-ab-failure':
        patch_ab_failure(workdir)
    elif mode == 'patch-ab-retry':
        patch_ab_retry(workdir)
    elif mode == 'sigterm':
        sigterm(workdir, Path(sys.argv[3]))
    elif mode == 'download':
        download(workdir)
    elif mode == 'dead-writer':
        dead_writer(workdir, Path(sys.argv[3]))
    else:
        raise SystemExit(f'unknown mode: {mode}')


if __name__ == '__main__':
    main()
