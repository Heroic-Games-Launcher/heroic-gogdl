import os
import queue
from pathlib import Path

import gogdl_xdelta3
import pytest

FIXTURES = Path(__file__).with_name('fixtures')


@pytest.mark.parametrize('missing', ['source', 'patch', 'target'])
def test_failed_file_open_raises_oserror(tmp_path, missing):
    paths = {
        'source': FIXTURES / 'source.bin',
        'patch': FIXTURES / 'delta.bin',
        'target': tmp_path / 'output.bin',
    }
    paths[missing] = tmp_path / 'missing' / 'file.bin'
    with pytest.raises(OSError):
        gogdl_xdelta3.patch(
            str(paths['source']), str(paths['patch']), str(paths['target']), queue.Queue()
        )


def test_truncated_source_raises_runtime_error(tmp_path):
    with pytest.raises(RuntimeError, match='source file too short'):
        gogdl_xdelta3.patch(
            str(FIXTURES / 'truncated.bin'),
            str(FIXTURES / 'delta.bin'),
            str(tmp_path / 'output.bin'),
            queue.Queue(),
        )


def test_mismatched_source_raises_runtime_error(tmp_path):
    with pytest.raises(RuntimeError, match='target window checksum mismatch'):
        gogdl_xdelta3.patch(
            str(FIXTURES / 'other.bin'),
            str(FIXTURES / 'delta.bin'),
            str(tmp_path / 'output.bin'),
            queue.Queue(),
        )


def test_truncated_delta_raises_runtime_error(tmp_path):
    truncated_delta = tmp_path / 'delta.bin'
    truncated_delta.write_bytes((FIXTURES / 'delta.bin').read_bytes()[:10])

    with pytest.raises(RuntimeError, match='eof in decode'):
        gogdl_xdelta3.patch(
            str(FIXTURES / 'source.bin'),
            str(truncated_delta),
            str(tmp_path / 'output.bin'),
            queue.Queue(),
        )


def test_valid_patch_produces_target(tmp_path):
    output = tmp_path / 'output.bin'
    gogdl_xdelta3.patch(
        str(FIXTURES / 'source.bin'),
        str(FIXTURES / 'delta.bin'),
        str(output),
        queue.Queue(),
    )
    assert output.read_bytes() == (FIXTURES / 'target.bin').read_bytes()


@pytest.mark.skipif(not os.path.exists('/dev/full'), reason='needs /dev/full')
def test_short_write_raises_oserror():
    with pytest.raises(OSError):
        gogdl_xdelta3.patch(
            str(FIXTURES / 'source.bin'),
            str(FIXTURES / 'delta.bin'),
            '/dev/full',
            queue.Queue(),
        )
