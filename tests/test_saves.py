import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from gogdl.saves import CloudStorageManager, SyncFile


@pytest.fixture
def conflicting_saves(tmp_path, monkeypatch):
    save_path = tmp_path / 'slot.sav'
    save_path.write_bytes(b'local save')
    os.utime(save_path, (30, 30))
    cloud_save = SyncFile(
        'slot.sav',
        str(save_path),
        md5='cloud-save-hash',
        update_time='1970-01-01T00:00:20+00:00',
    )
    manager = CloudStorageManager(None, None)
    monkeypatch.setattr(manager, 'get_auth_ids', lambda: ('client', 'secret'))
    monkeypatch.setattr(manager, 'get_auth_token', lambda: None)
    monkeypatch.setattr(manager, 'get_cloud_files_list', lambda: [cloud_save])
    for method in ('download_file', 'upload_file', 'delete_file'):
        monkeypatch.setattr(manager, method, Mock())

    arguments = SimpleNamespace(path=str(tmp_path), dirname='saves', timestamp='10.0')
    return manager, arguments, save_path


@pytest.mark.parametrize('preferred_action', [None, 'download', 'upload'])
def test_unresolved_conflict_preserves_previous_sync_timestamp(
    conflicting_saves, preferred_action, capsys
):
    manager, arguments, save_path = conflicting_saves
    arguments.prefered_action = preferred_action

    manager.sync(arguments, [])

    assert capsys.readouterr().out.strip() == '10.0'
    manager.download_file.assert_not_called()
    manager.upload_file.assert_not_called()
    manager.delete_file.assert_not_called()
    assert save_path.read_bytes() == b'local save'


@pytest.mark.parametrize(
    ('preferred_action', 'operation'),
    [('forcedownload', 'download_file'), ('forceupload', 'upload_file')],
)
def test_resolving_conflict_explicitly_advances_timestamp(
    conflicting_saves, preferred_action, operation, capsys
):
    manager, arguments, _ = conflicting_saves
    arguments.prefered_action = preferred_action

    manager.sync(arguments, [])

    getattr(manager, operation).assert_called_once()
    assert float(capsys.readouterr().out.strip()) > float(arguments.timestamp)
