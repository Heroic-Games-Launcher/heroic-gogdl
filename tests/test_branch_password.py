import argparse
import importlib.util
import sys
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

if importlib.util.find_spec('gogdl_xdelta3') is None:
    sys.modules['gogdl_xdelta3'] = types.ModuleType('gogdl_xdelta3')

from gogdl.dl.managers.manager import Manager  # noqa: E402


def _manager(password, force_generation=None):
    arguments = argparse.Namespace(
        platform='windows',
        command='download',
        id='1558393671',
        branch=None,
        password=password,
        force_generation=force_generation,
    )
    session = MagicMock()
    session.get.return_value.ok = True
    session.get.return_value.json.return_value = {'total_count': 1, 'items': []}
    return Manager(arguments, [], SimpleNamespace(session=session)), session


def _requested_url(session):
    args, kwargs = session.get.call_args
    return requests.Request('GET', args[0], params=kwargs.get('params')).prepare().url


@pytest.mark.parametrize(
    'password, encoded',
    [
        ('simple', 'simple'),
        ('ab*cd12&', 'ab%2Acd12%26'),
        ('a+b c#d=e/f?g', 'a%2Bb+c%23d%3De%2Ff%3Fg'),
    ],
)
def test_password_is_url_encoded(password, encoded):
    manager, session = _manager(password)
    manager.get_builds('windows')
    url = _requested_url(session)
    assert url.endswith(f'&password={encoded}') or f'password={encoded}&' in url
    assert 'generation=2' in url


def test_no_password_param_when_unset():
    manager, session = _manager(None, force_generation='1')
    manager.get_builds('windows')
    url = _requested_url(session)
    assert 'password' not in url
    assert 'generation=1' in url
