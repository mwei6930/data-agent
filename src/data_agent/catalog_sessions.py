"""One local control-plane connection per short UI render, suspended for slow work."""

import hashlib
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps

from .common import DataAgentError

_current = ContextVar("data_agent_catalog_render", default=None)


def identity(settings):
    return (
        str(settings.catalog_path.resolve()),
        settings.actor,
        settings.role,
        settings.tenant,
        settings.team_mode,
        settings.mfa_until,
        settings.storage_backend,
        settings.control_backend,
        hashlib.sha256(settings.postgres_dsn.encode()).hexdigest(),
    )


def active_for(settings):
    active = _current.get()
    if active is None:
        return None
    key = identity(settings)
    if active.key[0] != key[0]:
        return None
    if active.key != key:
        raise DataAgentError("不能在同一目录渲染范围内切换账号或权限。")
    return active


class RenderSession:
    def __init__(self, catalog):
        self.catalog, self.key = catalog, identity(catalog.settings)
        self.connection = self.context = None

    def open(self):
        self.context = self.catalog.connect()
        self.connection = self.context.__enter__()

    def close(self):
        context, self.context = self.context, None
        self.connection = None
        if context:
            context.__exit__(None, None, None)


@contextmanager
def catalog_render(catalog):
    active = active_for(catalog.settings)
    if active:
        yield active
        return
    session = RenderSession(catalog)
    session.open()
    token = _current.set(session)
    try:
        yield session
    finally:
        _current.reset(token)
        session.close()


@contextmanager
def suspend_render():
    active = _current.get()
    if active is None:
        yield
        return
    token = _current.set(None)
    active.close()
    try:
        yield
    finally:
        try:
            active.open()
        finally:
            _current.reset(token)


def independent_operation(function):
    @wraps(function)
    def execute(*args, **kwargs):
        with suspend_render():
            return function(*args, **kwargs)

    return execute


def catalog_operation(function):
    @wraps(function)
    def execute(self, *args, **kwargs):
        with self.catalog.session():
            return function(self, *args, **kwargs)
    return execute
