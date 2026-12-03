"""Short-lived, checked catalog reads; never cache authorization across requests."""

import json
from contextlib import contextmanager
from copy import deepcopy

from .catalog import Catalog, records
from .common import DataAgentError, dumps


class ConversationRead(Catalog):
    def __init__(self, catalog, connection):
        # Reuse this connection only inside the caller's catalog lock/transaction.
        self.settings = catalog.settings
        self.connection = connection
        self.parent = catalog
        self.memo = {}
        self.authorization = {}
        self.history = None

    def check_history(self, value):
        if self.history is None:
            from .history_authorization import HistoryAuthorization

            self.history = HistoryAuthorization(self)
        self.history.check(value)

    def prime_history(self, values):
        if self.history is None:
            from .history_authorization import HistoryAuthorization

            self.history = HistoryAuthorization(self)
        self.history.prime(values)

    def select(self, sql, parameters=None):
        if (sql == 'SELECT dataset_id,context_json FROM queries WHERE query_id=?' and self.history is not None
                and parameters and parameters[0] in self.history.rows):
            row = self.history.rows[parameters[0]]
            return [{k: row[k] for k in ('dataset_id', 'context_json')}] if row else []
        key = (sql, dumps(parameters or []))
        if key in self.memo:
            return deepcopy(self.memo[key])
        rows = records(self.connection.execute(sql, parameters or []))
        if len(self.memo) < 512:
            self.memo[key] = deepcopy(rows)
        if sql.strip().lower().startswith(("select * from resource_policies", "select * from object_acl", "select 1 from object_readers")):
            self.authorization[key] = deepcopy(rows)
        return rows

    def event(self, action, subject, details=None, *, connection=None):
        return self.parent.event(action, subject, details, connection=self.connection)

    def execute(self, *args, **kwargs):
        raise DataAgentError("会话读取不能修改业务记录。")

    def validate(self):
        # Local writers are excluded by the catalog lock. Recheck also protects
        # readers on the shared backend if another node revokes access mid-read.
        for (sql, raw), before in self.authorization.items():
            after = records(self.connection.execute(sql, json.loads(raw)))
            if sorted(map(dumps, before)) != sorted(map(dumps, after)):
                raise DataAgentError("读取期间权限已变化，请刷新后重新加载会话。")


@contextmanager
def conversation_read(catalog):
    with catalog.connect() as connection:
        reader = ConversationRead(catalog, connection)
        yield reader
        reader.validate()
